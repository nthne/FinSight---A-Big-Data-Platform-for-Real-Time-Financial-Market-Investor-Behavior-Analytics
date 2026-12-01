"""Preprocessing between Silver and Gold: outliers, daily gaps, quality report."""

from __future__ import annotations

from datetime import timedelta

import pytest
from pyspark.sql import functions as F

from spark.jobs.batch.market_batch import build_market_analytics
from spark.lib.preprocessing import (
    MAD_TO_SIGMA,
    OutlierPolicy,
    build_quality_report,
    fill_daily_gaps,
    flag_price_outliers,
)
from spark.lib.quality import validate_and_normalize
from spark.tests.batch_fixtures import bronze_frame
from spark.tests.events import USER1, at, quote, trade

AAPL_PRICES = [100.0, 101.0, 99.0, 100.0, 102.0, 101.0, 100.0, 1000.0, 101.0, 100.0]
MSFT_PRICES = [50.0] * 6 + [65.0, 51.0]


def series_events():
    events = [quote(f"aapl-{i}", "AAPL", at(i), price) for i, price in enumerate(AAPL_PRICES)]
    events += [quote(f"msft-{i}", "MSFT", at(i), price) for i, price in enumerate(MSFT_PRICES)]
    events.append(trade("t-1", USER1, "AAPL", at(3), "buy", 1, 100.0))
    return events


def flagged_silver(spark, policy=None):
    silver, rejected = validate_and_normalize(bronze_frame(spark, series_events()))
    assert rejected.count() == 0
    return flag_price_outliers(silver, policy)


def test_hampel_filter_flags_the_spike_and_not_its_neighbours(spark):
    rows = {r.event_id: r for r in flagged_silver(spark).collect()}
    aapl = [rows[quote(f"aapl-{i}", "AAPL", at(i), p)["event_id"]] for i, p in enumerate(AAPL_PRICES)]

    assert [r.is_price_outlier for r in aapl] == [False] * 7 + [True, False, False]
    spike = aapl[7]
    # History before the spike: median 100, MAD 1 → score = 900 / 1.4826.
    assert spike.price_reference == 100.0
    assert spike.price_outlier_score == pytest.approx(900.0 / MAD_TO_SIGMA)
    # The quote after the spike is judged against normal prices (median 100.5).
    assert aapl[8].price_reference == 100.5
    assert aapl[8].price_outlier_score < 1.0
    # Fewer than min_history previous quotes: never scored.
    assert all(r.price_outlier_score is None for r in aapl[:5])


def test_flat_history_uses_the_relative_jump_rule(spark):
    rows = {r.event_id: r for r in flagged_silver(spark).collect()}
    msft = [rows[quote(f"msft-{i}", "MSFT", at(i), p)["event_id"]] for i, p in enumerate(MSFT_PRICES)]
    # MAD is 0 on a flat history, so a +30% jump is flagged by flat_jump (20%), a +2% move is not.
    assert [r.is_price_outlier for r in msft] == [False] * 6 + [True, False]


def test_centered_window_does_not_flag_a_steady_trend(spark):
    # +4 % per quote for 15 quotes: the previous-only window sees each new price
    # as an outlier; neighbours on both sides follow the trend.
    prices = [100.0] * 12 + [round(100 * 1.04**k, 4) for k in range(1, 16)] + [round(100 * 1.04**15, 4)] * 12
    events = [quote(f"trend-{i}", "AAPL", at(i), p) for i, p in enumerate(prices)]
    silver, _ = validate_and_normalize(bronze_frame(spark, events))
    trailing = flag_price_outliers(silver).filter("is_price_outlier").count()
    centered = flag_price_outliers(silver, OutlierPolicy(centered=True)).filter("is_price_outlier").count()
    assert (trailing, centered) == (8, 0)


def test_min_jump_ignores_small_moves_with_a_tiny_mad(spark):
    # Almost constant history (MAD 0.01) then +2 %: robust z-score ~ 135, but below the 10 % floor.
    prices = [100.0, 100.01, 99.99, 100.0, 100.02, 99.98, 100.0, 102.0]
    events = [quote(f"calm-{i}", "MSFT", at(i), p) for i, p in enumerate(prices)]
    silver, _ = validate_and_normalize(bronze_frame(spark, events))
    last = flag_price_outliers(silver).orderBy(F.desc("event_time")).first()
    assert last.price_outlier_score > 100 and last.is_price_outlier is False
    assert flag_price_outliers(silver, OutlierPolicy(min_jump=0.0)).orderBy(F.desc("event_time")).first().is_price_outlier


def test_non_quote_events_pass_through_unflagged(spark):
    trades = flagged_silver(spark).filter(F.col("event_type") == "trade_executed").collect()
    assert len(trades) == 1 and trades[0].is_price_outlier is False and trades[0].price_outlier_score is None


def test_gold_market_metrics_ignore_flagged_outliers(spark):
    daily = {
        r.asset_symbol: r
        for r in build_market_analytics(flagged_silver(spark), source_pivot_values=["test-fixture"])["market_daily"].collect()
    }
    assert daily["AAPL"].quote_count == 9
    assert daily["AAPL"].high_price == 102.0
    assert daily["MSFT"].high_price == 51.0


def test_policy_comes_from_the_batch_config():
    policy = OutlierPolicy.from_config({"outlier_window_rows": 10, "outlier_threshold": 3})
    assert (policy.window_rows, policy.threshold, policy.min_history) == (10, 3.0, 5)
    assert OutlierPolicy.from_config({"outlier_centered": True}).centered is True
    assert OutlierPolicy.from_config({"outlier_centered": False}).centered is False
    with pytest.raises(ValueError):
        OutlierPolicy.from_config({"outlier_window_rows": "ten"})
    with pytest.raises(ValueError, match="outlier_centered must be a boolean"):
        OutlierPolicy.from_config({"outlier_centered": "false"})
    with pytest.raises(ValueError):
        OutlierPolicy(window_rows=4, min_history=5)


def test_daily_gaps_are_forward_filled_up_to_the_limit(spark):
    daily = spark.createDataFrame(
        [("2026-10-01", "AAPL", 100.0, 3), ("2026-10-02", "AAPL", 101.0, 2), ("2026-10-06", "AAPL", 105.0, 4)],
        "event_date string, asset_symbol string, close_price double, quote_count long",
    )
    filled = [
        (r.event_date, r.fill_status, r.close_price_filled, r.days_since_observation, r.quote_count)
        for r in fill_daily_gaps(daily, max_fill_days=2).orderBy("event_date").collect()
    ]
    assert filled == [
        ("2026-10-01", "observed", 100.0, 0, 3),
        ("2026-10-02", "observed", 101.0, 0, 2),
        ("2026-10-03", "forward_filled", 101.0, 1, 0),
        ("2026-10-04", "forward_filled", 101.0, 2, 0),
        ("2026-10-05", "missing", None, 3, 0),
        ("2026-10-06", "observed", 105.0, 0, 4),
    ]


def test_quality_report_counts_validity_uniqueness_and_timeliness(spark):
    valid = quote("dq-valid", "AAPL", at(0), 100.0)
    duplicate = dict(valid, ingestion_time="2026-10-05T10:00:05Z")
    late = quote("dq-late", "AAPL", at(1), 101.0, ingestion_time=at(1) + timedelta(minutes=20))
    invalid = quote("dq-invalid", "AAPL", at(2), 0.0)
    unknown = quote("dq-unknown", "ZZZ", at(3), 10.0)
    silver, rejected = validate_and_normalize(
        bronze_frame(spark, [valid, duplicate, late, invalid, unknown]), known_symbols=["AAPL"]
    )
    report = build_quality_report(flag_price_outliers(silver), rejected, late_arrival_seconds=600).collect()

    assert len(report) == 1
    row = report[0]
    assert (row.event_date, row.source, row.event_type) == ("2026-10-05", "test-fixture", "market_quote")
    assert (row.received, row.accepted, row.rejected) == (5, 2, 3)
    assert (row.duplicate_event_id, row.invalid_payload, row.unknown_symbol, row.invalid_envelope) == (1, 1, 1, 0)
    assert row.rejection_rate == pytest.approx(0.6)
    assert (row.late_arrivals, row.late_arrival_rate) == (1, 0.5)
    assert row.price_outliers == 0
