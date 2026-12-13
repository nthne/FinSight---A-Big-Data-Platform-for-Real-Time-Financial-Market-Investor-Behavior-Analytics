from datetime import UTC, datetime
import time

import pytest
from pyspark.sql import functions as F

from serving.batch_publish import _closed_cutoff, build_serving_frames, publish_gold
from serving.keys import market_series_key, serving_id
from spark.jobs.batch.market_batch import build_market_analytics
from spark.jobs.batch.portfolio_batch import build_portfolio_analytics
from spark.lib.currency import CurrencySettings, normalize_market_currency, normalize_stream_quotes
from spark.lib.envelope import parse_events, valid_events
from spark.lib.quality import validate_and_normalize
from spark.tests.batch_fixtures import bronze_frame, market_events, portfolio_events
from spark.tests.events import USER1, action, at, quote


FX = CurrencySettings(25_000, "2026-10-05", "test-reference", ("coingecko",), "2026-10-05T10:01:00Z")


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="Changing process time zone requires tzset")
def test_direct_batch_cutoff_uses_driver_zone_for_collected_timestamp(monkeypatch):
    try:
        with monkeypatch.context() as env:
            env.setenv("TZ", "Asia/Ho_Chi_Minh")
            time.tzset()
            collected = datetime(2026, 12, 12, 22, 32, 24)
            assert _closed_cutoff(collected, "1m") == datetime(2026, 12, 12, 15, 32, tzinfo=UTC)
            assert _closed_cutoff(collected, "5m") == datetime(2026, 12, 12, 15, 30, tzinfo=UTC)
    finally:
        time.tzset()


def test_index_points_keep_units_in_silver_gold_and_source_pivots(spark):
    points = quote("index-points", "NASDAQ", at(0), 20_000.0, source="yahoo")
    points["payload"]["currency"] = "PTS"
    usd = quote("index-usd", "AAPL", at(0), 100.0, source="yahoo")
    usd["payload"]["currency"] = "USD"
    silver, _ = validate_and_normalize(bronze_frame(spark, [points, usd]))
    normalized = normalize_market_currency(silver, FX)
    index = normalized.filter(F.col("asset_symbol") == "NASDAQ").first()
    assert index.close_price == 20_000.0
    assert index.currency == "PTS" and index.price_unit == "points"
    assert index.fx_rate_to_vnd is None
    outputs = build_market_analytics(normalized)
    daily = outputs["market_daily"].filter(F.col("asset_symbol") == "NASDAQ").first()
    assert daily.currency == "PTS" and daily.close_price == 20_000.0
    pivots = {row.currency: row.yahoo for row in outputs["market_source_pivot"].collect()}
    assert pivots == {"PTS": 20_000.0, "VND": 2_500_000.0}
    parsed = valid_events(parse_events(spark.createDataFrame([( __import__("json").dumps(points),)], ["value"])), "market_quote")
    streamed = normalize_stream_quotes(parsed, FX).first()
    assert streamed.payload.currency == "PTS" and streamed.payload.close_price == 20_000.0


def test_replay_excludes_synthetic_quotes_and_test_fixtures_but_keeps_app_activity(spark):
    from spark.lib.market_policy import real_market_events
    events = [quote("real-quote", "VIC", at(0), 250_000.0, source="yahoo"),
              quote("fake-quote", "VNRE", at(0), 100.0, source="simulated_index"),
              quote("fixture-quote", "AAPL", at(0), 2.0, source="streaming-smoke"),
              action("real-action", USER1, at(0))]
    cleaned = real_market_events(bronze_frame(spark, events)).collect()
    assert {(row.event_type, row.asset_symbol) for row in cleaned} == {("market_quote", "VIC"), ("user_action", None)}


def test_flat_market_prices_produce_null_correlation_without_failing_batch(spark):
    events = [quote(f"flat-{i}", "ACB", at(i), 19_750.0, volume=1000.0) for i in range(5)]
    silver, _ = validate_and_normalize(bronze_frame(spark, events))
    rows = build_market_analytics(silver)["market_time_series"].select("rolling_return_volume_correlation").collect()
    assert len(rows) == 5
    assert all(row.rolling_return_volume_correlation is None for row in rows)


def test_currency_conversion_and_bounded_legacy_repair(spark):
    usd = quote("fx-usd", "BTC", at(0), 2.0, volume=10.0, source="coingecko")
    usd["payload"]["currency"] = "USD"
    legacy = quote("fx-legacy", "ETH", at(0), 3.0, volume=20.0, source="coingecko")
    vnd = quote("fx-vnd", "ETH", at(2), 75_000.0, volume=500_000.0, source="coingecko")
    stock = quote("fx-stock", "AAPL", at(0), 100.0, volume=200.0)
    silver, _ = validate_and_normalize(bronze_frame(spark, [usd, legacy, vnd, stock]))
    normalized = normalize_market_currency(silver, FX)
    rows = {row.asset_symbol + str(row.raw_close_price): row for row in normalized.collect()}
    assert rows["BTC2.0"].close_price == 50_000.0
    assert rows["BTC2.0"].volume == 250_000.0
    assert rows["BTC2.0"].source_currency == "USD"
    assert rows["BTC2.0"].currency == "VND"
    assert rows["BTC2.0"].fx_rate_date == "2026-10-05"
    assert rows["ETH3.0"].legacy_currency_repaired is True
    assert rows["ETH3.0"].close_price == 75_000.0
    assert rows["ETH75000.0"].close_price == 75_000.0
    assert rows["ETH75000.0"].legacy_currency_repaired is False
    assert rows["AAPL100.0"].close_price == 100.0
    assert rows["AAPL100.0"].volume == 200.0
    gold = build_market_analytics(normalized)["market_daily"].filter(F.col("asset_symbol") == "ETH").first()
    assert gold.open_price == gold.close_price == 75_000.0
    assert gold.average_return == 0.0


def test_streaming_and_gold_use_the_same_currency_policy(spark):
    import json
    event = quote("fx-speed", "BTC", at(0), 2.0, source="coingecko")
    event["payload"]["currency"] = "USD"
    parsed = valid_events(parse_events(spark.createDataFrame([(json.dumps(event),)], ["value"])), "market_quote")
    streamed = normalize_stream_quotes(parsed, FX).first()
    silver, _ = validate_and_normalize(bronze_frame(spark, [event]))
    batched = normalize_market_currency(silver, FX).first()
    assert streamed.payload.close_price == batched.close_price == 50_000.0
    assert streamed.payload.currency == batched.currency == "VND"


@pytest.mark.parametrize("rate", [0, -1, float("inf"), float("nan")])
def test_invalid_reference_rate_is_rejected(rate):
    with pytest.raises(ValueError, match="finite and positive"):
        CurrencySettings(rate, "2026-10-05", "test")


def test_usd_quotes_do_not_silently_use_a_guessed_rate(spark):
    event = quote("missing-fx", "BTC", at(0), 2.0)
    event["payload"]["currency"] = "USD"
    silver, _ = validate_and_normalize(bronze_frame(spark, [event]))
    with pytest.raises(Exception, match="USD quote requires"):
        normalize_market_currency(silver, CurrencySettings()).select("close_price").collect()


def serving_input(spark):
    events = market_events() + portfolio_events() + [
        quote("publisher-next-market", "AAPL", at(3), 105.0),
        action("publisher-next-activity", USER1, at(6)),
    ]
    silver, _ = validate_and_normalize(bronze_frame(spark, events))
    return normalize_market_currency(silver, CurrencySettings()).cache()


def test_publish_gold_populates_views_and_is_idempotent(spark, mongo_db):
    silver = serving_input(spark)
    try:
        frames = build_serving_frames(silver, build_portfolio_analytics(silver))
        settings = dict(mongo_uri=mongo_db.client.address[0], database=mongo_db.name,
                        run_id="publish-test", snapshot_at=datetime(2026, 10, 5, 11, tzinfo=UTC), currency_metadata={})
        # Keep the connection URI supplied to pytest, including its Docker DNS name.
        import os
        settings["mongo_uri"] = os.environ["FINSIGHT_TEST_MONGO_URI"]
        result = publish_gold(silver, frames, **settings)
        assert len(result["cutoffs"]) == 5
        key = serving_id("batch", market_series_key("AAPL", "1m", at(0)))
        window = mongo_db.asset_time_series_summary.find_one({"_id": key})
        assert window["quote_count"] == 3
        assert window["close"] == 101.0
        assert window["volume"] == 180.0
        assert window["provisional"] is False
        latest = mongo_db.latest_market_metrics.find_one({"_id": "AAPL"})
        assert latest["last_price"] == 105.0
        assert latest["last_event_time"] == at(3)
        assert latest["layer"] == "batch"
        assert mongo_db.portfolio_risk_views.count_documents({}) == 2
        risk = mongo_db.portfolio_risk_views.find_one({"user_id": USER1})
        assert risk["max_drawdown_pct"] == pytest.approx(-20.0)
        assert risk["concentration_pct"] == 50.0
        segment = mongo_db.investor_behavior_segments.find_one({"user_id": USER1})
        assert segment["model_version"] == "behavior-rules-v1"
        names = ["asset_time_series_summary", "latest_market_metrics", "user_activity_windows", "portfolio_risk_views", "investor_behavior_segments"]
        before = {name: mongo_db[name].count_documents({}) for name in names}
        publish_gold(silver, frames, **settings)
        assert before == {name: mongo_db[name].count_documents({}) for name in names}
        # A later speed quote must survive replay of an older full batch.
        newer_time = at(9)
        mongo_db.latest_market_metrics.update_one({"_id": "AAPL"}, {"$set": {
            "last_price": 999.0, "last_event_time": newer_time, "layer": "speed",
        }})
        replay = publish_gold(silver, frames, **settings)
        assert replay["writes"]["market_latest"]["stale_skipped"] == 1
        assert mongo_db.latest_market_metrics.find_one({"_id": "AAPL"})["last_price"] == 999.0
    finally:
        silver.unpersist()


def test_failed_serving_write_does_not_advance_cutoffs(spark, mongo_db, monkeypatch):
    import os
    from serving.mongo_sink import MongoUpsertWriter
    silver = serving_input(spark)
    try:
        frames = build_serving_frames(silver, build_portfolio_analytics(silver))
        def fail_write(self, *args, **kwargs):
            raise RuntimeError("simulated MongoDB write failure")
        monkeypatch.setattr(MongoUpsertWriter, "write", fail_write)
        with pytest.raises(RuntimeError, match="simulated MongoDB"):
            publish_gold(silver, frames, mongo_uri=os.environ["FINSIGHT_TEST_MONGO_URI"], database=mongo_db.name,
                         run_id="failed-publish", snapshot_at=datetime.now(UTC), currency_metadata={})
        assert mongo_db.lambda_state.count_documents({}) == 0
    finally:
        silver.unpersist()
