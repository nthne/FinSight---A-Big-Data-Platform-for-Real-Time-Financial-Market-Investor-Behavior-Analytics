"""Batch serving views: Person B's run -> MongoDB, then the Lambda cutoff."""

from __future__ import annotations

import datetime as dt
import platform

import pytest

from serving.lambda_reconciliation import reconcile
from serving.mongo_sink import (
    BATCH_ASSET_TIME_SERIES,
    BATCH_PORTFOLIO_RISK,
    BATCH_PUBLICATION_STATE,
    BATCH_USER_ACTIVITY,
)
from spark.jobs.batch.market_batch import run_batch
from spark.jobs.serving.batch_views import (
    MARKET_1D,
    PublishSettings,
    batch_cutoff,
    market_batch_windows,
    publish_run,
    read_run_metadata,
)
from spark.lib.streaming_config import MARKET_1M, USER_ACTIVITY_5M
from spark.tests.batch_fixtures import bronze_frame, portfolio_events
from spark.tests.events import T0, USER1, action, at, quote

pytestmark = pytest.mark.skipif(
    platform.system() == "Windows",
    reason="Hadoop local writes on Windows require winutils.exe; run on Linux",
)
UTC = dt.UTC


def bronze_events():
    quotes = [
        quote("bv-q1", "AAPL", at(0, 5), 100.0, volume=1000.0),
        quote("bv-q2", "AAPL", at(0, 30), 102.0, volume=1200.0),
        quote("bv-q3", "AAPL", at(1, 10), 101.0, volume=1500.0),
        # Arrived long after its window closed: the speed layer dropped it, Bronze kept it.
        quote("bv-late", "AAPL", at(0, 50), 99.0, volume=1300.0, ingestion_time=at(40)),
        quote("bv-q4", "AAPL", at(30), 110.0, volume=2000.0),
    ]
    return quotes + portfolio_events() + [action("bv-a-late", USER1, at(30))]


@pytest.fixture(scope="module")
def batch_run(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("batch_views")
    bronze = str(base / "bronze")
    # Same layout as storage/jobs/bronze_writer.py: event_date comes back from partition discovery.
    bronze_frame(spark, bronze_events()).write.partitionBy("event_type", "event_date").parquet(bronze)
    run_batch(spark, bronze_path=bronze, output_root=str(base / "derived"), run_id="views-test")
    return str(base / "derived")


def test_cutoff_is_the_last_window_that_can_no_longer_change():
    newest = dt.datetime(2026, 10, 5, 10, 30, 0, tzinfo=UTC)
    settle = dt.timedelta(minutes=10)
    assert batch_cutoff(newest, MARKET_1M, settle) == dt.datetime(2026, 10, 5, 10, 20, tzinfo=UTC)
    assert batch_cutoff(newest, USER_ACTIVITY_5M, settle) == dt.datetime(2026, 10, 5, 10, 20, tzinfo=UTC)
    assert batch_cutoff(newest, MARKET_1D, settle) == dt.datetime(2026, 10, 5, tzinfo=UTC)
    assert batch_cutoff(None, MARKET_1M, settle) is None


def test_batch_windows_use_the_speed_layer_formula_and_include_late_events(spark, batch_run):
    silver = spark.read.parquet(read_run_metadata(spark, batch_run, "views-test")["silver_path"])
    rows = {r.window_start.astimezone(UTC): r for r in market_batch_windows(silver, MARKET_1M).collect()}
    first = rows[T0]
    assert first["_id"] == "batch|mkt|AAPL|1m|2026-10-05T10:00:00Z"
    # The late quote (10:00:50, 99) is in the batch window; volume is the last reported, not a sum.
    assert (first.quote_count, first.open, first.high, first.low, first.close) == (3, 100.0, 102.0, 99.0, 99.0)
    assert first.volume == 1300.0
    assert first.return_pct == pytest.approx(-1.0)


def test_publish_writes_views_then_cutoffs_and_is_idempotent(spark, batch_run, mongo_db, monkeypatch):
    monkeypatch.setattr("spark.jobs.serving.batch_views.shared_client", lambda uri: mongo_db.client)
    monkeypatch.setattr("serving.mongo_sink.shared_client", lambda uri: mongo_db.client)
    settings = PublishSettings(mongo_uri="unused", database=mongo_db.name, sink_mode="driver")
    first = publish_run(spark, root=batch_run, run_id="views-test", settings=settings)

    cutoff = dt.datetime(2026, 10, 5, 10, 20, tzinfo=UTC)
    active = mongo_db[BATCH_PUBLICATION_STATE].find_one({"_id": "control"})["active_publication"]
    assert active["cutoffs"]["market:1m"] == cutoff
    assert active["cutoffs"]["user_activity:5m"] == cutoff
    market = list(
        mongo_db[BATCH_ASSET_TIME_SERIES].find(
            {"publication_id": first["publication_id"], "granularity": "1m"}
        )
    )
    # Windows 10:00 and 10:01 are complete; 10:30 ends after the cutoff and stays with the speed layer.
    assert sorted(d["series_key"] for d in market) == [
        "mkt|AAPL|1m|2026-10-05T10:00:00Z",
        "mkt|AAPL|1m|2026-10-05T10:01:00Z",
    ]
    assert all(d["provisional"] is False and d["run_id"] == "views-test" for d in market)
    activity = mongo_db[BATCH_USER_ACTIVITY].find_one(
        {
            "publication_id": first["publication_id"],
            "user_id": USER1,
            "granularity": "5m",
        }
    )
    assert (activity["trade_count"], activity["action_count"]) == (2, 1)
    risk = {
        d["user_id"]: d
        for d in mongo_db[BATCH_PORTFOLIO_RISK].find({"publication_id": first["publication_id"]})
    }
    assert risk[USER1]["total_value"] == 800.0
    assert risk[USER1]["maximum_drawdown"] == pytest.approx(-0.2)
    assert risk[USER1]["concentration_hhi"] == 0.5
    assert (active["input_rows"], active["rejected_rows"]) == (13, 0)
    assert active["duration_seconds"] > 0 and active["completed_at"].tzinfo is not None
    assert active["publication_totals"]["documents"] > 0

    second = publish_run(spark, root=batch_run, run_id="views-test", settings=settings)
    assert second["publication_id"] != first["publication_id"]
    assert second["datasets"]["market:1m"]["upserted"] == 2
    # 1d: the day of 2026-10-05 ends after the cutoff, so no daily window is written yet.
    assert mongo_db[BATCH_ASSET_TIME_SERIES].count_documents({}) == 4
    assert first["datasets"].keys() == second["datasets"].keys()


def test_served_series_takes_batch_before_the_cutoff_and_speed_after(spark, batch_run, mongo_db, monkeypatch):
    monkeypatch.setattr("spark.jobs.serving.batch_views.shared_client", lambda uri: mongo_db.client)
    monkeypatch.setattr("serving.mongo_sink.shared_client", lambda uri: mongo_db.client)
    coll = mongo_db.asset_time_series_summary
    now = dt.datetime(2026, 10, 5, 10, 31, tzinfo=UTC)

    def speed(start_minute, close):
        start = T0 + dt.timedelta(minutes=start_minute)
        key = f"mkt|AAPL|1m|{start.strftime('%Y-%m-%dT%H:%M:%SZ')}"
        return {"_id": f"speed|{key}", "series_key": key, "layer": "speed", "asset_symbol": "AAPL",
                "granularity": "1m", "window_start": start, "window_end": start + dt.timedelta(minutes=1),
                "computed_at": now, "run_id": "speed-test", "close": close}

    # The speed layer missed the late quote, so its 10:00 close is 102; the 10:30 window is speed-only.
    coll.insert_many([speed(0, 102.0), speed(30, 110.0)])
    publish_run(spark, root=batch_run, run_id="views-test",
                settings=PublishSettings(mongo_uri="unused", database=mongo_db.name, sink_mode="driver"))

    active = mongo_db[BATCH_PUBLICATION_STATE].find_one({"_id": "control"})["active_publication"]
    cutoff = active["cutoffs"]["market:1m"]
    speed = list(
        coll.find(
            {
                "layer": "speed",
                "asset_symbol": "AAPL",
                "granularity": "1m",
                "window_end": {"$gt": cutoff},
            }
        )
    )
    batch = list(
        mongo_db[BATCH_ASSET_TIME_SERIES].find(
            {
                "publication_id": active["publication_id"],
                "asset_symbol": "AAPL",
                "granularity": "1m",
                "window_end": {"$lte": cutoff},
            }
        )
    )
    served = reconcile([*batch, *speed], cutoff)
    assert [(d["layer"], d["close"]) for d in served] == [("batch", 99.0), ("batch", 101.0), ("speed", 110.0)]
