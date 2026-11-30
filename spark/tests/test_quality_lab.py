"""Data-quality lab: corrupt a synthetic feed with every corruption type, clean it, check the score."""

from __future__ import annotations

import json
import random
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from ingestion.producers.market_producer import build_market_quote_event
from spark.jobs.quality_lab.clean import EVENT_NAMESPACE, run_lab, score, uuid5_col
from spark.jobs.quality_lab.corrupt import corrupt

T0 = datetime(2026, 1, 1, tzinfo=UTC)
SERIES = [
    # symbol, source, provider symbol, start price, step, quotes, with OHLC
    ("BTC", "coingecko", "bitcoin", 1.6e9, timedelta(minutes=1), 1100, False),
    ("ETH", "coingecko", "ethereum", 8.0e7, timedelta(minutes=1), 1100, False),
    ("AAPL", "yahoo", "AAPL", 5.3e6, timedelta(days=1), 220, True),
    ("HPG", "yahoo", "HPG.VN", 2.7e4, timedelta(days=1), 220, True),
]


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def synthetic_feed(path, seed=7):
    rng = random.Random(seed)
    events = []
    for symbol, source, provider, price, step, count, ohlc in SERIES:
        for i in range(count):
            price *= 1 + rng.gauss(0, 0.001 if step.days == 0 else 0.01)
            ts = T0 + step * i
            record = {
                "price_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "symbol": symbol, "source": source, "timestamp": _iso(ts), "close_price": round(price, 4),
                "currency": "VND", "provider_symbol": provider, "volume": float(rng.randint(1, 10**6)),
            }
            if ohlc:
                record |= {"open_price": round(price * 0.995, 4), "high_price": round(price * 1.01, 4),
                           "low_price": round(price * 0.99, 4)}
            events.append(build_market_quote_event(record, ingestion_time=_iso(ts + timedelta(seconds=2))))
    events.sort(key=lambda e: (e["event_time"], e["asset_symbol"]))
    path.write_text("".join(json.dumps(e, sort_keys=True, separators=(",", ":")) + "\n" for e in events),
                    encoding="utf-8")


@pytest.fixture(scope="module")
def lab(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("quality_lab")
    clean = base / "clean.jsonl"
    synthetic_feed(clean)
    summary = corrupt(clean, base / "run", per_type=3, runs=1, seed=11)
    reference = json.loads((base / "run" / "reference.json").read_text(encoding="utf-8"))
    frames = run_lab(spark, dirty=str(base / "run" / "dirty.jsonl"), reference=reference, out=str(base / "out"))
    result = score(spark, frames["outcomes"], frames["filled"], labels=str(base / "run" / "labels.jsonl"),
                   baseline=str(clean))
    return summary, frames, result


def test_spark_uuid5_matches_python(spark):
    names = ["market_quote|coingecko|0b6d1d3e-6f2f-4e0e-9c55-3c1f0f8f9a10", "market_quote|yahoo|x", "đ ₫ unicode"]
    rows = spark.createDataFrame([(n,) for n in names], "name string").select(
        "name", uuid5_col(EVENT_NAMESPACE, F.col("name")).alias("id")).collect()
    assert {r.name: r.id for r in rows} == {n: str(uuid.uuid5(EVENT_NAMESPACE, n)) for n in names}


def test_every_line_gets_exactly_one_outcome(lab):
    summary, frames, _ = lab
    outcomes = frames["outcomes"]
    assert outcomes.count() == summary["dirty_output_lines"]
    assert outcomes.select("line").distinct().count() == summary["dirty_output_lines"]


def test_every_corruption_type_is_handled(lab):
    summary, _, result = lab
    rows = {r["corruption"]: r for r in result["by_corruption"]}
    injected = {k for k, v in summary["per_corruption"].items() if v and k != "GAP_DAYS"}
    expected = {c["name"]: c["expected"] for c in summary["catalog"]}
    for name in injected:
        row = rows[name]
        if expected[name] == "UNDETECTABLE":
            continue
        failures = {k: row.get(k) for k in ("missed", "wrong_value") if row.get(k)}
        if expected[name] != "DEDUP":
            failures |= {k: row.get(k) for k in ("rejected_instead",) if row.get(k)}
        assert not failures, f"{name}: {failures}"


def test_untouched_lines_are_not_rejected_or_flagged(lab):
    _, _, result = lab
    wrong = [r for r in result["clean_false_positives"] if r["outcome"] != "REPAIRED"]
    assert wrong == []


def test_deleted_days_are_forward_filled_not_presented_as_observed(lab):
    _, _, result = lab
    statuses = {r["fill_status"]: r["count"] for r in result["gap_days"]}
    assert statuses.get("forward_filled", 0) >= 1
    assert "observed" not in statuses
