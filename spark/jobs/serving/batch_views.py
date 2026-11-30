"""Publish one batch run (Person B's Silver/Gold) into the MongoDB serving views.

This is the batch half of the Lambda architecture on the serving side. For a
finished run of ``spark.jobs.batch.market_batch`` (and, optionally,
``spark.jobs.analytics.advanced_batch``) it:

1. reads the run metadata (``<root>/_runs/<run_id>``) to find Silver and Gold;
2. computes market windows (``1m``, ``1d``) and user-activity windows
   (``5m``, ``1d``) from Silver with **the same aggregation code as the speed
   layer** (``aggregate_market_windows`` / ``aggregate_activity_windows``), so
   the two layers only differ in completeness: Silver also holds the events
   that arrived too late for the speed layer's watermark;
3. upserts them with ``layer="batch"`` and deterministic ``_id`` values, so a
   re-run rewrites the same documents;
4. writes ``portfolio_risk_views`` and ``investor_behavior_segments`` (one
   document per user and run; the API serves the newest ``computed_at``);
5. only then publishes the batch cutoff per dataset in ``lambda_state``. The
   cutoff is the commit marker: readers take batch windows ending at or
   before it and speed windows after it (``serving/lambda_reconciliation.py``).

Windows ending after the cutoff are not written: the newest window may still
receive events, so the speed layer keeps serving it.

Run (after ``market_batch`` wrote run ``nightly-2026-11-23``)::

    python -m spark.jobs.serving.batch_views --root s3a://fin-sight/batch \\
        --run-id nightly-2026-11-23 [--advanced-run-id nightly-2026-11-23]

``MONGO_URI`` (writer account) and ``MONGO_DATABASE`` come from the
environment, as for the speed layer.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from serving.lambda_reconciliation import BATCH, dataset_id, publish_batch_cutoff
from serving.mongo_sink import (
    ASSET_TIME_SERIES,
    LAMBDA_STATE,
    USER_ACTIVITY,
    MongoUpsertWriter,
    SinkResult,
    SinkSettings,
    record_batch_metrics,
    shared_client,
)
from spark.jobs.streaming.behavior_stream import aggregate_activity_windows
from spark.jobs.streaming.market_stream import aggregate_market_windows
from spark.lib.streaming_config import (
    HADOOP_AWS_PACKAGE,
    MARKET_1M,
    USER_ACTIVITY_5M,
    WindowSpec,
    duration_seconds,
)

log = logging.getLogger("finsight.batch_views")

PORTFOLIO_RISK = "portfolio_risk_views"
SEGMENTS = "investor_behavior_segments"
MARKET_1D = WindowSpec(label="1d", duration="1 day")
USER_ACTIVITY_1D = WindowSpec(label="1d", duration="1 day")
MARKET_SPECS = (MARKET_1M, MARKET_1D)
ACTIVITY_SPECS = (USER_ACTIVITY_5M, USER_ACTIVITY_1D)
QUERY_NAME = "batch_views"


@dataclass(frozen=True)
class PublishSettings:
    mongo_uri: str
    database: str = "finsight"
    # Events can still land in Bronze this long after their event time; windows
    # that end later than (newest event - settle) are left to the speed layer.
    settle: dt.timedelta = dt.timedelta(minutes=10)
    overtrading_threshold: int = 10
    sink_mode: str = "executor"


def read_run_metadata(spark: SparkSession, root: str, run_name: str) -> dict:
    """The JSON document a batch job wrote to ``<root>/_runs/<run_name>``."""
    lines = spark.read.text(f"{root.rstrip('/')}/_runs/{run_name}").collect()
    if not lines:
        raise ValueError(f"run metadata {run_name!r} is empty")
    return json.loads(lines[0].value)


def _floor(ts: dt.datetime, seconds: int) -> dt.datetime:
    epoch = int(ts.timestamp())
    return dt.datetime.fromtimestamp(epoch - epoch % seconds, tz=dt.UTC)


def batch_cutoff(newest_event: dt.datetime | None, spec: WindowSpec, settle: dt.timedelta) -> dt.datetime | None:
    """Latest window end that this run covers completely (``None`` without data)."""
    if newest_event is None:
        return None
    # PySpark returns naive datetimes in the Python worker's *local* zone
    # (see serving.mongo_sink.to_bson); astimezone() reads them that way.
    newest_event = newest_event.astimezone(dt.UTC)
    return _floor(newest_event - settle, duration_seconds(spec.duration))


def market_quotes(silver: DataFrame) -> DataFrame:
    """Silver quotes that may shape metrics (flagged outliers are left out, as in Gold)."""
    quotes = silver.filter(F.col("event_type") == "market_quote")
    if "is_price_outlier" in silver.columns:
        quotes = quotes.filter(~F.col("is_price_outlier"))
    return quotes


def market_batch_windows(silver: DataFrame, spec: WindowSpec) -> DataFrame:
    return aggregate_market_windows(
        market_quotes(silver),
        spec,
        layer=BATCH,
        price=F.col("close_price"),
        volume=F.col("volume"),
        currency=F.get_json_object("payload_json", "$.currency"),
    )


def behavior_rows(silver: DataFrame) -> DataFrame:
    """Silver trades and actions in the shape ``behavior_events`` gives the speed layer."""
    is_trade = F.col("event_type") == "trade_executed"
    status = F.col("trade_status")
    events = silver.filter(F.col("event_type").isin("trade_executed", "user_action")).filter(
        ~is_trade | status.isNull() | (status == "executed")
    )
    side = F.col("trade_side")
    return events.select(
        "event_id",
        "event_type",
        "event_time",
        "user_id",
        "asset_symbol",
        is_trade.cast("int").alias("is_trade"),
        (is_trade & (side == "buy")).cast("int").alias("is_buy"),
        (is_trade & (side == "sell")).cast("int").alias("is_sell"),
        (F.col("event_type") == "user_action").cast("int").alias("is_action"),
        F.when(is_trade, F.col("quantity") * F.col("trade_price")).otherwise(F.lit(0.0)).alias("notional"),
        F.when(is_trade, F.coalesce(F.col("fee"), F.lit(0.0))).otherwise(F.lit(0.0)).alias("fee"),
    )


def activity_batch_windows(silver: DataFrame, spec: WindowSpec, overtrading_threshold: int) -> DataFrame:
    return aggregate_activity_windows(
        behavior_rows(silver), spec, layer=BATCH, overtrading_threshold=overtrading_threshold
    )


def complete_windows(windows: DataFrame, cutoff: dt.datetime | None) -> DataFrame:
    if cutoff is None:
        return windows.limit(0)
    return windows.filter(F.col("window_end") <= F.lit(cutoff))


def portfolio_risk_documents(risk: DataFrame, features: DataFrame | None, run_id: str) -> DataFrame:
    """Newest snapshot metrics per user plus run-level risk features."""
    newest = Window.partitionBy("user_id").orderBy(F.desc("event_time"), F.desc("event_id"))
    history = Window.partitionBy("user_id")
    latest = (
        risk.withColumn("_rank", F.row_number().over(newest))
        .withColumn("maximum_drawdown", F.min("drawdown").over(history))
        .withColumn("first_snapshot_time", F.min("event_time").over(history))
        .withColumn("snapshot_count", F.count(F.lit(1)).over(history))
        .filter(F.col("_rank") == 1)
    )
    docs = latest.select(
        F.concat_ws("|", F.col("user_id"), F.lit(run_id)).alias("_id"),
        "user_id",
        "total_value",
        "cash_balance",
        "invested_value",
        "pnl",
        F.col("return").alias("last_return"),
        F.col("drawdown").alias("current_drawdown"),
        "maximum_drawdown",
        "rolling_volatility",
        F.col("risk_score").alias("reported_risk_score"),
        "diversification_score",
        "snapshot_count",
        F.struct(F.col("first_snapshot_time").alias("start"), F.col("event_time").alias("end")).alias(
            "source_window"
        ),
        F.col("event_time").alias("last_event_time"),
    )
    if features is not None:
        extra = features.select(
            "user_id", "concentration_hhi", "trade_frequency", "turnover", "educational_signal"
        )
        docs = docs.join(extra, "user_id", "left")
    return docs


def segment_documents(assignments: DataFrame, run_id: str, feature_columns: list[str]) -> DataFrame:
    """One document per user: KMeans cluster, label and the features it was trained on."""
    present = [c for c in feature_columns if c in assignments.columns]
    extra = [c for c in ("educational_signal",) if c in assignments.columns]
    return assignments.select(
        F.concat_ws("|", F.col("user_id"), F.lit(run_id)).alias("_id"),
        "user_id",
        F.col("cluster").cast("int").alias("segment_id"),
        "segment_label",
        *extra,
        F.struct(*[F.col(c).cast("double").alias(c) for c in present]).alias("features"),
        F.lit(run_id).alias("model_version"),
    )


def _writer(settings: PublishSettings, collection: str, run_id: str, layer: str | None) -> MongoUpsertWriter:
    return MongoUpsertWriter(
        SinkSettings(
            mongo_uri=settings.mongo_uri,
            database=settings.database,
            collection=collection,
            query_name=QUERY_NAME,
            run_id=run_id,
            layer=layer,
        ),
        mode=settings.sink_mode,
    )


def _computed_at(metadata: dict) -> dt.datetime:
    """The batch run's completion time, so a re-publish writes identical documents."""
    value = metadata.get("completed_at")
    if not value:
        return dt.datetime.now(dt.UTC)
    return dt.datetime.fromisoformat(value).astimezone(dt.UTC)


def publish_run(
    spark: SparkSession,
    *,
    root: str,
    run_id: str,
    settings: PublishSettings,
    advanced_run_id: str | None = None,
) -> dict:
    """Write every serving view of one batch run, then publish the cutoffs."""
    metadata = read_run_metadata(spark, root, run_id)
    computed_at = _computed_at(metadata)
    silver = spark.read.parquet(metadata["silver_path"]).persist()
    summary: dict = {"run_id": run_id, "computed_at": computed_at.isoformat(), "datasets": {}, "views": {}}
    cutoffs: dict[str, dt.datetime] = {}
    try:
        newest = {
            "market": market_quotes(silver).agg(F.max("event_time")).first()[0],
            "user_activity": behavior_rows(silver).agg(F.max("event_time")).first()[0],
        }
        plans = [("market", spec, ASSET_TIME_SERIES, market_batch_windows(silver, spec)) for spec in MARKET_SPECS]
        plans += [
            ("user_activity", spec, USER_ACTIVITY, activity_batch_windows(silver, spec, settings.overtrading_threshold))
            for spec in ACTIVITY_SPECS
        ]
        for kind, spec, collection, windows in plans:
            dataset = dataset_id(kind, spec.label)
            cutoff = batch_cutoff(newest[kind], spec, settings.settle)
            result = _writer(settings, collection, run_id, BATCH).write(
                complete_windows(windows, cutoff), 0, computed_at
            )
            summary["datasets"][dataset] = {"cutoff": cutoff.isoformat() if cutoff else None, **result.as_dict()}
            if cutoff is not None:
                cutoffs[dataset] = cutoff

        outputs = metadata.get("output_paths", {})
        if "portfolio_risk" in outputs:
            risk = spark.read.parquet(outputs["portfolio_risk"])
            features = (
                spark.read.parquet(outputs["portfolio_behavior_features"])
                if "portfolio_behavior_features" in outputs
                else None
            )
            docs = portfolio_risk_documents(risk, features, run_id)
            summary["views"][PORTFOLIO_RISK] = _writer(settings, PORTFOLIO_RISK, run_id, None).write(
                docs, 0, computed_at
            ).as_dict()
        if advanced_run_id:
            advanced = read_run_metadata(spark, root, f"advanced-{advanced_run_id}")
            assignments = spark.read.parquet(advanced["outputs"]["assignments"])
            feature_columns = advanced["segment_metrics"]["feature_columns"]
            docs = segment_documents(assignments, advanced_run_id, feature_columns)
            summary["views"][SEGMENTS] = _writer(settings, SEGMENTS, advanced_run_id, None).write(
                docs, 0, computed_at
            ).as_dict()

        # Commit marker last: a crash before this line leaves the previous cutoff in force.
        state = shared_client(settings.mongo_uri)[settings.database][LAMBDA_STATE]
        for dataset, cutoff in cutoffs.items():
            summary["datasets"][dataset]["published"] = publish_batch_cutoff(state, dataset, cutoff, run_id)
        metrics = shared_client(settings.mongo_uri)[settings.database]["pipeline_quality_metrics"]
        # Person B's run counters, exported to Prometheus by src/lib/platform-metrics.server.ts.
        record_batch_metrics(
            metrics,
            kind="batch_run",
            query_name="market_batch",
            run_id=run_id,
            batch_id=0,
            values={
                "completed_at": computed_at,
                "duration_seconds": metadata.get("duration_seconds"),
                "input_rows": metadata.get("input_rows"),
                "silver_rows": metadata.get("silver_rows"),
                "rejected_rows": metadata.get("rejected_rows"),
                "price_outlier_rows": metadata.get("price_outlier_rows"),
            },
        )
        record_batch_metrics(
            metrics,
            kind="batch_publish",
            query_name=QUERY_NAME,
            run_id=run_id,
            batch_id=0,
            values=_metric_values(summary),
        )
        return summary
    finally:
        silver.unpersist()


def _metric_values(summary: dict) -> dict:
    total = SinkResult()
    for entry in list(summary["datasets"].values()) + list(summary["views"].values()):
        total = total + SinkResult(
            entry.get("rows", 0), entry.get("matched", 0), entry.get("modified", 0),
            entry.get("upserted", 0), entry.get("stale_skipped", 0),
        )
    return {"documents": total.rows, "upserted": total.upserted, "modified": total.modified,
            "cutoffs": {k: v["cutoff"] for k, v in summary["datasets"].items()}}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", required=True, help="output root of the batch run (market_batch --output)")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--advanced-run-id", help="advanced_batch run whose segments to publish")
    parser.add_argument("--settle-minutes", type=int, default=10)
    parser.add_argument("--sink-mode", choices=("executor", "driver"), default=os.environ.get("SINK_MODE", "executor"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = PublishSettings(
        mongo_uri=os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
        database=os.environ.get("MONGO_DATABASE", "finsight"),
        settle=dt.timedelta(minutes=args.settle_minutes),
        overtrading_threshold=int(os.environ.get("OVERTRADING_TRADES_PER_WINDOW", "10")),
        sink_mode=args.sink_mode,
    )
    builder = SparkSession.builder.appName(f"finsight-batch-views-{args.run_id}").config(
        "spark.sql.session.timeZone", "UTC"
    )
    if args.root.startswith("s3a://"):
        builder = builder.config("spark.jars.packages", HADOOP_AWS_PACKAGE)
    spark = builder.getOrCreate()
    try:
        summary = publish_run(
            spark, root=args.root, run_id=args.run_id, settings=settings, advanced_run_id=args.advanced_run_id
        )
        print(json.dumps(summary, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
