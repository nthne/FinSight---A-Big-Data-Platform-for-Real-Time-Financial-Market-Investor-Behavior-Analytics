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
3. writes each output into a publication-specific collection with a unique
   acquisition token, so incomplete runs remain invisible;
4. takes a renewable, fenced MongoDB lease, refusing runs older than the
   active publication;
5. verifies every versioned write, then atomically switches the active
   publication manifest. Readers use that one manifest for every dataset.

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
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from serving.batch_publication import BatchPublicationLease, run_publication_stages
from serving.lambda_reconciliation import BATCH, dataset_id
from serving.mongo_sink import (
    BATCH_ASSET_TIME_SERIES,
    BATCH_PORTFOLIO_RISK,
    BATCH_PUBLICATION_STATE,
    BATCH_SEGMENTS,
    BATCH_USER_ACTIVITY,
    MongoUpsertWriter,
    SinkResult,
    SinkSettings,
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


def portfolio_risk_documents(
    risk: DataFrame, features: DataFrame | None, publication_id: str
) -> DataFrame:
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
        F.concat_ws("|", F.col("user_id"), F.lit(publication_id)).alias("_id"),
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


def segment_documents(
    assignments: DataFrame, run_id: str, feature_columns: list[str], publication_id: str
) -> DataFrame:
    """One document per user: KMeans cluster, label and the features it was trained on."""
    present = [c for c in feature_columns if c in assignments.columns]
    extra = [c for c in ("educational_signal",) if c in assignments.columns]
    return assignments.select(
        F.concat_ws("|", F.col("user_id"), F.lit(publication_id)).alias("_id"),
        "user_id",
        F.col("cluster").cast("int").alias("segment_id"),
        "segment_label",
        *extra,
        F.struct(*[F.col(c).cast("double").alias(c) for c in present]).alias("features"),
        F.lit(run_id).alias("model_version"),
    )


def _writer(
    settings: PublishSettings,
    collection: str,
    run_id: str,
    layer: str | None,
    publication_id: str,
) -> MongoUpsertWriter:
    return MongoUpsertWriter(
        SinkSettings(
            mongo_uri=settings.mongo_uri,
            database=settings.database,
            collection=collection,
            query_name=QUERY_NAME,
            run_id=run_id,
            layer=layer,
            extra_meta={"publication_id": publication_id},
        ),
        mode=settings.sink_mode,
    )


def _versioned_windows(windows: DataFrame, publication_id: str) -> DataFrame:
    return windows.withColumn(
        "_id",
        F.concat_ws("|", F.lit(BATCH), F.lit(publication_id), F.col("series_key")),
    )


def _write_versioned(
    settings: PublishSettings,
    collection_name: str,
    run_id: str,
    layer: str | None,
    publication_id: str,
    docs: DataFrame,
    computed_at: dt.datetime,
) -> SinkResult:
    writer = _writer(settings, collection_name, run_id, layer, publication_id)
    result = writer.write(docs, 0, computed_at)
    if result.stale_skipped or result.matched + result.upserted != result.rows:
        raise RuntimeError(
            f"Batch publication {publication_id!r} did not write every document to {collection_name}"
        )
    collection = shared_client(settings.mongo_uri)[settings.database][collection_name]
    actual_rows = collection.count_documents({"publication_id": publication_id})
    if actual_rows != result.rows:
        raise RuntimeError(
            f"Batch publication {publication_id!r} expected {result.rows} documents in "
            f"{collection_name}, found {actual_rows}"
        )
    return result


def _computed_at(metadata: dict) -> dt.datetime:
    """The batch run's completion time, retained as publication metadata."""
    value = metadata.get("completed_at")
    if not value:
        return dt.datetime.now(dt.UTC)
    return dt.datetime.fromisoformat(value).astimezone(dt.UTC)


def _run_started_at(metadata: dict, computed_at: dt.datetime) -> dt.datetime:
    value = metadata.get("started_at")
    if not value:
        return computed_at
    started_at = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if started_at.tzinfo is None:
        raise ValueError("batch run started_at must include a UTC offset")
    return started_at.astimezone(dt.UTC)


@contextmanager
def _batch_publish_lock(
    settings: PublishSettings,
    run_id: str,
    started_at: dt.datetime,
    *,
    start_heartbeat: bool = True,
) -> Generator[BatchPublicationLease, None, None]:
    collection = shared_client(settings.mongo_uri)[settings.database][BATCH_PUBLICATION_STATE]
    lease = BatchPublicationLease(
        collection,
        run_id=run_id,
        started_at=started_at,
        start_heartbeat=start_heartbeat,
    ).acquire()
    try:
        yield lease
    finally:
        lease.release()


def publish_run(
    spark: SparkSession,
    *,
    root: str,
    run_id: str,
    settings: PublishSettings,
    advanced_run_id: str | None = None,
) -> dict:
    """Serialize and publish one batch run into the serving collections."""
    metadata = read_run_metadata(spark, root, run_id)
    computed_at = _computed_at(metadata)
    started_at = _run_started_at(metadata, computed_at)
    with _batch_publish_lock(settings, run_id, started_at) as lease:
        return _publish_run_locked(
            spark,
            root=root,
            run_id=run_id,
            settings=settings,
            advanced_run_id=advanced_run_id,
            metadata=metadata,
            computed_at=computed_at,
            publication_id=lease.token,
            lease=lease,
        )


def _publish_run_locked(
    spark: SparkSession,
    *,
    root: str,
    run_id: str,
    settings: PublishSettings,
    advanced_run_id: str | None,
    metadata: dict,
    computed_at: dt.datetime,
    publication_id: str,
    lease: BatchPublicationLease,
) -> dict:
    """Write one invisible version, verify it, then atomically activate it."""
    silver = spark.read.parquet(metadata["silver_path"]).persist()
    summary: dict = {
        "run_id": run_id,
        "publication_id": publication_id,
        "computed_at": computed_at.isoformat(),
        "datasets": {},
        "views": {},
    }
    cutoffs: dict[str, dt.datetime | None] = {}
    try:
        newest = {
            "market": market_quotes(silver).agg(F.max("event_time")).first()[0],
            "user_activity": behavior_rows(silver).agg(F.max("event_time")).first()[0],
        }
        plans = [
            ("market", spec, BATCH_ASSET_TIME_SERIES, market_batch_windows(silver, spec))
            for spec in MARKET_SPECS
        ]
        plans += [
            (
                "user_activity",
                spec,
                BATCH_USER_ACTIVITY,
                activity_batch_windows(silver, spec, settings.overtrading_threshold),
            )
            for spec in ACTIVITY_SPECS
        ]
        stages: list[tuple[str, Callable[[], None]]] = []
        for kind, spec, collection, windows in plans:
            dataset = dataset_id(kind, spec.label)
            cutoff = batch_cutoff(newest[kind], spec, settings.settle)
            cutoffs[dataset] = cutoff

            def write_dataset(
                dataset=dataset,
                collection=collection,
                windows=windows,
                cutoff=cutoff,
            ) -> None:
                docs = _versioned_windows(complete_windows(windows, cutoff), publication_id)
                result = _write_versioned(
                    settings,
                    collection,
                    run_id,
                    BATCH,
                    publication_id,
                    docs,
                    computed_at,
                )
                summary["datasets"][dataset] = {
                    "cutoff": cutoff.isoformat() if cutoff else None,
                    **result.as_dict(),
                }

            stages.append((f"dataset {dataset}", write_dataset))

        outputs = metadata.get("output_paths", {})
        if "portfolio_risk" not in outputs:
            raise ValueError("batch run metadata is missing the required portfolio_risk output")
        risk = spark.read.parquet(outputs["portfolio_risk"])
        features = (
            spark.read.parquet(outputs["portfolio_behavior_features"])
            if "portfolio_behavior_features" in outputs
            else None
        )
        docs = portfolio_risk_documents(risk, features, publication_id)

        def write_risk() -> None:
            summary["views"][PORTFOLIO_RISK] = _write_versioned(
                settings,
                BATCH_PORTFOLIO_RISK,
                run_id,
                None,
                publication_id,
                docs,
                computed_at,
            ).as_dict()

        stages.append((PORTFOLIO_RISK, write_risk))
        if advanced_run_id:
            advanced = read_run_metadata(spark, root, f"advanced-{advanced_run_id}")
            assignments = spark.read.parquet(advanced["outputs"]["assignments"])
            feature_columns = advanced["segment_metrics"]["feature_columns"]
            docs = segment_documents(assignments, advanced_run_id, feature_columns, publication_id)

            def write_segments() -> None:
                summary["views"][SEGMENTS] = _write_versioned(
                    settings,
                    BATCH_SEGMENTS,
                    advanced_run_id,
                    None,
                    publication_id,
                    docs,
                    computed_at,
                ).as_dict()

            stages.append((SEGMENTS, write_segments))

        def manifest() -> dict:
            return {
                "cutoffs": cutoffs,
                "completed_at": computed_at,
                "duration_seconds": metadata.get("duration_seconds"),
                "input_rows": metadata.get("input_rows"),
                "silver_rows": metadata.get("silver_rows"),
                "rejected_rows": metadata.get("rejected_rows"),
                "price_outlier_rows": metadata.get("price_outlier_rows"),
                "publication_totals": _metric_values(summary),
                "datasets": summary["datasets"],
                "views": sorted(summary["views"]),
            }

        run_publication_stages(lease, stages, manifest)
        summary["published"] = True
        return summary
    finally:
        silver.unpersist()


def _metric_values(summary: dict) -> dict:
    total = SinkResult()
    for entry in list(summary["datasets"].values()) + list(summary["views"].values()):
        total = total + SinkResult(
            entry.get("rows", 0),
            entry.get("matched", 0),
            entry.get("modified", 0),
            entry.get("upserted", 0),
            entry.get("stale_skipped", 0),
        )
    return {
        "documents": total.rows,
        "upserted": total.upserted,
        "modified": total.modified,
        "cutoffs": {key: value["cutoff"] for key, value in summary["datasets"].items()},
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", required=True, help="output root of the batch run (market_batch --output)")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--advanced-run-id", help="advanced_batch run whose segments to publish")
    parser.add_argument("--settle-minutes", type=int, default=10)
    parser.add_argument("--sink-mode", choices=("executor", "driver"), default=os.environ.get("SINK_MODE", "executor"))
    args = parser.parse_args(argv)
    if args.settle_minutes < 0:
        parser.error("--settle-minutes must be non-negative")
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
