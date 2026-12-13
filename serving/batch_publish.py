"""Build Gold serving views and publish them before advancing Lambda cutoffs."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import DataFrame, Window, functions as F

from serving.lambda_reconciliation import publish_batch_cutoff
from serving.mongo_sink import (
    ASSET_TIME_SERIES, LATEST_MARKET, USER_ACTIVITY, MongoUpsertWriter, SinkSettings,
    record_batch_metrics, shared_client,
)
from spark.jobs.streaming.market_stream import latest_quotes, market_window_metrics
from spark.jobs.streaming.behavior_stream import user_activity_windows
from spark.lib.streaming_config import MARKET_1M, MARKET_5M_ROLLING, USER_ACTIVITY_5M, WindowSpec

MARKET_VIEWS = {
    "market_windows_1m": MARKET_1M,
    "market_windows_5m_rolling": MARKET_5M_ROLLING,
    "market_windows_1d": WindowSpec("1d", "1 day"),
}
ACTIVITY_VIEWS = {
    "user_activity_5m": USER_ACTIVITY_5M,
    "user_activity_1d": WindowSpec("1d", "1 day"),
}


def build_serving_frames(silver: DataFrame, portfolio_outputs: dict[str, DataFrame]) -> dict[str, DataFrame]:
    quotes = silver.filter(F.col("event_type") == "market_quote").withColumn(
        "payload", F.struct("close_price", "volume", "currency")
    )
    result = {
        name: market_window_metrics(quotes, spec, "10 minutes", layer="batch")
        .withColumn("event_date", F.to_date("window_start"))
        for name, spec in MARKET_VIEWS.items()
    }
    is_trade = F.col("event_type") == "trade_executed"
    executed = F.col("trade_status").isNull() | (F.col("trade_status") == "executed")
    activity = silver.filter(
        (is_trade & executed) | (F.col("event_type") == "user_action")
    ).select(
        "event_id", "event_type", "event_time", "user_id", "asset_symbol",
        is_trade.cast("int").alias("is_trade"),
        (is_trade & (F.col("trade_side") == "buy")).cast("int").alias("is_buy"),
        (is_trade & (F.col("trade_side") == "sell")).cast("int").alias("is_sell"),
        (F.col("event_type") == "user_action").cast("int").alias("is_action"),
        F.when(is_trade, F.col("quantity") * F.col("trade_price")).otherwise(0.0).alias("notional"),
        F.when(is_trade, F.coalesce(F.col("fee"), F.lit(0.0))).otherwise(0.0).alias("fee"),
    )
    result.update({
        name: user_activity_windows(activity, spec, "10 minutes", 10, layer="batch")
        .withColumn("event_date", F.to_date("window_start"))
        for name, spec in ACTIVITY_VIEWS.items()
    })
    features = portfolio_outputs["portfolio_behavior_features"]
    latest_order = Window.partitionBy("user_id").orderBy(F.col("event_time").desc(), F.col("event_id").desc())
    snapshots = (
        portfolio_outputs["portfolio_risk"].withColumn("_rank", F.row_number().over(latest_order))
        .filter(F.col("_rank") == 1)
        .select("user_id", "event_date", "total_value", "cash_balance", "invested_value", "pnl",
                F.col("event_time").alias("last_event_time"))
    )
    result["portfolio_risk_views"] = (
        snapshots.join(features.select("user_id", "concentration_hhi", "maximum_drawdown", "portfolio_volatility"), "user_id", "left")
        .withColumn("_id", F.concat(F.lit("risk|"), F.col("user_id")))
        .withColumn("max_drawdown_pct", F.col("maximum_drawdown") * 100)
        .withColumn("concentration_pct", F.col("concentration_hhi") * 100)
        .withColumn("volatility_pct", F.col("portfolio_volatility") * 100)
        .withColumn("currency", F.lit("VND"))
        .withColumn("source_window", F.lit("full-bronze-history"))
    )
    feature_times = silver.filter(F.col("user_id").isNotNull()).groupBy("user_id").agg(
        F.max("event_time").alias("last_event_time")
    )
    # Existing Gold contains educational rules. Do not present these as a
    # trained KMeans model; MLlib training remains a separate optional job.
    result["investor_behavior_segments"] = (
        features.join(feature_times, "user_id")
        .withColumn("_id", F.concat(F.lit("behavior|"), F.col("user_id")))
        .withColumn("segment_id", F.col("educational_signal"))
        .withColumn("segment_label", F.col("educational_signal"))
        .withColumn("model_version", F.lit("behavior-rules-v1"))
        .withColumn("segment_method", F.lit("educational_rules"))
    )
    return result


def _closed_cutoff(moment: datetime, granularity: str) -> datetime:
    # Spark collects naive TimestampType values in the driver's local zone.
    moment = moment.astimezone(UTC)
    if granularity == "1d":
        return moment.replace(hour=0, minute=0, second=0, microsecond=0)
    if granularity == "5m":
        return moment.replace(minute=moment.minute - moment.minute % 5, second=0, microsecond=0)
    return moment.replace(second=0, microsecond=0)


def publish_gold(
    silver: DataFrame,
    frames: dict[str, DataFrame],
    *,
    mongo_uri: str,
    database: str,
    run_id: str,
    snapshot_at: datetime,
    currency_metadata: dict,
) -> dict:
    db = shared_client(mongo_uri)[database]
    newest = {
        row.event_type: row.latest
        for row in silver.groupBy("event_type").agg(F.max("event_time").alias("latest")).collect()
    }
    activity_times = [newest[name] for name in ("trade_executed", "user_action") if name in newest]
    activity_time = max(activity_times) if activity_times else None
    writes, cutoffs = {}, {}

    def write(name: str, frame: DataFrame, collection: str, guard_field: str = "batch_snapshot_at"):
        prepared = frame.withColumn("batch_snapshot_at", F.lit(snapshot_at))
        settings = SinkSettings(
            mongo_uri=mongo_uri, database=database, collection=collection,
            query_name=f"batch_{name}", run_id=run_id, layer="batch",
            guard_field=guard_field,
            extra_meta={"fx_reference": currency_metadata},
        )
        writes[name] = MongoUpsertWriter(settings, mode="driver").write(prepared, 0, snapshot_at).as_dict()

    for name, spec in MARKET_VIEWS.items():
        if newest.get("market_quote") is None:
            continue
        cutoff = _closed_cutoff(newest["market_quote"], spec.label)
        write(name, frames[name].filter(F.col("window_end") <= F.lit(cutoff)), ASSET_TIME_SERIES)
        cutoffs[f"market:{spec.label}"] = cutoff
    if newest.get("market_quote") is not None:
        # Delayed exchange quotes and closed-market prices may be older than
        # the streaming watermark. Recover their latest known quote from full
        # Bronze history, guarded so batch never overwrites a newer speed quote.
        write("market_latest", latest_quotes(frames["market_windows_1m"]), LATEST_MARKET, "last_event_time")
    for name, spec in ACTIVITY_VIEWS.items():
        if activity_time is None:
            continue
        cutoff = _closed_cutoff(activity_time, spec.label)
        write(name, frames[name].filter(F.col("window_end") <= F.lit(cutoff)), USER_ACTIVITY)
        cutoffs[f"user_activity:{spec.label}"] = cutoff
    for name in ("portfolio_risk_views", "investor_behavior_segments"):
        write(name, frames[name], name)

    # No cutoff is published until every serving write has succeeded. Stable
    # document IDs and snapshot guards also protect retries and slow old jobs.
    published = {
        dataset: publish_batch_cutoff(db.lambda_state, dataset, cutoff, run_id)
        for dataset, cutoff in cutoffs.items()
    }
    summary = {
        "writes": writes,
        "cutoffs": {key: value.isoformat() for key, value in cutoffs.items()},
        "cutoffs_advanced": published,
    }
    record_batch_metrics(db.pipeline_quality_metrics, kind="batch_publish", query_name="gold_to_mongo",
                         run_id=run_id, batch_id=0, values=summary)
    return summary
