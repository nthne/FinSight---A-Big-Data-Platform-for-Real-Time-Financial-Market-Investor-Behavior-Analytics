"""Bronze-to-Gold market batch transformations and command-line runner."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql.window import WindowSpec
from pyspark.sql import functions as F

from spark.lib.aggregations import weighted_population_volatility
from spark.lib.preprocessing import (
    OutlierPolicy,
    build_quality_report,
    fill_daily_gaps,
    flag_price_outliers,
)
from spark.lib.quality import validate_and_normalize
from spark.jobs.batch.portfolio_batch import build_portfolio_analytics
from spark.lib.currency import CurrencySettings, normalize_market_currency

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
_SECRET_CONFIG_KEY = re.compile(
    r"(secret|password|token|credential|api[_-]?key|uri|url)",
    re.IGNORECASE,
)


def _code_version() -> str:
    version = os.environ.get("GIT_COMMIT")
    if version:
        return version
    source_root = Path(__file__).resolve().parents[3] / "spark"
    digest = hashlib.sha256()
    for source in sorted(source_root.rglob("*.py")):
        digest.update(source.relative_to(source_root).as_posix().encode("utf-8"))
        digest.update(source.read_bytes())
    return f"sha256:{digest.hexdigest()}"


def _redact_configuration(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: "[REDACTED]" if _SECRET_CONFIG_KEY.search(key) else _redact_configuration(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_configuration(item) for item in value]
    return value


def _reject_uri_credentials(path: str, label: str) -> None:
    parsed = urlsplit(path)
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(
            f"{label} must not embed credentials; configure storage credentials separately"
        )


def _filter_bronze_date_range(
    bronze: DataFrame,
    start_date: date | None,
    end_date: date | None,
    *,
    trust_partition_dates: bool = False,
) -> DataFrame:
    """Select a date range, with partition pruning for trusted Bronze layouts."""
    if start_date is None and end_date is None:
        return bronze

    partition_date = F.col("event_date")
    event_date = F.to_date(F.col("event_time"))
    partition_match = F.lit(True)
    event_match = F.lit(True)
    if start_date is not None:
        lower = F.lit(start_date.isoformat())
        partition_match = partition_match & (partition_date >= lower)
        event_match = event_match & (event_date >= F.lit(start_date))
    if end_date is not None:
        upper = F.lit(end_date.isoformat())
        partition_match = partition_match & (partition_date <= upper)
        event_match = event_match & (event_date <= F.lit(end_date))

    if trust_partition_dates:
        return bronze.filter(partition_match)

    return bronze.filter(
        partition_match
        | event_match
        | F.col("event_time").isNull()
    )


def rolling_correlation(x: str, y: str, window: WindowSpec) -> Column:
    """Pearson correlation over a window; null instead of an error for a flat series.

    ``F.corr`` divides by ``sqrt(var_x * var_y)``; with ANSI mode (the Spark 4
    default) a window where prices or volumes do not move raises
    DIVIDE_BY_ZERO and fails the whole job. This is the same estimator
    (sample covariance over the product of sample standard deviations, on the
    rows where both values exist) with ``try_divide``.
    """
    both = F.col(x).isNotNull() & F.col(y).isNotNull()
    x_pair, y_pair = F.when(both, F.col(x)), F.when(both, F.col(y))
    return F.try_divide(
        F.covar_samp(x_pair, y_pair).over(window),
        F.stddev_samp(x_pair).over(window) * F.stddev_samp(y_pair).over(window),
    )


def build_market_analytics(
    silver: DataFrame,
    *,
    source_pivot_values: list[str] | None = None,
    rolling_rows: int = 5,
) -> dict[str, DataFrame]:
    """Build quote time-series, daily, rollup/cube, pivot and unpivot outputs."""
    if rolling_rows < 2:
        raise ValueError("rolling_rows must be at least 2")

    quotes = silver.filter(F.col("event_type") == "market_quote")
    if "currency" not in quotes.columns:
        quotes = quotes.withColumn("currency", F.get_json_object("payload_json", "$.currency"))
    if "is_price_outlier" in silver.columns:
        # Flagged quotes stay in Silver for audit but never shape Gold metrics.
        quotes = quotes.filter(~F.col("is_price_outlier"))
    ordered = Window.partitionBy("asset_symbol").orderBy("event_time", "event_id")
    rolling = ordered.rowsBetween(-(rolling_rows - 1), Window.currentRow)
    rolling_price_stddev = F.stddev_samp("close_price").over(rolling)
    with_returns = (
        quotes.withColumn("_previous_close", F.lag("close_price").over(ordered))
        .withColumn("_previous_volume", F.lag("volume").over(ordered))
        .withColumn(
            "simple_return",
            F.when(
                F.col("_previous_close") > 0,
                F.col("close_price") / F.col("_previous_close") - F.lit(1.0),
            ),
        )
        .withColumn(
            "_volume_weight",
            F.coalesce(F.col("volume"), F.lit(1.0)).cast("double"),
        )
        .withColumn(
            "volume_change",
            F.when(
                F.col("_previous_volume").isNotNull(),
                F.col("volume") - F.col("_previous_volume"),
            ),
        )
        .withColumn("moving_average", F.avg("close_price").over(rolling))
        .withColumn("rolling_volatility", F.stddev_samp("simple_return").over(rolling))
        .withColumn(
            "rolling_z_score",
            F.when(
                rolling_price_stddev > 0,
                (F.col("close_price") - F.col("moving_average"))
                / rolling_price_stddev,
            ),
        )
        .withColumn(
            "running_peak",
            F.max("close_price").over(ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)),
        )
        .withColumn("drawdown", F.col("close_price") / F.col("running_peak") - F.lit(1.0))
        .withColumn(
            "rolling_return_volume_correlation",
            rolling_correlation("simple_return", "volume_change", rolling),
        )
    )
    time_series = with_returns.drop("_previous_close", "_previous_volume", "_volume_weight")

    daily_base = time_series.groupBy("event_date", "asset_symbol").agg(
        F.max_by("currency", F.struct("event_time", "event_id")).alias("currency"),
        F.count(F.lit(1)).alias("quote_count"),
        F.min_by("close_price", F.struct("event_time", "event_id")).alias("open_price"),
        F.max("close_price").alias("high_price"),
        F.min("close_price").alias("low_price"),
        F.max_by("close_price", F.struct("event_time", "event_id")).alias("close_price"),
        F.percentile_approx("close_price", 0.5, 10_000).alias("median_close"),
        F.percentile_approx("close_price", 0.95, 10_000).alias("p95_close"),
        F.max_by("volume", F.struct("event_time", "event_id")).alias("volume"),
        F.sum(
            F.when(
                F.col("simple_return").isNotNull(),
                F.when(F.col("volume") > 0, F.col("volume")).otherwise(F.lit(1.0)),
            )
        ).alias("_weight_sum"),
        F.sum(
            F.when(
                F.col("simple_return").isNotNull(),
                F.col("simple_return")
                * F.when(F.col("volume") > 0, F.col("volume")).otherwise(F.lit(1.0)),
            )
        ).alias("_weighted_return_sum"),
        F.sum(
            F.when(
                F.col("simple_return").isNotNull(),
                F.pow(F.col("simple_return"), 2)
                * F.when(F.col("volume") > 0, F.col("volume")).otherwise(F.lit(1.0)),
            )
        ).alias("_weighted_squared_return_sum"),
        F.avg("simple_return").alias("average_return"),
        F.var_samp("simple_return").alias("return_variance"),
        F.min("drawdown").alias("maximum_observed_drawdown"),
    )
    daily = (
        daily_base.withColumn(
            "weighted_volatility",
            weighted_population_volatility(
                "_weight_sum",
                "_weighted_return_sum",
                "_weighted_squared_return_sum",
            ),
        )
        .drop("_weight_sum", "_weighted_return_sum", "_weighted_squared_return_sum")
    )
    rollup = daily.rollup("event_date", "asset_symbol").agg(
        F.when(F.size(F.collect_set("currency")) == 1, F.first("currency")).otherwise(F.lit("MIX")).alias("currency"),
        F.grouping_id("event_date", "asset_symbol").alias("grouping_level"),
        F.sum("quote_count").alias("quote_count"),
        F.avg("average_return").alias("average_return"),
        F.avg("weighted_volatility").alias("weighted_volatility"),
    )
    cube = daily.cube("event_date", "asset_symbol").agg(
        F.when(F.size(F.collect_set("currency")) == 1, F.first("currency")).otherwise(F.lit("MIX")).alias("currency"),
        F.grouping_id("event_date", "asset_symbol").alias("grouping_level"),
        F.sum("quote_count").alias("quote_count"),
        F.avg("average_return").alias("average_return"),
        F.avg("weighted_volatility").alias("weighted_volatility"),
    )
    if source_pivot_values is None:
        source_pivot_values = [
            row["source"]
            for row in quotes.select("source").distinct().orderBy("source").collect()
            if row["source"] is not None
        ]
    source_pivot = (
        quotes.groupBy("event_date", "currency")
        .pivot("source", source_pivot_values)
        .agg(F.avg("close_price"))
    )
    unpivot = daily.selectExpr(
        "event_date",
        "asset_symbol",
        "currency",
        "stack(6, "
        "'average_return', average_return, "
        "'weighted_volatility', weighted_volatility, "
        "'maximum_observed_drawdown', maximum_observed_drawdown, "
        "'quote_count', cast(quote_count as double), "
        "'median_close', median_close, "
        "'p95_close', p95_close) as (metric, value)",
    )
    return {
        "market_time_series": time_series,
        "market_daily": daily,
        "market_rollup": rollup,
        "market_cube": cube,
        "market_source_pivot": source_pivot,
        "market_metrics_long": unpivot,
    }


def _parse_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def run_batch(
    spark: SparkSession,
    *,
    bronze_path: str,
    output_root: str,
    run_id: str,
    start_date: date | None = None,
    end_date: date | None = None,
    trust_partition_dates: bool = False,
    config: dict[str, Any] | None = None,
    currency_settings: CurrencySettings | None = None,
    mongo_uri: str | None = None,
    mongo_database: str = "finsight",
) -> dict[str, Any]:
    """Rebuild this run's Silver and Gold Parquet outputs and metadata."""
    started_at = datetime.now(UTC)
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("run_id must contain only letters, numbers, dot, underscore or dash")
    if start_date and end_date and start_date > end_date:
        raise ValueError("start_date must not be after end_date")
    _reject_uri_credentials(bronze_path, "bronze_path")
    _reject_uri_credentials(output_root, "output_root")
    if mongo_uri and (start_date is not None or end_date is not None):
        raise ValueError("Publishing global batch cutoffs requires the full Bronze history")
    snapshot_at = datetime.now(UTC)
    currency_settings = currency_settings or CurrencySettings()

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    bronze = spark.read.parquet(bronze_path)
    # Bronze is partitioned by event_type/event_date (storage/jobs/bronze_writer.py); partition
    # discovery then infers event_date as DATE, while the contract and every later step use the
    # 'yyyy-MM-dd' string (and json.dumps of the run metadata fails on date objects).
    bronze = bronze.withColumn("event_date", F.col("event_date").cast("string"))
    bronze = _filter_bronze_date_range(
        bronze, start_date, end_date, trust_partition_dates=trust_partition_dates
    )
    from spark.lib.market_policy import real_market_events
    bronze = real_market_events(bronze)

    known_symbols = config.get("known_asset_symbols") if config else None
    if known_symbols is not None and (
        not isinstance(known_symbols, list)
        or any(not isinstance(symbol, str) for symbol in known_symbols)
    ):
        raise ValueError("configuration known_asset_symbols must be a list of strings")
    rolling_rows = (config or {}).get("market_rolling_rows", 5)
    if isinstance(rolling_rows, bool) or not isinstance(rolling_rows, int):
        raise ValueError("configuration market_rolling_rows must be an integer")
    outlier_policy = OutlierPolicy.from_config(config)
    max_fill_days = (config or {}).get("max_fill_days", 3)
    late_arrival_seconds = (config or {}).get("late_arrival_seconds", 600)
    for key, value in (("max_fill_days", max_fill_days), ("late_arrival_seconds", late_arrival_seconds)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"configuration {key} must be a non-negative integer")
    silver, rejected = validate_and_normalize(bronze, known_symbols=known_symbols)
    silver = normalize_market_currency(silver, currency_settings)
    silver = flag_price_outliers(silver, outlier_policy).persist()
    try:
        silver_count = silver.count()
        rejected_count = rejected.count()
        accepted_by_type = [
            row.asDict()
            for row in silver.groupBy("event_type").count().orderBy("event_type").collect()
        ]
        rejected_by_rule_and_source = [
            row.asDict()
            for row in rejected.groupBy("source", "quality_error")
            .count()
            .orderBy("source", "quality_error")
            .collect()
        ]
        silver_path = f"{output_root.rstrip('/')}/silver/run_id={run_id}"
        silver.write.mode("overwrite").option("compression", "snappy").partitionBy(
            "event_type", "event_date"
        ).parquet(silver_path)
        rejected_path = f"{output_root.rstrip('/')}/quality/rejected/run_id={run_id}"
        rejected.write.mode("overwrite").option("compression", "snappy").partitionBy(
            "event_type", "event_date"
        ).parquet(rejected_path)
        outliers = silver.filter(F.col("is_price_outlier"))
        outlier_count = outliers.count()
        outliers_path = f"{output_root.rstrip('/')}/quality/outliers/run_id={run_id}"
        outliers.write.mode("overwrite").option("compression", "snappy").partitionBy(
            "event_type", "event_date"
        ).parquet(outliers_path)

        outputs = build_market_analytics(silver, rolling_rows=rolling_rows)
        outputs["market_daily_filled"] = fill_daily_gaps(
            outputs["market_daily"], max_fill_days=max_fill_days
        )
        outputs["data_quality_daily"] = build_quality_report(
            silver, rejected, late_arrival_seconds=late_arrival_seconds
        )
        portfolio_outputs = build_portfolio_analytics(silver)
        outputs.update({name: frame.withColumn("currency", F.lit("VND")) for name, frame in portfolio_outputs.items()})
        serving_frames = {}
        if mongo_uri:
            from serving.batch_publish import build_serving_frames
            serving_frames = build_serving_frames(silver, portfolio_outputs)
            outputs.update(serving_frames)
        output_paths: dict[str, str] = {}
        for name, frame in outputs.items():
            path = f"{output_root.rstrip('/')}/gold/{name}/run_id={run_id}"
            frame.write.mode("overwrite").option("compression", "snappy").partitionBy(
                "event_date"
            ).parquet(path)
            output_paths[name] = path

        serving = None
        if mongo_uri:
            from serving.batch_publish import publish_gold
            serving = publish_gold(
                silver, serving_frames, mongo_uri=mongo_uri, database=mongo_database,
                run_id=run_id, snapshot_at=snapshot_at,
                currency_metadata=currency_settings.metadata(),
            )

        partitions = [
            row.asDict()
            for row in bronze.select(
                "event_type", F.col("event_date").cast("string").alias("event_date")
            ).distinct().collect()
        ]
        metadata = {
            "run_id": run_id,
            "code_version": _code_version(),
            "configuration": _redact_configuration(config or {}),
            "input_path": bronze_path,
            "input_date_range": {
                "start_inclusive": start_date.isoformat() if start_date else None,
                "end_inclusive": end_date.isoformat() if end_date else None,
            },
            "trust_partition_dates": trust_partition_dates,
            "input_partitions": partitions,
            "input_rows": silver_count + rejected_count,
            "silver_rows": silver_count,
            "rejected_rows": rejected_count,
            "accepted_by_event_type": accepted_by_type,
            "rejected_by_rule_and_source": rejected_by_rule_and_source,
            "price_outlier_rows": outlier_count,
            "preprocessing": {
                "outliers": outlier_policy.as_dict(),
                "max_fill_days": max_fill_days,
                "late_arrival_seconds": late_arrival_seconds,
            },
            "started_at": started_at.isoformat().replace("+00:00", "Z"),
            "completed_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "duration_seconds": round((datetime.now(UTC) - started_at).total_seconds(), 3),
            "silver_path": silver_path,
            "rejected_path": rejected_path,
            "outliers_path": outliers_path,
            "output_paths": output_paths,
            "currency_normalization": currency_settings.metadata(),
            "serving": serving,
        }
        metadata_path = f"{output_root.rstrip('/')}/_runs/{run_id}"
        spark.createDataFrame([(json.dumps(metadata, sort_keys=True),)], ["value"]).write.mode(
            "overwrite"
        ).text(metadata_path)
        # Direct --publish-mongo must expose the same monitoring record as
        # the scheduled batch_views publisher (including full replay audits).
        if mongo_uri and serving is not None:
            from serving.mongo_sink import record_batch_metrics, shared_client

            record_batch_metrics(
                shared_client(mongo_uri)[mongo_database]["pipeline_quality_metrics"],
                kind="batch_run", query_name="market_batch", run_id=run_id, batch_id=0,
                values={
                    "completed_at": datetime.fromisoformat(metadata["completed_at"].replace("Z", "+00:00")),
                    **{key: metadata[key] for key in (
                        "duration_seconds", "input_rows", "silver_rows",
                        "rejected_rows", "price_outlier_rows",
                    )},
                },
            )
        return metadata
    finally:
        silver.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Bronze Parquet root or event-type path")
    parser.add_argument("--output", required=True, help="Silver/Gold output root")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start-date", help="Inclusive ISO date")
    parser.add_argument("--end-date", help="Inclusive ISO date")
    parser.add_argument(
        "--trust-partition-dates", action="store_true",
        help="Prune by event_date only for Bronze written from validated UTC event timestamps",
    )
    parser.add_argument("--config", help="Optional JSON object recorded as run configuration")
    parser.add_argument("--publish-mongo", action="store_true", help="Publish Gold serving views to MongoDB after writes succeed")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text(encoding="utf-8")) if args.config else {}
    if not isinstance(config, dict):
        raise ValueError("config file must contain a JSON object")
    publish_mongo = args.publish_mongo or os.environ.get("BATCH_PUBLISH_MONGO", "").lower() == "true"
    mongo_uri = os.environ.get("MONGO_URI") if publish_mongo else None
    if publish_mongo and not mongo_uri:
        raise ValueError("MONGO_URI is required to publish Gold")
    builder = (
        SparkSession.builder.appName(f"finsight-batch-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
    )
    if any(path.startswith("s3a://") for path in (args.input, args.output)):
        from spark.lib.streaming_config import HADOOP_AWS_PACKAGE

        builder = builder.config("spark.jars.packages", HADOOP_AWS_PACKAGE)
    spark = builder.getOrCreate()
    try:
        result = run_batch(
            spark,
            bronze_path=args.input,
            output_root=args.output,
            run_id=args.run_id,
            start_date=_parse_date(args.start_date),
            end_date=_parse_date(args.end_date),
            trust_partition_dates=args.trust_partition_dates,
            config=config,
            currency_settings=CurrencySettings.from_env(),
            mongo_uri=mongo_uri,
            mongo_database=os.environ.get("MONGO_DATABASE", "finsight"),
        )
        print(json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
