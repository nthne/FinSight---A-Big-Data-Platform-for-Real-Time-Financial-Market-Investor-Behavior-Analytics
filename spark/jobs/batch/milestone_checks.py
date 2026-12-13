"""Reproducible local checks for a grouped aggregate UDF and Spark CBO."""

from __future__ import annotations

import json
import math
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

from spark.lib.aggregations import weighted_population_volatility


@F.pandas_udf(DoubleType(), F.PandasUDFType.GROUPED_AGG)
def weighted_volatility(returns: pd.Series, weights: pd.Series) -> float:
    """Return weighted population volatility, excluding missing returns."""
    valid = returns.notna()
    values = returns[valid]
    effective_weights = weights[valid].where(weights[valid] > 0, 1.0)
    if values.empty:
        return math.nan
    mean = (values * effective_weights).sum() / effective_weights.sum()
    variance = ((values - mean).pow(2) * effective_weights).sum() / effective_weights.sum()
    return math.sqrt(variance)


def check_aggregate(spark: SparkSession) -> dict:
    spark.udf.register("finsight_weighted_volatility", weighted_volatility)
    observations = spark.createDataFrame(
        [("BTC", 0.10, 2.0), ("BTC", -0.05, 3.0), ("BTC", 0.025, None),
         ("BTC", None, 9.0), ("ETH", None, 4.0)],
        "symbol string, asset_return double, volume double",
    )
    grouped_udf = observations.groupBy("symbol").agg(
        F.expr("finsight_weighted_volatility(asset_return, volume)").alias("volatility")
    )
    weights = F.when(F.col("volume") > 0, F.col("volume")).otherwise(F.lit(1.0))
    native = (
        observations.where(F.col("asset_return").isNotNull()).groupBy("symbol").agg(
            F.sum(weights).alias("total_weight"),
            F.sum(weights * F.col("asset_return")).alias("weighted_return"),
            F.sum(weights * F.pow("asset_return", 2)).alias("weighted_square"),
        )
        .withColumn("volatility", weighted_population_volatility("total_weight", "weighted_return", "weighted_square"))
    )
    values = {row.symbol: row.volatility for row in grouped_udf.collect()}
    expected = native.first().volatility
    if not math.isclose(values["BTC"], expected, abs_tol=1e-12) or values["ETH"] is not None:
        raise AssertionError(f"Aggregate UDF differs from the native calculation: {values!r}")
    return {"udf": values, "native_btc": expected}


def compare_cbo(spark: SparkSession) -> list[dict]:
    """Compare optimizer plans for the same three-way join and catalog statistics."""
    facts = spark.range(50_000).selectExpr("id AS quote_id", "id % 500 AS asset_id", "id % 20 AS venue_id")
    assets = spark.range(500).selectExpr("id AS asset_id")
    venues = spark.range(20).selectExpr("id AS venue_id", "id % 2 AS is_active")
    tables = {"quotes": facts, "assets": assets, "venues": venues}
    for name, data in tables.items():
        data.write.saveAsTable(name)
        spark.sql(f"ANALYZE TABLE {name} COMPUTE STATISTICS FOR ALL COLUMNS")

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.cbo.planStats.enabled", "true")
    spark.conf.set("spark.sql.cbo.joinReorder.enabled", "true")
    query = """
        SELECT q.quote_id, a.asset_id, v.venue_id
        FROM quotes q JOIN assets a ON q.asset_id = a.asset_id
        JOIN venues v ON q.venue_id = v.venue_id
        WHERE v.is_active = 1
    """
    results = []
    for enabled in (False, True):
        spark.conf.set("spark.sql.cbo.enabled", str(enabled).lower())
        rows = spark.sql(query)
        execution = rows._jdf.queryExecution()
        started = perf_counter()
        summary = rows.agg(F.count("*").alias("rows"), F.sum("quote_id").alias("sum_quote_ids")).first()
        results.append({
            "cbo": enabled,
            **summary.asDict(),
            "seconds": round(perf_counter() - started, 3),
            "statistics": execution.optimizedPlan().stats().toString(),
            "optimized_plan": execution.optimizedPlan().toString(),
            "physical_plan": execution.executedPlan().toString(),
        })
    expected = (25_000, sum(range(1, 50_000, 2)))
    if any((result["rows"], result["sum_quote_ids"]) != expected for result in results):
        raise AssertionError("The CBO variants returned different results from the fixture reference")
    return results


def main() -> None:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # Catalog tables are written only to this run's temporary warehouse.
    with TemporaryDirectory(prefix="finsight-cbo-") as warehouse:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("finsight-milestone-checks")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", Path(warehouse).as_uri())
            .getOrCreate()
        )
        try:
            report = {
                "spark_version": spark.version,
                "fixture": "synthetic",
                "aggregate": check_aggregate(spark),
                "cbo": compare_cbo(spark),
            }
            print(json.dumps(report, indent=2, allow_nan=False))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
