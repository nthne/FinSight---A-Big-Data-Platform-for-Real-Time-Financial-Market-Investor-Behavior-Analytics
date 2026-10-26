"""Preprocessing steps between validated Silver rows and the Gold datasets.

``validate_and_normalize`` (spark/lib/quality.py) rejects rows that break a
rule. The steps here handle data that is *valid but problematic*:

* ``flag_price_outliers``: a Hampel filter per asset. Each quote is compared
  with the median of the previous ``window_rows`` quotes, in units of their
  median absolute deviation (MAD). Suspicious quotes are flagged, kept in
  Silver for audit and left out of the Gold market aggregates.
* ``fill_daily_gaps``: a regular daily calendar per asset. Days without a
  quote are forward-filled from the last observed close for at most
  ``max_fill_days`` days and labelled, never presented as observed data.
* ``build_quality_report``: daily validity, uniqueness, timeliness and
  outlier counters per source and event type.

Everything is written with built-in Spark SQL functions (no Python UDFs),
so it runs on the executors.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

OUTLIER_COLUMNS = ("price_reference", "price_outlier_score", "is_price_outlier")
QUALITY_ERROR_CODES = ("INVALID_ENVELOPE", "INVALID_PAYLOAD", "UNKNOWN_SYMBOL", "DUPLICATE_EVENT_ID")
# 1.4826 × MAD estimates the standard deviation for normally distributed data.
MAD_TO_SIGMA = 1.4826


@dataclass(frozen=True)
class OutlierPolicy:
    window_rows: int = 20
    # Robust z-score above which a quote is flagged.
    threshold: float = 5.0
    # Quotes with fewer previous quotes than this are never flagged.
    min_history: int = 5
    # Used when the history is flat (MAD = 0): relative jump that is flagged.
    flat_jump: float = 0.2

    def __post_init__(self) -> None:
        if self.window_rows < 2 or self.min_history < 1 or self.min_history > self.window_rows:
            raise ValueError("outlier window_rows must be >= 2 and 1 <= min_history <= window_rows")
        if self.threshold <= 0 or self.flat_jump <= 0:
            raise ValueError("outlier threshold and flat_jump must be positive")

    @classmethod
    def from_config(cls, config: dict[str, Any] | None) -> "OutlierPolicy":
        config = config or {}
        values = {
            "window_rows": _int_setting(config, "outlier_window_rows", cls.window_rows),
            "threshold": _number_setting(config, "outlier_threshold", cls.threshold),
            "min_history": _int_setting(config, "outlier_min_history", cls.min_history),
            "flat_jump": _number_setting(config, "outlier_flat_jump", cls.flat_jump),
        }
        return cls(**values)

    def as_dict(self) -> dict[str, Any]:
        return {
            "window_rows": self.window_rows,
            "threshold": self.threshold,
            "min_history": self.min_history,
            "flat_jump": self.flat_jump,
        }


def _int_setting(config: dict[str, Any], key: str, default: int) -> int:
    value = config.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"configuration {key} must be an integer")
    return value


def _number_setting(config: dict[str, Any], key: str, default: float) -> float:
    value = config.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"configuration {key} must be a number")
    return float(value)


def _median(sorted_values: Column) -> Column:
    """Median of an ascending array column; null for an empty array."""
    size = F.size(sorted_values)
    upper = F.try_element_at(sorted_values, (F.floor(size / 2) + 1).cast("int"))
    lower = F.try_element_at(sorted_values, F.floor(size / 2).cast("int"))
    return (
        F.when(size == 0, F.lit(None).cast("double"))
        .when(size % 2 == 1, upper)
        .otherwise((lower + upper) / 2)
    )


def flag_price_outliers(silver: DataFrame, policy: OutlierPolicy | None = None) -> DataFrame:
    """Add ``price_reference``, ``price_outlier_score`` and ``is_price_outlier``.

    Only market quotes are scored; other event types get null scores and
    ``is_price_outlier = false``. A flagged quote stays in the history of
    later quotes, but medians and MADs are robust to a single spike, so the
    quote after a spike is judged against normal prices.
    """
    policy = policy or OutlierPolicy()
    is_quote = F.col("event_type") == "market_quote"
    previous = (
        Window.partitionBy("asset_symbol")
        .orderBy("event_time", "event_id")
        .rowsBetween(-policy.window_rows, -1)
    )
    history = F.col("_history")
    reference = F.col("price_reference")
    scale = F.lit(MAD_TO_SIGMA) * F.col("_mad")
    distance = F.abs(F.col("close_price") - reference)
    enough_history = F.size(history) >= policy.min_history

    quotes = (
        silver.filter(is_quote)
        .withColumn("_history", F.array_sort(F.collect_list("close_price").over(previous)))
        .withColumn("price_reference", _median(history))
        .withColumn("_deviations", F.array_sort(F.transform(history, lambda x: F.abs(x - reference))))
        .withColumn("_mad", _median(F.col("_deviations")))
        .withColumn("price_outlier_score", F.when(enough_history & (scale > 0), F.try_divide(distance, scale)))
        .withColumn(
            "is_price_outlier",
            F.coalesce(
                F.when(~enough_history, F.lit(False))
                .when(scale > 0, F.col("price_outlier_score") > F.lit(policy.threshold))
                .otherwise(F.try_divide(distance, reference) > F.lit(policy.flat_jump)),
                F.lit(False),
            ),
        )
        .drop("_history", "_deviations", "_mad")
    )
    others = (
        silver.filter(~is_quote | F.col("event_type").isNull())
        .withColumn("price_reference", F.lit(None).cast("double"))
        .withColumn("price_outlier_score", F.lit(None).cast("double"))
        .withColumn("is_price_outlier", F.lit(False))
    )
    return quotes.unionByName(others)


def fill_daily_gaps(daily: DataFrame, *, max_fill_days: int = 3) -> DataFrame:
    """One row per asset and calendar day between its first and last quote.

    ``fill_status`` is ``observed`` (quotes that day), ``forward_filled``
    (no quotes, last close carried forward for at most ``max_fill_days``) or
    ``missing`` (gap too long; ``close_price_filled`` stays null).
    """
    if isinstance(max_fill_days, bool) or not isinstance(max_fill_days, int) or max_fill_days < 0:
        raise ValueError("max_fill_days must be a non-negative integer")
    observed = daily.select(
        "asset_symbol",
        F.to_date("event_date").alias("_day"),
        "close_price",
        "quote_count",
    )
    calendar = (
        observed.groupBy("asset_symbol")
        .agg(F.min("_day").alias("_first"), F.max("_day").alias("_last"))
        .select(
            "asset_symbol",
            F.explode(F.sequence("_first", "_last", F.expr("INTERVAL 1 DAY"))).alias("_day"),
        )
    )
    so_far = Window.partitionBy("asset_symbol").orderBy("_day").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    last_close = F.last("close_price", ignorenulls=True).over(so_far)
    last_observed_day = F.last(
        F.when(F.col("close_price").isNotNull(), F.col("_day")), ignorenulls=True
    ).over(so_far)
    days_since = F.datediff(F.col("_day"), last_observed_day)
    fill_status = (
        F.when(F.col("close_price").isNotNull(), F.lit("observed"))
        .when(days_since <= max_fill_days, F.lit("forward_filled"))
        .otherwise(F.lit("missing"))
    )
    return (
        calendar.join(observed, ["asset_symbol", "_day"], "left")
        .withColumn("days_since_observation", days_since)
        .withColumn("fill_status", fill_status)
        .withColumn(
            "close_price_filled",
            F.when(F.col("fill_status") != "missing", last_close),
        )
        .select(
            F.date_format("_day", "yyyy-MM-dd").alias("event_date"),
            "asset_symbol",
            "close_price",
            "close_price_filled",
            "fill_status",
            "days_since_observation",
            F.coalesce(F.col("quote_count"), F.lit(0)).alias("quote_count"),
        )
    )


def build_quality_report(silver: DataFrame, rejected: DataFrame, *, late_arrival_seconds: int = 600) -> DataFrame:
    """Daily data-quality counters per source and event type.

    Validity: accepted vs rejected by quality_error code. Uniqueness:
    ``DUPLICATE_EVENT_ID``. Timeliness: accepted rows that arrived more than
    ``late_arrival_seconds`` after their event time. Plausibility: flagged
    price outliers (when ``flag_price_outliers`` ran).
    """
    if isinstance(late_arrival_seconds, bool) or not isinstance(late_arrival_seconds, int) or late_arrival_seconds < 0:
        raise ValueError("late_arrival_seconds must be a non-negative integer")
    keys = ["event_date", "source", "event_type"]

    def keyed(frame: DataFrame) -> DataFrame:
        return frame.select(
            *[F.coalesce(F.col(k).cast("string"), F.lit("unknown")).alias(k) for k in keys],
            *[c for c in frame.columns if c not in keys],
        )

    lag_seconds = F.unix_seconds(F.col("ingestion_time")) - F.unix_seconds(F.col("event_time"))
    outlier = F.col("is_price_outlier") if "is_price_outlier" in silver.columns else F.lit(False)
    accepted = (
        keyed(silver)
        .groupBy(*keys)
        .agg(
            F.count(F.lit(1)).alias("accepted"),
            F.sum(F.when(lag_seconds > late_arrival_seconds, 1).otherwise(0)).alias("late_arrivals"),
            F.round(F.avg(lag_seconds), 3).alias("avg_ingestion_lag_seconds"),
            F.sum(F.when(outlier, 1).otherwise(0)).alias("price_outliers"),
        )
    )
    rejected_counts = (
        keyed(rejected)
        .groupBy(*keys)
        .pivot("quality_error", list(QUALITY_ERROR_CODES))
        .agg(F.count(F.lit(1)))
    )
    code_columns = [code.lower() for code in QUALITY_ERROR_CODES]
    for code in QUALITY_ERROR_CODES:
        rejected_counts = rejected_counts.withColumnRenamed(code, code.lower())

    report = accepted.join(rejected_counts, keys, "full_outer").fillna(
        0, subset=["accepted", "late_arrivals", "price_outliers", *code_columns]
    )
    rejected_total = sum((F.col(c) for c in code_columns), F.lit(0))
    received = F.col("accepted") + F.col("rejected")
    return (
        report.withColumn("rejected", rejected_total)
        .withColumn("received", received)
        .withColumn("rejection_rate", F.round(F.try_divide(F.col("rejected"), F.col("received")), 6))
        .withColumn("late_arrival_rate", F.round(F.try_divide(F.col("late_arrivals"), F.col("accepted")), 6))
        .select(
            *keys,
            "received",
            "accepted",
            "rejected",
            "rejection_rate",
            *code_columns,
            "late_arrivals",
            "late_arrival_rate",
            "avg_ingestion_lag_seconds",
            "price_outliers",
        )
    )
