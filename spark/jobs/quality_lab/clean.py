"""Data-quality lab, step 2: clean a corrupted market-event feed with Spark.

Four stages, every one recorded per line so nothing disappears silently:

1. Structural screen  malformed JSON, non-objects and duplicate keys are
                      rejected (a duplicate key makes the value ambiguous).
2. Repair             recoverable problems are fixed and listed in ``repairs``:
                      renamed or misplaced fields, numbers sent as text
                      (including Vietnamese "4.515.679,8096"), epoch / dd/MM /
                      zone-less timestamps, Unicode look-alikes and invisible
                      characters in symbols, currency spellings, schema version
                      spellings, missing or broken event ids (UUIDv5 recomputed
                      from source + quote_id, exactly as the producer does),
                      symbols restored from the provider symbol, swapped
                      high/low, personal data or markup in free-text fields.
3. Validation         Person B's ``validate_and_normalize`` (contract and
                      business rules, event-id de-duplication) plus lab rules
                      for gaps found in the review: event time in the future
                      or before 2000, currency different from the asset's,
                      same content under a different event id.
4. Flags              kept but marked: Hampel price outliers, unit (scale)
                      errors, frozen (stale) prices, late arrivals. Daily
                      closes are then gap-filled with ``fill_daily_gaps``.

With ``--labels`` and ``--baseline`` the run is scored against the ground truth
written by ``corrupt.py``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark.lib.preprocessing import OutlierPolicy, fill_daily_gaps, flag_price_outliers
from spark.lib.quality import validate_and_normalize

EVENT_NAMESPACE = uuid.UUID("b056c339-1f25-44c2-bc9d-d66b94e823df")  # ingestion/producers/market_producer.py
UUID_RE = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
RFC3339_RE = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$"
NAIVE_RE = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$"
DMY_RE = r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"
EPOCH_MS_RE = r"^\d{13}$"
VN_THOUSANDS_RE = r"^\d{1,3}(\.\d{3})+$"
EMAIL_RE = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
ZERO_WIDTH_RE = r"[\x{200B}\x{200C}\x{200D}\x{FEFF}]"  # Java regex: zero-width spaces and BOM
FULLWIDTH = "".join(chr(c) for c in range(0xFF21, 0xFF3B)) + "".join(chr(c) for c in range(0xFF10, 0xFF1A))
ASCII_FOR_FULLWIDTH = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
CYRILLIC = "АВСЕНКМОРТХавсенкмортх"
LATIN_FOR_CYRILLIC = "ABCEHKMOPTXABCEHKMOPTX"
CURRENCY_SPELLINGS = {"VNĐ": "VND", "Đ": "VND", "₫": "VND", "VND": "VND", "$": "USD", "US$": "USD"}
SCHEMA_SPELLINGS = {"1": "1.0.0", "1.0": "1.0.0", "v1.0.0": "1.0.0", "V1.0.0": "1.0.0"}
ENVELOPE_KEYS = ["event_id", "event_type", "schema_version", "source", "event_time", "ingestion_time",
                 "asset_symbol", "user_id", "payload"]
SYNONYM_KEYS = ["eventId", "eventTime", "ingestionTime", "assetSymbol", "close_price", "closePrice"]
PAYLOAD_KEYS = ["quote_id", "open_price", "high_price", "low_price", "close_price", "volume", "currency",
                "provider_symbol", "closePrice"]
NUMERIC_PAYLOAD = ["open_price", "high_price", "low_price", "volume"]

_S = StringType()
LENIENT_SCHEMA = StructType(
    [StructField(k, _S) for k in ENVELOPE_KEYS if k != "payload"]
    + [StructField(k, _S) for k in SYNONYM_KEYS]
    + [StructField("payload", StructType([StructField(k, _S) for k in PAYLOAD_KEYS]))]
)


def uuid5_col(namespace: uuid.UUID, name: Column) -> Column:
    """RFC 4122 UUIDv5 in Spark SQL: SHA-1(namespace bytes + name), version 5, RFC variant."""
    def layout(digest: Column) -> Column:
        variant = F.lower(F.conv(
            (F.conv(F.substring(digest, 17, 1), 16, 10).cast("int").bitwiseAND(3).bitwiseOR(8)).cast("string"), 10, 16))
        return F.concat_ws(
            "-",
            F.substring(digest, 1, 8),
            F.substring(digest, 9, 4),
            F.concat(F.lit("5"), F.substring(digest, 14, 3)),
            F.concat(variant, F.substring(digest, 18, 3)),
            F.substring(digest, 21, 12),
        )
    digest = F.sha1(F.concat(F.unhex(F.lit(namespace.hex)), F.encode(name, "UTF-8")))
    # transform() over a one-element array evaluates the digest once instead of once per substring.
    return F.transform(F.array(digest), layout)[0]


def _map_literal(mapping: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv]) if mapping else F.create_map()


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    rdd = spark.sparkContext.textFile(path).zipWithIndex().map(lambda t: (t[1], t[0]))
    return spark.createDataFrame(rdd, "line long, raw string")


def screen(raw: DataFrame) -> DataFrame:
    """Stage 1: structural screen; adds ``parse_error``."""
    malformed = F.json_object_keys("raw").isNull()
    repeated = None
    for key in ("close_price", "event_time", "event_id", "asset_symbol"):
        count = F.size(F.split(F.col("raw"), f'"{key}"\\s*:')) - 1
        repeated = (count > 1) if repeated is None else (repeated | (count > 1))
    return raw.withColumn(
        "parse_error",
        F.when(malformed, F.lit("MALFORMED_JSON")).when(repeated, F.lit("DUPLICATE_KEY")),
    )


def repair(screened: DataFrame, reference: dict) -> DataFrame:
    """Stage 2: parse leniently, repair what can be repaired, record every repair.

    Built as a chain of selects over named columns: one big nested expression
    makes the Catalyst plan explode in size.
    """
    currency_of = _map_literal({s: info["currency"] for s, info in reference.items()})
    provider_of = _map_literal({s: info["provider_symbols"][0] for s, info in reference.items() if info["provider_symbols"]})
    owners: dict[str, list[str]] = {}
    for symbol, info in reference.items():
        for provider in info["provider_symbols"]:
            owners.setdefault(provider, []).append(symbol)
    symbol_of_provider = _map_literal({p: s[0] for p, s in owners.items() if len(s) == 1})
    c = F.col
    known_top = F.array(*[F.lit(k) for k in ENVELOPE_KEYS + SYNONYM_KEYS])
    known_payload = F.array(*[F.lit(k) for k in PAYLOAD_KEYS])

    # A. Raw text of every field, wherever and however it was sent.
    j, p = c("j"), c("j.payload")
    payload_keys = F.json_object_keys(F.get_json_object("raw", "$.payload"))
    extracted = (
        screened.filter(c("parse_error").isNull())
        .withColumn("j", F.from_json("raw", LENIENT_SCHEMA))
        .select(
            "line",
            (j["eventTime"].isNotNull() | p["closePrice"].isNotNull() | j["eventId"].isNotNull()).alias("renamed"),
            (j["close_price"].isNotNull() | j["closePrice"].isNotNull()).alias("misplaced"),
            ((F.size(F.array_except(F.json_object_keys("raw"), known_top)) > 0)
             | (F.coalesce(F.size(F.array_except(payload_keys, known_payload)), F.lit(0)) > 0)).alias("unknown_fields"),
            c("raw").rlike(r'"(close_price|closePrice)"\s*:\s*"').alias("price_quoted"),
            F.trim(F.coalesce(p["close_price"], p["closePrice"], j["close_price"], j["closePrice"])).alias("price_text"),
            F.trim(F.coalesce(j["event_time"], j["eventTime"])).alias("time_text"),
            F.trim(F.coalesce(j["ingestion_time"], j["ingestionTime"])).alias("ingest_text"),
            F.coalesce(j["asset_symbol"], j["assetSymbol"]).alias("symbol_raw"),
            F.trim(p["provider_symbol"]).alias("provider_raw"),
            F.trim(p["currency"]).alias("currency_raw"),
            j["source"].alias("source_raw"),
            F.trim(j["schema_version"]).alias("schema_raw"),
            F.trim(F.coalesce(j["event_id"], j["eventId"])).alias("event_id_raw"),
            F.trim(j["event_type"]).alias("event_type"),
            F.trim(p["quote_id"]).alias("quote_id"),
            p["open_price"].try_cast("double").alias("open_price"),
            p["high_price"].try_cast("double").alias("high_raw"),
            p["low_price"].try_cast("double").alias("low_raw"),
            p["volume"].try_cast("double").alias("volume"),
        )
    )

    # B. Normalise each field on its own.
    time_text = c("time_text")
    step_b = extracted.select(
        "*",
        # "4.515.679,8096" or, in a quoted string only, "53.337.700" (dots as thousands separators).
        (c("price_text").contains(",") | (c("price_quoted") & c("price_text").rlike(VN_THOUSANDS_RE))).alias("vn_format"),
        # Timestamps: RFC 3339, epoch millis, dd/MM/yyyy HH:mm:ss, zone-less ISO (taken as UTC).
        F.when(time_text.rlike(RFC3339_RE), F.lit("rfc3339")).when(time_text.rlike(EPOCH_MS_RE), F.lit("epoch"))
        .when(time_text.rlike(DMY_RE), F.lit("dmy")).when(time_text.rlike(NAIVE_RE), F.lit("naive"))
        .alias("time_format"),
        F.when(c("ingest_text").rlike(RFC3339_RE), F.try_to_timestamp("ingest_text")).alias("ingestion_time"),
        # Symbols: invisible characters first; full-width and Cyrillic look-alikes below.
        F.regexp_replace("symbol_raw", ZERO_WIDTH_RE, "").alias("sym_visible"),
        F.upper(F.trim("currency_raw")).alias("currency_up"),
        F.lower(F.trim("source_raw")).alias("source"),
        F.coalesce(_map_literal(SCHEMA_SPELLINGS)[c("schema_raw")], c("schema_raw")).alias("schema_version"),
        (c("event_id_raw").isNull() | ~c("event_id_raw").rlike(UUID_RE)).alias("id_broken"),
        (c("high_raw").isNotNull() & c("low_raw").isNotNull() & (c("high_raw") < c("low_raw"))).alias("swapped"),
        c("provider_raw").rlike("<[^>]*>").alias("has_markup"),
        c("provider_raw").rlike(EMAIL_RE).alias("has_email"),
    )
    step_c = step_b.select(
        "*",
        F.when(c("vn_format"), F.regexp_replace(F.regexp_replace("price_text", r"\.", ""), ",", "."))
        .otherwise(c("price_text")).try_cast("double").alias("close_price"),
        F.when(c("time_format") == "epoch", F.timestamp_millis(time_text.cast("long")))
        .when(c("time_format") == "dmy", F.try_to_timestamp(time_text, F.lit("dd/MM/yyyy HH:mm:ss")))
        .when(c("time_format").isNotNull(), F.try_to_timestamp(time_text)).alias("event_time"),
        F.translate("sym_visible", FULLWIDTH, ASCII_FOR_FULLWIDTH).alias("sym_halfwidth"),
        F.coalesce(_map_literal(CURRENCY_SPELLINGS)[c("currency_up")], c("currency_up")).alias("currency_spelled"),
        (c("quote_id").rlike(UUID_RE) & c("source").isNotNull()).alias("can_regenerate"),
        F.when(c("swapped"), c("low_raw")).otherwise(c("high_raw")).alias("high_price"),
        F.when(c("swapped"), c("high_raw")).otherwise(c("low_raw")).alias("low_price"),
    )
    regenerated = uuid5_col(EVENT_NAMESPACE, F.concat(F.lit("market_quote|"), c("source"), F.lit("|"), c("quote_id")))
    step_d = step_c.select(
        "*",
        F.translate("sym_halfwidth", CYRILLIC, LATIN_FOR_CYRILLIC).alias("sym_latin"),
        F.when(c("id_broken") & c("can_regenerate"), regenerated).otherwise(c("event_id_raw")).alias("event_id"),
    )
    step_e = (
        step_d.withColumn("sym_clean", F.upper(F.trim("sym_latin")))
        .withColumn("sym_missing", c("sym_clean").isNull() | (c("sym_clean") == ""))
        .withColumn("currency_missing", c("currency_up").isNull() | (c("currency_up") == ""))
    )
    step_f = step_e.withColumn(
        "asset_symbol", F.when(c("sym_missing"), symbol_of_provider[c("provider_raw")]).otherwise(c("sym_clean")))
    step_g = step_f.select(
        "*",
        F.when(c("currency_missing"), currency_of[c("asset_symbol")]).otherwise(c("currency_spelled")).alias("currency"),
        F.when(c("has_markup") | c("has_email"), provider_of[c("asset_symbol")])
        .otherwise(c("provider_raw")).alias("provider_symbol"),
    )

    # C. Record what was repaired.
    repairs = F.array_compact(F.array(
        F.when(c("renamed"), F.lit("FIELD_RENAMED")),
        F.when(c("misplaced"), F.lit("FIELD_MOVED_INTO_PAYLOAD")),
        F.when(c("unknown_fields"), F.lit("UNKNOWN_FIELD_DROPPED")),
        F.when(c("price_quoted") & ~c("vn_format"), F.lit("NUMBER_FROM_TEXT")),
        F.when(c("vn_format"), F.lit("VIETNAMESE_NUMBER_FORMAT")),
        F.when(c("time_format") == "epoch", F.lit("EPOCH_TIME_CONVERTED")),
        F.when(c("time_format") == "dmy", F.lit("DMY_TIME_PARSED_AS_UTC")),
        F.when(c("time_format") == "naive", F.lit("ZONELESS_TIME_ASSUMED_UTC")),
        F.when(c("sym_visible") != c("symbol_raw"), F.lit("INVISIBLE_CHARACTER_REMOVED")),
        F.when(c("sym_halfwidth") != c("sym_visible"), F.lit("FULLWIDTH_NORMALIZED")),
        F.when(c("sym_latin") != c("sym_halfwidth"), F.lit("HOMOGLYPH_NORMALIZED")),
        F.when(c("sym_clean") != c("sym_latin"), F.lit("SYMBOL_CASE_SPACE_FIXED")),
        F.when(c("sym_missing") & c("asset_symbol").isNotNull(), F.lit("SYMBOL_FROM_PROVIDER")),
        F.when(c("currency_spelled") != c("currency_raw"), F.lit("CURRENCY_SPELLING_FIXED")),
        F.when(c("currency_missing") & c("currency").isNotNull(), F.lit("CURRENCY_FROM_REFERENCE")),
        F.when(c("source") != c("source_raw"), F.lit("SOURCE_CASE_FIXED")),
        F.when(c("schema_version") != c("schema_raw"), F.lit("SCHEMA_VERSION_FIXED")),
        F.when(c("id_broken") & c("can_regenerate"), F.lit("EVENT_ID_REGENERATED")),
        F.when(c("swapped"), F.lit("HIGH_LOW_SWAPPED_BACK")),
        F.when(c("has_email"), F.lit("PERSONAL_DATA_REDACTED")),
        F.when(c("has_markup"), F.lit("MARKUP_REMOVED")),
    ))
    payload = F.struct("quote_id", "close_price", "currency", "open_price", "high_price", "low_price", "volume",
                       "provider_symbol")
    iso = lambda col: F.date_format(col, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    envelope = F.struct(
        "event_id", "event_type", "schema_version", "source",
        iso(c("event_time")).alias("event_time"), iso(c("ingestion_time")).alias("ingestion_time"),
        "asset_symbol", payload.alias("payload"),
    )
    # The Bronze-shaped frame Person B's validate_and_normalize expects.
    return step_g.select(
        "line", repairs.alias("repairs"), "event_id", "event_type", "schema_version", "source", "event_time",
        "ingestion_time", "asset_symbol", F.lit(None).cast("string").alias("user_id"),
        F.to_json(payload).alias("payload_json"), F.to_json(envelope).alias("raw_event_json"),
        c("ingestion_time").alias("bronze_ingested_at"), F.lit("quality-lab").alias("pipeline_run_id"),
        F.lit("quality-lab").alias("source_topic"), F.lit(0).alias("source_partition"),
        c("line").alias("source_offset"), F.date_format("event_time", "yyyy-MM-dd").alias("event_date"),
    )


def lab_rules(silver: DataFrame, reference: dict, *, future_seconds: int, min_event_time: str) -> tuple[DataFrame, DataFrame]:
    """Stage 3b: rules for gaps found in the review. Returns (kept, rejected-with-lab_error)."""
    currency_of = _map_literal({s: info["currency"] for s, info in reference.items()})
    lag = F.unix_seconds("ingestion_time") - F.unix_seconds("event_time")
    checked = silver.withColumn("currency", F.get_json_object("payload_json", "$.currency")).withColumn(
        "lab_error",
        F.when(lag < -future_seconds, F.lit("TIME_IN_FUTURE"))
        .when(F.col("event_time") < F.lit(min_event_time).cast("timestamp"), F.lit("TIME_TOO_OLD"))
        .when(F.col("currency") != currency_of[F.col("asset_symbol")], F.lit("CURRENCY_MISMATCH")),
    )
    survivors = checked.filter(F.col("lab_error").isNull())
    same_content = Window.partitionBy("asset_symbol", "source", "event_time", "close_price").orderBy("ingestion_time", "source_offset")
    deduped = survivors.withColumn(
        "lab_error", F.when(F.row_number().over(same_content) > 1, F.lit("DUPLICATE_CONTENT"))
    )
    rejected = checked.filter(F.col("lab_error").isNotNull()).unionByName(deduped.filter(F.col("lab_error").isNotNull()))
    return deduped.filter(F.col("lab_error").isNull()).drop("lab_error"), rejected


def flag(silver: DataFrame, *, late_seconds: int, stale_run: int, policy: OutlierPolicy,
         scale_factor: float = 10.0) -> DataFrame:
    """Stage 4: late arrivals, frozen prices, unit errors and Hampel outliers (kept, flagged)."""
    lag = F.unix_seconds("ingestion_time") - F.unix_seconds("event_time")
    series = Window.partitionBy("asset_symbol", "source").orderBy("event_time", "event_id")
    previous = F.lag("close_price").over(series)
    changed = F.when(previous.isNull() | (previous != F.col("close_price")), 1).otherwise(0)
    with_runs = (
        silver.withColumn("_changed", changed)
        .withColumn("_run", F.sum("_changed").over(series.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    )
    run = Window.partitionBy("asset_symbol", "source", "_run")
    stale = (
        with_runs.withColumn("_run_len", F.count(F.lit(1)).over(run))
        .withColumn("_run_pos", F.row_number().over(run.orderBy("event_time", "event_id")))
        .withColumn("is_stale", (F.col("_run_len") >= stale_run) & (F.col("_run_pos") > 1))
        .drop("_changed", "_run", "_run_len", "_run_pos")
    )
    # Unit / scale errors: a whole run of ×1000 prices drags a 20-quote median
    # along with it, so compare each quote with the asset's median over the
    # full period as well. Those quotes are kept out of the Hampel history.
    asset_median = silver.groupBy("asset_symbol").agg(F.percentile_approx("close_price", 0.5).alias("_asset_median"))
    ratio = F.try_divide(F.col("close_price"), F.col("_asset_median"))
    scaled = stale.join(F.broadcast(asset_median), "asset_symbol").withColumn(
        "is_scale_error", (ratio > scale_factor) | (ratio < 1 / scale_factor)).drop("_asset_median")
    normal = flag_price_outliers(scaled.filter(~F.col("is_scale_error")), policy)
    wrong_scale = (
        scaled.filter(F.col("is_scale_error"))
        .withColumn("price_reference", F.lit(None).cast("double"))
        .withColumn("price_outlier_score", F.lit(None).cast("double"))
        .withColumn("is_price_outlier", F.lit(False))
    )
    return normal.unionByName(wrong_scale).withColumn("is_late", lag > late_seconds)


def run_lab(spark: SparkSession, *, dirty: str, reference: dict, out: str, future_seconds: int = 300,
            min_event_time: str = "2000-01-01", late_seconds: int = 600, stale_run: int = 8,
            policy: OutlierPolicy | None = None, max_fill_days: int = 3) -> dict[str, DataFrame]:
    policy = policy or OutlierPolicy(centered=True)
    # localCheckpoint() cuts the lineage between stages; without it the
    # optimiser works on one huge plan and needs gigabytes of driver heap.
    screened = screen(read_raw(spark, dirty)).localCheckpoint()
    bronze_like = repair(screened, reference).localCheckpoint()
    silver, rejected = validate_and_normalize(bronze_like, known_symbols=sorted(reference))
    kept, lab_rejected = lab_rules(silver.localCheckpoint(), reference, future_seconds=future_seconds,
                                   min_event_time=min_event_time)
    flagged = flag(kept.localCheckpoint(), late_seconds=late_seconds, stale_run=stale_run, policy=policy).localCheckpoint()

    parse_rejected = screened.filter(F.col("parse_error").isNotNull()).select(
        "line", F.lit("1-structure").alias("stage"), F.col("parse_error").alias("code"))
    rule_rejected = rejected.select(
        F.col("source_offset").alias("line"), F.lit("3-silver-rules").alias("stage"), F.col("quality_error").alias("code"))
    lab_rejected_lines = lab_rejected.select(
        F.col("source_offset").alias("line"), F.lit("3-lab-rules").alias("stage"), F.col("lab_error").alias("code"))
    all_rejected = parse_rejected.unionByName(rule_rejected).unionByName(lab_rejected_lines)

    flags = F.array_compact(F.array(
        F.when(F.col("is_price_outlier"), F.lit("PRICE_OUTLIER")),
        F.when(F.col("is_scale_error"), F.lit("PRICE_SCALE_ERROR")),
        F.when(F.col("is_stale"), F.lit("STALE_PRICE")),
        F.when(F.col("is_late"), F.lit("LATE_ARRIVAL")),
    ))
    flagged.select(
        F.col("source_offset").alias("line"), "repairs", flags.alias("flags"), "event_id", "asset_symbol", "source",
        F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_time"), "close_price",
        "is_price_outlier", "is_scale_error", "price_outlier_score", "event_date", "currency",
    ).write.mode("overwrite").parquet(f"{out}/silver")
    accepted = spark.read.parquet(f"{out}/silver")
    outcomes = accepted.select(
        "line",
        F.when(F.size("flags") > 0, F.lit("FLAGGED")).when(F.size("repairs") > 0, F.lit("REPAIRED"))
        .otherwise(F.lit("CLEAN")).alias("outcome"),
        F.lit("4-accepted").alias("stage"), F.lit(None).cast("string").alias("code"), "repairs", "flags",
        "event_id", "asset_symbol", "event_time", "close_price", "currency",
    ).unionByName(
        all_rejected.select(
            "line",
            F.when(F.col("code").isin("DUPLICATE_EVENT_ID", "DUPLICATE_CONTENT"), F.lit("DEDUPLICATED"))
            .otherwise(F.lit("REJECTED")).alias("outcome"),
            "stage", "code",
            F.lit(None).cast("array<string>").alias("repairs"), F.lit(None).cast("array<string>").alias("flags"),
            *[F.lit(None).cast(t).alias(c) for c, t in (("event_id", "string"), ("asset_symbol", "string"),
                                                     ("event_time", "string"), ("close_price", "double"),
                                                     ("currency", "string"))],
        )
    )
    daily = (
        accepted.filter(~F.col("is_price_outlier") & ~F.col("is_scale_error"))
        .groupBy("event_date", "asset_symbol")
        .agg(F.max_by("close_price", F.struct("event_time", "event_id")).alias("close_price"),
             F.count(F.lit(1)).alias("quote_count"))
    )
    filled = fill_daily_gaps(daily, max_fill_days=max_fill_days)
    outcomes.write.mode("overwrite").parquet(f"{out}/outcomes")
    filled.write.mode("overwrite").parquet(f"{out}/market_daily_filled")
    return {"outcomes": spark.read.parquet(f"{out}/outcomes"), "filled": spark.read.parquet(f"{out}/market_daily_filled")}


def score(spark: SparkSession, outcomes: DataFrame, filled: DataFrame, *, labels: str, baseline: str) -> dict:
    """Compare outcomes with the ground truth from corrupt.py."""
    lab = spark.read.schema("line long, corruption string, expected string, event_id string, "
                            "asset_symbol string, event_date string").json(labels)
    line_labels = lab.filter(F.col("line").isNotNull()).select(
        F.col("line").cast("long").alias("line"), "corruption", "expected", F.col("event_id").alias("original_id"))
    base = spark.read.schema("event_id string, asset_symbol string, event_time string, "
                             "payload struct<close_price: double, currency: string>").json(baseline).select(
        F.col("event_id").alias("original_id"), F.col("asset_symbol").alias("b_symbol"),
        F.date_format(F.to_timestamp("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("b_time"),
        F.col("payload.close_price").cast("double").alias("b_price"), F.col("payload.currency").alias("b_currency"))
    joined = outcomes.join(line_labels, "line", "left").fillna({"corruption": "CLEAN", "expected": "CLEAN"})
    joined = joined.join(base, "original_id", "left")
    same_values = (
        (F.col("event_id") == F.col("original_id")) & (F.col("asset_symbol") == F.col("b_symbol"))
        & (F.col("event_time") == F.col("b_time")) & (F.col("currency") == F.col("b_currency"))
        & (F.abs(F.col("close_price") - F.col("b_price")) <= F.abs(F.col("b_price")) * 1e-9)
    )
    accepted = F.col("outcome").isin("CLEAN", "REPAIRED", "FLAGGED")
    result = (
        F.when(F.col("expected") == "REJECT", F.when(F.col("outcome") == "REJECTED", "handled").otherwise("missed"))
        .when(F.col("expected") == "DEDUP", F.when(F.col("outcome") == "DEDUPLICATED", "handled")
              .when(F.col("outcome") == "REJECTED", "rejected_instead").otherwise("missed"))
        .when(F.col("expected") == "FLAG", F.when(F.col("outcome").isin("FLAGGED", "REJECTED"), "handled").otherwise("missed"))
        .when(F.col("expected") == "REPAIR", F.when(accepted & same_values, "handled")
              .when(F.col("outcome") == "REJECTED", "rejected_instead").otherwise("wrong_value"))
        .when(F.col("expected") == "NO_EFFECT", F.when(accepted & same_values, "handled").otherwise("missed"))
        .when(F.col("expected") == "UNDETECTABLE", F.when(F.col("outcome") == "CLEAN", "missed_expected").otherwise("caught"))
        .otherwise(F.when(F.col("outcome") == "CLEAN", "handled").when(F.col("outcome") == "REPAIRED", "repaired_clean")
                   .otherwise("false_positive"))
    )
    graded = joined.withColumn("result", result).persist()
    by_corruption = [
        r.asDict() for r in graded.groupBy("corruption", "expected").pivot("result").count().fillna(0).orderBy("expected", "corruption").collect()
    ]
    how = [
        r.asDict() for r in graded.filter(F.col("corruption") != "CLEAN")
        .groupBy("corruption", "outcome", "stage", "code").agg(F.count(F.lit(1)).alias("n"),
                                                                F.first("repairs").alias("example_repairs"),
                                                                F.first("flags").alias("example_flags"))
        .orderBy("corruption", F.desc("n")).collect()
    ]
    false_positives = [
        r.asDict() for r in graded.filter((F.col("corruption") == "CLEAN") & (F.col("result") != "handled"))
        .groupBy("outcome", "code", F.concat_ws(",", "flags").alias("flags"), F.concat_ws(",", "repairs").alias("repairs"))
        .count().orderBy(F.desc("count")).collect()
    ]
    clean_total = graded.filter(F.col("corruption") == "CLEAN").count()
    flagged_untouched = [
        r.asDict() for r in graded.filter((F.col("corruption") == "CLEAN")
                                          & F.col("outcome").isin("FLAGGED", "REJECTED", "DEDUPLICATED"))
        .select("line", "outcome", "code", F.concat_ws(",", "flags").alias("flags"), "asset_symbol", "event_time",
                "close_price")
        .orderBy("asset_symbol", "event_time").limit(200).collect()
    ]
    gaps = lab.filter(F.col("corruption") == "GAP_DAYS").select("asset_symbol", "event_date").distinct()
    remaining = filled.select("asset_symbol", "event_date", "fill_status")
    gap_status = [r.asDict() for r in gaps.join(remaining, ["asset_symbol", "event_date"], "left")
                  .groupBy("fill_status").count().collect()]
    graded.unpersist()
    return {"by_corruption": by_corruption, "how_handled": how, "clean_lines": clean_total,
            "clean_false_positives": false_positives, "flagged_untouched_lines": flagged_untouched,
            "gap_days": gap_status}


def _markdown(report: dict) -> str:
    rows = report["score"]["by_corruption"]
    cols = ["handled", "rejected_instead", "wrong_value", "missed", "missed_expected", "caught"]
    lines = ["| Corruption | Expected | Injected | " + " | ".join(cols) + " |", "|---|---|---:|" + "---:|" * len(cols)]
    for r in rows:
        if r["corruption"] == "CLEAN":
            continue
        total = sum(r.get(c, 0) or 0 for c in cols + ["false_positive", "repaired_clean"])
        lines.append(f"| {r['corruption']} | {r['expected']} | {total} | " + " | ".join(str(r.get(c, 0) or 0) for c in cols) + " |")
    sc = report["score"]
    wrongly_touched = sum(r["count"] for r in sc["clean_false_positives"] if r["outcome"] != "REPAIRED")
    lines += ["", f"Untouched lines: {sc['clean_lines']}; wrongly rejected, deduplicated or flagged: {wrongly_touched}.",
              "Deleted asset-days (GAP_DAYS) in market_daily_filled: "
              + ", ".join(f"{r['fill_status']}={r['count']}" for r in sc["gap_days"]) + "."]
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dirty", required=True)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--labels")
    parser.add_argument("--baseline")
    parser.add_argument("--report", help="write report.json and report.md to this folder")
    parser.add_argument("--outlier-threshold", type=float, default=5.0)
    parser.add_argument("--stale-run", type=int, default=8)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default=os.environ.get("LAB_DRIVER_MEMORY", "2g"))
    args = parser.parse_args()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master(args.master).appName("finsight-quality-lab")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.enabled", "false").config("spark.driver.memory", args.driver_memory)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    reference = json.loads(Path(args.reference).read_text(encoding="utf-8"))
    started = time.time()
    frames = run_lab(spark, dirty=args.dirty, reference=reference, out=args.out, stale_run=args.stale_run,
                     policy=OutlierPolicy(threshold=args.outlier_threshold, centered=True))
    outcomes = frames["outcomes"]
    report = {
        "input_lines": outcomes.count(),
        "outcomes": {r["outcome"]: r["count"] for r in outcomes.groupBy("outcome").count().collect()},
        "rejected_by_stage_and_code": [r.asDict() for r in outcomes.filter(F.col("code").isNotNull())
                                       .groupBy("stage", "code").count().orderBy("stage", F.desc("count")).collect()],
        "repairs": {r["repair"]: r["count"] for r in outcomes.select(F.explode_outer("repairs").alias("repair"))
                    .filter(F.col("repair").isNotNull()).groupBy("repair").count().collect()},
        "flags": {r["flag"]: r["count"] for r in outcomes.select(F.explode_outer("flags").alias("flag"))
                  .filter(F.col("flag").isNotNull()).groupBy("flag").count().collect()},
        "gap_fill": {r["fill_status"]: r["count"] for r in frames["filled"].groupBy("fill_status").count().collect()},
        "settings": {"outlier_threshold": args.outlier_threshold, "stale_run": args.stale_run},
    }
    if args.labels and args.baseline:
        report["score"] = score(spark, outcomes, frames["filled"], labels=args.labels, baseline=args.baseline)
    report["runtime_seconds"] = round(time.time() - started, 1)
    if args.report:
        Path(args.report).mkdir(parents=True, exist_ok=True)
        Path(args.report, "report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        if "score" in report:
            Path(args.report, "report.md").write_text(_markdown(report), encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "score"}, indent=2, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
