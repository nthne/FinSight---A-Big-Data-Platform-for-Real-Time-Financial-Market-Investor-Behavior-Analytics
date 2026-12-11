"""Auditable market-price normalization before Gold and streaming aggregates.

Bronze payloads are never rewritten. The configured reference snapshot is
recorded in Silver and run metadata; replay with that snapshot is deterministic.
Only the explicitly fenced legacy local sources may have their currency repaired.
"""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass
from datetime import date, datetime

from pyspark.sql import DataFrame, functions as F


@dataclass(frozen=True)
class CurrencySettings:
    usd_vnd_rate: float | None = None
    rate_date: str | None = None
    rate_source: str | None = None
    legacy_usd_sources: tuple[str, ...] = ()
    legacy_usd_before: str | None = None

    def __post_init__(self):
        if self.usd_vnd_rate is not None:
            if not math.isfinite(self.usd_vnd_rate) or self.usd_vnd_rate <= 0:
                raise ValueError("USD_VND_RATE must be finite and positive")
            if not self.rate_source or not self.rate_date:
                raise ValueError("A USD/VND snapshot requires its source and reference date")
            date.fromisoformat(self.rate_date)
        if self.legacy_usd_sources:
            if not self.legacy_usd_before:
                raise ValueError("Legacy currency repair requires an explicit timestamp fence")
            boundary = datetime.fromisoformat(self.legacy_usd_before.replace("Z", "+00:00"))
            if boundary.tzinfo is None:
                raise ValueError("Legacy currency repair timestamp must include a timezone")

    @classmethod
    def from_env(cls):
        rate = os.environ.get("USD_VND_RATE")
        return cls(
            usd_vnd_rate=float(rate) if rate else None,
            rate_date=os.environ.get("USD_VND_RATE_DATE") or None,
            rate_source=os.environ.get("USD_VND_RATE_SOURCE") or None,
            legacy_usd_sources=tuple(s.strip().lower() for s in os.environ.get("LEGACY_USD_SOURCES", "").split(",") if s.strip()),
            legacy_usd_before=os.environ.get("LEGACY_USD_BEFORE") or None,
        )

    def metadata(self):
        return {**asdict(self), "target_currency": "VND", "index_unit": "PTS", "policy": "reference-snapshot-v2"}


def normalize_market_currency(frame: DataFrame, settings: CurrencySettings) -> DataFrame:
    """Normalize a flat Silver frame, retaining raw payload and monetary provenance.

    CoinGecko volume is quote-currency turnover; other providers' share/unit
    volumes are not monetary amounts and are kept unchanged.
    """
    quote = F.col("event_type") == "market_quote"
    reported = F.upper(F.get_json_object("payload_json", "$.currency"))
    legacy = F.lit(False)
    if settings.legacy_usd_sources:
        legacy = (
            quote & (reported == "VND")
            & F.lower(F.col("source")).isin(*settings.legacy_usd_sources)
            & (F.col("ingestion_time") < F.to_timestamp(F.lit(settings.legacy_usd_before)))
        )
    source_currency = F.when(legacy, F.lit("USD")).otherwise(reported)
    usd = quote & (source_currency == "USD")
    rate = F.lit(settings.usd_vnd_rate).cast("double")
    if settings.usd_vnd_rate is None:
        rate = F.raise_error(F.lit("USD quote requires a configured USD/VND reference snapshot")).cast("double")
    unsupported = quote & (~source_currency.isin("USD", "VND", "PTS"))
    normalized_close = F.when(usd, F.round(F.col("close_price") * rate, 4)).otherwise(F.col("close_price"))
    normalized_close = F.when(unsupported, F.raise_error(F.lit("Unsupported quote unit; expected USD, VND or PTS"))).otherwise(normalized_close)
    monetary_volume = usd & (F.lower(F.col("source")) == "coingecko")
    return (
        frame.withColumn("reported_currency", F.when(quote, reported))
        .withColumn("source_currency", F.when(quote, source_currency))
        .withColumn("raw_close_price", F.col("close_price"))
        .withColumn("raw_volume", F.col("volume"))
        .withColumn("legacy_currency_repaired", F.coalesce(legacy, F.lit(False)))
        .withColumn("fx_rate_to_vnd", F.when(usd, rate).when(quote & (source_currency == "VND"), F.lit(1.0)))
        .withColumn("fx_rate_date", F.when(usd, F.lit(settings.rate_date).cast("string")))
        .withColumn("fx_rate_source", F.when(usd, F.lit(settings.rate_source).cast("string")))
        .withColumn("currency", F.when(quote, F.when(source_currency == "PTS", F.lit("PTS")).otherwise(F.lit("VND"))))
        .withColumn("price_unit", F.when(quote, F.when(source_currency == "PTS", F.lit("points")).otherwise(F.lit("currency"))))
        .withColumn("close_price", normalized_close.cast("double"))
        .withColumn("volume", F.when(monetary_volume, F.round(F.col("volume") * rate, 4)).otherwise(F.col("volume")))
        .withColumn("volume_currency", F.when(quote & (F.lower(F.col("source")) == "coingecko"), F.lit("VND")))
    )


def normalize_stream_quotes(events: DataFrame, settings: CurrencySettings) -> DataFrame:
    flat = (
        events.withColumn("payload_json", F.to_json("payload"))
        .withColumn("close_price", F.col("payload.close_price"))
        .withColumn("volume", F.col("payload.volume"))
    )
    normalized = normalize_market_currency(flat, settings)
    return normalized.withColumn(
        "payload", F.col("payload").withField("close_price", F.col("close_price"))
        .withField("volume", F.col("volume")).withField("currency", F.col("currency"))
    )
