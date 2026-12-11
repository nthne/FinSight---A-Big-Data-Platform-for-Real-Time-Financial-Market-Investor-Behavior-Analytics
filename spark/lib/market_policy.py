"""Exclude synthetic market quotes from active analytics, including replay."""

from pyspark.sql import DataFrame, functions as F

SYNTHETIC_SOURCES = ("simulation", "simulated_index", "mock", "seed", "synthetic")


def real_market_events(frame: DataFrame) -> DataFrame:
    synthetic = (F.col("event_type") == "market_quote") & (
        F.lower(F.col("source")).isin(*SYNTHETIC_SOURCES) | (F.upper(F.col("asset_symbol")) == "VNRE")
    )
    test_fixture = F.lower(F.col("source")).isin("streaming-smoke", "fixture") | F.col("event_id").isin(
        "2111b428-f232-5322-99a2-7821d283a385",  # data-contracts/fixtures/valid-market-quote.json
    )
    return frame.filter(~F.coalesce(synthetic | test_fixture, F.lit(False)))
