"""Tests for paginated Supabase replay and deterministic event IDs."""
from __future__ import annotations

import argparse
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ingestion.producers.market_producer import EventContract
from ingestion.producers.supabase_market_replay import (
    LEGACY_SOURCES,
    SOURCES,
    SupabaseReader,
    run,
    to_quote_event,
)


class FakeClient:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def select(self, table, params):
        self.calls.append((table, params))
        return next(self.pages)


class SupabaseReplayTests(unittest.TestCase):
    def test_keyset_pagination(self):
        first = {"timestamp": "2026-11-01T00:00:00+00:00", "price_id": "00000000-0000-4000-8000-000000000001"}
        second = {"timestamp": "2026-11-01T00:00:00+00:00", "price_id": "00000000-0000-4000-8000-000000000002"}
        client = FakeClient([[first, second], []])
        items = list(SupabaseReader(client).iter_prices(
            since="2026-10-01T00:00:00Z",
            until="2026-11-02T00:00:00Z",
            after=None, page_size=2, max_events=10,
        ))
        self.assertEqual(len(items), 2)
        query = dict(client.calls[1][1])
        self.assertIn(second["price_id"], query["or"])
        self.assertIn("coingecko", dict(client.calls[0][1])["source"])
        self.assertIn("kbs", dict(client.calls[0][1])["source"])

    def test_legacy_source_set_stays_frozen(self):
        with tempfile.TemporaryDirectory() as folder:
            legacy = Path(folder) / "legacy.json"
            legacy.write_text(json.dumps({
                "version": 1, "dry_run": True, "since": None, "until": "2026-11-02T00:00:00Z",
                "after": ["2026-11-01T00:00:00Z", "00000000-0000-4000-8000-000000000001"],
                "acknowledged_total": 1, "per_source": {"coingecko": 1},
            }), encoding="utf-8")
            args = argparse.Namespace(
                page_size=2, limit=10, rate=0, dry_run=True,
                before_utc="2026-11-02T00:00:00Z", since_utc=None, days=0, report_file=None,
            )
            fixture = {"SUPABASE_URL": "http://localhost", "SUPABASE_SERVICE_ROLE_KEY": "fixture"}
            with patch.dict("os.environ", fixture), patch(
                "ingestion.producers.supabase_market_replay.SupabaseReader"
            ) as reader:
                reader.return_value.iter_prices.return_value = []
                args.resume_file = str(legacy)
                self.assertEqual(run(args)["sources"], list(LEGACY_SOURCES))
                self.assertEqual(reader.return_value.iter_prices.call_args.kwargs["sources"], LEGACY_SOURCES)
                args.resume_file = str(Path(folder) / "new.json")
                self.assertEqual(run(args)["sources"], list(SOURCES))
                self.assertEqual(reader.return_value.iter_prices.call_args.kwargs["sources"], SOURCES)

    def test_kbs_price_stays_in_points(self):
        row = {
            "price_id": "f63d5b50-95a1-4428-8a74-727c01dc6711",
            "source": "kbs",
            "timestamp": "2026-11-01T02:00:00+00:00",
            "close_price": "1678.25",
        }
        asset = {"symbol": "VNINDEX", "currency": "PTS", "provider_symbol": "VNINDEX"}
        event = to_quote_event(row, asset, "2026-11-09T02:00:00Z")
        self.assertEqual(event["payload"]["currency"], "PTS")
        self.assertEqual(event["payload"]["close_price"], 1678.25)
        EventContract.from_file(Path(__file__).resolve().parents[2] / "data-contracts/events.schema.json").validate(event)
        with self.assertRaisesRegex(ValueError, "PTS"):
            to_quote_event(row, {**asset, "currency": "VND"}, "2026-11-09T02:00:00Z")

    def test_event_schema_and_stable_id(self):
        row = {
            "price_id": "f63d5b50-95a1-4428-8a74-727c01dc6711",
            "asset_id": "a",
            "source": "coingecko",
            "timestamp": "2026-11-01T02:00:00+00:00",
            "close_price": "2500000.25",
            "open_price": None,
            "high_price": None,
            "low_price": None,
            "volume": "120",
        }
        asset = {"symbol": "BTC", "currency": "VND", "provider_symbol": "bitcoin"}
        first = to_quote_event(row, asset, "2026-11-09T02:00:00Z")
        second = to_quote_event(row, asset, "2026-11-09T02:00:05Z")
        self.assertEqual(first["event_id"], second["event_id"])
        self.assertEqual(first["source"], "coingecko")
        self.assertEqual(first["payload"]["quote_id"], row["price_id"])
        EventContract.from_file(Path(__file__).resolve().parents[2] / "data-contracts/events.schema.json").validate(first)


if __name__ == "__main__":
    unittest.main()
