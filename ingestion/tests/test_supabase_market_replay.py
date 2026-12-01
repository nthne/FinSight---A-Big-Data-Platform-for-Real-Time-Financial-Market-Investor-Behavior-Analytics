"""Tests for paginated Supabase replay and deterministic event IDs."""
from __future__ import annotations

import json
import unittest
from argparse import Namespace

import pytest

from ingestion.producers import supabase_market_replay
from ingestion.producers.supabase_market_replay import SupabaseReader, to_quote_event
from ingestion.producers.market_producer import EventContract
from pathlib import Path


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


def run_fake_replay(monkeypatch, tmp_path, *, dry_run, previous=None):
    class FakeReader:
        def __init__(self, _client):
            pass

        def assets(self):
            return {"asset-1": {"symbol": "BTC"}}

        def iter_prices(self, **_kwargs):
            yield {
                "price_id": "price-1",
                "asset_id": "asset-1",
                "timestamp": "2026-11-01T00:00:00+00:00",
                "source": "coingecko",
            }

    class FakeHttpClient:
        sent = 0

        def __init__(self, *_args, **_kwargs):
            pass

        def post_gateway(self, _event, _token):
            type(self).sent += 1

    class FakeContract:
        def validate(self, _event):
            pass

    monkeypatch.setenv("SUPABASE_URL", "https://example.invalid")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-key")
    monkeypatch.setenv("INGESTION_GATEWAY_URL", "http://gateway")
    monkeypatch.setenv("INGESTION_GATEWAY_TOKEN", "test-token")
    monkeypatch.setattr(supabase_market_replay, "SupabaseReader", FakeReader)
    monkeypatch.setattr(supabase_market_replay, "HttpJsonClient", FakeHttpClient)
    monkeypatch.setattr(
        supabase_market_replay.EventContract,
        "from_file",
        lambda _path: FakeContract(),
    )
    monkeypatch.setattr(
        supabase_market_replay,
        "to_quote_event",
        lambda *_args: {"event_id": "event-1", "source": "coingecko"},
    )

    resume_file = tmp_path / "state.json"
    if previous is not None:
        resume_file.write_text(json.dumps(previous), encoding="utf-8")
    args = Namespace(
        page_size=10,
        limit=10,
        rate=0,
        dry_run=dry_run,
        resume_file=str(resume_file),
        before_utc=None,
        since_utc=None,
        days=1,
        report_file=None,
    )
    report = supabase_market_replay.run(args)
    return report, json.loads(resume_file.read_text(encoding="utf-8")), FakeHttpClient.sent


def test_dry_run_counts_validation_without_claiming_gateway_acknowledgement(
    monkeypatch, tmp_path
):
    previous = {
        "version": 1,
        "dry_run": True,
        "since": "2026-10-01T00:00:00Z",
        "until": "2026-11-02T00:00:00Z",
        "after": None,
        "acknowledged_total": 5,
        "per_source": {"coingecko": 5},
    }
    report, state, sent = run_fake_replay(
        monkeypatch, tmp_path, dry_run=True, previous=previous
    )

    assert sent == 0
    assert report["mode"] == "validated_only"
    assert report["total_validated"] == 6
    assert report["total_acknowledged"] == 0
    assert report["per_source_processed_total"] == {"coingecko": 6}
    assert state["acknowledged_total"] == 0
    assert state["validated_total"] == 6


def test_real_replay_counts_validated_and_gateway_acknowledged_events(
    monkeypatch, tmp_path
):
    report, state, sent = run_fake_replay(monkeypatch, tmp_path, dry_run=False)

    assert sent == 1
    assert report["mode"] == "gateway_accepted"
    assert report["total_validated"] == 1
    assert report["total_acknowledged"] == 1
    assert state["acknowledged_total"] == 1
    assert state["validated_total"] == 1


if __name__ == "__main__":
    unittest.main()
