"""Export genuine Supabase market prices to a local JSON-lines file (read-only).

Reuses the reader and event builder of ``supabase_market_replay``: rows are
read with keyset pagination, turned into contract-1.0.0 ``market_quote``
events and validated. Nothing is written to Supabase or sent to the gateway.

The file is the *clean baseline* for the data-quality lab
(``spark/jobs/quality_lab``). Keep it out of git: provider data may not be
redistributed. Supabase stores no arrival time for backfilled history, so
``ingestion_time`` is set to the event time plus ``--arrival-delay`` seconds,
i.e. every baseline event arrives on time.

Usage:
    python -m ingestion.producers.supabase_market_export --output .tmp/lab/clean.jsonl
Credentials come from SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY (environment
or a local .env file) and are never printed.
"""

from __future__ import annotations

import argparse
import json
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.producers.market_producer import EventContract, EventValidationError
from ingestion.producers.supabase_market_replay import (
    HttpJsonClient,
    SupabaseReader,
    parse_iso,
    to_quote_event,
    utc_iso,
)

ROOT = Path(__file__).resolve().parents[2]


def _load_dotenv(path: Path) -> None:
    """Fill missing environment variables from a KEY=VALUE file."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def export(output: Path, *, limit: int, page_size: int, arrival_delay: float) -> dict:
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        raise SystemExit("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required")
    reader = SupabaseReader(HttpJsonClient(url, key))
    assets = reader.assets()
    contract = EventContract(json.loads((ROOT / "data-contracts/events.schema.json").read_text(encoding="utf-8")))

    written, skipped = 0, Counter()
    per_source, per_symbol = Counter(), Counter()
    first = last = None
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_suffix(output.suffix + ".tmp")
    until = utc_iso(datetime.now(UTC))
    with tmp.open("w", encoding="utf-8", newline="\n") as sink:
        for row in reader.iter_prices(since=None, until=until, after=None, page_size=page_size, max_events=limit):
            asset = assets.get(str(row["asset_id"]))
            if asset is None:
                skipped["unknown_asset"] += 1
                continue
            arrived = utc_iso(parse_iso(str(row["timestamp"])) + timedelta(seconds=arrival_delay))
            try:
                event = to_quote_event(row, asset, arrived)
                contract.validate(event)
            except (EventValidationError, ValueError, KeyError, TypeError) as exc:
                skipped[getattr(exc, "code", type(exc).__name__)] += 1
                continue
            sink.write(json.dumps(event, separators=(",", ":"), sort_keys=True) + "\n")
            written += 1
            per_source[event["source"]] += 1
            per_symbol[event["asset_symbol"]] += 1
            first = first or event["event_time"]
            last = event["event_time"]
    tmp.replace(output)
    return {
        "output": str(output),
        "events_written": written,
        "rows_skipped": dict(skipped),
        "per_source": dict(per_source),
        "symbols": len(per_symbol),
        "per_symbol": dict(per_symbol.most_common()),
        "event_time_range": [first, last],
        "bytes": output.stat().st_size,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, default=ROOT / ".tmp/lab/clean_market_events.jsonl")
    parser.add_argument("--limit", type=int, default=1_000_000, help="maximum rows to read")
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--arrival-delay", type=float, default=2.0, help="seconds between event and ingestion time")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    args = parser.parse_args()
    _load_dotenv(args.env_file)
    summary = export(args.output, limit=args.limit, page_size=args.page_size, arrival_delay=args.arrival_delay)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
