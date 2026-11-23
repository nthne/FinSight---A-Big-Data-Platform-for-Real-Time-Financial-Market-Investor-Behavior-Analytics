"""Data-quality lab, step 1: corrupt a clean event file on purpose.

Input: contract-valid ``market_quote`` events, one JSON object per line, sorted
by event time (``ingestion/producers/supabase_market_export.py`` writes them
from the team's Supabase prices).

Output, in ``--out``:
  dirty.jsonl     the corrupted feed (clean lines plus corrupted, duplicated,
                  moved and missing lines)
  labels.jsonl    ground truth: one row per corrupted output line (and per
                  deleted asset-day) with the corruption and the expected
                  handling
  reference.json  the asset catalog (symbol, currency, provider symbols), the
                  same reference data Supabase keeps in market_assets
  summary.json    counts per corruption

Every corrupted line gets exactly one corruption, chosen with a fixed seed, so
a run is reproducible. Expected handling is one of:
  REPAIR        the original values can be restored
  REJECT        unrecoverable; must be rejected with a reason
  DEDUP         an extra copy that must be removed
  FLAG          kept but must be marked suspicious (outlier, stale, late)
  NO_EFFECT     must not change any result (e.g. arrival order)
  UNDETECTABLE  plausible values no rule can tell apart (reported honestly)
"""

from __future__ import annotations

import argparse
import json
import random
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

REPAIR, REJECT, DEDUP, FLAG, NO_EFFECT, UNDETECTABLE = (
    "REPAIR", "REJECT", "DEDUP", "FLAG", "NO_EFFECT", "UNDETECTABLE",
)

FULLWIDTH = {c: chr(ord(c) - ord("A") + 0xFF21) for c in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"}
FULLWIDTH.update({c: chr(ord(c) - ord("0") + 0xFF10) for c in "0123456789"})
# Latin capitals that have a Cyrillic look-alike.
HOMOGLYPHS = {"A": "А", "B": "В", "C": "С", "E": "Е", "H": "Н", "K": "К", "M": "М", "O": "О", "P": "Р", "T": "Т", "X": "Х"}


def dump(event: dict) -> str:
    return json.dumps(event, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}Z"


def _shift(event: dict, field: str, delta: timedelta) -> None:
    event[field] = _iso(_ts(event[field]) + delta)


def vn_number(value: float) -> str:
    """4515679.8096 -> '4.515.679,8096' (Vietnamese thousands and decimal marks)."""
    text = repr(float(value))
    whole, _, frac = text.partition(".")
    groups = []
    while len(whole) > 3:
        groups.insert(0, whole[-3:])
        whole = whole[:-3]
    groups.insert(0, whole)
    out = ".".join(groups)
    return f"{out},{frac}" if frac and frac != "0" else out


@dataclass(frozen=True)
class Meta:
    asset: str
    source: str
    has_ohlc: bool
    has_quote_id: bool
    provider_symbol: str | None
    series_pos: int
    series_len: int


@dataclass(frozen=True)
class Corruption:
    name: str
    group: str
    expected: str
    description: str
    apply: Callable[[dict, random.Random, Meta], list[str]]
    eligible: Callable[[Meta], bool] = lambda m: True


def _payload(event: dict) -> dict:
    return event["payload"]


def _one(fn: Callable[[dict, random.Random, Meta], None]) -> Callable[[dict, random.Random, Meta], list[str]]:
    def run(event: dict, rng: random.Random, meta: Meta) -> list[str]:
        fn(event, rng, meta)
        return [dump(event)]
    return run


def _truncate(e, rng, m):
    text = dump(e)
    return [text[: len(text) // 2]]


def _not_object(e, rng, m):
    return [json.dumps([e["event_id"], _payload(e)["close_price"]])]


def _control_char(e, rng, m):
    return [dump(e).replace(',"event_type"', ',\x01"event_type"', 1)]


def _duplicate_key(e, rng, m):
    other = repr(_payload(e)["close_price"] * 1.5)
    return [dump(e).replace('"payload":{', f'"payload":{{"close_price":{other},', 1)]


def _renamed(e, rng, m):
    e["eventTime"] = e.pop("event_time")
    _payload(e)["closePrice"] = _payload(e).pop("close_price")


def _extra(e, rng, m):
    e["debug"] = True
    _payload(e)["note"] = "manual entry"


def _nested(e, rng, m):
    e["close_price"] = _payload(e).pop("close_price")


def _nan_price(e, rng, m):
    p = _payload(e)["close_price"]
    return [dump(e).replace(f'"close_price":{json.dumps(p)}', '"close_price":NaN', 1)]


def _spike(e, rng, m):
    _payload(e)["close_price"] = _payload(e)["close_price"] * 10


def _wrong_symbol_price(e, rng, m):
    # BTC is ~20x ETH: put the other coin's price level under this symbol.
    p = _payload(e)["close_price"]
    _payload(e)["close_price"] = p / 20 if m.asset == "BTC" else p * 20


def _high_low_swap(e, rng, m):
    p = _payload(e)
    p["high_price"], p["low_price"] = p["low_price"], p["high_price"]


def _currency_mismatch(e, rng, m):
    p = _payload(e)
    p["currency"], p["close_price"] = "USD", round(p["close_price"] / 25_000, 6)
    for f in ("open_price", "high_price", "low_price"):
        if f in p:
            p[f] = round(p[f] / 25_000, 6)


def _dup_exact(e, rng, m):
    return [dump(e), dump(e)]


def _dup_later(e, rng, m):
    original = dump(e)
    _shift(e, "ingestion_time", timedelta(hours=1))
    return [original, dump(e)]


def _dup_new_id(e, rng, m):
    original = dump(e)
    e["event_id"] = str(uuid.UUID(int=rng.getrandbits(128), version=4))
    return [original, dump(e)]


def _dup_conflict(e, rng, m):
    original = dump(e)
    _payload(e)["close_price"] = _payload(e)["close_price"] * 1.01
    _shift(e, "ingestion_time", timedelta(minutes=10))
    return [original, dump(e)]


def _to_fullwidth(s: str) -> str:
    return "".join(FULLWIDTH.get(c, c) for c in s)


def _to_homoglyph(s: str) -> str:
    return "".join(HOMOGLYPHS.get(c, c) for c in s)


def _set(field_path: tuple[str, ...], value_fn):
    def run(e, rng, m):
        target = e
        for key in field_path[:-1]:
            target = target[key]
        target[field_path[-1]] = value_fn(e, rng, m)
    return run


def _drop(field_path: tuple[str, ...]):
    def run(e, rng, m):
        target = e
        for key in field_path[:-1]:
            target = target[key]
        target.pop(field_path[-1], None)
    return run


def _scale_price(factor: float):
    def run(e, rng, m):
        _payload(e)["close_price"] = _payload(e)["close_price"] * factor
    return run


def _ts_text(fmt: Callable[[datetime], object]):
    def run(e, rng, m):
        e["event_time"] = fmt(_ts(e["event_time"]))
    return run


def _shift_field(field: str, delta: timedelta):
    def run(e, rng, m):
        _shift(e, field, delta)
    return run


has_quote_id = lambda m: m.has_quote_id
has_ohlc = lambda m: m.has_ohlc
mid_series = lambda m: 30 <= m.series_pos <= m.series_len - 5

CATALOG: list[Corruption] = [
    # A. structure
    Corruption("TRUNCATED_JSON", "structure", REJECT, "line cut in half", _truncate),
    Corruption("NOT_AN_OBJECT", "structure", REJECT, "a JSON array instead of an object", _not_object),
    Corruption("CONTROL_CHARACTER", "structure", REJECT, "raw control byte between tokens", _control_char),
    Corruption("DUPLICATE_KEY", "structure", REJECT, "close_price appears twice in payload", _duplicate_key),
    Corruption("RENAMED_FIELDS", "structure", REPAIR, "event_time/close_price in camelCase", _one(_renamed)),
    Corruption("EXTRA_FIELDS", "structure", REPAIR, "unknown debug/note fields added", _one(_extra)),
    Corruption("WRONG_NESTING", "structure", REPAIR, "close_price outside payload", _one(_nested)),
    # B. completeness
    Corruption("MISSING_EVENT_ID", "completeness", REPAIR, "event_id removed", _one(_drop(("event_id",))), has_quote_id),
    Corruption("MISSING_CLOSE_PRICE", "completeness", REJECT, "close_price removed", _one(_drop(("payload", "close_price")))),
    Corruption("NULL_SYMBOL", "completeness", REPAIR, "asset_symbol null; provider symbol kept",
               _one(_set(("asset_symbol",), lambda e, r, m: None)), lambda m: m.provider_symbol is not None),
    Corruption("EMPTY_CURRENCY", "completeness", REPAIR, "currency empty string",
               _one(_set(("payload", "currency"), lambda e, r, m: ""))),
    # C. type and format
    Corruption("PRICE_AS_STRING", "format", REPAIR, 'close_price "4515679.8096" as text',
               _one(_set(("payload", "close_price"), lambda e, r, m: repr(e["payload"]["close_price"])))),
    Corruption("VN_NUMBER_FORMAT", "format", REPAIR, 'close_price "4.515.679,8096"',
               _one(_set(("payload", "close_price"), lambda e, r, m: vn_number(e["payload"]["close_price"])))),
    Corruption("EPOCH_MILLIS_TIME", "format", REPAIR, "event_time as epoch milliseconds",
               _one(_ts_text(lambda t: int(t.timestamp() * 1000)))),
    Corruption("DMY_TIME", "format", REPAIR, "event_time as dd/MM/yyyy HH:mm:ss",
               _one(_ts_text(lambda t: t.strftime("%d/%m/%Y %H:%M:%S")))),
    Corruption("NAIVE_TIME", "format", REPAIR, "event_time without a time zone",
               _one(_ts_text(lambda t: _iso(t)[:-1]))),
    Corruption("CURRENCY_VARIANT", "format", REPAIR, "vnd / VNĐ / đ / ₫ instead of VND",
               _one(_set(("payload", "currency"), lambda e, r, m: r.choice(["vnd", "VNĐ", "đ", " VND ", "₫"])))),
    Corruption("SYMBOL_CASE_SPACE", "format", REPAIR, "'  btc ' instead of BTC",
               _one(_set(("asset_symbol",), lambda e, r, m: f"  {e['asset_symbol'].lower()} "))),
    Corruption("FULLWIDTH_SYMBOL", "format", REPAIR, "full-width Unicode letters",
               _one(_set(("asset_symbol",), lambda e, r, m: _to_fullwidth(e["asset_symbol"])))),
    Corruption("HOMOGLYPH_SYMBOL", "format", REPAIR, "Cyrillic look-alike letters",
               _one(_set(("asset_symbol",), lambda e, r, m: _to_homoglyph(e["asset_symbol"]))),
               lambda m: any(c in HOMOGLYPHS for c in m.asset)),
    Corruption("ZERO_WIDTH_SYMBOL", "format", REPAIR, "invisible zero-width space inside the symbol",
               _one(_set(("asset_symbol",), lambda e, r, m: e["asset_symbol"][:1] + "\u200b" + e["asset_symbol"][1:])),
               lambda m: len(m.asset) >= 2),
    Corruption("SOURCE_CASE", "format", REPAIR, "'CoinGecko' instead of coingecko",
               _one(_set(("source",), lambda e, r, m: e["source"].title()))),
    Corruption("BAD_EVENT_ID", "format", REPAIR, "event_id that is not a UUID",
               _one(_set(("event_id",), lambda e, r, m: f"evt-{r.randint(1, 10**9)}")), has_quote_id),
    Corruption("SCHEMA_VERSION_VARIANT", "format", REPAIR, "schema_version 1.0 / v1.0.0",
               _one(_set(("schema_version",), lambda e, r, m: r.choice(["1.0", "v1.0.0", "1"])))),
    Corruption("UNSUPPORTED_SCHEMA", "format", REJECT, "schema_version 2.0.0",
               _one(_set(("schema_version",), lambda e, r, m: "2.0.0"))),
    # D. accuracy
    Corruption("NEGATIVE_PRICE", "accuracy", REJECT, "close_price negated", _one(_scale_price(-1))),
    Corruption("ZERO_PRICE", "accuracy", REJECT, "close_price 0", _one(_scale_price(0))),
    Corruption("NAN_PRICE", "accuracy", REJECT, "close_price NaN", _nan_price),
    Corruption("PRICE_SPIKE", "accuracy", FLAG, "close_price x10 at one point", _one(_spike), mid_series),
    Corruption("WRONG_SYMBOL_PRICE", "accuracy", FLAG, "the other coin's price under BTC/ETH",
               _one(_wrong_symbol_price), lambda m: m.asset in ("BTC", "ETH") and mid_series(m)),
    Corruption("SMALL_PRICE_ERROR", "accuracy", UNDETECTABLE, "close_price +3%", _one(_scale_price(1.03))),
    Corruption("PRECISION_LOSS", "accuracy", UNDETECTABLE, "close_price rounded to an integer",
               _one(_set(("payload", "close_price"), lambda e, r, m: float(round(e["payload"]["close_price"]))))),
    # E. consistency
    Corruption("HIGH_LOW_SWAPPED", "consistency", REPAIR, "high and low exchanged", _one(_high_low_swap),
               lambda m: m.has_ohlc),
    Corruption("CLOSE_ABOVE_HIGH", "consistency", REJECT, "close 10% above high",
               _one(_set(("payload", "close_price"), lambda e, r, m: e["payload"]["high_price"] * 1.1)), has_ohlc),
    Corruption("CURRENCY_MISMATCH", "consistency", REJECT, "price in USD on a VND asset", _one(_currency_mismatch)),
    # F. uniqueness (the label is on the extra copy)
    Corruption("EXACT_DUPLICATE", "uniqueness", DEDUP, "same line twice", _dup_exact),
    Corruption("DUPLICATE_LATER_ARRIVAL", "uniqueness", DEDUP, "copy arriving 1 hour later", _dup_later),
    Corruption("DUPLICATE_NEW_ID", "uniqueness", DEDUP, "same content, new random event_id", _dup_new_id),
    Corruption("CONFLICTING_DUPLICATE", "uniqueness", DEDUP, "same event_id, price +1%", _dup_conflict),
    # G. timeliness
    Corruption("LATE_ARRIVAL", "timeliness", FLAG, "arrives 30 minutes after the event",
               _one(_shift_field("ingestion_time", timedelta(minutes=30)))),
    Corruption("FUTURE_TIME", "timeliness", REJECT, "event_time 2 days ahead",
               _one(_shift_field("event_time", timedelta(days=2)))),
    Corruption("ANCIENT_TIME", "timeliness", REJECT, "event_time in 1970",
               _one(_set(("event_time",), lambda e, r, m: "1970-01-01T00:00:00.000Z"))),
    Corruption("TIMEZONE_SHIFT_BACK", "timeliness", FLAG, "local time written as UTC: 7 h too early",
               _one(_shift_field("event_time", timedelta(hours=-7)))),
    Corruption("TIMEZONE_SHIFT_FORWARD", "timeliness", REJECT, "7 h too late, i.e. in the future",
               _one(_shift_field("event_time", timedelta(hours=7)))),
    # H. privacy and safety
    Corruption("PII_IN_FIELD", "privacy", REPAIR, "an e-mail address in provider_symbol",
               _one(_set(("payload", "provider_symbol"), lambda e, r, m: "nguyen.van.a@gmail.com"))),
    Corruption("SCRIPT_IN_FIELD", "privacy", REPAIR, "<script> tag in provider_symbol",
               _one(_set(("payload", "provider_symbol"), lambda e, r, m: "<script>alert(1)</script>"))),
    Corruption("OVERSIZED_FIELD", "privacy", REJECT, "5,000-character provider_symbol",
               _one(_set(("payload", "provider_symbol"), lambda e, r, m: "X" * 5000))),
]
RUN_CORRUPTIONS = {
    # name: (group, expected, description, run length)
    "FLATLINE_RUN": ("accuracy", FLAG, "price frozen for 12 consecutive quotes", 12),
    "UNIT_ERROR_RUN": ("accuracy", FLAG, "30 consecutive quotes x1000 (wrong unit)", 30),
}
DATASET_CORRUPTIONS = {
    "GAP_DAYS": ("completeness", FLAG, "3 consecutive days deleted for a stock"),
    "OUT_OF_ORDER": ("timeliness", NO_EFFECT, "a block of lines moved to the end of the file"),
}


def build_reference(lines: list[str]) -> dict:
    currencies: dict[str, Counter] = defaultdict(Counter)
    providers: dict[str, set] = defaultdict(set)
    for line in lines:
        e = json.loads(line)
        currencies[e["asset_symbol"]][e["payload"]["currency"]] += 1
        if e["payload"].get("provider_symbol"):
            providers[e["asset_symbol"]].add(e["payload"]["provider_symbol"])
    return {
        symbol: {"currency": counts.most_common(1)[0][0], "provider_symbols": sorted(providers[symbol])}
        for symbol, counts in sorted(currencies.items())
    }


def corrupt(clean_path: Path, out_dir: Path, *, per_type: int, runs: int, seed: int) -> dict:
    rng = random.Random(seed)
    lines = clean_path.read_text(encoding="utf-8").splitlines()
    reference = build_reference(lines)
    provider_owner = Counter(p for info in reference.values() for p in info["provider_symbols"])

    series: dict[tuple[str, str], list[int]] = defaultdict(list)
    metas: list[Meta] = []
    raw_meta = []
    for i, line in enumerate(lines):
        e = json.loads(line)
        key = (e["asset_symbol"], e["source"])
        series[key].append(i)
        p = e["payload"]
        provider = p.get("provider_symbol")
        raw_meta.append((key, "high_price" in p and "low_price" in p, "quote_id" in p,
                         provider if provider and provider_owner[provider] == 1 else None, len(series[key]) - 1))
    for key, has_ohlc_, has_qid, provider, pos in raw_meta:
        metas.append(Meta(key[0], key[1], has_ohlc_, has_qid, provider, pos, len(series[key])))

    used: set[int] = set()
    plan: dict[int, tuple[str, list[str]]] = {}
    labels_for: dict[int, list[tuple[str, str]]] = {}

    def pick(eligible: Callable[[Meta], bool], count: int) -> list[int]:
        pool = [i for i, m in enumerate(metas) if i not in used and eligible(m)]
        chosen = rng.sample(pool, min(count, len(pool)))
        used.update(chosen)
        return chosen

    for c in CATALOG:
        for i in pick(c.eligible, per_type):
            event = json.loads(lines[i])
            produced = c.apply(event, rng, metas[i])
            plan[i] = (c.name, produced)
            labelled = [(c.name, c.expected)] if len(produced) == 1 else [("CLEAN", "CLEAN"), (c.name, c.expected)]
            labels_for[i] = labelled

    run_lines: dict[int, tuple[str, str]] = {}
    for name, (_group, expected, _description, length) in RUN_CORRUPTIONS.items():
        candidates = [k for k, idx in series.items() if len(idx) > length + 60]
        for _ in range(runs):
            key = rng.choice(candidates)
            idx = series[key]
            for _attempt in range(50):
                start = rng.randrange(30, len(idx) - length - 5)
                window = idx[start: start + length]
                if not used.intersection(window):
                    break
            else:
                continue
            used.update(window)
            first_price = json.loads(lines[window[0]])["payload"]["close_price"]
            for pos, i in enumerate(window):
                event = json.loads(lines[i])
                if name == "FLATLINE_RUN":
                    if pos == 0:
                        continue  # the first quote of the run is genuine
                    event["payload"]["close_price"] = first_price
                    for f in ("open_price", "high_price", "low_price"):
                        event["payload"].pop(f, None)
                else:
                    event["payload"]["close_price"] = event["payload"]["close_price"] * 1000
                    for f in ("open_price", "high_price", "low_price"):
                        if f in event["payload"]:
                            event["payload"][f] = event["payload"][f] * 1000
                plan[i] = (name, [dump(event)])
                run_lines[i] = (name, expected)

    # Dataset level: delete every quote of 3 consecutive days of a few stock series.
    deleted_days: list[dict] = []
    deleted: set[int] = set()
    daily_series = [k for k, idx in series.items() if k[1] == "yahoo" and len(idx) > 100]
    for key in rng.sample(daily_series, min(3, len(daily_series))):
        by_day: dict[str, list[int]] = defaultdict(list)
        for i in series[key]:
            by_day[json.loads(lines[i])["event_time"][:10]].append(i)
        days = sorted(by_day)
        for _attempt in range(50):
            start = rng.randrange(20, len(days) - 25)
            window = [i for day in days[start: start + 3] for i in by_day[day]]
            if not used.intersection(window):
                break
        else:
            continue
        used.update(window)
        for i in window:
            e = json.loads(lines[i])
            deleted.add(i)
            deleted_days.append({"asset_symbol": key[0], "event_date": e["event_time"][:10], "event_id": e["event_id"]})

    # Dataset level: move a block of clean lines to the end of the file.
    block_start = rng.randrange(1000, len(lines) - 1500)
    moved = [i for i in range(block_start, block_start + 200) if i not in used]
    used.update(moved)

    out_dir.mkdir(parents=True, exist_ok=True)
    counts: Counter = Counter()
    with (out_dir / "dirty.jsonl").open("w", encoding="utf-8", newline="\n") as dirty, \
            (out_dir / "labels.jsonl").open("w", encoding="utf-8", newline="\n") as labels:
        n = 0

        def emit(text: str, label: tuple[str, str] | None, original_id: str) -> None:
            nonlocal n
            dirty.write(text.replace("\n", " ") + "\n")
            if label and label[0] != "CLEAN":
                labels.write(json.dumps({"line": n, "corruption": label[0], "expected": label[1],
                                         "event_id": original_id}) + "\n")
                counts[label[0]] += 1
            n += 1

        moved_set = set(moved)
        for i, line in enumerate(lines):
            if i in deleted or i in moved_set:
                continue
            original_id = json.loads(line)["event_id"] if i in plan else ""
            if i in plan:
                name, produced = plan[i]
                tags = labels_for.get(i) or [run_lines[i]]
                for text, tag in zip(produced, tags, strict=True):
                    emit(text, tag, original_id)
            else:
                emit(line, None, "")
        for i in moved:
            emit(lines[i], ("OUT_OF_ORDER", NO_EFFECT), json.loads(lines[i])["event_id"])
        for day in deleted_days:
            labels.write(json.dumps({"line": None, "corruption": "GAP_DAYS", "expected": FLAG, **day}) + "\n")
        counts["GAP_DAYS"] = len({(d["asset_symbol"], d["event_date"]) for d in deleted_days})
        total_lines = n

    catalog = [
        {"name": c.name, "group": c.group, "expected": c.expected, "description": c.description} for c in CATALOG
    ] + [
        {"name": k, "group": g, "expected": x, "description": d} for k, (g, x, d, _) in RUN_CORRUPTIONS.items()
    ] + [
        {"name": k, "group": g, "expected": x, "description": d} for k, (g, x, d) in DATASET_CORRUPTIONS.items()
    ]
    summary = {
        "clean_input_lines": len(lines),
        "dirty_output_lines": total_lines,
        "corrupted_lines": sum(v for k, v in counts.items() if k != "GAP_DAYS"),
        "deleted_lines": len(deleted),
        "corruption_types": len(catalog),
        "seed": seed,
        "per_corruption": dict(sorted(counts.items())),
        "catalog": catalog,
    }
    (out_dir / "reference.json").write_text(json.dumps(reference, indent=2, ensure_ascii=False), encoding="utf-8")
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clean", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--per-type", type=int, default=200, help="lines per line-level corruption")
    parser.add_argument("--runs", type=int, default=8, help="runs per run-level corruption")
    parser.add_argument("--seed", type=int, default=20261123)
    args = parser.parse_args()
    summary = corrupt(args.clean, args.out, per_type=args.per_type, runs=args.runs, seed=args.seed)
    print(json.dumps({k: v for k, v in summary.items() if k != "catalog"}, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
