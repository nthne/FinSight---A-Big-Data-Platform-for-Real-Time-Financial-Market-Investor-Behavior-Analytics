# Data-Quality Lab: Corrupt Real Market Data, Clean It, Score It

**Owner:** Person C · **Status:** implemented; re-run on 2026-11-30 against the
full Supabase price history exported that day; numbers below are from that run.

The market prices in Supabase are already fairly clean, so a cleaning
pipeline run on them alone shows little. The lab therefore:

1. **exports** the real data (read-only),
2. **corrupts** a known sample of it on purpose with 51 kinds of error and
   writes the ground truth (which line got which error),
3. **cleans** the corrupted feed with Spark, and
4. **scores** every cleaning decision against the ground truth and against
   the original clean data.

The data files stay in `.tmp/lab/` and are not committed (provider data may
not be redistributed).

## How to run

```bash
# 1. Export real prices from Supabase (read-only; key read from .env, never printed)
python -m ingestion.producers.supabase_market_export --output .tmp/lab/clean_market_events.jsonl
# 2. Corrupt them (pure Python, deterministic seed)
python -m spark.jobs.quality_lab.corrupt --clean .tmp/lab/clean_market_events.jsonl --out .tmp/lab/run1
# 3. Clean with Spark and score
python -m spark.jobs.quality_lab.clean --dirty .tmp/lab/run1/dirty.jsonl \
  --reference .tmp/lab/run1/reference.json --out .tmp/lab/out \
  --labels .tmp/lab/run1/labels.jsonl --baseline .tmp/lab/clean_market_events.jsonl \
  --report .tmp/lab/run1/report
```

Tests: `spark/tests/test_quality_lab.py` builds a synthetic feed, applies all
corruption types, cleans it and checks that every type is handled and no
untouched line is touched; it also checks the Spark UUIDv5 against Python's.

## The data

| | |
|---|---|
| Source | Supabase `market_prices` (CoinGecko, Yahoo Finance, Alpha Vantage) |
| Events exported | 513,034 contract-1.0.0 `market_quote` events, 0 skipped (exported 2026-11-30) |
| Size | 203 MB JSON lines |
| Assets | 22 (BTC 250,989, ETH 251,368, GOLD 3,034, 10 VN stocks and 9 US stocks/ETFs 391–408 each) |
| Period | 2025-06-06 → 2026-11-30 02:28 UTC, prices in VND |
| Dirty feed | 513,825 lines; 9,927 corrupted lines + 9 deleted lines; 503,898 lines left untouched |

## The 51 corruption types

Each line-level type is applied to 200 randomly chosen lines (seed
20261123). The *expected* column is what a correct pipeline must do.

| Group | Corruption (expected outcome) |
|---|---|
| Structure | truncated JSON, JSON array instead of object, raw control byte, duplicate key (**reject**); camelCase field names, unknown extra fields, `close_price` outside `payload` (**repair**) |
| Completeness | missing `event_id`, null symbol, empty currency (**repair**); missing price (**reject**); 3 whole trading days deleted for 3 stocks (**flag the gap**) |
| Format | price as text, Vietnamese number `"4.515.679,8096"`, epoch-millisecond time, `dd/MM/yyyy` time, time without zone, `vnd`/`VNĐ`/`đ`/`₫`, `"  btc "`, full-width `ＢＴＣ`, Cyrillic look-alike `ВТС`, zero-width space inside the symbol, `CoinGecko`, `evt-123` as id, schema `1.0`/`v1.0.0` (**repair**); schema `2.0.0` (**reject**) |
| Accuracy | negative, zero, NaN price (**reject**); ×10 spike, BTC price under ETH and vice versa, 12 frozen quotes, 30 quotes ×1000 (wrong unit) (**flag**); +3 % error, rounding (**undetectable** by design) |
| Consistency | high/low swapped (**repair**); close above high, USD price on a VND asset (**reject**) |
| Uniqueness | exact copy, copy arriving 1 h later, same content with a new random id, same id with a 1 % different price (**de-duplicate**) |
| Timeliness | arrives 30 min late, time zone 7 h too early (**flag**); 2 days in the future, 1970, 7 h too late (**reject**); 200 lines moved to the end of the file (**no effect**) |
| Privacy / safety | e-mail address in `provider_symbol`, `<script>` tag (**repair**: redact); 5,000-character field (**reject**) |

## The cleaning pipeline (`spark/jobs/quality_lab/clean.py`)

Every input line ends with exactly one outcome — `CLEAN`, `REPAIRED`,
`FLAGGED`, `REJECTED` or `DEDUPLICATED` — plus the list of repairs, flags or
the rejection code, so nothing disappears silently.

| Stage | What it does | Spark technique |
|---|---|---|
| 1. Structural screen | Malformed JSON, non-objects, duplicate keys → `MALFORMED_JSON`, `DUPLICATE_KEY` | `json_object_keys`, regex count |
| 2. Repair | Lenient parse (every field as text, synonyms accepted), then field-by-field normalisation; each fix adds a code to `repairs` (21 codes) | `from_json` with a lenient schema, `regexp_replace`, `translate` (full-width and Cyrillic maps), `try_cast`, `try_to_timestamp`, `timestamp_millis`, literal `map` look-ups for currency/schema spellings and reference data, UUIDv5 from SHA-1 in pure Spark SQL |
| 3a. Contract and business rules | Person B's `validate_and_normalize`: envelope, payload, OHLC consistency, unknown symbols, de-duplication by `event_id` (earliest arrival wins) | `Window` + `row_number` |
| 3b. Lab rules | Event time > 5 min after arrival (`TIME_IN_FUTURE`), before 2000 (`TIME_TOO_OLD`), currency ≠ the asset's (`CURRENCY_MISMATCH`), same asset/source/time/price under another id (`DUPLICATE_CONTENT`) | `Window` partitioned by content |
| 4. Flags (kept, marked) | Unit/scale error: price > 10× or < 1/10 of the asset's median; centred Hampel filter (10 quotes before + 10 after, robust z > 5 **and** > 10 % from the median); stale price (≥ 8 identical consecutive closes); late arrival (> 10 min) | `percentile_approx`, broadcast join, `collect_list` over row windows, `array_sort`, median/MAD, run-length with cumulative `sum` |
| 5. Daily series | Daily close per asset without flagged prices; days without quotes are forward-filled for ≤ 3 days and labelled `forward_filled`, longer gaps `missing` | `sequence` + `explode` calendar, `last(..., ignorenulls)` |

Stages are separated by `localCheckpoint()`; without it the optimiser works on
a single huge plan and the driver ran out of a 1 GB heap.

## Results (full run, 513,825 lines, 127 s on `local[4]`, 2 GB driver)

| Outcome | Lines |
|---|---:|
| CLEAN | 504,361 |
| REPAIRED | 4,359 |
| FLAGGED | 1,287 |
| REJECTED | 3,021 |
| DEDUPLICATED | 797 |

**Per corruption type:** 46 of the 49 detectable types were handled correctly
on **all** of their lines (rejected, repaired to exactly the original values,
de-duplicated or flagged as expected). The exceptions:

| Corruption | Injected | Correct | Note |
|---|---:|---:|---|
| `DMY_TIME` | 200 | 195 | The 5 others had milliseconds in the source (`17:37:00.823`); `dd/MM/yyyy HH:mm:ss` cannot carry them, so they are lost. Unrecoverable by design of the corruption. |
| `HIGH_LOW_SWAPPED` | 200 | 199 | The other line was already invalid in the source (GOLD 2026-07-26 22:05, close 105,840,801 below low 106,350,397); after swapping high and low back it is correctly rejected. |
| `CONFLICTING_DUPLICATE` | 200 | 197 | The other 3 copies (+1 % price) also broke close ≤ high and were rejected instead of de-duplicated; they still never reach Silver. |
| `SMALL_PRICE_ERROR` (+3 %) | 200 | — | Undetectable by design: 197 pass unnoticed, 3 happened to be flagged. |
| `PRECISION_LOSS` (rounding) | 200 | — | Undetectable by design: 200 pass unnoticed. |

A repair counts as correct only if `event_id`, `asset_symbol`, `event_time`,
`close_price` and `currency` all equal the original clean event.

**Deleted days:** none of the 9 deleted asset-days (AMZN 18–20 May 2026,
GOOGL 12/15/16 Dec 2025, HPG 18–20 Feb 2026) appears as `observed` in the daily
series: 5 are `forward_filled`, 4 are `missing` because, together with the
weekend or holiday next to them, the gap is longer than `max_fill_days = 3`.

**Untouched lines:** of 503,898 lines the lab did not touch, 173 (0.03 %)
were rejected or flagged. Inspection shows these are **real errors in the
provider data**, not false alarms:

| Finding in the real data | Lines | Pipeline outcome |
|---|---:|---|
| BTC and ETH prices stored in **USD instead of VND**, about 26,000× too low (28 on 2026-11-24, 18 on 2026-10-19, 14 on 2026-11-09, 8 on 2026-10-20, 2 on 2026-06-08; e.g. BTC 82,409 and ETH 2,425 on 2026-10-19) | 70 | `PRICE_SCALE_ERROR` |
| GOLD quotes with **close outside high/low** (e.g. 2026-09-06 22:04, close 116,391,602 > high 116,344,794) | 10 | rejected `INVALID_PAYLOAD` |
| GOLD price **frozen** at 116,391,602 from Sunday 2026-09-06 22:34 to Monday 2026-09-07 22:04 (US Labor Day, market closed), plus 4 identical ACB quotes on 2026-11-25 | 86 | `STALE_PRICE` |
| Large real moves (start of the ACB series, VHM, ETH, TSLA) | 7 | `PRICE_OUTLIER` (genuine moves; review) |

The USD rows are growing: 28 of the 70 come from the week added since the first export
(2026-11-23), so the provider's currency conversion should be fixed at the source.

## Tuning that came out of the lab

- The first version used a trailing 20-quote Hampel window with the robust
  z-score alone. On minute-level crypto the MAD is tiny, so 1,862 of 38,795
  genuine quotes in a 40k-line sample (4.8 %) were flagged. Adding the 10 %
  floor (`outlier_min_jump`) and the centred window (`outlier_centered`)
  brought that down to a handful of real large moves (7 in the latest run). Both options are now in
  `spark/lib/preprocessing.py`; the batch default stays trailing
  (`outlier_centered: false`) until Person B decides.
- A trailing Hampel window cannot see a *run* of ×1000 prices (after 10 such
  quotes the median follows them): 70 of 160 unit-error quotes were caught.
  The asset-median scale check catches all 240.
- `"53.337.700"` (Vietnamese thousands without decimals) was first read as an
  invalid number; it is now recognised in quoted strings only. A plain
  `"80.000"` is ambiguous (80 or 80,000); the lab reads it the Vietnamese way
  and the scale check would flag a wrong guess (1,000× off).

## Limits

- `dd/MM/yyyy` and zone-less times are *assumed* to be UTC; a feed that sends
  local Vietnam time (UTC+7) without a zone cannot be told apart from a
  correct one except by the timeliness checks (7 h early → flagged late,
  7 h late → rejected as future).
- Small price errors (a few percent) and rounding cannot be detected from the
  data alone; they would need a second source for the same asset.
- The reference data (currency and provider symbol per asset) is derived
  from the clean export; in production it would come from the `assets`
  table.
