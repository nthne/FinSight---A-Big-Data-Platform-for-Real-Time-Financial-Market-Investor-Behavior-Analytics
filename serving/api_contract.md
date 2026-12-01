# FinSight Analytics Serving Contract (v1 draft)

**Owner:** Person C (streaming and serving)
**Readers:** Person D (dashboard), Person B (batch writes into the same views), Person A (event producers)
**Status:** aligned with event contract `1.0.0` (`data-contracts/events.schema.json`, frozen by Person A on 2026-10-16). The MongoDB side and the HTTP routes are implemented; `tests/integration/test_analytics_api.py` runs them through `vite dev` against MongoDB.

## 1. Data flow

```text
gateway ──► Kafka ──► Spark Structured Streaming (speed, provisional) ──┐
                                                           ├──► MongoDB serving collections ──► /api/analytics/* ──► React
             bronze Parquet ──► Spark batch (versioned) ─────────────────┘          (active publication manifest decides which version is served)
```

## 2. Serving collections

Created by `python -m serving.mongo_setup` (or `mongosh serving/mongo_schema.js`); definitions live in `serving/mongo_schema.json`.

| Collection | Written by | `_id` | Purpose |
| --- | --- | --- | --- |
| `asset_time_series_summary` | C (speed), B (batch) | `<layer>\|mkt\|<SYMBOL>\|<granularity>\|<window_start>` | OHLC of `close_price`, moving average, rolling volatility per window; `volume` is the last provider-reported volume in the window (cumulative session or 24-hour volume, never summed) |
| `latest_market_metrics` | C | `<SYMBOL>` | Latest quote per asset; never overwritten by an older quote |
| `user_activity_windows` | C (speed), B (batch) | `<layer>\|usr\|<user_id>\|<granularity>\|<window_start>` | Trading/behaviour activity per user and window (executed trades only) |
| `user_sessions` | C | `speed\|ses\|<user_id>\|<session_start>` | Activity sessions (15-minute inactivity gap) |
| `portfolio_risk_views` | B | defined by B | Drawdown, concentration, risk per user |
| `investor_behavior_segments` | B | defined by B | KMeans segment per user |
| `batch_asset_time_series` | B | `batch\|<publication_id>\|<series_key>` | Versioned market windows, invisible until the active publication changes |
| `batch_user_activity` | B | `batch\|<publication_id>\|<series_key>` | Versioned activity windows, invisible until the active publication changes |
| `batch_portfolio_risk_views` | B | `<user_id>\|<publication_id>` | Versioned risk views |
| `batch_investor_behavior_segments` | B | `<user_id>\|<publication_id>` | Versioned segment views |
| `batch_publication_state` | B writes, API reads | `control` | Lease/fencing state and the single active-publication manifest |
| `pipeline_quality_metrics` | C, A, B | `<kind>\|<query>\|<run_id>\|<batch_id>` | Stream progress, gate counters, sink counters |
| `lambda_state` | Legacy batch publisher / compatibility fallback | `<dataset>` | Legacy per-dataset cutoff; new publishers do not update it |
| `stream_state` | C | `lateness\|<query>\|<run_id>\|<group>` | Internal: late-event high-water marks |

Key rules (implemented in `serving/keys.py`, checked by `serving/tests/test_keys.py`):

- Timestamps in keys are UTC, second precision, `Z` suffix: `2026-10-05T10:00:00Z`.
- Symbols are the contract's canonical `asset_symbol` (`^[A-Z0-9][A-Z0-9._=-]{0,31}$`, so never `|`).
- `user_id` is the event's pseudonymous id `usr_<64 hex>`; the validators of `user_activity_windows` and `user_sessions` reject anything else, so a raw Supabase id cannot be stored.
- `granularity` labels: `1m`, `5m_rolling` (5-minute window sliding every minute) for markets; `5m` for user activity. The batch layer adds e.g. `1d` with the same format.
- Speed-layer keys never contain batch ids, retry counters or wall-clock time, so streaming retries overwrite the same document. New batch-view IDs also contain a unique publication ID, so concurrent or retried publication attempts cannot overwrite one another.

Every window document contains at least `series_key`, `layer` (`batch` | `speed`), `provisional` (true for speed), `window_start`, `window_end`, `computed_at`, `run_id`, `batch_id`, `query_name`, `first_computed_at` and `data_freshness_seconds` (= `computed_at - last_event_time`). The validators in `mongo_schema.json` enforce the required subset.

## 3. Lambda reconciliation (batch replaces speed)

The original per-dataset cutoff reconciliation remains available for legacy data in `serving/lambda_reconciliation.py`. New batch publications use a versioned commit protocol:

1. The publisher atomically acquires a lease in `batch_publication_state` with a random acquisition token and increasing fencing counter. It renews only while that same token/counter still owns an unexpired lease.
2. Each output is written to a collection dedicated to batch data and tagged with that acquisition's `publication_id`. These documents are not queried by readers yet. The publisher verifies the accepted write count and stored document count for each output collection.
3. After market, activity, risk, segment, cutoff metadata, and publication metrics have been prepared, one atomic update to the same control document checks the current token, fencing counter, valid lease, and run ordering, then switches `active_publication`. All dataset cutoffs live in that manifest.
4. Readers use one manifest snapshot: they query only batch documents whose `publication_id` matches it and with `window_end <=` the manifest cutoff, plus speed documents with `window_end >` that cutoff. Risk and segment reads also match the active publication ID. A crash or failed stage leaves the previous manifest active, so partial output stays invisible.
5. If no active manifest exists, the API falls back to the legacy `lambda_state` cutoffs and shared batch/speed collections. Existing documents are retained; they are not automatically deleted.

Because both ownership and active-version changes are conditional updates on one MongoDB document, an expired or superseded publisher cannot renew, release, or activate its publication. Publication writes themselves may finish after lease loss, but they are isolated under the old token and cannot become reader-visible.

The publisher's stored-document count check detects missing or duplicate writes within a version, but it does not independently recompute the expected source-window set in MongoDB. Data completeness still depends on the Spark aggregation and cutoff logic. The old `prune_superseded_speed` helper applies only to legacy shared collections.

### Publication deployment and migration

1. Apply `serving/mongo_schema.json` first (`python -m serving.mongo_setup` or `mongosh serving/mongo_schema.js`) to create the new versioned collections and control collection. The schema setup is additive; existing serving collections and documents are not rewritten.
2. Deploy the API reader change before starting the new publisher. Until the first new publication commits, it continues reading the legacy cutoff/data path.
3. Pause the scheduled batch job and any ad-hoc legacy publisher while replacing the publisher image/code. The legacy lock in `lambda_state` and the new fenced lock are separate, so old and new publishers must not run concurrently during this cutover.
4. Resume the updated publisher and verify the active publication ID, all dataset cutoffs, and batch outputs through the API/metrics endpoint. The old API remains able to serve its last legacy view during a rolling API deployment; the new API switches only after the new manifest is committed.
5. Keep legacy documents and versioned publications during the rollback window. No automatic migration or deletion is performed.

### Rollback to the legacy publisher

The versioned publisher does not update the legacy shared collections or `lambda_state`. After a versioned publication has committed, an older API reader can still start, but it may serve the last legacy publication and its old cutoffs. That is a stale-data fallback, not a current rollback.

To roll back safely:

1. Pause the versioned CronJob and all ad-hoc publishers. Confirm no publication process is still running; if its owner cannot release the lease, wait until its lease expires.
2. Keep the versioned reader deployed while restoring the legacy publisher. Run the legacy publisher once to repopulate the shared batch collections and `lambda_state`.
3. Verify that every required legacy dataset and cutoff is present and that the legacy API returns the expected windows and views.
4. Only then deploy or route traffic to the legacy reader and resume the legacy schedule. Do not run both publishers during this transition; their locks do not coordinate.
5. Leave the versioned collections and active manifest intact. They are needed to return to the versioned reader and do not interfere with the legacy reader.

If the legacy publisher cannot be run, rolling back the reader will expose stale legacy data. In that case, keep the versioned reader or explicitly accept that stale view until the legacy data can be republished.

### Version retention

No automatic deletion is implemented. The current schema stores only the active manifest; versioned documents' `computed_at` is the source run's completion time, not a reliable publication/commit time. Therefore the safe current policy is to retain all versioned documents indefinitely. Do not infer age or successful-publication order from `computed_at`, and do not use TTL indexes.

A bounded policy requires durable publication history with a commit timestamp. Once that exists, retain the active publication and every committed publication from the prior 30 days (the minimum rollback window); delete only older inactive IDs, after confirming no lease holder is still writing them. The active ID must be excluded from deletion regardless of age. Until that history exists, storage growth is preferable to deleting a version that may still be needed.

Why batch wins: the speed layer drops events that arrive later than the watermark (see `docs/evidence/streaming-semantics.md`); the batch layer reads them from bronze, so its windows are complete.

## 4. HTTP API (Task 9)

One TanStack Start server route, `src/routes/api/analytics.$.ts`, dispatches every `GET /api/analytics/*` request to `handleAnalyticsRequest` in `src/lib/analytics.server.ts` (framework-independent). Authentication lives in `src/lib/analytics-auth.server.ts`, the MongoDB client in `src/lib/mongo.server.ts`, and `src/lib/analytics.ts` is the typed browser client for the dashboard. Responses are JSON, timestamps are ISO-8601 UTC, and every response carries `cache-control: private, no-store`.

Server-only configuration: `SUPABASE_URL`, `SUPABASE_PUBLISHABLE_KEY` (token verification), `ANALYTICS_USER_SALT` (user pseudonym, `/me` routes), `MONGO_URI` (Secret; a user with the `read` role is enough) and `MONGO_DATABASE` (default `finsight`). The API client forces `readPreference=primary`, even if the URI requests secondary reads, so the active manifest and its versioned documents are read from the same primary.

### 4.1 Authentication and authorization

- Every route requires `Authorization: Bearer <Supabase access token>`, verified the same way as `src/integrations/supabase/auth-middleware.ts` (`supabase.auth.getClaims`).
- User-level routes (`/me/...`) take **no user id parameter**. The server derives
  `user_id = "usr_" + sha256(ANALYTICS_USER_SALT + ":" + sub).hex()`
  — the same function the producers use (`pseudonymizeUserId` in `ingestion/producers/app_event_producer.ts`, `serving.keys.pseudonymize_user_id` in Python) — and always filters by it, so a user can only read their own analytics.
- `ANALYTICS_USER_SALT` is the server-only secret already shared with the ingestion gateway (`.env.example`, Kubernetes Secret), never a `VITE_` variable.
- `/pipeline/health` is admin-only: the server calls `public.has_role(sub, 'admin')` with the caller's token and returns 403 `FORBIDDEN` otherwise.

### 4.2 Response envelope

```json
{
  "data": {},
  "meta": {
    "generated_at": "2026-10-12T08:00:05Z",
    "source": {
      "collection": "asset_time_series_summary",
      "layers": ["batch", "speed"],
      "batch_cutoff": "2026-10-12T07:00:00Z"
    },
    "freshness": {
      "computed_at": "2026-10-12T08:00:01Z",
      "last_event_time": "2026-10-12T07:59:58Z",
      "age_seconds": 7.0,
      "stale": false,
      "stale_after_seconds": 120
    },
    "disclaimer": "Educational analytics on simulated trading. Not investment advice."
  }
}
```

Errors use `{ "error": { "code": "UNAUTHORIZED", "message": "..." } }`: 400 `INVALID_PARAMETER`, 401 `UNAUTHORIZED` (missing, invalid or expired token; checked before the route is resolved, so anonymous callers cannot enumerate routes), 403 `FORBIDDEN`, 404 `NOT_FOUND`, 503 `SERVING_UNAVAILABLE` / `AUTH_UNAVAILABLE` (store or configuration missing) and 500 `INTERNAL`. No stack traces. An unknown symbol returns `200` with empty data.

`stale` is computed at request time: `now - last_event_time > stale_after_seconds`. Defaults: 120 s for latest quotes, 300 s for speed windows and pipeline progress, 26 h for batch views and finalized sessions. A missing timestamp counts as stale, and `freshness` is `null` when there is no data. A stale value is returned with `stale: true` and must be shown as stale, never as current.

### 4.3 Routes

| Route | Query parameters | Source | `data` |
| --- | --- | --- | --- |
| `GET /api/analytics/market/latest` | `symbols` (comma list, max 50; default all) | `latest_market_metrics` | `[{ asset_symbol, last_price, currency, source, last_event_time, quote_age_seconds, stale, window_return_pct }]` |
| `GET /api/analytics/market/series` | `symbol` (required), `granularity` (`1m` \| `5m_rolling` \| `1d`, default `1m`), `from`, `to` (on `window_start`), `limit` (≤ 1000, default 200; the most recent windows, ascending) | `asset_time_series_summary` + `batch_asset_time_series` + active manifest (or legacy `lambda_state`) | `{ asset_symbol, granularity, points: [{ window_start, window_end, open, high, low, close, avg_price, price_stddev, volatility_pct, return_pct, volume, quote_count, layer, provisional }] }` |
| `GET /api/analytics/me/activity` | `granularity` (`5m` \| `1d`, default `5m`), `limit` (≤ 288, default 48) | `user_activity_windows` + `batch_user_activity` + active manifest (or legacy `lambda_state`) | `{ points: [{ window_start, window_end, trade_count, buy_count, sell_count, action_count, turnover, fees, distinct_assets, buy_ratio, overtrading_signal, layer, provisional }] }` |
| `GET /api/analytics/me/sessions` | `limit` (≤ 50, default 20) | `user_sessions` | `[{ session_start, session_end, session_seconds, event_count, trade_count, distinct_assets }]` |
| `GET /api/analytics/me/risk` | — | `batch_portfolio_risk_views` (active version; legacy `portfolio_risk_views` before first commit) | B's risk document, plus `computed_at`, `run_id`, `source_window` |
| `GET /api/analytics/me/segment` | — | `batch_investor_behavior_segments` (active version; legacy `investor_behavior_segments` before first commit) | `{ segment_id, segment_label, features, model_version, computed_at }` |
| `GET /api/analytics/pipeline/health` (admin) | — | `pipeline_quality_metrics`, active manifest (or legacy `lambda_state`) | `{ queries: [{ query_name, batch_id, timestamp, input_rows_per_second, processed_rows_per_second, watermark, rows_dropped_by_watermark, state_rows_total }], gate: { window_hours: 24, batches, invalid, too_late, by_error_code }, lambda: [{ dataset, batch_cutoff, batch_run_id }] }` |

`overtrading_signal` and segments are educational heuristics; the UI must label them that way (spec section 6.4).

## 5. What other workstreams need to match

**Person A (producers):** the speed layer consumes event contract `1.0.0` unchanged. `spark/lib/envelope.py` re-checks the rules its windows and keys depend on, and `spark/tests/test_contract_alignment.py` proves that the contract's fixtures are classified like the gateway classifies them:

- `event_type` ∈ `market_quote`, `trade_executed`, `user_action`, `portfolio_snapshot`; `schema_version` must be exactly `1.0.0` (anything else → `UNSUPPORTED_SCHEMA_VERSION`, per the compatibility policy).
- `event_id` is a UUID; `event_time` / `ingestion_time` are RFC 3339 with an explicit zone. `event_time` may be at most 5 minutes after `ingestion_time` (`MAX_FUTURE_SKEW_SECONDS`, a speed-layer-only guard that protects the watermark).
- Market prices come from `payload.close_price`; trades use `quantity`, `price`, `fee`, signed `total`, and only `status = executed` (or absent) counts as a trade.
- `user_id` must match `^usr_[a-f0-9]{64}$`. `KNOWN_ASSET_SYMBOLS` enables `UNKNOWN_SYMBOL`. The current Kubernetes gateway list has five symbols, while the Spark speed and batch configurations have 22; the gateway therefore rejects symbols outside its five. The official universe must be selected and aligned before claiming end-to-end coverage for all 22.
- Invalid events go to `<DIAGNOSTICS_ROOT>/dead_letter/` with one of the error codes in `spark/lib/envelope.py`. The gateway already rejects them before Kafka, so this path only catches producer bugs.

**Person B (batch):** publish through `spark.jobs.serving.batch_views`. It writes the `batch_*` versioned collections with one unique acquisition ID and makes them visible only by atomically updating `batch_publication_state.control.active_publication`. All dataset cutoffs and risk/segment views are selected from that same manifest. Do not write new batch results into the shared speed collections or advance `lambda_state`; those collections remain the compatibility path for older data.

**Person D (platform/UI):** use `fetchAnalytics` from `src/lib/analytics.ts` with the user's Supabase access token, show `meta.freshness.stale` and `provisional` points as such, and keep `meta.disclaimer` visible. The API uses the official `mongodb` driver and the current deployment path is a Node server in Kubernetes (`containers/app/Dockerfile`, `deploy/k8s/app.yaml`). The Cloudflare Worker path is not validated for this MongoDB TCP access pattern and is not the deployment target. Container build and cluster deployment remain runtime verification tasks.

## 6. Open decisions

1. Supported-symbol universe: the gateway currently allows five symbols while Spark speed and batch allow 22. Choose the official list and align the gateway, Spark configuration, and contract tests before claiming full-universe ingestion.
2. Kubernetes runtime validation: the Node API, Spark workloads, and service manifests are present, but a rollout and restart/replay test on a configured cluster remain pending. The local Docker evidence exercised Kafka 4.3.1 with the Spark Kafka source; it does not prove the Kubernetes runtime.

Resolved on 2026-10-19: payload field names (contract `1.0.0`) and user pseudonymization (`ANALYTICS_USER_SALT`, `usr_` + SHA-256, as implemented by Person A).
