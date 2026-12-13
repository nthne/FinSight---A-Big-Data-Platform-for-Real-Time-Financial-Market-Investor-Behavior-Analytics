# FinSight deployment

Kubernetes is the assessed deployment target. Docker Compose remains the fast local integration profile for the ingestion/storage and streaming/serving slices. The Kubernetes manifests use a single broker and a single MongoDB replica; they prove orchestration, persistent state, service discovery and restart behavior, not production high availability.

Spark runs **on Kubernetes**, not in local mode: the speed-layer Deployment and the nightly batch CronJob are Spark drivers (client mode) that create executor pods through the `finsight-spark` service account (`spark-rbac.yaml`). The speed layer keeps 2 executors; the batch job uses dynamic allocation (1–3 executors, shuffle tracking).

## Continue the local Kubernetes environment

The local cluster uses context `docker-desktop` and namespace `finsight`.
Keep Docker Desktop running; the application workloads run in Kubernetes.
Expose the production frontend in a terminal:

```powershell
kubectl -n finsight port-forward service/finsight-app 5173:80 --address 127.0.0.1
```

Open `http://127.0.0.1:5173/analytics`. Inspect the running platform and Spark executors:

```powershell
kubectl -n finsight get pods -o wide
kubectl -n finsight get pods -l spark-role=executor -o wide
kubectl -n finsight logs deployment/finsight-market-collector --tail=5
```

`deploy/k8s/collector.yaml` runs real source collection every 300 seconds and
keeps its delivery outbox in a PVC. Before its first deployment, prepare local
secrets and the explicitly configured reference FX snapshot from `.env`:

```powershell
python deploy/prepare-local-k8s.py
kubectl apply -f .tmp/k8s/platform-secrets.json
kubectl apply -f .tmp/k8s/currency-config.json
kubectl apply -f deploy/k8s/collector.yaml
```

The frozen full replay uses `python deploy/run-kubernetes-audit.py`. Its input
is the previously exported and independently checked 550,562-event snapshot;
this command is specific to that audit and requires its ignored local files.
`python deploy/finalize-kubernetes-audit.py` requires passing verification,
archives aggregate proof under `.tmp/k8s-full`, checks zero Kafka lag, copies
the audited Bronze history into the canonical root, then enables continuous
collection, streaming and the nightly rebuild. Do not remove the state PVCs
when restarting the environment.

## Local five-minute test on Windows

Run commands from the repository root. Keep Docker Desktop running and prevent
the computer from sleeping. A screen that is turned off does not stop the jobs.

Keep the existing Supabase settings in `.env`, and add the local settings:

```env
INGESTION_GATEWAY_URL=http://localhost:18080
INGESTION_GATEWAY_TOKEN=local-integration-token
ANALYTICS_USER_SALT=<a-random-server-only-value>
MONGO_URI=mongodb://127.0.0.1:27027/finsight
MONGO_DATABASE=finsight
KNOWN_ASSET_SYMBOLS=AAPL,TSLA,MSFT,BTC,GOLD,ETH,VNRE,VIC,VNM,VCB,BID,CTG,ACB,HPG,FPT,MWG,VHM,GAS,VN30,VNINDEX,GLD,NVDA,GOOGL,AMZN,NASDAQ
USD_VND_RATE=<verified-reference-rate>
USD_VND_RATE_DATE=<YYYY-MM-DD>
USD_VND_RATE_SOURCE=frankfurter-reference
BATCH_PUBLISH_MONGO=true
MARKET_COLLECTION_INTERVAL_SECONDS=300
```

The Compose services share `KNOWN_ASSET_SYMBOLS` from `.env`; update it when
adding assets. The fallback remains the original five-symbol fixture universe.
Obtain the rate/date from `https://api.frankfurter.dev/v2/rate/USD/VND`. These
are explicitly configured reference rates, not automatic live FX quotes. Keep
the snapshot values in a run's metadata when replaying that run.

Start the containers. The web is optional for collection and processing:

```powershell
docker compose --env-file .env -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml up -d --build
npm.cmd run dev
```

The `market-collector` Docker service fetches sources immediately and every
300 seconds, independently of the web server, browser, user login and Spark
batch duration. It supports CoinGecko, Yahoo chart quotes, KBS indices and
Alpha Vantage. Synthetic prices and VNRE are excluded. Yahoo covers Vietnamese equities (`VIC.VN`,
`VHM.VN`, `VCB.VN`, `BID.VN`, `CTG.VN`, `ACB.VN`, etc.), US equities, the GLD
ETF and COMEX gold futures (`GC=F`). GOLD is priced per troy ounce, not SJC gold
per tael. USD prices are converted; Vietnamese equity prices already in VND
are retained without multiplying by 1,000 or applying FX again.
Yahoo requests run with at most four concurrent calls. Its actual quote time
is preserved when markets are closed or delayed, keeping event IDs stable
across repeated closing quotes. `sources.yahoo.symbols` reports each symbol's
timestamp/currency or error. VN30/VNINDEX use `data_source=kbs` and provider
symbols `VN30`/`VNINDEX`; NASDAQ uses Yahoo `^IXIC`. Their asset currency is
the explicit non-monetary unit `PTS`. PTS values are preserved through app,
Kafka, Silver/Gold and MongoDB without FX, shown as points and excluded from
direct trading. KBS zero-volume padded bars outside trading are skipped so
their timestamps do not make closed-market prices appear new. Other sources
without adapters are identified in status. A partial source failure keeps
successful quotes flowing and remains visible in the status error.
Open `http://127.0.0.1:5173` only to view results or generate app activity.
The frontend reads/subscribes to prices and does not schedule provider calls.
The authenticated `/api/market/refresh` endpoint remains a manual operation.

Collector state and counters survive restarts in the `market-collector-state`
volume. It persists each cycle before writing app prices or publishing raw
events. Pending phases retry with stable event IDs and an idempotent price
upsert; the outbox contains no API keys. Sources have timeouts and bounded
retries. Health checks require at least one recent real quote and no pending
deliveries. Check per-source/per-symbol errors for partial coverage failures;
a healthy container does not mean every configured asset has a quote.
Inspect the worker without opening the web:

```powershell
docker compose --env-file .env -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml logs --tail 5 market-collector
docker compose --env-file .env -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml exec -T market-collector cat /app/state/status.json
```

The status distinguishes collection cycles, real quote counts, source errors
and pending deliveries from Bronze/batch cycles, which can process no new data.

In another terminal, run the Bronze worker, optionally including Silver/Gold:

```powershell
powershell.exe -ExecutionPolicy Bypass -File deploy/run-local-data.ps1 -Batch
```

Use `-Once` for one cycle, or omit `-Batch` to run only Kafka-to-Bronze. The
default interval is 300 seconds. Jobs run sequentially, so a slow batch cannot
overlap the next cycle. Kafka offsets commit after Bronze succeeds. Each cycle
has a unique run ID; Spark checkpoints and Docker volumes survive restarts.

Check `/analytics`, `http://localhost:18080/metrics`, and the MinIO console at
`http://localhost:9001` (local-only user `finsight-local`, password
`finsight-local-secret`). Streaming writes serving results to MongoDB. Batch
writes normalized Silver/Gold Parquet to MinIO, then publishes market windows,
user activity, portfolio risk and educational behavior views to MongoDB. Batch
also restores the latest known quote per asset, including delayed Yahoo quotes
outside the streaming watermark. A last-event-time guard preserves any newer
speed quote; the original source time remains visible as quote age. Each
dataset's Lambda cutoff advances only after all serving writes succeed. Partial
windows stay in the speed layer. Gold includes daily windows, which become
authoritative after the day closes. Behavior labels use the existing descriptive
rules (`model_version=behavior-rules-v1`); MLlib/GraphFrames training is separate.
An empty behavioral panel also needs real app actions/trades, not only quotes.

The local collector emits raw USD/VND or index-point quotes to Kafka/Bronze and saves converted
asset-currency prices for the web app. Spark applies the same reference snapshot
before market aggregation. Silver/Gold retain `raw_close_price`, `raw_volume`,
`reported_currency`, `source_currency`, FX rate/date/source, and a legacy repair
flag. CoinGecko's monetary turnover volume is converted; share/unit volume is
unchanged. VND quotes are not multiplied again. Missing FX configuration fails
USD processing instead of guessing a rate.

Apply `20261125060000_real_market_indices_and_remove_synthetic.sql` to configure
the three indices, disable VNRE, remove synthetic app prices and reject future
synthetic price writes. The frontend has no seeded prices, generated histories,
invented buy/sell ratios or bid/ask quotes. Replay filters exclude synthetic
sources and the audited smoke/contract fixtures. Gold source pivots separate
PTS from VND; correlations with zero variance return null. Use a new
`SPEED_RUN_ID` such as `compose-real-points-v2` for this policy. Local cleanup
backs up only affected objects/documents under `maintenance-backups/` before
removing rows with explicit synthetic markers. Historical aggregate snapshots
remain audit artifacts; a clean full batch rebuilds active serving views.

For the already-audited local data mislabeled VND, configure
`LEGACY_USD_SOURCES=coingecko` and `LEGACY_USD_BEFORE=<UTC ingestion timestamp>`.
Only matching rows before that fence are repaired; new VND quotes are untouched.
Never enable this repair for an unaudited source. Keep Bronze unchanged. When
changing currency semantics/reference snapshots, select a new `SPEED_RUN_ID`
(for example `compose-vnd-v1`) and replay from Kafka to rebuild aggregates;
existing checkpoint directories remain preserved.

Stop the foreground Bronze/batch worker or web with Ctrl+C. The Docker source
collector continues until its service is stopped. Stop all containers while
preserving their volumes with:

```powershell
docker compose --env-file .env -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml stop
```

## Prerequisites

- Docker with at least 8 GiB available to the cluster profile.
- Kubernetes with a default `ReadWriteOnce` StorageClass and at least 4 CPU / 8 GiB free.
- `kubectl` and a current context selected explicitly.
- A Supabase project URL, publishable key and server secret for authentication.

Check the target before making changes:

```bash
kubectl config current-context
kubectl cluster-info
kubectl get nodes
```

## 1. Build the pinned images

The public Supabase values are compiled into the browser bundle; the secret key is never a build argument.

```bash
docker build -f ingestion/Dockerfile -t finsight-ingestion:dev .
docker build -f storage/minio/Dockerfile -t finsight-minio:course .
docker build -f containers/spark/Dockerfile -t finsight-spark:0.1.0 .
docker build -f containers/app/Dockerfile -t finsight-app:0.1.0 \
  --build-arg VITE_SUPABASE_URL=https://example.supabase.co \
  --build-arg VITE_SUPABASE_PUBLISHABLE_KEY=sb_publishable_replace_me \
  --build-arg VITE_MARKET_REFRESH_MODE=local .
docker image inspect finsight-ingestion:dev finsight-minio:course \
  finsight-spark:0.1.0 finsight-app:0.1.0 \
  --format '{{.RepoTags}} {{.Id}}'
```

Push the images to the selected registry and replace the local names for a remote cluster. Record the resolved image IDs/digests in the run evidence; do not copy placeholder digests into the report.

## 2. Create configuration and secrets

Copy `deploy/k8s/secrets.example.yaml` to the ignored `deploy/k8s/secrets.yaml`, replace every placeholder and keep the three MongoDB URIs consistent with the corresponding usernames/passwords. URI-encode reserved password characters.

```bash
kubectl apply -f deploy/k8s/namespace.yaml
kubectl apply -f deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/ingestion-config.yaml
kubectl apply -f deploy/k8s/secrets.yaml
```

Only `secrets.example.yaml` is committed. The real file must remain ignored.

Before starting Collector, Spark Streaming, Batch or the full Kubernetes audit,
create the shared `finsight-currency-config` ConfigMap in namespace `finsight`.
It must contain the same explicitly sourced `USD_VND_RATE`, `USD_VND_RATE_DATE`
(ISO date) and `USD_VND_RATE_SOURCE` reference snapshot used by the collector.
On the local `.env` deployment, run `python deploy/prepare-local-k8s.py` and
`kubectl apply -f .tmp/k8s/currency-config.json`. For other deployments, create
that ConfigMap from the three verified reference values; do not import the
entire `.env` or invent a rate. Spark builds normalization expressions in the
driver, so all three workloads must receive this snapshot. A missing ConfigMap
now prevents the corresponding workload from starting.

For an existing cluster whose stream failed before committing a USD micro-batch,
restore the original collector snapshot to the Spark drivers without resetting
Kafka offsets or deleting checkpoints:

```bash
kubectl -n finsight set env deployment/finsight-speed-layer --from=configmap/finsight-currency-config
kubectl -n finsight set env cronjob/finsight-batch --from=configmap/finsight-currency-config
kubectl -n finsight rollout status deployment/finsight-speed-layer --timeout=300s
```

These targeted updates preserve other live overrides. Verify stream progress and
MongoDB freshness after recovery. If intentionally changing an already-used FX
snapshot or currency semantics, follow the new-checkpoint/replay policy above
instead of mixing rates in existing aggregation state.

## 3. Deploy persistent services

```bash
kubectl apply -f deploy/k8s/kafka.yaml
kubectl apply -f deploy/k8s/minio.yaml
kubectl apply -f deploy/k8s/mongodb.yaml
kubectl -n finsight rollout status statefulset/kafka --timeout=240s
kubectl -n finsight rollout status deployment/minio --timeout=240s
kubectl -n finsight rollout status statefulset/mongodb --timeout=240s
```

Kafka, MinIO and MongoDB use PVC-backed state. The local Kafka and MongoDB manifests are single-node coursework profiles; a production target needs replicas, backups, TLS and a tested restore procedure.

## 4. Initialize topics, buckets, database users and indexes

```bash
kubectl apply -f deploy/k8s/ingestion-jobs.yaml
kubectl apply -f deploy/k8s/jobs.yaml
kubectl -n finsight wait --for=condition=complete job/finsight-topic-init --timeout=240s
kubectl -n finsight wait --for=condition=complete job/finsight-storage-init --timeout=240s
kubectl -n finsight wait --for=condition=complete job/finsight-mongo-users --timeout=240s
kubectl -n finsight wait --for=condition=complete job/finsight-mongo-setup --timeout=240s
kubectl -n finsight wait --for=condition=complete job/finsight-runtime-smoke --timeout=300s
kubectl -n finsight logs job/finsight-runtime-smoke
```

If a completed immutable Job already exists and its image/config changed, delete that exact Job and re-apply its manifest. Never delete the service PVCs as part of a normal redeploy.

## 5. Deploy workloads

```bash
kubectl apply -f deploy/k8s/ingestion.yaml
kubectl apply -f deploy/k8s/producers.yaml
kubectl apply -f deploy/k8s/spark-rbac.yaml
kubectl apply -f deploy/k8s/spark.yaml
kubectl apply -f deploy/k8s/batch.yaml
kubectl apply -f deploy/k8s/app.yaml
kubectl -n finsight rollout status deployment/finsight-ingestion --timeout=240s
kubectl -n finsight rollout status deployment/finsight-speed-layer --timeout=300s
kubectl -n finsight rollout status deployment/finsight-app --timeout=240s
```

Check that Spark is distributed: the driver pod plus its executor pods, spread over the nodes.

```bash
kubectl -n finsight get pods -l app.kubernetes.io/component=spark-executor -o wide
kubectl -n finsight port-forward service/finsight-spark-ui 4040:4040   # Executors tab
```

Run the batch layer now instead of waiting for 01:30 UTC (Bronze → Silver/Gold → MongoDB batch views → Lambda cutoff):

```bash
kubectl -n finsight create job --from=cronjob/finsight-batch batch-manual-001
kubectl -n finsight get pods -w -l spark-role=executor
kubectl -n finsight logs -f job/batch-manual-001
```

The executors appear and disappear with the load (dynamic allocation). `finsight-runtime-smoke` still only proves that the shared image can import the pinned Python libraries.

## 6. Deploy observability

```bash
kubectl -n finsight create configmap finsight-grafana-dashboard \
  --from-file=finsight-overview.json=monitoring/dashboards/finsight-overview.json \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n finsight create configmap finsight-prometheus-rules \
  --from-file=finsight-rules.yaml=monitoring/alerts/finsight-rules.yaml \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/monitoring.yaml
kubectl -n finsight rollout status deployment/prometheus deployment/grafana deployment/kafka-exporter --timeout=240s
```

See `monitoring/README.md` for exporter ownership and known empty-panel behavior.

## 7. Verify service discovery and the dashboard

```bash
kubectl -n finsight get pods,services,pvc,jobs,cronjobs
kubectl -n finsight run dns-smoke --rm -i --restart=Never --image=busybox:1.37 -- \
  sh -c 'nslookup kafka && nslookup minio && nslookup mongodb && nslookup finsight-app'
kubectl -n finsight port-forward service/finsight-app 3000:80
kubectl -n finsight port-forward service/grafana 3001:3000
```

Open `http://localhost:3000/analytics` after signing in. Loading, empty, error and stale states are deliberate. The page reads MongoDB serving results through the authenticated analytics API; it does not recompute Spark metrics in the browser.

To publish the deterministic market fixture for a demo:

```bash
kubectl -n finsight create job --from=cronjob/finsight-market-fixture-producer market-demo-001
kubectl -n finsight wait --for=condition=complete job/market-demo-001 --timeout=120s
kubectl -n finsight logs job/market-demo-001
```

## 8. Controlled restart test

Record document counts/digest before and after the restart. Reuse `RUN_ID=k8s-speed-v1`; changing it creates a new checkpoint lineage.

```bash
kubectl -n finsight get pods -l app=finsight-speed-layer -o wide
kubectl -n finsight delete pod -l app=finsight-speed-layer
kubectl -n finsight rollout status deployment/finsight-speed-layer --timeout=300s
kubectl -n finsight logs deployment/finsight-speed-layer --since=10m
```

For the producer boundary, delete the ingestion-gateway pod and verify that the Deployment recreates it:

```bash
kubectl -n finsight delete pod -l app=finsight-ingestion
kubectl -n finsight rollout status deployment/finsight-ingestion --timeout=180s
```

The expected result is recovery from the existing S3A checkpoint with the same final MongoDB serving counts. Process readiness alone is not sufficient evidence; run the replay/digest check from `serving.smoke.streaming_e2e` and record the measured recovery duration.

## Local Compose regression

```bash
docker compose -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml up -d --build
docker compose -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml --profile smoke run --rm streaming-smoke run
```

Local-only credentials in the Compose files must never be reused outside a developer machine.

### Dual hosted/local market collection (2026-12-14)

Keep the hosted Supabase schedules enabled for collection while the laptop is off.
Hosted market-refresh and the Kubernetes collector use the same dated USD/VND
reference in `supabase/functions/market-refresh/market-policy.ts`: 25,829,
2026-11-24, frankfurter-reference. It is not a live exchange-rate quote. Keep
all three Kubernetes currency ConfigMap values equal to this reference. The
worker rejects a mismatch rather than silently mixing exchange rates.

CoinGecko uses its provider `last_updated_at` timestamp in both collectors.
The existing unique key (asset_id, timestamp, source) and insert-on-conflict-ignore
prevent duplicate observations from overwriting existing historical prices.
Kafka events use canonical provider time and raw currency; stable event IDs
allow downstream deduplication (not exactly-once transport). Hosted daily
history backfill inserts missing older points only, and the existing database
trigger maintains latest prices. Hosted metadata updates match the exact latest
observation. Old rows have not been retroactively repriced. Distinct provider
observations and pre-existing timestamp differences remain distinct records.

Update the local collector image only (no full replay, Spark reset, or volume
deletion). From the repository root with Docker Desktop Kubernetes:

```powershell
docker build -f containers/collector/Dockerfile -t finsight-collector:fx-sync-20261214 .
kubectl -n finsight set image deployment/finsight-market-collector collector=finsight-collector:fx-sync-20261214
kubectl -n finsight rollout status deployment/finsight-market-collector --timeout=300s
```

Deploy the hosted market-refresh Edge Function with its analytics.ts and
market-policy.ts dependencies. Changing the reference deliberately requires
coordinating the hosted function, local collector and Spark replay/lineage
policy, not changing one live environment independently.

### BTC/ETH FX incident quarantine (2026-12-14)

The hosted database migration btc_eth_fx_incident_quarantine backs up 258
CoinGecko rows from 01:05–02:58 ICT on December 14 into the restricted schema
finsight_quality_audit.btc_eth_fx_20261214. 46 match the paired local collector
signature and 212 lack verified FX provenance. This is a conservative review,
not independent validation of prices or a claim that every quarantined row is
incorrect. No original prices, volumes, timestamps or IDs were changed.
The asset history UI excludes only explicitly flagged unverified_fx rows by
default and offers a raw view. NULL status means unreviewed. No effect on Bronze,
MongoDB historical audit or existing replay evidence. The frontend image needs
rebuilding to use the filter. Rollback of the display filter is the raw view;
retain the audit backup and labels for traceability.
