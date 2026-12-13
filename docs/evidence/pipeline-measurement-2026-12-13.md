# Pipeline measurement on 13 December 2026

Repository base: `39c34c98ca598c7925da62279e44a32e0797a626` (latest `origin/main`
when pulled). The real local Docker services were started with their existing
volumes. The frontend production build completed. Six focused metric/benchmark
tests passed; the container helper also passed Python compilation.

Raw evidence: [pipeline-measurement-2026-12-13.json](pipeline-measurement-2026-12-13.json).
This JSON contains timestamps, per-event samples, per-partition offsets, counts
and complete batch metadata. It is separate from the November measurements and
the 12 December three-event correctness trace.

## Coverage before this run

The repository already had gateway accepted/rejected counters, Bronze run
metadata, Spark progress and batch metadata, MongoDB ping and API counters, a
Grafana dashboard and Kafka Exporter manifests. The report still explicitly left
Kafka-to-Mongo P50/P95 open. The existing 0.1238 ms P95 was event generation only.
The app exporter records cumulative API duration and a current Mongo ping gauge;
neither provides continuous P95 histograms. A dashboard panel definition does
not prove a live exporter or a measured value.

## Existing local data and HTTP measurements

| Boundary | Observation |
| --- | --- |
| Bronze, all landed runs | 2,418 physical rows, 200 Parquet files, 1,660,235 bytes |
| Silver, latest completed batch | 812 rows, 16 Parquet files |
| Gold, latest completed batch | 5,673 rows across multiple aggregate datasets, 27 Parquet files |
| Latest completed batch | `local-20261125T160303777Z`, completed 25 November; 2,394 input, 812 Silver, 1,582 rejected |
| MongoDB | 24 latest quote documents; 8,734 market-window documents |
| MongoDB ping, 100 sequential samples | P50 2.57 ms; P95 4.66 ms |
| MongoDB latest quote query, 100 sequential samples | P50 4.37 ms; P95 8.24 ms |
| `/analytics`, 20 warm HTTP responses | 20 HTTP 200; P50 21.10 ms; P95 35.15 ms |
| `/api/health`, 20 warm HTTP responses | 20 HTTP 200; P95 20.22 ms |
| `/api/metrics`, 20 warm HTTP responses | 20 HTTP 200; P95 86.48 ms |

Silver and Gold are the latest completed historical snapshot, not a new rebuild
of the 2,418 current Bronze rows. Gold combines multiple aggregation grains;
its physical row count must not be compared to input events as a one-to-one
reconciliation. Multiple retained batch runs are not added together.

The frontend used Vite development mode. First-hit compilation/network time is
recorded separately in the JSON. HTTP latency excludes browser rendering and
chart hydration. `/api/analytics/market/latest` returned 401 for all 20 requests
without an access token; its response time is **not** an authenticated analytics
data-fetch measurement. Login-to-render latency remains unmeasured.

At the initial snapshot, the existing `finsight-bronze-v1` group had an offset
lag of **45** on `market-quotes` (19, 14 and 12 by partition). Of those offset
positions, **24** were before Kafka's current log start and **21** remained
readable. This identifies a retention gap relative to the committed offsets;
it does not independently prove those records are absent from Bronze. The
checkpointed market streaming queries had reached the captured Kafka log ends.
Their last persisted progress timestamp is retained so an old zero-lag sample
cannot be mistaken for current stream health. The isolated probe's zero lag
below does not replace the existing group's backlog.

## Isolated 100-event pipeline probe

The probe runs current repository code through a read-only Docker mount. Its
topic, object-store prefix and MongoDB database are unique to the run. The quote
source is explicitly `benchmark`; every event has a unique symbol and UUID.
The payloads use VND, with no external FX assumption. Normal market collections
and global Lambda cutoffs are not modified by the probe.

The speed path runs the real gateway, Kafka, the real `market_1m` query, and the
normal MongoDB sink. Spark uses `local[2]`, four shuffle partitions and the normal
10-second trigger. The probe does not run the gate, behavior or rolling-window
queries in its isolated stream. Other existing local services remain running.

| Boundary | Measured result |
| --- | --- |
| Gateway HTTP acknowledgment | 100/100 accepted; P50 10.07 ms; P95 16.71 ms |
| HTTP send to matching quote readable from MongoDB | 100/100 observed; P50 21.299 s; P95 25.069 s; maximum 25.122 s |
| Kafka to Bronze | 100 accepted; zero rejected or duplicates; 0.701 s |
| Probe Bronze consumer lag after commit | 0 on each of three partitions; committed offsets 40, 30, 30 |
| Silver | 100 physical rows, zero rejected rows or price outliers |
| Gold | 1,206 physical rows across 11 output datasets (some empty), 10 Parquet files |
| Bronze-to-Silver/Gold batch runtime | 83.949 s inside the job; 108.308 s including container/JVM startup |
| Isolated MongoDB speed output | 100 latest-quote documents and 100 market-window documents |

All 100 accepted events were observed in the speed sink. The batch input,
Bronze physical count and Silver physical count reconcile to 100. This run
wrote batch Gold to Parquet and did not invoke the optional batch-to-Mongo
publisher; the measured MongoDB output above is from the streaming sink.

The visibility measurement starts immediately before each HTTP request, and
ends after a successful MongoDB read matches symbol, source, event timestamp
and price. It includes polling (100 ms interval), container networking and query
time. It measures the speed path through MongoDB, not browser rendering or the
separate Bronze-to-Gold batch. The first event includes a cold Kafka producer;
the maximum gateway request was 680.63 ms. Spark startup is recorded separately.

Percentiles use the nearest-rank method, `ceil(q * n)`. This is one bounded burst
on one local machine, not a sustained-load capacity result or a Kubernetes
performance claim. No sample is replaced with event-generation timing.

## Reproduce

Start Docker Desktop and the integration stack, then run the frontend:

```powershell
docker compose --env-file .env -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml up -d --build
npm.cmd run dev
```

In another terminal:

```powershell
npm.cmd run benchmark:pipeline -- --events 100 --output docs/evidence/pipeline-measurement-local.json
```

The local probe uses port 18081 and the existing Compose network. Temporary
probe gateway/stream containers are removed at completion. The Kafka topic,
MongoDB database and Parquet output remain for inspection; their names are in
the JSON. The existing frontend and data services remain available.
