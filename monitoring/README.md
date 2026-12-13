# FinSight monitoring

The shared dashboard covers ingestion, Kafka lag, Structured Streaming progress, watermark/state, late and invalid events, MongoDB latency, analytics API errors and Kubernetes resource saturation. Panels remain empty when their named exporter is not deployed; an empty panel is not evidence of a zero value.

## Metric ownership

| Owner | Source | Metrics |
| --- | --- | --- |
| Person A | ingestion gateway `/metrics` | accepted/rejected events and Kafka publish failures |
| Person A | Bronze run metadata (evidence, not scraped) | accepted/rejected/duplicate/null/unknown-symbol counters; a Prometheus exporter remains a follow-up |
| Person B | batch job metrics/evidence | batch duration, shuffle, input/output rows and model/job status |
| Person C | `pipeline_quality_metrics` in MongoDB | input/processing rate, trigger duration, watermark, state rows, dropped/late/invalid events and sink outcomes |
| Person D | app `/api/metrics`; Kubernetes/Prometheus exporters | API requests/errors, MongoDB ping latency, latest served market-event time, application uptime, Kafka lag and cluster resources |

The application exporter intentionally contains no user IDs, symbols, tokens or database URI. Its counters are process-local and reset after a pod restart. Prometheus treats that as a counter reset. Spark metrics are the latest persisted `StreamingQueryProgress` documents, so they survive an app restart.

## Local measurements, including P95

With the integration stack and frontend running, execute from the repository root:

```powershell
npm.cmd run benchmark:pipeline -- --events 100 --output docs/evidence/pipeline-measurement-local.json
```

This requires Docker access and the existing `finsight-ingestion:dev` and
`finsight-streaming:dev` images. It reads the current repository code through a
read-only mount. It measures Gateway HTTP acknowledgment, Kafka offsets and
Bronze consumer lag, Parquet counts, MongoDB ping/query latency, frontend HTTP
responses, and the time until a matching event is readable from MongoDB.

The synthetic probe has a unique Kafka topic, MongoDB database and MinIO prefix.
It runs the real gateway and the `market_1m` streaming query with a 10-second
trigger and Spark `local[2]`, then the real Kafka-to-Bronze and Silver/Gold jobs.
It does not publish production Lambda cutoffs. Temporary gateway/stream containers
are removed on completion; the topic, database and Parquet output remain as audit
evidence. It uses local port 18081 for the probe gateway.

Percentiles use nearest rank. MongoDB visibility is polled every 100 ms and
includes host/container networking and read time. Each event has a distinct
symbol, so aggregate replacement cannot hide an earlier sample. All missing
events and uninitialized offsets are recorded explicitly. Kafka offsets older
than the log start are reported separately from readable backlog. Spark source
lag is derived from persisted query end offsets, since Spark tracks its offsets
in checkpoints rather than committing the Bronze consumer group.

Bronze counts cover all retained landed runs; existing Silver/Gold counts cover
only the latest completed batch snapshot. Gold has multiple aggregation grains,
so its row count is not a count of source events. The benchmark is one bounded
burst on shared local services, not a sustained-load capacity measurement.
Frontend measurements cover HTTP responses in Vite development mode, with the
first request reported separately. Browser rendering and an authenticated
dashboard data fetch require a separate measurement; a 401 response never proves
successful data delivery. Existing exporters expose cumulative duration and
latest gauges, so continuous P95 charts still require histogram instrumentation.

See [the 13 December measurement](../docs/evidence/pipeline-measurement-2026-12-13.md)
and its raw JSON for measured values and limitations.

## Kubernetes deployment

Create the real secrets file, then provision the dashboard ConfigMap from the tracked JSON before applying `monitoring.yaml`:

```bash
kubectl -n finsight create configmap finsight-grafana-dashboard \
  --from-file=finsight-overview.json=monitoring/dashboards/finsight-overview.json \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n finsight create configmap finsight-prometheus-rules \
  --from-file=finsight-rules.yaml=monitoring/alerts/finsight-rules.yaml \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/monitoring.yaml
kubectl -n finsight rollout status deployment/prometheus deployment/grafana
kubectl -n finsight port-forward service/grafana 3001:3000
```

Grafana is available at `http://localhost:3001`. Its admin password comes from `finsight-platform-secrets`; change the example value before applying. Prometheus is available through `kubectl -n finsight port-forward service/prometheus 9090:9090`.

`deploy/k8s/monitoring.yaml` deploys Kafka Exporter. Kubernetes CPU, volume and job panels additionally require kube-state-metrics and kubelet/cAdvisor scraping supplied by the cluster or its managed monitoring stack. The dashboard never substitutes invented values when those sources are absent.

## Alert validation

The rule fixture checks the pending, firing and cleared states for the
ingestion gateway and MongoDB serving alerts. Run it from the repository root
with a local Prometheus binary:

```bash
promtool test rules monitoring/alerts/finsight-rules.test.yaml
```

Load `alerts/finsight-rules.yaml` into `promtool` or the target rule manager and check it before deployment:

```bash
promtool check rules monitoring/alerts/finsight-rules.yaml
```

For a bounded application fault, scale `finsight-app` to zero, wait for `FinSightApplicationDown`, then restore one replica and record alert firing/resolution timestamps. For streaming recovery, use the controlled restart in `docs/demo/runbook.md`; do not delete the MinIO checkpoint path.

Thresholds are conservative coursework defaults. Review them against actual provider SLA, Kafka retention, hardware and volume sizes before a non-course deployment.
