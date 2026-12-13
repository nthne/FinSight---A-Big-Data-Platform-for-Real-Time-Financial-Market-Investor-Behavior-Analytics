# Live pipeline defense (Grafana Canvas)

This demo uses the real Gateway → Kafka → Spark → MongoDB pipeline. The
Canvas has a separate storage observation and live Batch/cutoff metrics.
It does not claim that a new Batch run completes within two minutes.
The demo is synthetic, not real provider traffic. Never run against a shared
or production cluster. A separate Pushgateway holds short-lived **probe**
observations, not operational counters; no public ingress or credentials
are added. Grafana hides observations older than four minutes.

## Prepare once

From the repository root, with an already working isolated Kubernetes
FinSight cluster and Python 3.10+ / kubectl:

```powershell
kubectl config current-context
kubectl -n finsight create configmap finsight-grafana-dashboard --from-file=finsight-overview.json=monitoring/dashboards/finsight-overview.json --from-file=finsight-live-pipeline.json=monitoring/dashboards/finsight-live-pipeline.json --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/monitoring.yaml
kubectl -n finsight rollout restart deployment/prometheus
kubectl -n finsight rollout status deployment/prometheus
kubectl -n finsight rollout status deployment/finsight-demo-pushgateway
```

This restarts only monitoring, not Kafka/Spark/MongoDB. Keep the existing
rules ConfigMap and secrets. Grafana provisioner reloads dashboards; if it
does not, restart Grafana only. Open four separate terminals:

```powershell
kubectl -n finsight port-forward svc/grafana 3001:3000
kubectl -n finsight port-forward svc/finsight-ingestion 8080:8080
kubectl -n finsight port-forward svc/finsight-demo-pushgateway 9091:9091
kubectl -n finsight port-forward svc/finsight-app 3000:80
```

Open http://localhost:3001/d/finsight-live-pipeline and
http://localhost:3000/analytics (AAPL, signed in).
The canvas is designed for a desktop viewport; use Canvas pan/zoom if needed.
Stat tiles below it remain usable if Canvas field rendering differs.

Pause market collection on this **isolated** cluster before the probe, record
the original replica count and restore it afterwards:
```powershell
kubectl -n finsight get deployment finsight-market-collector
kubectl -n finsight scale deployment/finsight-market-collector --replicas=0
```
Wait until no other producer writes AAPL. Do not stop the Bronze consumer or
speed layer; ensure their checkpoints are current, Kafka has both topics,
and the current minute has no existing AAPL speed aggregate. The probe
checks that condition. If it fails, retry in a new minute, not by deleting
any data. Check targets and query health before the defense.

## Execute (one command)

```powershell
python monitoring/demo/live_pipeline.py --confirm-isolated
```

The optional environment variable `FINSIGHT_DEMO_ANALYTICS_TOKEN` accepts
an existing FinSight access token (do not print it or put it in source).
If omitted, the API tile remains Pending and show the authenticated Analytics
page manually. The script reads the Kubernetes gateway secret without
printing it. It generates a new UUID and unique source label every run,
uses current UTC event time, sends the valid fixture twice and then a
copy without event_id. Kafka verification reads the exact record identities
from offsets captured before submission; its temporary reader does not
commit offsets. MongoDB is checked by symbol, exact window, source,
event timestamp and price. Bronze checks the same event_id in today's
partition. The expected result is two accepted requests, one HTTP 422,
two Kafka business records, zero invalid business records, one DLQ
record, at least one Bronze physical record, and one quote in the
MongoDB speed aggregate. Bronze may store duplicate physical rows across
runs; its count is deliberately not a deduplication assertion.

Metrics are reset to pending before a run and only updated after observations.
Pending or an incomplete run is not success. Gateway rejection alone does not
prove DLQ delivery; the script checks both topics. Spark's unique quote count
is inferred from the actual speed aggregate, not an invented counter. API
verification is optional and only succeeds on the matching speed window.
The probe does not validate provider fetching, every Spark query, Batch
recomputation, or global exactly-once. The live Batch panels reflect separate
published metrics and can be No data. There is no SLA that a slow micro-batch
or Bronze job will complete in 70 seconds; rehearse and keep saved evidence.

Restore the recorded collector replica count after the isolated demo.
To remove the latest demo metric group:
```powershell
Invoke-RestMethod -Method Delete -Uri http://localhost:9091/metrics/job/finsight-defense-demo
```
