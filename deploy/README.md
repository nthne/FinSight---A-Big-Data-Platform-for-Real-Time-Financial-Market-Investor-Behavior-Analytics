# FinSight deployment

Kubernetes is the assessed deployment target. Docker Compose remains the fast local integration profile for the ingestion/storage and streaming/serving slices. The Kubernetes manifests define the intended orchestration, persistent state, service discovery, and restart behavior; they have not been exercised on a cluster. They use a single broker and a single MongoDB replica and are not a production high-availability design.

Spark runs **on Kubernetes**, not in local mode: the speed-layer Deployment and the nightly batch CronJob are Spark drivers (client mode) that create executor pods through the `finsight-spark` service account (`spark-rbac.yaml`). The speed layer keeps 2 executors; the batch job uses dynamic allocation (1–3 executors, shuffle tracking).

## Prerequisites

- Docker with Kubernetes enabled and enough memory for the peak workload described below.
- Kubernetes v1.27 or newer (the batch CronJob uses the stable `.spec.timeZone` field) with a `ReadWriteOnce` StorageClass.
- Capacity for the always-on speed layer and the batch job at its peak of three executors. The old 8 GiB figure is not a validated minimum; calculate peak pod requests including Spark memory overhead and leave room for the cluster. The PVC requests in these manifests total 27 GiB before storage-system overhead or backups.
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

Before cutover, inspect existing CronJobs and Jobs, then suspend the legacy batch CronJob and stop any ad-hoc legacy publisher. The legacy and versioned publishers use different locks and must not run together.

```bash
kubectl -n finsight get cronjobs,jobs
# Replace the placeholder with the existing legacy batch CronJob name, if present.
kubectl -n finsight patch cronjob <legacy-batch-cronjob-name> --type=merge -p '{"spec":{"suspend":true}}'
```

```bash
kubectl apply -f deploy/k8s/ingestion.yaml
kubectl apply -f deploy/k8s/producers.yaml
kubectl apply -f deploy/k8s/spark-rbac.yaml
kubectl apply -f deploy/k8s/spark.yaml
kubectl apply -f deploy/k8s/app.yaml
kubectl -n finsight rollout status deployment/finsight-ingestion --timeout=240s
kubectl -n finsight rollout status deployment/finsight-speed-layer --timeout=300s
kubectl -n finsight rollout status deployment/finsight-app --timeout=240s
```

The API reader must be deployed before the versioned publisher. Do not apply `batch.yaml` or start a manual batch job yet; first deploy observability, verify the reader and MongoDB, then enable the publisher.

Check that Spark is distributed: the driver pod plus its executor pods, spread over the nodes.

```bash
kubectl -n finsight get pods -l app.kubernetes.io/component=spark-executor -o wide
kubectl -n finsight port-forward service/finsight-spark-ui 4040:4040   # Executors tab
```

`finsight-runtime-smoke` still only proves that the shared image can import the pinned Python libraries.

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

Confirm MongoDB is reachable from the API, then enable the versioned publisher:

```bash
kubectl -n finsight port-forward service/finsight-app 3000:80
```

In another terminal, confirm this returns `finsight_mongodb_up 1`, then enable the CronJob:

```bash
curl -fsS http://localhost:3000/api/metrics | grep '^finsight_mongodb_up '
kubectl apply -f deploy/k8s/batch.yaml
kubectl -n finsight get cronjob finsight-batch
```

Run the batch layer now instead of waiting for 01:30 UTC (Bronze → Silver/Gold → versioned MongoDB views → active publication manifest):

```bash
kubectl -n finsight create job --from=cronjob/finsight-batch batch-manual-001
kubectl -n finsight get pods -w -l spark-role=executor
kubectl -n finsight logs -f job/batch-manual-001
```

The executors appear and disappear with the load (dynamic allocation). After the job succeeds, verify the batch-success metric and an authenticated analytics response's `meta.source.publication_id`.

## 7. Verify service discovery and the dashboard

```bash
kubectl -n finsight get pods,services,pvc,jobs,cronjobs
kubectl -n finsight run dns-smoke --rm -i --restart=Never --image=busybox:1.37 -- \
  sh -c 'nslookup kafka && nslookup minio && nslookup mongodb && nslookup finsight-app'
kubectl -n finsight port-forward service/grafana 3001:3000
```

Keep the app port-forward from Step 6 running and open `http://localhost:3000/analytics` after signing in. Loading, empty, error and stale states are deliberate. The page reads MongoDB serving results through the authenticated analytics API; it does not recompute Spark metrics in the browser.

`/api/health` is a process check and does not prove MongoDB connectivity. Use a valid token from the configured Supabase project when checking the authenticated analytics response; do not put it in a shared shell transcript.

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

The supported-symbol universe is a team decision, not inferred from the Spark configuration: the gateway currently allows five symbols, while the speed and batch Spark configurations contain 22. Until these are aligned, the gateway rejects symbols outside its five-symbol list, so do not claim end-to-end ingestion coverage for all 22. The project report records the two alignment options; no list is changed by this deployment guide.

For versioned-publication cutover and rollback steps, follow [the serving contract](../serving/api_contract.md#publication-deployment-and-migration). In particular, an old reader can serve stale legacy data after a versioned publication; rollback requires republishing legacy views before switching readers.

## Local Compose regression

```bash
docker compose -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml up -d --build
docker compose -f deploy/docker-compose.integration.yml -f deploy/docker-compose.streaming.yml --profile smoke run --rm streaming-smoke run
```

Local-only credentials in the Compose files must never be reused outside a developer machine.
