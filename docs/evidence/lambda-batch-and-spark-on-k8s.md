# Evidence: Batch Serving Views and Spark on Kubernetes

**Owner:** Person C (batch views, speed-layer workload) with Person B's batch jobs ·
**Status:** the versioned publication changes are implemented locally. Unit tests cover the fencing and visibility rules; real MongoDB tests were skipped because `FINSIGHT_TEST_MONGO_URI` was not set. Not applied to a cluster.

## 1. Batch half of the Lambda architecture

Before this change nobody loaded Person B's Gold into MongoDB, so the API only ever served
speed-layer windows and `/me/risk`, `/me/segment` were empty.
`spark/jobs/serving/batch_views.py` publishes one finished batch run:

| Output | Source | Key |
|---|---|---|
| `batch_asset_time_series`, granularity `1m`, `1d` | Silver quotes without flagged outliers | `batch\|<publication_id>\|<series_key>` |
| `batch_user_activity`, `5m`, `1d` | Silver trades and actions | `batch\|<publication_id>\|<series_key>` |
| `batch_portfolio_risk_views` | Gold `portfolio_risk` + `portfolio_behavior_features` | `<user>\|<publication_id>` |
| `batch_investor_behavior_segments` | `advanced_batch` KMeans assignments | `<user>\|<publication_id>` |
| `batch_publication_state.control.active_publication` | per-dataset cutoffs and all output-version metadata | atomically switched manifest |

- The windows are computed by the **same functions as the speed layer**
  (`aggregate_market_windows`, `aggregate_activity_windows`, extracted from
  `market_stream.py` / `behavior_stream.py`), so batch and speed only differ in completeness.
- Cutoff = newest event − 10 min settle time, floored to the window size; windows ending
  later are not written and stay with the speed layer.
- Each publication attempt uses a new token and writes to isolated collections. A failed or expired publisher can leave private documents behind, but cannot make them visible to API readers.
- The five-minute lease is renewed every minute while the publisher is alive. Its random token and monotonically increasing fencing counter are checked in the same atomic MongoDB document update that switches the active manifest. Renewal improves liveness; the token and versioned writes provide stale-writer protection.

The current fake-based lock suite has 12 tests; the focused API reader test passes 1 and the platform-metrics tests pass 3. Two tests that use real MongoDB are present but skipped when `FINSIGHT_TEST_MONGO_URI` is unset. The Spark/MongoDB publication tests are skipped on Windows because local Hadoop writes require `winutils.exe`; the updated publication path has not yet been rerun against MongoDB in this environment.

| Check | Observed |
|---|---|
| Late quote (10:00:50, ingested 10:40) | in the batch window: close 99.0, quote_count 3, volume = last reported 1300 |
| Cutoff for newest event 10:30 | `market:1m` and `user_activity:5m` = 10:20; window 10:30 not written |
| Failed partial publication | prior active manifest remains unchanged; uncommitted version is filtered out by publication ID |
| Concurrent acquisition | one holder wins in fake-backed concurrency test; real MongoDB concurrency test is available but was not run |
| Older/stale publisher | old token cannot release, renew, or switch the active manifest after takeover |

The prior, non-versioned publisher benchmark on the ~1.1 million event dataset (`advanced-analytics.md`, export of 2026-11-30) took 85.9 s and wrote 453,350 `market:1m`, 8,531 `market:1d`, 457,933 `user_activity:5m` and 104,961 `user_activity:1d` windows, 400 risk and 400 segment documents. This is historical Spark/output evidence, not a performance or live-integration measurement of the new versioned publisher. The active manifest now supplies published success/cutoff values to `/api/metrics`.

Defect found by the test: PySpark returns naive local-time datetimes; the first version
treated them as UTC and published a cutoff 7 hours late on a UTC+7 machine (it would have
been hidden in UTC pods).

## 2. Spark on Kubernetes

Before: `PYSPARK_SUBMIT_ARGS=--master local[*]`, i.e. all of Spark in one pod.

| Piece | File |
|---|---|
| ServiceAccount `finsight-spark`, Role (pods/services/configmaps/PVCs in `finsight` only, no secrets), RoleBinding, executor pod template (non-root, no privileges) | `deploy/k8s/spark-rbac.yaml` |
| Speed layer: driver pod in client mode, 2 executors × 768 MB, executors reach the driver on the pod IP (7078/7079), MinIO credentials through `secretKeyRef` | `deploy/k8s/spark.yaml` |
| Nightly batch CronJob: `market_batch` → `advanced_batch` (skipped with < 2 users) → `batch_views`; dynamic allocation 1–3 executors with shuffle tracking | `deploy/k8s/batch.yaml` |
| Image: `SPARK_HOME`, `PYTHONPATH=/app`, entrypoint that starts `KubernetesExecutorBackend` for `executor` pods | `containers/spark/Dockerfile`, `containers/spark/entrypoint.sh` |

`tests/platform/test_spark_on_kubernetes.py` (10 tests) checks what Spark only checks at run
time: k8s master and service account, `$(POD_IP)`/`$(POD_NAME)` defined before they are used,
driver ports exposed, template mounted where `podTemplateFile` points, executor secrets exist
in the example Secret, Role cannot read secrets, the batch script's modules exist, batch and
speed layer know the same 22 symbols, entrypoint has LF endings and valid bash syntax. With
Person D's 10 manifest tests: 20 passed.

## 3. Defects in the batch layer found with ~1.1 million events

Running `market_batch` on real prices plus simulated investors (`spark-optimization.md`):

1. `F.corr(...).over(rolling)` raised `DIVIDE_BY_ZERO` (Spark 4 ANSI mode) on windows with a
   flat price; replaced by `rolling_correlation` (sample covariance over the product of
   standard deviations with `try_divide`); regression test compares it with `F.corr`.
2. Bronze partitioned by `event_date` is read back as `DATE`, and `json.dumps` of the run
   metadata failed; `run_batch` now casts it to the contract's string.
3. `advanced_batch` did not load the S3A and GraphFrames packages.
4. ConfigMaps and `batch-config.example.json` listed 5 of the 22 real symbols. Fixed for the
   speed and batch layers; `deploy/k8s/ingestion-config.yaml` (gateway, Person A) still lists 5.

## Not done yet

- Apply the additive Mongo schema, deploy the API reader before the new publisher, pause legacy publishers during cutover, and verify a complete publication on real MongoDB.
- Apply on a cluster: executor pods per node, Spark UI Executors tab, batch CronJob run.
- Pod-deletion recovery time of the speed layer on Kubernetes (Task 10 step 5).
