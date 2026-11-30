# Evidence: Batch Serving Views and Spark on Kubernetes

**Owner:** Person C (batch views, speed-layer workload) with Person B's batch jobs ·
**Status:** implemented and tested locally (2026-11-23); not yet applied to a cluster.

## 1. Batch half of the Lambda architecture

Before this change nobody loaded Person B's Gold into MongoDB, so the API only ever served
speed-layer windows and `/me/risk`, `/me/segment` were empty.
`spark/jobs/serving/batch_views.py` publishes one finished batch run:

| Output | Source | Key |
|---|---|---|
| `asset_time_series_summary`, granularity `1m`, `1d`, `layer=batch` | Silver quotes without flagged outliers | `batch\|mkt\|<SYMBOL>\|<g>\|<window_start>` |
| `user_activity_windows`, `5m`, `1d`, `layer=batch` | Silver trades and actions | `batch\|usr\|<user>\|<g>\|<window_start>` |
| `portfolio_risk_views` | Gold `portfolio_risk` + `portfolio_behavior_features` | `<user>\|<run_id>` |
| `investor_behavior_segments` | `advanced_batch` KMeans assignments | `<user>\|<run_id>` |
| `lambda_state` cutoff per dataset | written **last** (commit marker) | `market:1m`, `user_activity:5m`, ... |

- The windows are computed by the **same functions as the speed layer**
  (`aggregate_market_windows`, `aggregate_activity_windows`, extracted from
  `market_stream.py` / `behavior_stream.py`), so batch and speed only differ in completeness.
- Cutoff = newest event − 10 min settle time, floored to the window size; windows ending
  later are not written and stay with the speed layer.
- `computed_at` is the batch run's completion time, so re-publishing writes identical documents.

Tests (`spark/tests/test_batch_views.py`, MongoDB 8.0, Bronze partitioned like
`bronze_writer.py`): 4 passed.

| Check | Observed |
|---|---|
| Late quote (10:00:50, ingested 10:40) | in the batch window: close 99.0, quote_count 3, volume = last reported 1300 |
| Cutoff for newest event 10:30 | `market:1m` and `user_activity:5m` = 10:20; window 10:30 not written |
| Publish the same run twice | second run `upserted = 0`, `modified = 0`; same document count |
| Served series with a stale speed window | `[batch 99.0, batch 101.0, speed 110.0]`: batch replaces the speed close 102.0 before the cutoff, speed serves after it |

On the ~1.1 million event dataset (`advanced-analytics.md`, export of 2026-11-30) one publish
took 85.9 s and wrote 453,350 `market:1m`, 8,531 `market:1d`, 457,933 `user_activity:5m` and
104,961 `user_activity:1d` windows, 400 risk and 400 segment documents; cutoffs `market:1m` =
2026-11-30T02:18Z, `user_activity:5m` = 02:15Z, both daily datasets = 2026-11-30T00:00Z.
The run counters are stored as `kind = batch_run` and exported by `/api/metrics` as
`finsight_batch_last_success_timestamp_seconds`, `finsight_batch_duration_seconds`,
`finsight_batch_rows{stage}` and `finsight_lambda_batch_cutoff_timestamp_seconds{dataset}`
(Grafana panels 17-20, alert `FinSightBatchLayerStale` after 26 h; tests in
`tests/platform/platform_metrics.test.ts`).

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

- Apply on a cluster: executor pods per node, Spark UI Executors tab, batch CronJob run.
- Pod-deletion recovery time of the speed layer on Kubernetes (Task 10 step 5).
