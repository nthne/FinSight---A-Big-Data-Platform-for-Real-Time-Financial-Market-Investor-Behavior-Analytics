# Person B: Batch and Advanced Analytics Evidence

**Owner:** Person B · **Status:** implemented, unit-tested and run once on
~1.1 million events in local mode (2026-11-30, below). The run on Kubernetes
executors remains pending.

## Implemented

- Bronze Parquet input is filtered by inclusive `event_date`, parsed against
  the frozen 1.0.0 envelope, normalized, validated and deterministically
  deduplicated by `event_id`.
- Accepted Silver rows and rejected/duplicate rows are written separately as
  Snappy Parquet. Run metadata records source partitions, input/accepted/
  rejected counts, configuration, code version and output locations.
- Market Gold includes event-level return, moving average, sample volatility,
  z-score, drawdown, return/volume rolling correlation, daily OHLC/volume,
  weighted volatility, `rollup`, `cube`, source pivot and long-form metrics.
- Portfolio analytics include snapshot drawdown and volatility, trade
  frequency/turnover, buy/sell counts, concentration HHI computed from
  executed-trade notional (a proxy, not current holdings), action counts and
  model feature lineage.
- MLlib uses standardized KMeans features, a fixed seed, silhouette
  evaluation, cluster profiles and explicit educational-use metadata.
- GraphFrames workflow builds pseudonymous user-to-asset edges and reports
  degree, PageRank and label-propagation communities.
- Join helpers expose broadcast and sort-merge strategies. Benchmark records
  include physical plans, wall-clock runtime, row counts and input file counts.
  Bucketed writes require the persistent Hive metastore settings in
  `spark/conf/catalog.conf`.

## Reproducible local checks

```powershell
$env:FINSIGHT_TEST_SPARK_MEMORY = "2g"
python -m pytest spark/tests/test_batch_transformations.py `
  spark/tests/test_join_strategies.py `
  spark/tests/test_advanced_analytics.py -v
```

The tests compare deterministic Spark outputs with reference calculations,
exercise invalid and duplicate event handling, verify physical join operators,
and check model metadata. The graph test runs GraphFrames metrics when its
Python package and Spark jar are available and
`FINSIGHT_TEST_GRAPHFRAMES=1`; otherwise it verifies the missing Python
dependency diagnostic or skips the cluster-dependent graph execution.

The focused suite completed with **12 passed, 1 skipped** in 267.42 seconds on
Windows with Python 3.11.5, PySpark 4.0.4 and Java 22.0.2, using a 2 GB local
Spark driver heap. The skipped batch Parquet-write integration test requires
Hadoop's `winutils.exe` for local output; verify this persistence path on
Linux/container before treating it as integration-tested. The GraphFrames
test validates the missing optional dependency diagnostic in this environment;
GraphFrames algorithms themselves remain unverified here.

The focused suite above used Python 3.11.5, which is below the project's
declared Python 3.12 baseline; it is historical test evidence, not certification
of the supported runtime. Re-run it under Python 3.12 before using it as a
release check. The separate measured local batch run is recorded in
`spark-optimization.md`.

## Measured run on ~1.1 million events (2026-11-30)

`python -m spark.jobs.batch.experiments lambda` ran the whole batch layer once on the dataset
described in `spark-optimization.md` (513,034 real quotes plus 400 simulated investors,
1,115,630 events), Spark 4.0.4 `local[4]`, 3 GB driver, WSL2:

| Step | Runtime | Result |
|---|---:|---|
| `market_batch.run_batch` | 464.2 s | 1,115,619 Silver rows, 11 rejected, 11 Gold datasets |
| `advanced_batch` (KMeans + GraphFrames 0.12.3) | 174.6 s, 969 stages | see below |
| `batch_views.publish_run` to MongoDB 8.0 | 85.9 s | 461,881 market windows, 562,894 activity windows, 400 risk and 400 segment documents, 4 cutoffs |

**KMeans** on the 13 user features (StandardScaler, seed 42, `max_clusters = 4`): 400 training
rows, 400 distinct vectors, 4 clusters of 89 / 72 / 99 / 140 users, **silhouette 0.353** (0.376 on the 2026-11-23 export). The
simulator gives users one of three trading intensities, so the clusters mostly separate those
groups; with simulated users this shows that the pipeline works, not anything about real
investors. Cluster numbers are arbitrary and labelled `educational_segment`.

**GraphFrames**: 422 vertices (400 investors, 22 assets), 8,539 investor-asset edges, degree,
PageRank (10 iterations) and label propagation. This is the first execution of the GraphFrames
algorithms in the project; the unit test still skips them without `FINSIGHT_TEST_GRAPHFRAMES=1`.

Still open: the same run on Kubernetes executors (`deploy/k8s/batch.yaml`), repeated runs, and
real (non-simulated) user activity once the application produces it.
