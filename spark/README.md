# Spark Batch and Advanced Analytics

This directory contains Person B's Spark batch workstream. It reads Person A's
Bronze Parquet files, validates the frozen event envelope, writes normalized
Silver data, then produces reproducible Gold analytics. It does not replace or
change the existing Structured Streaming jobs.

## Data flow and ownership

```mermaid
flowchart LR
  A["Person A: versioned events<br/>Kafka"] --> B["Person A: Bronze<br/>Snappy Parquet"]
  B --> C["Person B: batch quality gate<br/>Silver + rejected"]
  C --> D["Person B: market / portfolio<br/>Gold analytics"]
  D --> E["Person B: MLlib segments<br/>and GraphFrames metrics"]
  D --> F["Person C: serving collections<br/>and analytics API"]
  E --> F
  F --> G["Person D: React dashboard"]
  A --> H["Person C: Structured Streaming"]
  H --> F
```

## Runtime

- Python 3.11 and Java 21 are the recorded project runtime.
- PySpark 4.0.4 is pinned by the existing streaming image and development
  environment.
- Install the shared local development dependencies with
  `python -m pip install -r serving/requirements-dev.txt`.
- Set `PYSPARK_PYTHON` to the interpreter that has PySpark installed.
- The batch job needs no Kafka or MongoDB connector; its input is Bronze
  Parquet. MinIO/S3A access uses the Spark S3A settings in
  `storage/minio/spark-defaults.conf`; set `SPARK_CONF_DIR` to the directory
  containing that file and provide the AWS-compatible credentials through
  environment variables/cluster Secrets. For an `s3a://` batch path, the
  launcher resolves the pinned `hadoop-aws:3.4.1` package.
- The optional GraphFrames runtime requires
  `pip install -r spark/requirements-analytics.txt` and the matching Maven
  coordinate `io.graphframes:graphframes-spark4_2.13:0.12.3`. Resolve the JVM
  package with `spark-submit --packages` in an environment permitted to fetch
  Maven artifacts.

## Batch run

```powershell
python -m spark.jobs.batch.market_batch `
  --input s3a://fin-sight/bronze `
  --output s3a://fin-sight `
  --run-id 2026-10-24-baseline `
  --start-date 2026-10-01 `
  --end-date 2026-10-24 `
  --config spark/batch-config.example.json
```

Input date bounds are inclusive and applied to Bronze `event_date`. `run_id`
is restricted to letters, numbers, dot, underscore and dash. Reusing a run ID
rebuilds only that run's Silver, rejected, Gold and metadata paths; do not reuse
one while another job is writing it.

Outputs:

- `silver/run_id=<run-id>/event_type=.../event_date=...`: normalized events,
  deduplicated by event ID.
- `quality/rejected/run_id=<run-id>/...`: invalid and duplicate rows with a
  stable `quality_error` code and original Bronze fields.
- `quality/outliers/run_id=<run-id>/...`: valid quotes flagged as price
  outliers (kept in Silver with `is_price_outlier`, excluded from Gold).
- `gold/<dataset>/run_id=<run-id>/...`: market time series/daily summaries,
  rollup/cube, source pivot, long-form metrics, `market_daily_filled`,
  `data_quality_daily`, portfolio risk and user behavior features.
- `_runs/<run-id>`: one JSON line with input partitions, counts, configuration,
  code version, accepted event-type/rejected-rule counters and output
  locations.
  `code_version` uses `GIT_COMMIT` when supplied; otherwise it records a SHA-256
  digest of the Spark Python source tree.
  Credential-bearing paths are rejected and secret-like configuration keys are
  redacted in run metadata; provide storage credentials through Spark's secret
  configuration, not the JSON config file.

All Parquet outputs use Snappy compression. The market job records the
partition range and row counts, applies deterministic event-ID de-duplication,
and persists the normalized frame only while its dependent outputs are built.
`market_rolling_rows` controls the observation count in rolling market
statistics; the example config also supplies the allowlist used for unknown
symbol rejection. The session time zone is pinned to UTC by the batch runner.

## Preprocessing between Silver and Gold

`spark/lib/preprocessing.py` handles rows that are valid but problematic:

- **Price outliers (Hampel filter).** Each quote is compared with the median
  of the previous `outlier_window_rows` quotes of its asset, in units of
  1.4826 × MAD. A score above `outlier_threshold` flags it when the quote is
  also more than `outlier_min_jump` (10 %) away from the median
  (`outlier_centered: true` uses half the window before and half after the
  quote, the classic centred filter, so a steady trend is not flagged); with a flat
  history (MAD = 0) a relative jump above `outlier_flat_jump` flags it; fewer
  than `outlier_min_history` previous quotes are never flagged. Flagged
  quotes stay in Silver (`price_reference`, `price_outlier_score`,
  `is_price_outlier`), are copied to `quality/outliers` and are excluded from
  every Gold market dataset.
- **Daily gaps.** `market_daily_filled` has one row per asset and calendar day
  between its first and last quote. Missing days are forward-filled from the
  last close for at most `max_fill_days` days; `fill_status` is `observed`,
  `forward_filled` or `missing`, so imputed values are never shown as data.
- **Quality report.** `data_quality_daily` counts, per date, source and event
  type: received, accepted, rejected per `quality_error`, rejection rate,
  late arrivals (ingestion more than `late_arrival_seconds` after the event)
  and price outliers.

The run metadata records `price_outlier_rows` and the preprocessing settings.
Tests: `spark/tests/test_preprocessing.py`.

## Data-quality lab

`spark/jobs/quality_lab/` corrupts the real Supabase price history on purpose
(51 error types, with ground-truth labels), cleans it with Spark (structural
screen, 21 repairs, Person B's validation plus extra rules, flags, gap
filling) and scores every decision. How to run it and the results:
[`docs/evidence/data-quality-lab.md`](../docs/evidence/data-quality-lab.md).
Tests: `spark/tests/test_quality_lab.py`.

## Advanced analytics and plan evidence

`spark.jobs.analytics.behavior_ml.train_investor_segments` builds a scaled
MLlib KMeans model from documented Gold features and returns assignments,
cluster profiles, silhouette and model metadata. `classify_behavior` is a
Spark UDF that emits only educational activity signals; these labels are not
diagnoses or recommendations.

`spark.jobs.analytics.market_graph.build_interaction_graph` constructs
pseudonymous investor-to-asset edges and computes degree, PageRank and label
propagation. It fails explicitly if the pinned GraphFrames runtime is not
available. The graph is not run implicitly as part of the regular batch job,
because GraphFrames requires an additional Spark package.

After running the batch job, run the advanced outputs with GraphFrames
available to `spark-submit`:

```powershell
spark-submit `
  --packages io.graphframes:graphframes-spark4_2.13:0.12.3,org.apache.hadoop:hadoop-aws:3.4.1 `
  spark/jobs/analytics/advanced_batch.py `
  --features s3a://fin-sight/gold/portfolio_behavior_features/run_id=2026-10-24-baseline `
  --silver s3a://fin-sight/silver/run_id=2026-10-24-baseline `
  --output s3a://fin-sight `
  --run-id 2026-10-24-baseline
```

The join experiment helpers expose explicit broadcast and sort-merge joins.
`benchmark_frame` records wall-clock runtime, row count, input files and the
physical plan. Shuffle bytes and peak memory remain null unless Spark
event-log/UI instrumentation is available; they must not be inferred from
runtime alone. `benchmark_cached_frame` releases its persisted frame in a
`finally` block. `persist_bucketed_table` requires a persistent Hive
metastore, configured using `spark/conf/catalog.conf`.

## Tests

```powershell
$env:FINSIGHT_TEST_SPARK_MEMORY = "2g"
python -m pytest spark/tests/test_batch_transformations.py `
  spark/tests/test_join_strategies.py `
  spark/tests/test_advanced_analytics.py -v
```

Run the entire Spark suite with:

```powershell
$env:FINSIGHT_TEST_SPARK_MEMORY = "2g"
python -m pytest spark/tests -v
```

The 2 GB driver heap is required for this focused suite's Catalyst validation
plans in local Spark mode. On Windows, the batch Parquet write integration
test is skipped because Hadoop local output requires `winutils.exe`; it runs on
Linux/macOS where the Hadoop local filesystem is supported.

To execute the GraphFrames integration test, install the Python wrapper and
start pytest with its compatible Spark package:

```powershell
python -m pip install -r spark/requirements-analytics.txt
$env:FINSIGHT_TEST_GRAPHFRAMES = "1"
$env:PYSPARK_SUBMIT_ARGS = "--packages io.graphframes:graphframes-spark4_2.13:0.12.3 pyspark-shell"
python -m pytest spark/tests/test_advanced_analytics.py -v
```

The test implementation and pending verification items are tracked in
`docs/evidence/advanced-analytics.md`.
## Milestone optimizer checks

Install the optional Pandas dependency and run the local experiment:

```bash
python -m pip install -e '.[milestone]'
python -m spark.jobs.batch.milestone_checks
```

The experiment registers a grouped aggregate UDF in Spark SQL, checks its
weighted volatility against the native aggregation and compares a three-table
join with CBO disabled and enabled. The fixture is synthetic. Both CBO variants
use the same tables and column statistics, with AQE and automatic broadcasting
disabled. The JSON results include the physical and logical plans, row counts,
and a checksum from the joined quote IDs.
