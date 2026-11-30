# Person B: Spark Join and Optimization Evidence

**Owner:** Person B · **Status:** plan assertions in place; one measured run on
about 1.06 million events (2026-11-23, local mode, below), including bucketing. Cluster runs are still open.

## Experiments provided

| Experiment | Implementation | Current evidence |
| --- | --- | --- |
| Small dimension join | `broadcast_asset_join` forces a broadcast hint | Unit test asserts `BroadcastHashJoin` appears in the physical plan |
| Large quote/trade fact join | `sort_merge_quote_trade_join` applies merge hints to both inputs | Unit test asserts `SortMergeJoin` appears in the physical plan |
| Multi-join baseline vs optimized | `multi_join_pipeline(optimized=False/True)` and `compare_join_variants` | Deterministic fixture checks equal row counts and stores physical and formatted plans |
| Cache lifecycle | `benchmark_cached_frame` uses `MEMORY_AND_DISK` and releases the cache in `finally` | Measured: 7.0 s uncached vs 3.2 s cached (below) |
| Catalog-backed bucketing | `persist_bucketed_table` plus `spark/conf/catalog.conf` | Measured with a local Derby metastore: 2 → 0 exchanges (below) |
| Adaptive Query Execution | `enable_aqe` configures AQE and partition coalescing | Measured on the multi-join, AQE on vs off (below) |

## Reproduction

```powershell
$env:FINSIGHT_TEST_SPARK_MEMORY = "2g"
python -m pytest spark/tests/test_join_strategies.py -v
```

The join-strategy tests (3 tests) passed as part of the focused Person B Spark
suite, which completed with **12 passed, 1 skipped** on Windows with Python
3.11.5, PySpark 4.0.4, Java 22.0.2 and a 2 GB local driver heap. The skipped
batch Parquet-write integration test requires Hadoop's `winutils.exe` for
local output. The physical-plan assertions are correctness checks, not
evidence of workload-level performance.

`benchmark_frame` records executed and formatted plans, elapsed wall-clock
time, output rows and input-file count. It does not fabricate shuffle or
peak-memory measurements: those fields remain `null` unless collected from
Spark event logs/UI for that exact run.

The optimized helper applies date-not-null filtering, projections,
repartitioning, a merge-hinted fact join and an explicit broadcast of the
small asset dimension. Those are experimental controls, not universal
recommendations. The optimized plan should only be retained for a production
workload if its before/after result and resource measurements support it.

## Measured run (2026-11-23)

**Data.** `python -m spark.jobs.batch.experiments build` turns the real Supabase price history
(492,509 quotes, 22 assets, 2025-06-06 to 2026-11-22, see `data-quality-lab.md`) into Bronze
Parquet and adds 400 simulated investors who trade at those real prices: 413,944 trades,
124,135 user actions and 30,800 weekly portfolio snapshots. 1,061,388 contract-1.0.0 events,
479 MB JSON, 353 MB Snappy Parquet in 1,566 files partitioned by `event_type`/`event_date`.
A 20,000-event sample passed `EventContract` validation.

**Environment.** Spark 4.0.4 `local[4]`, 3 GB driver, 16 shuffle partitions, Python 3.12.3,
WSL2 on a 20-thread laptop. Metrics come from the Spark UI REST API summed over the stages
of each job group (`StageMetrics` in `spark/jobs/batch/experiments.py`); each variant ran once.

**Full batch run (`market_batch.run_batch`):** 431.5 s, 75 jobs, 273 stages, 2,923 tasks;
1,061,378 Silver rows, 10 rejected, 203 price outliers flagged; 2.10 GB shuffle written,
285 MB spilled in memory, 0.6 MB to disk, peak execution memory 1.86 GB.

**Multi-join pipeline** (`multi_join_pipeline`, last 14 days: 38,426 quotes × 25,055 trades
on asset and date, then the asset dimension and 400 user feature rows; 23,284,498 output rows
in every variant):

| Variant | AQE | Runtime | Shuffle read | Spilled to disk | Peak exec. memory |
|---|---|---:|---:|---:|---:|
| baseline | off | 30.5 s | 917 MB | 904 MB | 2.22 GB |
| baseline | on | 4.4 s | 1.2 MB | 0 | 51 MB |
| optimized | off | 2.2 s | 1.2 MB | 0 | 1.08 GB |
| optimized | on | 4.6 s | 1.2 MB | 0 | 69 MB |

Physical plans of all four contain `BroadcastHashJoin` and `SortMergeJoin`.

**Cache** (daily trade aggregate used by two actions): 7.0 s and 401 MB input uncached,
3.2 s and 201 MB input with `persist()`.

**Reading.**

- The baseline without AQE shuffles the wide quote and trade rows before the join and spills
  904 MB; projecting early (optimized) or letting AQE re-plan from runtime statistics removes
  almost all of that shuffle. Both fixes give the same 23.3 million rows.
- With the shuffle already small, AQE adds planning jobs (6–8 instead of 2–3), so the
  optimized query is slower with AQE on (4.6 s vs 2.2 s) but uses far less execution memory.
- Single runs in one JVM: the first variant also paid JIT warm-up, so the 30.5 s overstates
  the difference somewhat; the shuffle and spill bytes are not affected by warm-up.

**Bucketing** (same run as `advanced-analytics.md`, Hive catalog with a local Derby metastore,
`persist_bucketed_table`, 8 buckets on `asset_symbol`, 14 days: 23,284,498 joined rows; broadcast
and AQE off so both sides use a sort-merge join; `spark.sql.requireAllClusterKeysForCoPartition
= false` because the join key is (`asset_symbol`, `event_date`)):

| Input | Exchanges in plan | Shuffle written | Runtime |
|---|---:|---:|---:|
| plain Parquet | 2 | 61,834 B | 0.71 s |
| bucketed tables | 0 | 472 B | 0.41 s |

Writing the two bucketed tables took 6.8 s. The plan proves the layout is used (no
`Exchange hashpartitioning`); the time difference is small here because `count()` only shuffles
the join keys. With only 22 symbols, 8 buckets are uneven (BTC and ETH dominate), so bucketing
helps mainly by removing the shuffle, not by balancing work.

## Still open

- Repeat on Kubernetes with executor pods (`deploy/k8s/batch.yaml`) and compare 1 vs 3 executors.
- Repeated runs to give spread instead of one value per variant.

Local-mode numbers are not presented as distributed performance evidence.
