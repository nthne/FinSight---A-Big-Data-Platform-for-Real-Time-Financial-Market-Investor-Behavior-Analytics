# FinSight milestone validation on 12 December 2026

The checks below used branch `myanh/milestone-completion` based on commit
`12b96e4`. The original report's November benchmarks and 11 December
Supabase audit remain separate from these checks.

## Spark aggregation and optimizer

`python -m spark.jobs.batch.milestone_checks` ran with Spark 4.0.4 in
`local[2]`. The SQL-registered grouped Pandas aggregate returned BTC
volatility of 0.06731456008918131, equal to the native weighted aggregation.
The all-missing ETH group returned null. Pandas is an optional dependency
for this check. Batch serving continues to use the native aggregation.

The same three synthetic Parquet catalog tables and collected column statistics
were used in both CBO trials. AQE and automatic broadcasting were disabled.

| CBO | First join | Output rows | Sum of quote IDs | Optimizer size estimate | One trial |
| --- | --- | ---: | ---: | ---: | ---: |
| Off | Quotes and assets | 25,000 | 625,000,000 | 2.4 TiB | 11.836 s |
| On | Quotes and filtered venues | 25,000 | 625,000,000 | 807.1 KiB | 3.574 s |

Spark estimated 25,800 output rows with CBO enabled. The size estimates are
planner statistics. The variants ran once in order, with CBO disabled first.
Their elapsed times include JVM and cache warm-up effects.

For dated reads from trusted Bronze paths, `market_batch --trust-partition-dates`
uses a predicate on the partition column alone. The default date filter
also considers the event timestamp so it can retain mismatched partition
metadata for quality reporting.

The focused range test run passed both cases. The test for trusted Bronze
selected one of two Parquet partitions and asserted that the date appeared
inside the executed plan's `PartitionFilters`. The default-mode test retained
the malformed rows expected by the quality checks.

## Replay and serving

New replay cursors and exports include KBS, which supplies VNINDEX and VN30
in points. Legacy cursors preserve their original source sets to avoid
silently skipping older KBS observations. The gateway, Bronze consumer,
Streaming and Kubernetes Batch have matching symbol allowlists.

Section 7.2 of the original report describes the nightly Kubernetes publisher,
`spark.jobs.serving.batch_views`. Its settling interval defaults to 10 minutes.
The direct `market_batch --publish-mongo` entry point uses
`serving.batch_publish`, which rounds the newest event time to the window
boundary without a settling interval. Both publish the cutoff after writes
complete.

The aggregate data in [evidence_snapshot.csv](evidence_snapshot.csv) was
transcribed from Tables 3 and 13 of the PDF. It records the historical
11 December 2026 audit, including the replay count under the old source
allowlist. The 12 December environment did not contain the Supabase credentials
needed for a new audit or a full hosted replay.

## Operational checks

- The ingestion, storage, serving, data-quality and platform pytest suites
  passed all 68 tests with MongoDB 8.0.34 available. The focused Spark range
  tests ran separately.
- Prometheus `promtool` 3.14.0 passed the rule fixture for gateway and MongoDB
  alerts. It checked each rule before its hold interval, while firing and after
  recovery.
- MongoDB 8.0.34 restored two fixture documents with zero failures into a
  separate database. Sorted document contents matched the source documents.
- The Kubernetes 1.34 API accepted the ingestion, Spark, Batch, app and
  monitoring manifests in server dry runs. The first MongoDB apply exposed
  a YAML quoting issue in two probes. After correcting both probes the
  StatefulSet was accepted, and the manifest tests check exec command types.

## Local trace from provider quotes to the dashboard

Two BTC/VND observations came from CoinGecko's public endpoints. The
third event was a simulated trade. The ingestion gateway acknowledged all
three IDs. Kafka and the Bronze lander recorded these offsets:

| Event ID | Topic | Partition | Offset |
| --- | --- | ---: | ---: |
| `9e4490b6-d534-5f97-8ab2-27ccc0fbd5a0` | market-quotes | 2 | 0 |
| `5c7ce334-41db-59ca-80c8-044ce81c8c41` | market-quotes | 2 | 1 |
| `f6d5f422-2057-5d5a-89a8-b792e025bb60` | trades | 2 | 0 |

The landed Parquet contained the same canonical event JSON as the direct
Bronze fixture used for the first Batch run. A second run, `milestone-kafka`,
read the Kafka-landed Parquet through the standard Batch entry point. Silver
contained the same three event IDs with zero rejections. MongoDB matched the
existing one-minute document without inserting a second one. This check used
local Parquet storage.

The first run exposed a time-zone defect in the direct publisher. Spark
returned a naive driver-local timestamp. Assigning UTC without converting it
advanced the cutoff by seven hours. The regression test passes with the
driver set to `Asia/Ho_Chi_Minh`. A fresh MongoDB fixture then received the
corrected one-minute cutoff of `2026-12-12T15:32:00Z`, one closed market
window and one latest-quote document.

The production frontend build completed. The local Analytics API returned
the expected historical close and latest price from MongoDB. Chrome verified
that the [dashboard rendered the BTC chart](milestone-dashboard-local.png)
after signing in through a local authentication fixture. The sample has no
portfolio snapshots. The trading state and hosted authentication were outside
the fixture.

The full Kubernetes demonstration and the one-versus-three-executor comparison
remain open. The kind control plane returned TLS/watch timeouts while workload
images were being built or loaded. Hosted replay still requires the team's
Supabase credentials. Cluster alert firing, central log aggregation and
production recovery controls remain outside the verified results above.
