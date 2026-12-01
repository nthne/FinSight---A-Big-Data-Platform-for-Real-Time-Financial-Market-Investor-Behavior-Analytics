"""Scale experiments for the batch layer on real prices plus simulated users.

``build``  turns the real Supabase export (``supabase_market_export``, about
           490k ``market_quote`` events) into a Bronze Parquet dataset and adds
           simulated investors who trade at those real prices: trades, user
           actions and weekly portfolio snapshots, all valid under event
           contract 1.0.0. About 1 million events in total; deterministic seed.
``run``    runs Person B's ``market_batch`` on that Bronze data, then the join,
           AQE and cache experiments of ``join_benchmarks`` /
           ``optimization_report``. Shuffle, spill and task time come from the
           Spark UI REST API (by job group), which ``benchmark_frame`` leaves
           empty.

Usage::

    python -m spark.jobs.batch.experiments build --export .tmp/lab/clean_market_events.jsonl \\
        --events .tmp/exp/events.jsonl --bronze .tmp/exp/bronze
    python -m spark.jobs.batch.experiments run --bronze .tmp/exp/bronze --output .tmp/exp/derived \\
        --report .tmp/exp/report.json

The data stays outside git (provider prices may not be redistributed).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import random
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

NAMESPACE = uuid.UUID("3b0f6f3e-9c2a-4b7e-8f51-6d3c2a1e7b90")
CRYPTO = {"BTC", "ETH"}
COMMODITY = {"GOLD", "GLD"}
INDEX = {"NASDAQ"}
VN_STOCKS = {"ACB", "BID", "CTG", "FPT", "GAS", "HPG", "MWG", "VCB", "VHM", "VIC", "VNM"}
ACTIONS = ("view_asset", "add_watchlist", "open_order_form", "read_news", "compare_assets")


def _iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value)


def asset_type(symbol: str) -> str:
    if symbol in CRYPTO:
        return "crypto"
    if symbol in COMMODITY:
        return "commodity"
    if symbol in INDEX:
        return "index"
    return "vn_stock" if symbol in VN_STOCKS else "us_stock"


def _publication_collection_counts(db, publication_id: str) -> dict[str, int]:
    if not publication_id:
        raise ValueError("a committed publication_id is required for collection counts")

    from serving.mongo_sink import (
        BATCH_ASSET_TIME_SERIES,
        BATCH_PORTFOLIO_RISK,
        BATCH_SEGMENTS,
        BATCH_USER_ACTIVITY,
    )

    return {
        name: db[name].count_documents({"publication_id": publication_id})
        for name in (
            BATCH_ASSET_TIME_SERIES,
            BATCH_USER_ACTIVITY,
            BATCH_PORTFOLIO_RISK,
            BATCH_SEGMENTS,
        )
    }


def _batch_view_report(measurement: dict, summary: dict, db) -> dict:
    if summary.get("published") is not True:
        raise RuntimeError("batch experiment returned without committing a publication")
    publication_id = summary.get("publication_id")
    if not isinstance(publication_id, str) or not publication_id:
        raise RuntimeError("committed batch experiment has no publication_id")
    return {
        **measurement,
        "publication_id": publication_id,
        "datasets": summary["datasets"],
        "views": summary["views"],
        "collections": _publication_collection_counts(db, publication_id),
    }


class Simulator:
    """Simulated investors; every event is a contract-1.0.0 envelope."""

    def __init__(self, users: int, seed: int):
        self.rng = random.Random(seed)
        self.users = [f"usr_{hashlib.sha256(f'experiment:{i}'.encode()).hexdigest()}" for i in range(users)]
        # Each user prefers a few assets and has a trading intensity; this gives KMeans structure to find.
        self.intensity = [self.rng.choice((0.2, 1.0, 4.0)) for _ in self.users]
        self.value = [self.rng.uniform(5e7, 2e9) for _ in self.users]
        self.counter = 0

    def _envelope(self, event_type: str, ts: datetime, user_id: str, payload: dict, symbol: str | None) -> dict:
        self.counter += 1
        delay = self.rng.uniform(0.5, 3.0) if self.rng.random() > 0.01 else self.rng.uniform(600, 1800)
        event = {
            "event_id": str(uuid.uuid5(NAMESPACE, f"{event_type}|{self.counter}")),
            "event_type": event_type,
            "schema_version": "1.0.0",
            "source": "finsight-simulator",
            "event_time": _iso(ts),
            "ingestion_time": _iso(ts + timedelta(seconds=delay)),
            "user_id": user_id,
            "payload": payload,
        }
        if symbol:
            event["asset_symbol"] = symbol
        return event

    def _user(self) -> int:
        return self.rng.choices(range(len(self.users)), weights=self.intensity)[0]

    def trades_for_quote(self, quote: dict, per_quote: float) -> list[dict]:
        count = int(per_quote) + (1 if self.rng.random() < per_quote % 1 else 0)
        out = []
        price = quote["payload"]["close_price"]
        base = _parse(quote["event_time"])
        for _ in range(count):
            u = self._user()
            ts = base + timedelta(seconds=self.rng.uniform(0, 50))
            side = "buy" if self.rng.random() < 0.55 else "sell"
            notional = self.value[u] * self.rng.uniform(0.002, 0.05)
            quantity = round(notional / price, 8) or 1e-8
            fee = round(quantity * price * 0.0015, 2)
            total = -(quantity * price + fee) if side == "buy" else quantity * price - fee
            status = "executed" if self.rng.random() > 0.03 else self.rng.choice(("cancelled", "rejected"))
            out.append(self._envelope("trade_executed", ts, self.users[u], {
                "order_id": str(uuid.uuid5(NAMESPACE, f"order|{self.counter}")),
                "side": side, "quantity": quantity, "price": price, "fee": fee, "total": round(total, 2),
                "order_kind": self.rng.choice(("market", "market", "limit")), "status": status,
            }, quote["asset_symbol"]))
            if self.rng.random() < 0.3:
                out.append(self._envelope("user_action", ts - timedelta(seconds=self.rng.uniform(5, 300)),
                                          self.users[u], {
                    "action_id": str(uuid.uuid5(NAMESPACE, f"action|{self.counter}")),
                    "action_type": self.rng.choice(ACTIONS), "metadata": {},
                }, quote["asset_symbol"]))
        return out

    def snapshots(self, start: datetime, end: datetime) -> list[dict]:
        out = []
        day = start.replace(hour=16, minute=0, second=0, microsecond=0)
        while day <= end:
            for u, user_id in enumerate(self.users):
                self.value[u] *= 1 + self.rng.gauss(0.001, 0.04)
                cash = self.value[u] * self.rng.uniform(0.05, 0.6)
                out.append(self._envelope("portfolio_snapshot", day, user_id, {
                    "snapshot_id": str(uuid.uuid5(NAMESPACE, f"snapshot|{self.counter}")),
                    "total_value": round(self.value[u], 2), "cash_balance": round(cash, 2),
                    "invested_value": round(self.value[u] - cash, 2),
                    "pnl": round(self.value[u] * self.rng.gauss(0, 0.05), 2),
                    "risk_score": round(self.rng.uniform(0, 1), 4),
                    "diversification_score": round(self.rng.uniform(0, 1), 4),
                }, None))
            day += timedelta(days=7)
        return out


def build_events(export: Path, events_out: Path, *, users: int, seed: int,
                 crypto_trades_per_quote: float, stock_trades_per_quote: float) -> dict:
    sim = Simulator(users, seed)
    counts: dict[str, int] = {}
    first = last = None
    events_out.parent.mkdir(parents=True, exist_ok=True)
    with export.open(encoding="utf-8") as src, events_out.open("w", encoding="utf-8", newline="\n") as dst:
        def emit(event: dict) -> None:
            dst.write(json.dumps(event, separators=(",", ":")) + "\n")
            counts[event["event_type"]] = counts.get(event["event_type"], 0) + 1

        for line in src:
            quote = json.loads(line)
            emit(quote)
            ts = _parse(quote["event_time"])
            first = ts if first is None or ts < first else first
            last = ts if last is None or ts > last else last
            rate = crypto_trades_per_quote if quote["asset_symbol"] in CRYPTO else stock_trades_per_quote
            for event in sim.trades_for_quote(quote, rate):
                emit(event)
        for event in sim.snapshots(first, last):
            emit(event)
    return {"events": sum(counts.values()), "by_type": counts, "users": users,
            "bytes": events_out.stat().st_size, "range": [_iso(first), _iso(last)]}


def write_bronze(spark, events_path: str, bronze_path: str) -> int:
    """JSON lines -> Bronze Parquet with the columns of storage/schemas/bronze_schema.py."""
    from pyspark.sql import functions as F

    raw = spark.read.text(events_path)
    j = lambda path: F.get_json_object("value", path)
    topic = F.when(j("$.event_type") == "market_quote", F.lit("market-quotes")).when(
        j("$.event_type") == "trade_executed", F.lit("trades")).when(
        j("$.event_type") == "user_action", F.lit("user-actions")).otherwise(F.lit("portfolio-snapshots"))
    event_time = F.to_timestamp(j("$.event_time"))
    bronze = raw.select(
        j("$.event_id").alias("event_id"),
        j("$.event_type").alias("event_type"),
        j("$.schema_version").alias("schema_version"),
        j("$.source").alias("source"),
        event_time.alias("event_time"),
        F.to_timestamp(j("$.ingestion_time")).alias("ingestion_time"),
        j("$.asset_symbol").alias("asset_symbol"),
        j("$.user_id").alias("user_id"),
        j("$.payload").alias("payload_json"),
        F.col("value").alias("raw_event_json"),
        F.to_timestamp(j("$.ingestion_time")).alias("bronze_ingested_at"),
        F.lit("experiment").alias("pipeline_run_id"),
        topic.alias("source_topic"),
        F.pmod(F.hash(j("$.event_id")), F.lit(6)).cast("int").alias("source_partition"),
        F.monotonically_increasing_id().alias("source_offset"),
        F.date_format(event_time, "yyyy-MM-dd").alias("event_date"),
    )
    bronze.write.mode("overwrite").option("compression", "snappy").partitionBy("event_type", "event_date").parquet(
        bronze_path)
    return spark.read.parquet(bronze_path).count()


class StageMetrics:
    """Sum stage metrics of every job in a job group, read from the Spark UI REST API."""

    FIELDS = ("inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "memoryBytesSpilled", "diskBytesSpilled",
              "executorRunTime", "peakExecutionMemory", "numTasks")

    def __init__(self, spark):
        self.sc = spark.sparkContext
        self.base = f"{self.sc.uiWebUrl}/api/v1/applications/{self.sc.applicationId}"

    def _get(self, path: str):
        with urllib.request.urlopen(f"{self.base}{path}", timeout=30) as response:
            return json.load(response)

    def measure(self, group: str, action) -> dict:
        self.sc.setJobGroup(group, group)
        started = time.perf_counter()
        try:
            result = action()
        finally:
            elapsed = time.perf_counter() - started
            self.sc.setLocalProperty("spark.jobGroup.id", None)
        time.sleep(1.5)  # the listener bus updates the REST view asynchronously
        jobs = [job for job in self._get("/jobs") if job.get("jobGroup") == group]
        totals = dict.fromkeys(self.FIELDS, 0)
        stage_ids = {sid for job in jobs for sid in job["stageIds"]}
        missing = 0
        for sid in stage_ids:
            try:
                attempts = self._get(f"/stages/{sid}")
            except urllib.error.HTTPError:  # evicted from the UI store (spark.ui.retainedStages)
                missing += 1
                continue
            for attempt in attempts:
                if attempt.get("status") != "COMPLETE":
                    continue
                for name in self.FIELDS:
                    value = attempt.get(name) or 0
                    totals[name] = max(totals[name], value) if name == "peakExecutionMemory" else totals[name] + value
        return {"group": group, "runtime_seconds": round(elapsed, 3), "jobs": len(jobs),
                "stages": len(stage_ids), "stages_not_retained": missing, **totals, "result": result}


def run_experiments(spark, *, bronze: str, output: str, config: dict, join_days: int) -> dict:
    from pyspark.sql import functions as F

    from spark.jobs.batch.join_benchmarks import multi_join_pipeline
    from spark.jobs.batch.market_batch import run_batch
    from spark.jobs.batch.optimization_report import enable_aqe

    metrics = StageMetrics(spark)
    report: dict[str, Any] = {
        "environment": {
            "spark": spark.version, "python": platform.python_version(), "os": platform.platform(),
            "master": spark.sparkContext.master,
            "driver_memory": spark.conf.get("spark.driver.memory", "default"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "cpu_count": os.cpu_count(),
        },
        "experiments": [],
    }
    bronze_files = len(spark.read.parquet(bronze).inputFiles())
    enable_aqe(spark, True)
    batch = metrics.measure("market_batch", lambda: run_batch(
        spark, bronze_path=bronze, output_root=output, run_id="experiment", config=config))
    meta = batch.pop("result")
    report["batch"] = {**batch, "bronze_files": bronze_files, "input_rows": meta["input_rows"],
                       "silver_rows": meta["silver_rows"], "rejected_rows": meta["rejected_rows"],
                       "price_outlier_rows": meta["price_outlier_rows"],
                       "accepted_by_event_type": meta["accepted_by_event_type"]}

    silver = spark.read.parquet(meta["silver_path"])
    last_day = str(silver.agg(F.max("event_date")).first()[0])  # partition discovery may return a date
    first_day = (datetime.fromisoformat(last_day) - timedelta(days=join_days - 1)).date().isoformat()
    window = silver.filter(F.col("event_date").between(first_day, last_day))
    quotes = window.filter(F.col("event_type") == "market_quote")
    trades = window.filter(F.col("event_type") == "trade_executed")
    symbols = [r.asset_symbol for r in silver.select("asset_symbol").distinct().collect() if r.asset_symbol]
    assets = spark.createDataFrame([(s, asset_type(s)) for s in symbols], "asset_symbol string, asset_type string")
    behavior = spark.read.parquet(meta["output_paths"]["portfolio_behavior_features"])
    report["join_input"] = {"days": join_days, "from": first_day, "to": last_day,
                            "quotes": quotes.count(), "trades": trades.count(), "assets": len(symbols),
                            "users": behavior.count()}
    for optimized in (False, True):
        for aqe in (False, True):
            enable_aqe(spark, aqe)
            frame = multi_join_pipeline(quotes, trades, assets, behavior, optimized=optimized)
            name = f"join_{'optimized' if optimized else 'baseline'}_aqe_{'on' if aqe else 'off'}"
            entry = metrics.measure(name, frame.count)
            entry["rows"] = entry.pop("result")
            entry["strategies"] = sorted(set(_join_strategies(frame)))
            report["experiments"].append(entry)
    enable_aqe(spark, True)

    daily = silver.filter(F.col("event_type") == "trade_executed").groupBy("event_date", "asset_symbol").agg(
        F.count(F.lit(1)).alias("trades"), F.sum(F.abs("trade_total")).alias("turnover"))
    reuse = lambda frame: [frame.agg(F.sum("trades")).first()[0], frame.agg(F.max("turnover")).first()[0]]
    report["experiments"].append({**metrics.measure("reuse_uncached", lambda: reuse(daily)), "cached": False})
    cached = daily.persist()
    try:
        report["experiments"].append({**metrics.measure("reuse_cached", lambda: reuse(cached)), "cached": True})
    finally:
        cached.unpersist(blocking=True)
    for entry in report["experiments"]:
        entry.pop("result", None)
    return report


def bucketing_experiment(spark, silver, metrics: StageMetrics, *, days: int, buckets: int, warehouse: str) -> dict:
    """Quote/trade join on (asset_symbol, event_date): plain Parquet vs tables bucketed by asset_symbol.

    Broadcast and AQE are switched off so both variants use a sort-merge join and the only
    difference is whether Spark must shuffle (Exchange) before it.
    """
    from pyspark.sql import functions as F

    from spark.jobs.batch.optimization_report import enable_aqe, persist_bucketed_table

    last_day = str(silver.agg(F.max("event_date")).first()[0])
    first_day = (datetime.fromisoformat(last_day) - timedelta(days=days - 1)).date().isoformat()
    window = silver.filter(F.col("event_date").between(first_day, last_day)).withColumn(
        "event_date", F.col("event_date").cast("string"))
    quotes = window.filter(F.col("event_type") == "market_quote").select("asset_symbol", "event_date", "close_price")
    trades = window.filter(F.col("event_type") == "trade_executed").select(
        "asset_symbol", "event_date", "user_id", "trade_total")
    plain_q, plain_t = f"{warehouse}/plain_quotes", f"{warehouse}/plain_trades"
    quotes.write.mode("overwrite").parquet(plain_q)
    trades.write.mode("overwrite").parquet(plain_t)
    write = metrics.measure("bucketed_write", lambda: [
        persist_bucketed_table(quotes, table_name="bucketed_quotes", warehouse_path=warehouse, buckets=buckets),
        persist_bucketed_table(trades, table_name="bucketed_trades", warehouse_path=warehouse, buckets=buckets),
    ])
    write.pop("result")
    previous = {k: spark.conf.get(k) for k in ("spark.sql.autoBroadcastJoinThreshold",
                                                "spark.sql.requireAllClusterKeysForCoPartition")}
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    # Bucketed on asset_symbol only: let that satisfy the (asset_symbol, event_date) join distribution.
    spark.conf.set("spark.sql.requireAllClusterKeysForCoPartition", "false")
    enable_aqe(spark, False)
    results = {"days": days, "buckets": buckets, "bucketed_write": write}
    try:
        for name, (left, right) in {
            "plain": (spark.read.parquet(plain_q), spark.read.parquet(plain_t)),
            "bucketed": (spark.table("bucketed_quotes"), spark.table("bucketed_trades")),
        }.items():
            joined = left.join(right, ["asset_symbol", "event_date"])
            entry = metrics.measure(f"bucket_join_{name}", joined.count)
            entry["rows"] = entry.pop("result")
            plan = joined._jdf.queryExecution().executedPlan().toString()
            entry["exchanges"] = plan.count("Exchange hashpartitioning")
            entry["strategies"] = sorted(set(_join_strategies(joined)))
            results[name] = entry
    finally:
        for key, value in previous.items():
            spark.conf.set(key, value)
        enable_aqe(spark, True)
    return results


def run_lambda(spark, *, bronze: str, output: str, config: dict, mongo_uri: str | None, database: str,
               bucket_days: int) -> dict:
    """The whole batch layer on one dataset: Gold, MLlib + GraphFrames, bucketing, MongoDB views."""
    from spark.jobs.analytics.advanced_batch import run_advanced_analytics
    from spark.jobs.batch.market_batch import run_batch

    metrics = StageMetrics(spark)
    report: dict[str, Any] = {"environment": {"spark": spark.version, "master": spark.sparkContext.master,
                                              "driver_memory": spark.conf.get("spark.driver.memory", "default")}}
    batch = metrics.measure("market_batch", lambda: run_batch(
        spark, bronze_path=bronze, output_root=output, run_id="lambda", config=config))
    meta = batch.pop("result")
    report["market_batch"] = {**batch, "input_rows": meta["input_rows"], "silver_rows": meta["silver_rows"],
                              "rejected_rows": meta["rejected_rows"], "gold_datasets": sorted(meta["output_paths"])}
    spark.sparkContext.setCheckpointDir(f"{output}/checkpoints")
    advanced = metrics.measure("advanced_batch", lambda: run_advanced_analytics(
        spark, feature_path=meta["output_paths"]["portfolio_behavior_features"], silver_path=meta["silver_path"],
        output_root=output, run_id="lambda"))
    result = advanced.pop("result")
    report["advanced_batch"] = {**advanced, "segments": result["segment_metrics"], "graph": result["graph_metrics"]}
    profile = spark.read.parquet(result["outputs"]["cluster_profile"])
    report["advanced_batch"]["cluster_sizes"] = {
        int(r.cluster): int(r.member_count) for r in profile.select("cluster", "member_count").collect()}
    silver = spark.read.parquet(meta["silver_path"])
    report["bucketing"] = bucketing_experiment(spark, silver, metrics, days=bucket_days, buckets=8,
                                               warehouse=spark.conf.get("spark.sql.warehouse.dir"))
    if mongo_uri:
        from serving.mongo_setup import apply_schema
        from serving.mongo_sink import shared_client
        from spark.jobs.serving.batch_views import PublishSettings, publish_run

        db = shared_client(mongo_uri)[database]
        apply_schema(db)
        published = metrics.measure("batch_views", lambda: publish_run(
            spark, root=output, run_id="lambda", advanced_run_id="lambda",
            settings=PublishSettings(mongo_uri=mongo_uri, database=database)))
        summary = published.pop("result")
        report["batch_views"] = _batch_view_report(published, summary, db)
    return report


def _join_strategies(frame) -> list[str]:
    plan = frame._jdf.queryExecution().executedPlan().toString()
    return [name for name in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin") if name in plan]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build")
    b.add_argument("--export", type=Path, required=True)
    b.add_argument("--events", type=Path, required=True)
    b.add_argument("--bronze")
    b.add_argument("--users", type=int, default=400)
    b.add_argument("--seed", type=int, default=20261123)
    b.add_argument("--crypto-trades-per-quote", type=float, default=0.45)
    b.add_argument("--stock-trades-per-quote", type=float, default=20.0)
    r = sub.add_parser("run")
    r.add_argument("--bronze", required=True)
    r.add_argument("--output", required=True)
    r.add_argument("--report", type=Path, required=True)
    r.add_argument("--config", type=Path, default=Path(__file__).resolve().parents[3] / "spark/batch-config.example.json")
    r.add_argument("--join-days", type=int, default=60)
    lam = sub.add_parser("lambda", help="Gold, MLlib + GraphFrames, bucketing and MongoDB views in one run")
    lam.add_argument("--bronze", required=True)
    lam.add_argument("--output", required=True)
    lam.add_argument("--report", type=Path, required=True)
    lam.add_argument("--config", type=Path,
                     default=Path(__file__).resolve().parents[3] / "spark/batch-config.example.json")
    lam.add_argument("--mongo-uri", default=os.environ.get("MONGO_URI"))
    lam.add_argument("--database", default="finsight_lab")
    lam.add_argument("--bucket-days", type=int, default=14)
    for p in (b, r, lam):
        p.add_argument("--master", default="local[4]")
        p.add_argument("--driver-memory", default="3g")
    args = parser.parse_args(argv)

    summary: dict[str, Any] = {}
    if args.command == "build":
        summary["events"] = build_events(args.export, args.events, users=args.users, seed=args.seed,
                                         crypto_trades_per_quote=args.crypto_trades_per_quote,
                                         stock_trades_per_quote=args.stock_trades_per_quote)
        if not args.bronze:
            print(json.dumps(summary, indent=2))
            return 0
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master(args.master).appName(f"finsight-experiments-{args.command}")
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        # Keep stage data for the REST metrics; MLlib and GraphFrames run thousands of stages.
        .config("spark.ui.retainedStages", "20000")
        .config("spark.ui.retainedJobs", "10000")
        .config("spark.sql.ui.retainedExecutions", "5000")
    )
    if args.command == "lambda":
        from spark.lib.streaming_config import GRAPHFRAMES_PACKAGE

        warehouse = f"{Path(args.output).resolve()}/warehouse"
        builder = (
            builder.config("spark.jars.packages", GRAPHFRAMES_PACKAGE)
            .config("spark.sql.catalogImplementation", "hive")
            .config("spark.sql.warehouse.dir", warehouse)
            .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                    f"jdbc:derby:;databaseName={Path(args.output).resolve()}/metastore_db;create=true")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if args.command == "build":
            started = time.perf_counter()
            summary["bronze_rows"] = write_bronze(spark, str(args.events), args.bronze)
            summary["bronze_seconds"] = round(time.perf_counter() - started, 1)
        else:
            config = json.loads(args.config.read_text(encoding="utf-8"))
            if args.command == "lambda":
                summary = run_lambda(spark, bronze=args.bronze, output=args.output, config=config,
                                     mongo_uri=args.mongo_uri, database=args.database, bucket_days=args.bucket_days)
            else:
                summary = run_experiments(spark, bronze=args.bronze, output=args.output, config=config,
                                          join_days=args.join_days)
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    finally:
        spark.stop()
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
