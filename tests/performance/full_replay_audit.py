"""Read-only Supabase snapshot and real full-replay audit helpers.

Run inside the repository's ingestion/Spark containers with /audit writable.
Provider rows remain in the ignored .tmp directory, never in tracked evidence.
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import sqlite3
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit


def save(path: Path, value: dict) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")
    temporary.replace(path)


def month_ranges(start: datetime, end: datetime):
    while start <= end:
        boundary = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        boundary = boundary.replace(year=boundary.year + 1, month=1) if boundary.month == 12 else boundary.replace(month=boundary.month + 1)
        yield start, min(end, boundary - timedelta(microseconds=1))
        start = boundary


def export_snapshot(args) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from ingestion.producers.supabase_market_export import _load_dotenv
    from ingestion.producers.supabase_market_replay import HttpJsonClient, SupabaseReader, SOURCES, parse_iso, to_quote_event, utc_iso

    _load_dotenv(Path(".env"))
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_SECRET_KEY")
    reader = SupabaseReader(HttpJsonClient(os.environ["SUPABASE_URL"], key))
    assets = reader.assets()
    fence = parse_iso(args.until)
    folder = Path(args.directory)
    folder.mkdir(parents=True, exist_ok=True)
    save(folder / "assets.json", assets)
    schema = pa.schema([(name, pa.string()) for name in (
        "event_id", "asset_symbol", "event_time", "source", "payload_sha256")])

    def export_month(bounds):
        lower, upper = bounds
        name = lower.strftime("%Y-%m")
        done = folder / f"source-{name}.done.json"
        if done.exists():
            return json.loads(done.read_text())
        events_path = folder / f"source-{name}.jsonl"
        manifest_path = folder / f"manifest-{name}.parquet"
        count, by_source, digest = 0, Counter(), hashlib.sha256()
        batch = []
        with events_path.open("w") as stream, pq.ParquetWriter(manifest_path, schema, compression="snappy") as manifest:
            for row in reader.iter_prices(since=utc_iso(lower), until=utc_iso(upper), after=None,
                                          page_size=1000, max_events=10_000_000, sources=SOURCES):
                asset = assets[str(row["asset_id"])]
                event = to_quote_event(row, asset, utc_iso(fence))
                line = json.dumps(event, separators=(",", ":"), sort_keys=True) + "\n"
                stream.write(line)
                digest.update(line.encode())
                payload = json.dumps(event["payload"], separators=(",", ":"), sort_keys=True)
                batch.append({"event_id": event["event_id"], "asset_symbol": event["asset_symbol"],
                              "event_time": event["event_time"], "source": event["source"],
                              "payload_sha256": hashlib.sha256(payload.encode()).hexdigest()})
                count += 1
                by_source[event["source"]] += 1
                if len(batch) == 1000:
                    manifest.write_table(pa.Table.from_pylist(batch, schema=schema))
                    batch.clear()
            if batch:
                manifest.write_table(pa.Table.from_pylist(batch, schema=schema))
        result = {"month": name, "rows": count, "by_source": dict(by_source),
                  "events_sha256": digest.hexdigest(), "bytes": events_path.stat().st_size}
        save(done, result)
        print(json.dumps({"stage": "snapshot_month", **result}), flush=True)
        return result

    started = time.time()
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(export_month, month_ranges(parse_iso(args.since), fence)))
    counts = Counter()
    for result in results:
        counts.update(result["by_source"])
    import pyarrow.dataset as ds
    ids = ds.dataset([str(path) for path in folder.glob("manifest-*.parquet")]).to_table(columns=["event_id"]).column(0).to_pylist()
    result = {"cutoff_utc": args.until, "since_utc": args.since, "rows": len(ids), "distinct_event_ids": len(set(ids)),
              "by_source": dict(counts), "parts": results, "elapsed_seconds": time.time() - started,
              "expected_rows": args.expected}
    save(folder / "snapshot.json", result)
    if len(ids) != args.expected or len(set(ids)) != args.expected:
        raise RuntimeError(f"Snapshot reconciliation failed: {len(ids)} rows, {len(set(ids))} unique; expected {args.expected}")
    print(json.dumps({"stage": "snapshot_complete", **{k: v for k, v in result.items() if k != "parts"}}), flush=True)


def publish_snapshot(args) -> None:
    folder = Path(args.directory)
    snapshot = json.loads((folder / "snapshot.json").read_text())
    db = sqlite3.connect(folder / "delivery.sqlite")
    db.execute("pragma journal_mode=WAL")
    db.execute("create table if not exists delivery(event_id text primary key, sent_at real, acked_at real, duration_ms real, attempts integer)")
    completed = {row[0] for row in db.execute("select event_id from delivery")}
    local = threading.local()
    destination = urlsplit(args.gateway)
    token = os.environ.get("INGESTION_GATEWAY_TOKEN", "full-replay-local-only")

    def send(event):
        sent = time.time()
        event["ingestion_time"] = datetime.fromtimestamp(sent, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        body = json.dumps(event, separators=(",", ":")).encode()
        for attempt in range(1, 4):
            connection = getattr(local, "connection", None)
            if connection is None:
                connection = http.client.HTTPConnection(destination.hostname, destination.port, timeout=30)
                local.connection = connection
            try:
                connection.request("POST", "/v1/events", body, {"content-type": "application/json", "x-ingestion-token": token})
                response = connection.getresponse()
                payload = response.read()
                if response.status != 202:
                    raise RuntimeError(f"Gateway HTTP {response.status} for event {event['event_id']}")
                acknowledgment = json.loads(payload)
                if acknowledgment.get("event_id") != event["event_id"] or acknowledgment.get("status") != "accepted":
                    raise RuntimeError("Gateway acknowledgment mismatch")
                acked = time.time()
                return event["event_id"], sent, acked, (acked - sent) * 1000, attempt
            except (OSError, http.client.HTTPException):
                connection.close()
                local.connection = None
                if attempt == 3:
                    raise
                time.sleep(attempt)

    started, submitted, last_reported = time.time(), 0, 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for path in sorted(folder.glob("source-*.jsonl")):
            batch = []
            with path.open() as stream:
                for line in stream:
                    event = json.loads(line)
                    if event["event_id"] in completed:
                        continue
                    batch.append(event)
                    if len(batch) < 2000:
                        continue
                    results = list(pool.map(send, batch))
                    db.executemany("insert or replace into delivery values(?,?,?,?,?)", results)
                    db.commit()
                    submitted += len(results)
                    save(folder / "publish-progress.json", {"acknowledged": len(completed) + submitted,
                         "expected": snapshot["rows"], "elapsed_seconds": time.time() - started})
                    if submitted - last_reported >= 10000:
                        print(json.dumps({"stage": "gateway", "acknowledged": len(completed) + submitted,
                                          "expected": snapshot["rows"], "elapsed_seconds": round(time.time() - started, 1)}), flush=True)
                        last_reported = submitted
                    batch.clear()
                if batch:
                    results = list(pool.map(send, batch))
                    db.executemany("insert or replace into delivery values(?,?,?,?,?)", results)
                    db.commit()
                    submitted += len(results)
    samples = [row[0] for row in db.execute("select duration_ms from delivery order by duration_ms")]
    result = {"acknowledged": len(samples), "expected": snapshot["rows"], "elapsed_seconds": time.time() - started,
              "p50_ack_ms": samples[max(0, (len(samples) + 1) // 2 - 1)],
              "p95_ack_ms": samples[max(0, __import__('math').ceil(len(samples) * .95) - 1)],
              "max_ack_ms": samples[-1], "retries": db.execute("select sum(attempts-1) from delivery").fetchone()[0]}
    save(folder / "publish.json", result)
    db.close()
    if len(samples) != snapshot["rows"]:
        raise RuntimeError("Not all snapshot events were acknowledged")
    (folder / "publisher.done").write_text(datetime.now(UTC).isoformat())
    print(json.dumps({"stage": "gateway_complete", **result}), flush=True)


def verify_source_snapshot(args) -> None:
    folder = Path(args.directory)
    expected = json.loads((folder / "source-id-audit.json").read_text(encoding="utf-8-sig"))
    ids = {}
    for path in sorted(folder.glob("source-*.jsonl")):
        with path.open() as stream:
            for line in stream:
                event = json.loads(line)
                ids.setdefault(event["source"], []).append(event["payload"]["quote_id"])
    result = {}
    for source, values in ids.items():
        digest = hashlib.md5(",".join(sorted(values)).encode()).hexdigest()
        result[source] = {"rows": len(values), "sorted_price_ids_md5": digest,
                          "matches_sql": len(values) == expected[source]["rows"] and digest == expected[source]["sorted_price_ids_md5"]}
    passed = set(result) == set(expected) and all(row["matches_sql"] for row in result.values())
    save(folder / "source-verification.json", {"passed": passed, "sources": result})
    print(json.dumps({"stage": "source_id_verification", "passed": passed, "sources": result}), flush=True)
    if not passed:
        raise RuntimeError("Exported source IDs differ from the read-only SQL audit")


def land_bronze(args) -> None:
    from dataclasses import asdict
    from confluent_kafka import Consumer, KafkaError
    from ingestion.producers.market_producer import EventContract
    from storage.jobs.bronze_writer import BronzeWriter, KafkaMetadata

    folder = Path(args.directory)
    writer = BronzeWriter(args.base, EventContract.from_file("data-contracts/events.schema.json"))
    progress_path = folder / "bronze.json"
    progress = json.loads(progress_path.read_text()) if progress_path.exists() else {"runs": [], "received": 0, "accepted": 0, "rejected": 0, "duplicates": 0}
    started = time.time()
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
      "group.id": os.environ["BRONZE_CONSUMER_GROUP"], "auto.offset.reset": "earliest",
      "enable.auto.commit": False, "isolation.level": "read_committed",
      "queued.max.messages.kbytes": 65536, "fetch.max.bytes": 16777216,
      "max.partition.fetch.bytes": 8388608})
    consumer.subscribe(os.environ["BRONZE_TOPICS"].split(","))
    idle_since = time.monotonic()
    events, metadata = [], []
    try:
        while True:
            message = consumer.poll(1)
            if message is not None:
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(message.error()))
                events.append(json.loads(message.value().decode()))
                metadata.append(KafkaMetadata(topic=message.topic(), partition=message.partition(), offset=message.offset()))
                idle_since = time.monotonic()
            idle = time.monotonic() - idle_since
            if events and (len(events) >= 10000 or idle >= 5):
                run_id = f"{args.run_id}-{len(progress['runs']):04d}"
                counters = writer.write_run(events, run_id=run_id, kafka_metadata=metadata)
                consumer.commit(asynchronous=False)
                progress["runs"].append({"run_id": run_id, "completed_at": time.time(), "counters": asdict(counters)})
                for key in ("received", "accepted", "rejected"):
                    progress[key] += getattr(counters, key)
                progress["duplicates"] += counters.duplicate
                progress["elapsed_seconds_this_invocation"] = time.time() - started
                save(progress_path, progress)
                print(json.dumps({"stage": "bronze", "received": progress["received"], "accepted": progress["accepted"], "rejected": progress["rejected"]}), flush=True)
                events.clear()
                metadata.clear()
            if not events and idle >= 20 and (folder / "publisher.done").exists():
                break
    finally:
        consumer.close()
    progress["completed_at"] = datetime.now(UTC).isoformat()
    save(progress_path, progress)
    print(json.dumps({"stage": "bronze_complete", **{k: v for k, v in progress.items() if k != "runs"}}), flush=True)


def run_stream(args) -> None:
    from spark.jobs.streaming.common import SinkTarget, attach_progress_listener
    from spark.jobs.streaming.market_stream import start_market_queries
    from spark.lib.streaming_config import StreamingConfig, build_spark_session
    from spark.lib.streaming_sources import kafka_source

    cfg = StreamingConfig.from_env()
    spark = build_spark_session("finsight-full-replay-stream", cfg)
    master = spark.sparkContext.master
    if os.environ.get("REQUIRE_KUBERNETES_SPARK") == "true" and not master.startswith("k8s://"):
        raise RuntimeError(f"Expected a Kubernetes Spark master, got {master}")
    application_id = spark.sparkContext.applicationId
    print(json.dumps({"spark_master": master, "spark_application_id": application_id}), flush=True)
    target = SinkTarget(cfg)
    attach_progress_listener(spark, target)
    queries = start_market_queries(kafka_source(spark, cfg, [cfg.market_topic]), cfg, target,
                                   ["market_1m"], trigger={"availableNow": True})
    try:
        for query in queries:
            query.awaitTermination()
            if query.exception():
                raise RuntimeError(str(query.exception()))
    finally:
        spark.stop()
    save(Path(args.directory) / "stream.json", {"completed_at": datetime.now(UTC).isoformat(), "status": "completed",
         "spark_master": master, "spark_application_id": application_id})


def create_audit_gateway():
    from ingestion.api import TOPICS_BY_EVENT_TYPE, create_app
    TOPICS_BY_EVENT_TYPE["market_quote"] = os.environ["FULL_REPLAY_TOPIC"]
    return create_app()


def prepare_k8s_source(args):
    """Transfer the frozen source Bronze and prove its IDs before K8s replay."""
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.fs as fs
    import pyarrow.parquet as pq
    from storage.jobs.bronze_writer import _filesystem_for_uri

    folder = Path(args.directory)
    folder.mkdir(parents=True, exist_ok=True)
    expected_hashes = json.loads(Path("/opt/finsight/audit/source-id-audit.json").read_text())
    source_fs = fs.S3FileSystem(access_key=os.environ["SOURCE_MINIO_ACCESS_KEY"],
       secret_key=os.environ["SOURCE_MINIO_SECRET_KEY"], endpoint_override="host.docker.internal:9000",
       scheme="http", region="us-east-1", force_virtual_addressing=False)
    target_fs, target_root = _filesystem_for_uri(args.base)
    original = "fin-sight/audits/full-20261213T112202Z/bronze"
    target = target_root + "/bronze"
    files = [item for item in source_fs.get_file_info(fs.FileSelector(original, recursive=True))
             if item.type == fs.FileType.File and item.path.endswith(".parquet")]

    def transfer(item):
        destination = target + item.path[len(original):]
        with source_fs.open_input_stream(item.path) as source, target_fs.open_output_stream(destination) as sink:
            while block := source.read(1024 * 1024):
                sink.write(block)
        return destination

    with ThreadPoolExecutor(max_workers=8) as pool:
        paths = list(pool.map(transfer, files))
    dataset = ds.dataset(paths, filesystem=target_fs, format="parquet")
    schema = pa.schema([(name, pa.string()) for name in ("event_id", "asset_symbol", "event_time", "source", "payload_sha256")])
    ids, per_source_ids, count = set(), {}, 0
    with (folder / "source-all.jsonl").open("w") as stream, pq.ParquetWriter(folder / "manifest-all.parquet", schema, compression="snappy") as manifest:
        for batch in dataset.to_batches(columns=["raw_event_json"], batch_size=2000):
            metadata = []
            for raw in batch.column(0).to_pylist():
                event = json.loads(raw)
                stream.write(json.dumps(event, separators=(",", ":"), sort_keys=True) + "\n")
                ids.add(event["event_id"])
                count += 1
                per_source_ids.setdefault(event["source"], []).append(event["payload"]["quote_id"])
                payload = json.dumps(event["payload"], separators=(",", ":"), sort_keys=True)
                metadata.append({"event_id": event["event_id"], "asset_symbol": event["asset_symbol"], "event_time": event["event_time"],
                                 "source": event["source"], "payload_sha256": hashlib.sha256(payload.encode()).hexdigest()})
            manifest.write_table(pa.Table.from_pylist(metadata, schema=schema))
    sources = {}
    for source, values in per_source_ids.items():
        checksum = hashlib.md5(",".join(sorted(values)).encode()).hexdigest()
        sources[source] = {"rows": len(values), "sorted_price_ids_md5": checksum,
          "matches_sql": checksum == expected_hashes[source]["sorted_price_ids_md5"] and len(values) == expected_hashes[source]["rows"]}
    passed = count == len(ids) == args.expected and set(sources) == set(expected_hashes) and all(row["matches_sql"] for row in sources.values())
    save(folder / "source-verification.json", {"passed": passed, "sources": sources})
    save(folder / "snapshot.json", {"rows": count, "distinct_event_ids": len(ids), "expected_rows": args.expected,
         "cutoff_utc": args.until, "by_source": {key: value["rows"] for key, value in sources.items()}, "source_parquet_files": len(paths)})
    if not passed:
        raise RuntimeError("Kubernetes source snapshot does not match the frozen Supabase ID audit")
    print(json.dumps({"stage": "kubernetes_source_ready", "events": count, "distinct_event_ids": len(ids), "source_verified": passed}), flush=True)


def run_gateway(args):
    import uvicorn
    uvicorn.run("full_replay_audit:create_audit_gateway", factory=True, host="0.0.0.0", port=8080,
                workers=args.workers, access_log=False)


def verify_pipeline(args):
    from pyspark.sql import SparkSession, functions as F
    from pymongo import MongoClient
    folder = Path(args.directory)
    spark = (SparkSession.builder.appName("finsight-full-replay-verification")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.1").getOrCreate())
    result = {"started_at": datetime.now(UTC).isoformat(), "checks": {}, "counts": {}}
    checks, counts = result["checks"], result["counts"]
    base = args.base.replace("s3://", "s3a://").rstrip("/")
    expected = spark.read.parquet(str(folder / "manifest-*.parquet")).cache()
    bronze = spark.read.parquet(base + "/bronze").cache()
    silver = spark.read.parquet(f"{base}/silver/run_id={args.run_id}").cache()
    expected_n = expected.count()
    counts["source"] = expected_n

    all_rejected = spark.read.parquet(f"{base}/quality/rejected/run_id={args.run_id}").cache()
    rejected = all_rejected.filter(F.col("quality_error") != "DUPLICATE_EVENT_ID").cache()
    accepted_expected = expected.join(rejected.select("event_id").distinct(), "event_id", "left_anti").cache()

    def reconcile_ids(name, frame, expected_frame=expected):
        ids = frame.select("event_id").distinct().cache()
        counts[name + "_physical"] = frame.count()
        counts[name + "_distinct_ids"] = ids.count()
        missing = expected_frame.select("event_id").join(ids, "event_id", "left_anti").count()
        extra = ids.join(expected_frame.select("event_id"), "event_id", "left_anti").count()
        checks[name + "_ids"] = {"passed": missing == 0 and extra == 0, "missing": missing, "extra": extra}
        if "payload_json" in frame.columns:
            mismatch = (frame.select("event_id", F.sha2("payload_json", 256).alias("actual_sha"))
                        .join(expected.select("event_id", "payload_sha256"), "event_id")
                        .filter(F.col("actual_sha") != F.col("payload_sha256")).count())
            checks[name + "_payload"] = {"passed": mismatch == 0, "mismatched_rows": mismatch}
        ids.unpersist()
        print(json.dumps({"stage": "verify", "completed": name, "counts": counts}), flush=True)

    reconcile_ids("bronze", bronze)
    reconcile_ids("silver", silver, accepted_expected)
    counts["silver_rejected"] = rejected.count()
    counts["silver_duplicate_copies_removed"] = all_rejected.filter(F.col("quality_error") == "DUPLICATE_EVENT_ID").count()
    source_accounted = silver.select("event_id").unionByName(rejected.select("event_id"))
    reconcile_ids("silver_and_quarantine", source_accounted)
    overlap = silver.select("event_id").join(rejected.select("event_id"), "event_id").count()
    checks["silver_quarantine_disjoint"] = {"passed": overlap == 0, "overlap": overlap}
    rejected_details = rejected.select("event_id", "source", "asset_symbol", "quality_error", "payload_json").collect()
    result["quality_rejections"] = []
    for row in rejected_details:
        payload = json.loads(row.payload_json)
        bad_range = ((payload.get("high_price") is not None and payload["close_price"] > payload["high_price"])
                     or (payload.get("low_price") is not None and payload["close_price"] < payload["low_price"]))
        result["quality_rejections"].append({"event_id": row.event_id, "source": row.source,
          "asset_symbol": row.asset_symbol, "quality_error": row.quality_error, "close_outside_ohlc_range": bad_range})
    checks["quarantine_explained"] = {"passed": all(row["close_outside_ohlc_range"] for row in result["quality_rejections"])}
    counts["price_outlier"] = silver.filter(F.col("is_price_outlier")).count()
    gold_daily = spark.read.parquet(f"{base}/gold/market_daily/run_id={args.run_id}")
    counts["gold_daily_source_events"] = gold_daily.agg(F.sum("quote_count")).first()[0]
    checks["gold_daily_coverage"] = {"passed": counts["gold_daily_source_events"] + counts["price_outlier"] == counts["silver_physical"]}
    gold_windows = spark.read.parquet(f"{base}/gold/market_windows_1m/run_id={args.run_id}").cache()
    counts["gold_1m_rows"] = gold_windows.count()
    counts["gold_1m_source_events"] = gold_windows.agg(F.sum("quote_count")).first()[0]
    checks["gold_1m_coverage"] = {"passed": counts["gold_1m_source_events"] == counts["silver_physical"]}

    client = MongoClient(os.environ["MONGO_URI"], tz_aware=True)
    db = client[os.environ["MONGO_DATABASE"]]
    cutoff = db.lambda_state.find_one({"_id": "market:1m"})["batch_cutoff"]
    result["lambda_cutoff_1m"] = cutoff.isoformat()
    result["mongodb_collections"] = {name: db[name].count_documents({}) for name in db.list_collection_names()}
    projection = {key: 1 for key in ("series_key", "layer", "granularity", "window_end", "quote_count", "open", "high", "low", "close", "last_event_time")}
    mongo_path = folder / "mongo-1m.jsonl"
    with mongo_path.open("w") as stream:
        for doc in db.asset_time_series_summary.find({"granularity": "1m"}, projection):
            stream.write(json.dumps(doc, default=lambda value: value.isoformat(), separators=(",", ":")) + "\n")
    actual = spark.read.json(str(mongo_path)).withColumn("window_end", F.to_timestamp("window_end"))
    served = actual.filter(((F.col("layer") == "batch") & (F.col("window_end") <= F.lit(cutoff))) |
                           ((F.col("layer") == "speed") & (F.col("window_end") > F.lit(cutoff)))).cache()
    speed = actual.filter(F.col("layer") == "speed").cache()

    def reconcile_windows(name, frame, expected_windows=gold_windows):
        columns = ["series_key", "quote_count", "open", "high", "low", "close"]
        expected_frame = expected_windows.select(*columns)
        actual_frame = frame.select(*columns)
        missing = expected_frame.exceptAll(actual_frame).count()
        extra = actual_frame.exceptAll(expected_frame).count()
        checks[name] = {"passed": missing == 0 and extra == 0, "missing_or_changed": missing, "extra_or_changed": extra}
        counts[name + "_documents"] = frame.count()
        counts[name + "_source_events"] = frame.agg(F.sum("quote_count")).first()[0]
        print(json.dumps({"stage": "verify", "completed": name, "check": checks[name]}), flush=True)

    # The speed parser validates numeric fields; batch additionally rejects
    # inconsistent OHLC ranges. Verify speed against its full source policy,
    # and the authoritative Lambda view against accepted batch Gold.
    from spark.jobs.streaming.market_stream import market_events, market_window_metrics
    from spark.lib.streaming_config import StreamingConfig, MARKET_1M
    speed_expected = market_window_metrics(
        market_events(bronze.select(F.col("raw_event_json").alias("value")), StreamingConfig()),
        MARKET_1M, "10 minutes", layer="speed")
    reconcile_windows("mongodb_speed", speed, speed_expected)
    reconcile_windows("mongodb_lambda_served", served)
    result["findings"] = [{"code": "SPEED_BATCH_OHLC_POLICY_DIFFERENCE", "events": counts["silver_rejected"],
      "description": "Numeric-valid quotes with close outside the supplied OHLC range are provisional in speed and quarantined by batch. The active Lambda view matches accepted Gold."}]
    latest = list(db.latest_market_metrics.find({}, {"_id": 1, "last_price": 1, "currency": 1}))
    counts["latest_market_documents"] = len(latest)

    # Successful command callbacks provide actual MongoDB acknowledgment times.
    acknowledgments = {}
    command_errors = 0
    for path in (folder / "mongo-acks").glob("*.jsonl"):
        with path.open() as stream:
            for line in stream:
                record = json.loads(line)
                if record["write_errors"] or record["write_concern_error"]:
                    command_errors += 1
                    continue
                if record["collection"] != "asset_time_series_summary":
                    continue
                for key in record["ids"]:
                    acknowledgments[key] = min(acknowledgments.get(key, float("inf")), record["acknowledged_at"])
    checks["mongo_rpc_errors"] = {"passed": command_errors == 0, "failed_command_batches": command_errors}
    acknowledgment_path = folder / "acknowledgments.jsonl"
    with acknowledgment_path.open("w") as stream:
        for key, moment in acknowledgments.items():
            stream.write(json.dumps({"mongo_id": key, "acked_at": moment}) + "\n")
    delivery_db = sqlite3.connect(folder / "delivery.sqlite")
    delivery_path = folder / "delivery.jsonl"
    with delivery_path.open("w") as stream:
        for event_id, sent in delivery_db.execute("select event_id,sent_at from delivery"):
            stream.write(json.dumps({"event_id": event_id, "sent_at": sent}) + "\n")
    delivery_db.close()
    window_end = F.date_trunc("minute", F.to_timestamp("event_time")) + F.expr("INTERVAL 1 MINUTE")
    correlation = (accepted_expected.withColumn("window_end", window_end)
                   .withColumn("layer", F.when(F.col("window_end") <= F.lit(cutoff), "batch").otherwise("speed"))
                   .withColumn("mongo_id", F.concat_ws("|", "layer", F.lit("mkt"), "asset_symbol", F.lit("1m"),
                     F.date_format(F.date_trunc("minute", F.to_timestamp("event_time")), "yyyy-MM-dd'T'HH:mm:ss'Z'"))))
    correlated = (correlation.join(spark.read.json(str(delivery_path)), "event_id")
                  .join(spark.read.json(str(acknowledgment_path)), "mongo_id", "left")
                  .withColumn("latency_ms", (F.col("acked_at") - F.col("sent_at")) * 1000)).cache()
    timing_count = correlated.filter(F.col("latency_ms").isNotNull()).count()
    checks["latency_sample_coverage"] = {"passed": timing_count == counts["silver_physical"], "samples": timing_count,
                                         "quality_rejected_events_excluded": counts["silver_rejected"]}
    quantiles = correlated.approxQuantile("latency_ms", [.5, .95, 1.0], 0.0)
    result["full_replay_latency"] = {"samples": timing_count, "p50_ms": quantiles[0], "p95_ms": quantiles[1], "max_ms": quantiles[2],
       "boundary": "Gateway request send to successful MongoDB acknowledgment of its active 1m Lambda window. Includes offline replay barrier, stream startup, batch rebuild and publication; not steady-state streaming latency."}
    result["passed"] = all(value["passed"] for value in checks.values())
    result["completed_at"] = datetime.now(UTC).isoformat()
    save(folder / "verification.json", result)
    print(json.dumps({"stage": "verification_complete", **result}), flush=True)
    spark.stop()
    client.close()
    if not result["passed"]:
        raise RuntimeError("Full replay verification found a mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["export", "verify-source", "k8s-source", "gateway", "publish", "bronze", "stream", "verify"])
    parser.add_argument("--directory", default="/audit")
    parser.add_argument("--until")
    parser.add_argument("--since", default="2025-06-01T00:00:00Z")
    parser.add_argument("--expected", type=int)
    parser.add_argument("--gateway", default="http://full-replay-gateway:8080")
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--base")
    parser.add_argument("--run-id", default="full-replay")
    args = parser.parse_args()
    {"export": export_snapshot, "verify-source": verify_source_snapshot, "k8s-source": prepare_k8s_source, "gateway": run_gateway, "publish": publish_snapshot,
     "bronze": land_bronze, "stream": run_stream, "verify": verify_pipeline}[args.mode](args)


if __name__ == "__main__":
    main()
