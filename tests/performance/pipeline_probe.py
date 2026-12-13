"""Container-side helpers for run_pipeline_benchmark.mjs (no mocked services)."""
from __future__ import annotations

import argparse
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict


def kafka_snapshot(topics: list[str], group: str) -> dict:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "group.id": group, "enable.auto.commit": False,
    })
    try:
        metadata = consumer.list_topics(timeout=15)
        partitions = [TopicPartition(topic, partition)
                      for topic in topics for partition in metadata.topics[topic].partitions]
        committed = consumer.committed(partitions, timeout=15)
        rows = []
        for partition in committed:
            low, high = consumer.get_watermark_offsets(partition, timeout=15, cached=False)
            offset = partition.offset if partition.offset >= 0 else None
            rows.append({"topic": partition.topic, "partition": partition.partition,
                         "earliest_offset": low, "log_end_offset": high,
                         "committed_offset": offset,
                         "expired_before_committed": max(0, low - offset) if offset is not None else None,
                         "readable_backlog": max(0, high - max(low, offset)) if offset is not None else None,
                         "lag": max(0, high - offset) if offset is not None else None})
        return {"group": group, "partitions": rows,
                "known_lag_total": sum(row["lag"] or 0 for row in rows),
                "uncommitted_partitions": sum(row["lag"] is None for row in rows)}
    finally:
        consumer.close()


def storage_snapshot(base: str) -> dict:
    import pyarrow.fs as fs
    import pyarrow.parquet as pq
    from storage.jobs.bronze_writer import _filesystem_for_uri

    filesystem, root = _filesystem_for_uri(base)
    def list_files(path):
        return filesystem.get_file_info(fs.FileSelector(path, recursive=True, allow_not_found=True))

    runs = sorted([item for item in list_files(f"{root}/_runs") if item.type == fs.FileType.File
                   and item.size > 0 and "/part-" in item.path and item.path.endswith(".txt")],
                  key=lambda item: item.mtime_ns, reverse=True)
    latest = None
    if runs:
        with filesystem.open_input_stream(runs[0].path) as stream:
            latest = json.loads(stream.read().decode())
    stages = {}
    for stage in ("bronze", "silver", "gold"):
        prefixes = [f"{root}/bronze"] if stage == "bronze" else []
        if latest and stage == "silver":
            prefixes = [latest["silver_path"].replace("s3a://", "").replace("s3://", "")]
        if latest and stage == "gold":
            prefixes = [path.replace("s3a://", "").replace("s3://", "") for path in latest["output_paths"].values()]
        paths = [item for prefix in prefixes for item in list_files(prefix)
                 if item.type == fs.FileType.File and item.path.endswith(".parquet")]
        with ThreadPoolExecutor(max_workers=8) as pool:
            rows = sum(pool.map(lambda item: pq.read_metadata(item.path, filesystem=filesystem).num_rows, paths))
        stages[stage] = {"scope": "all landed runs" if stage == "bronze" else "latest completed batch run only",
                         "parquet_files": len(paths), "bytes": sum(item.size for item in paths),
                         "physical_rows": rows if prefixes else None}
    # Gold has multiple aggregation grains; its row count is not an event count.
    return {"base_uri": base, "stages": stages, "latest_batch": latest}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["gateway", "stream", "kafka", "storage", "bronze"])
    parser.add_argument("--topic", default="market-quotes")
    parser.add_argument("--group", default="finsight-bronze-v1")
    parser.add_argument("--base", default="s3://fin-sight")
    parser.add_argument("--run-id")
    parser.add_argument("--events", type=int, default=100)
    args = parser.parse_args()
    if args.mode == "gateway":
        import uvicorn
        from ingestion.api import TOPICS_BY_EVENT_TYPE, create_app
        TOPICS_BY_EVENT_TYPE["market_quote"] = args.topic
        uvicorn.run(create_app(), host="0.0.0.0", port=8080, access_log=False)
    elif args.mode == "stream":
        from spark.jobs.streaming.common import SinkTarget, attach_progress_listener, await_queries
        from spark.jobs.streaming.market_stream import start_market_queries
        from spark.lib.streaming_config import StreamingConfig, build_spark_session
        from spark.lib.streaming_sources import kafka_source
        cfg = StreamingConfig.from_env()
        spark = build_spark_session("finsight-latency-benchmark", cfg, master="local[2]")
        target = SinkTarget(cfg)
        attach_progress_listener(spark, target)
        queries = start_market_queries(kafka_source(spark, cfg, [cfg.market_topic]), cfg, target, ["market_1m"])
        print("BENCHMARK_QUERY_READY", flush=True)
        await_queries(spark, queries)
    elif args.mode == "kafka":
        print(json.dumps(kafka_snapshot(args.topic.split(","), args.group)))
    elif args.mode == "storage":
        print(json.dumps(storage_snapshot(args.base)))
    else:
        from ingestion.producers.market_producer import EventContract
        from storage.jobs.bronze_writer import BronzeWriter
        from storage.jobs.kafka_to_bronze import consume_bounded, write_and_commit
        started = time.perf_counter()
        events, metadata, consumer = consume_bounded(args.events, 10)
        counters = write_and_commit(events, metadata, consumer,
                                   BronzeWriter(args.base, EventContract.from_file("data-contracts/events.schema.json")),
                                   run_id=args.run_id)
        print(json.dumps({"counters": asdict(counters), "duration_seconds": time.perf_counter() - started}))


if __name__ == "__main__":
    main()
