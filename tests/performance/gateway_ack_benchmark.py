"""Compare acknowledgment strategies through real HTTP gateways and Kafka.

Use only dedicated probe topics; the source payloads are read from the audit snapshot.
"""
import argparse
import http.client
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from urllib.parse import urlsplit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--count", type=int, default=2000)
    args = parser.parse_args()
    destination = urlsplit(args.gateway)
    local = threading.local()
    with Path(args.source).open() as stream:
        events = [json.loads(line) for line in islice(stream, args.count)]

    def send(event):
        if not hasattr(local, "connection"):
            local.connection = http.client.HTTPConnection(destination.hostname, destination.port, timeout=30)
        event["ingestion_time"] = datetime.now(UTC).isoformat()
        started = time.perf_counter()
        local.connection.request("POST", "/v1/events", json.dumps(event), {
            "content-type": "application/json", "x-ingestion-token": "full-replay-local-only"})
        response = local.connection.getresponse()
        body = json.loads(response.read())
        if response.status != 202 or body.get("event_id") != event["event_id"]:
            raise RuntimeError(f"Invalid response: {response.status}")
        return (time.perf_counter() - started) * 1000

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=64) as pool:
        durations = sorted(pool.map(send, events))
    result = {"events": len(durations), "elapsed_seconds": time.perf_counter() - started,
              "p50_ms": durations[(len(durations) - 1) // 2],
              "p95_ms": durations[__import__("math").ceil(len(durations) * .95) - 1]}
    result["events_per_second"] = len(durations) / result["elapsed_seconds"]
    Path(args.output).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
