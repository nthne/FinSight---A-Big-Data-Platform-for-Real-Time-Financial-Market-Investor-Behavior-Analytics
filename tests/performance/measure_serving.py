"""Read-only serving measurements from a Kubernetes helper pod."""
from __future__ import annotations

import json
import math
import os
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

from pymongo import MongoClient


def distribution(values):
    ordered = sorted(values)
    return {"samples": len(ordered), "p50_ms": ordered[math.ceil(.5 * len(ordered)) - 1],
            "p95_ms": ordered[math.ceil(.95 * len(ordered)) - 1], "max_ms": ordered[-1]}


def main():
    result = {"measured_at": datetime.now(UTC).isoformat(), "percentile_method": "nearest rank, ceil(q*n)",
              "measurement_location": "Kubernetes helper pod to ClusterIP services",
              "frontend_boundary": "HTTP response body only; excludes authentication data fetch, hydration and browser rendering"}
    with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10000) as client:
        db = client[os.environ.get("MONGO_DATABASE", "finsight")]
        db.command("ping")
        ping, latest = [], []
        for _ in range(100):
            started = time.perf_counter()
            db.command("ping")
            ping.append((time.perf_counter() - started) * 1000)
            started = time.perf_counter()
            rows = list(db.latest_market_metrics.find({}))
            latest.append((time.perf_counter() - started) * 1000)
        result["mongodb"] = {"ping": distribution(ping), "latest_query": distribution(latest), "latest_documents": len(rows)}
    result["frontend"] = []
    for path in ("/api/health", "/analytics", "/api/metrics"):
        samples, statuses = [], {}
        for index in range(21):
            started = time.perf_counter()
            with urllib.request.urlopen("http://finsight-app" + path, timeout=30) as response:
                response.read()
                status = str(response.status)
            elapsed = (time.perf_counter() - started) * 1000
            if index:
                samples.append(elapsed)
                statuses[status] = statuses.get(status, 0) + 1
            else:
                cold = elapsed
        result["frontend"].append({"path": path, "cold_ms": cold, "statuses": statuses, **distribution(samples)})
    targets = json.load(urllib.request.urlopen("http://prometheus:9090/api/v1/targets", timeout=15))
    result["prometheus_targets"] = [{"job": item["labels"].get("job"), "health": item["health"],
                                       "last_error": item.get("lastError", "")} for item in targets["data"]["activeTargets"]]
    Path("/audit/serving-metrics.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
