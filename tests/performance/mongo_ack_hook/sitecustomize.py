"""Opt-in serving-write timings, loaded only by the audit container PYTHONPATH."""
import json
import os
import threading
import time
from pathlib import Path

if os.environ.get("FINSIGHT_ACK_DIR"):
    from pymongo import monitoring

    class ServingWriteAcknowledgments(monitoring.CommandListener):
        def __init__(self):
            self.pending = {}
            self.lock = threading.Lock()

        def started(self, event):
            if event.command_name != "update" or event.database_name != os.environ.get("MONGO_DATABASE"):
                return
            collection = event.command.get("update")
            if collection not in {"asset_time_series_summary", "latest_market_metrics"}:
                return
            expected_run = os.environ.get("FINSIGHT_AUDIT_RUN_ID")
            ids = [operation.get("q", {}).get("_id") for operation in event.command.get("updates", [])
                   if not expected_run or operation.get("u", {}).get("$set", {}).get("run_id") == expected_run]
            if not ids:
                return
            with self.lock:
                self.pending[event.request_id] = (collection, ids)

        def succeeded(self, event):
            with self.lock:
                pending = self.pending.pop(event.request_id, None)
            if pending is None:
                return
            collection, ids = pending
            record = {"collection": collection, "ids": ids, "acknowledged_at": time.time(),
                      "write_errors": event.reply.get("writeErrors", []), "write_concern_error": event.reply.get("writeConcernError")}
            folder = Path(os.environ["FINSIGHT_ACK_DIR"])
            folder.mkdir(parents=True, exist_ok=True)
            with (folder / f"ack-{os.getpid()}.jsonl").open("a") as stream:
                stream.write(json.dumps(record, separators=(",", ":")) + "\n")

        def failed(self, event):
            with self.lock:
                self.pending.pop(event.request_id, None)

    monitoring.register(ServingWriteAcknowledgments())
