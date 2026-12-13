"""Archive completed audit proof and enable continuous Kubernetes collection.

Refuses to enable the nightly rebuild until the full replay is verified and its
immutable Bronze files have been copied into the canonical history root.
"""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN_ID = "k8s-full-20261213"
STATE = ROOT / ".tmp/k8s-full"


def kube(*args, script=None):
    result = subprocess.run(["kubectl", "-n", "finsight", *args], input=script,
                            capture_output=True, text=True, cwd=ROOT)
    if result.returncode:
        raise RuntimeError(result.stderr[-4000:])
    return result.stdout


def remote(script):
    return kube("exec", "-i", "deployment/finsight-replay-gateway", "--", "python", "-", script=script)


def main():
    STATE.mkdir(parents=True, exist_ok=True)
    proofs = json.loads(remote('''
import json
from pathlib import Path
names = ["snapshot", "source-verification", "publish", "bronze", "stream", "verification"]
print(json.dumps({name: json.loads(Path("/audit", name + ".json").read_text()) for name in names}))
'''))
    if not proofs["verification"]["passed"]:
        raise RuntimeError("Full replay verification must pass before enabling the canonical nightly rebuild")
    if not proofs["stream"]["spark_master"].startswith("k8s://"):
        raise RuntimeError("Audit proof must come from Spark on Kubernetes")
    metrics_job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {
      "name": "finsight-audit-serving-metrics", "namespace": "finsight"}, "spec": {"backoffLimit": 1,
      "template": {"spec": {"restartPolicy": "Never", "securityContext": {
        "runAsNonRoot": True, "runAsUser": 1001, "runAsGroup": 1001, "fsGroup": 1001},
        "volumes": [{"name": "audit", "persistentVolumeClaim": {"claimName": "finsight-full-replay-state"}}],
        "containers": [{"name": "measure", "image": "finsight-spark:0.1.0", "imagePullPolicy": "IfNotPresent",
          "command": ["python", "-c", (ROOT / "tests/performance/measure_serving.py").read_text()],
          "env": [{"name": "MONGO_DATABASE", "value": "finsight"}, {"name": "MONGO_URI", "valueFrom": {
            "secretKeyRef": {"name": "finsight-platform-secrets", "key": "mongodb-reader-uri"}}}],
          "volumeMounts": [{"name": "audit", "mountPath": "/audit"}],
          "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
          "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}}]}}}}
    kube("apply", "-f", "-", script=json.dumps(metrics_job))
    kube("wait", "--for=condition=complete", "job/finsight-audit-serving-metrics", "--timeout=240s")
    proofs["serving-metrics"] = json.loads(remote('from pathlib import Path; print(Path("/audit/serving-metrics.json").read_text())'))
    kafka = json.loads(remote(f'''
import json
from pathlib import Path
from pipeline_probe import kafka_snapshot
value = kafka_snapshot(["{RUN_ID}"], "{RUN_ID}-bronze")
Path("/audit/kafka.json").write_text(json.dumps(value, indent=2))
print(json.dumps(value))
'''))
    if kafka["known_lag_total"] or kafka["uncommitted_partitions"]:
        raise RuntimeError(f"Audit Kafka backlog is not empty: {kafka}")
    proofs["kafka"] = kafka
    for name, value in proofs.items():
        (STATE / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    report = {**proofs, "run_id": RUN_ID,
      "scope": "Frozen full eligible source replay on the single-node Docker Desktop Kubernetes cluster; separate from the historical Docker probe",
      "bronze": {key: value for key, value in proofs["bronze"].items() if key != "runs"},
      "kubernetes_context": subprocess.check_output(["kubectl", "config", "current-context"], text=True).strip(),
      "executor_evidence": {path.stem: json.loads(path.read_text(encoding="utf-8-sig"))
                            for path in STATE.glob("finsight-audit-*-executors.json")}}
    destination = ROOT / "docs/evidence/kubernetes-full-replay-2026-12-13.json"
    destination.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Archived aggregate audit proof: {destination.relative_to(ROOT)}", flush=True)
    promotion = json.loads(remote(f'''
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pyarrow.fs as fs
from storage.jobs.bronze_writer import _filesystem_for_uri
filesystem, source = _filesystem_for_uri("s3://fin-sight/audits/{RUN_ID}/bronze")
target = "fin-sight/bronze"
assert source == "fin-sight/audits/{RUN_ID}/bronze"
files = [item for item in filesystem.get_file_info(fs.FileSelector(source, recursive=True)) if item.type == fs.FileType.File]
def copy(item):
    destination = target + item.path[len(source):]
    assert destination.startswith("fin-sight/bronze/")
    existing = filesystem.get_file_info(destination)
    if existing.type == fs.FileType.File:
        if existing.size != item.size:
            raise RuntimeError("Existing canonical file has a different size: " + destination)
        return "already_present"
    filesystem.copy_file(item.path, destination)
    if filesystem.get_file_info(destination).size != item.size:
        raise RuntimeError("Copied file size mismatch: " + destination)
    return "copied"
with ThreadPoolExecutor(max_workers=8) as pool:
    results = list(pool.map(copy, files))
value = {{"source": source, "target": target, "files": len(files), "bytes": sum(item.size for item in files),
          "copied": results.count("copied"), "already_present": results.count("already_present")}}
Path("/audit/canonical-promotion.json").write_text(json.dumps(value, indent=2))
print(json.dumps(value))
'''))
    (STATE / "canonical-promotion.json").write_text(json.dumps(promotion, indent=2) + "\n")
    print(json.dumps({"canonical_history_promoted": promotion}), flush=True)
    kube("apply", "-f", "deploy/k8s/spark.yaml")
    # Reuse the same checkpoint lineage on subsequent invocations.
    kube("set", "env", "deployment/finsight-speed-layer", "STARTING_OFFSETS=earliest")
    kube("apply", "-f", "deploy/k8s/collector.yaml")
    kube("patch", "cronjob", "finsight-batch", "--type=merge", "-p", json.dumps({"spec": {"suspend": False}}))
    print("Enabled continuous Spark, real provider collection and the nightly batch in namespace finsight.", flush=True)


if __name__ == "__main__":
    main()
