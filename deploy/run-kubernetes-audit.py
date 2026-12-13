"""Run the full frozen replay through Kubernetes services and Spark executor pods.

Usage: python deploy/run-kubernetes-audit.py
Requires prepared platform secrets and the locally built ingestion/Spark/app images.
"""
from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".tmp/k8s-full"
RUN_ID = "k8s-full-20261213"
BASE = f"s3://fin-sight/audits/{RUN_ID}"
BRONZE_JOB = os.environ.get("FINSIGHT_BRONZE_JOB_NAME", "finsight-audit-bronze")
NS = "finsight"
STATE.mkdir(parents=True, exist_ok=True)


def kubectl(*args, document=None):
    result = subprocess.run(["kubectl", "-n", NS, *args], input=json.dumps(document) if document else None,
                            capture_output=True, text=True, cwd=ROOT)
    if result.returncode:
        raise RuntimeError(result.stderr[-4000:])
    return result.stdout


def apply(document):
    return kubectl("apply", "-f", "-", document=document)


def env_secret(name, key):
    return {"name": name, "valueFrom": {"secretKeyRef": {"name": "finsight-platform-secrets", "key": key}}}


COMMON_ENV = [env_secret("MINIO_ACCESS_KEY", "minio-access-key"), env_secret("MINIO_SECRET_KEY", "minio-secret-key"),
              env_secret("AWS_ACCESS_KEY_ID", "minio-access-key"), env_secret("AWS_SECRET_ACCESS_KEY", "minio-secret-key"),
              env_secret("INGESTION_GATEWAY_TOKEN", "gateway-token"), env_secret("MONGO_URI", "mongodb-writer-uri"),
              {"name": "PYTHONPATH", "value": "/opt/finsight/audit:/app"}]
VOLUMES = [{"name": "audit", "persistentVolumeClaim": {"claimName": "finsight-full-replay-state"}},
           {"name": "scripts", "configMap": {"name": "finsight-full-replay-scripts"}}, {"name": "temp", "emptyDir": {}}]
MOUNTS = [{"name": "audit", "mountPath": "/audit"}, {"name": "scripts", "mountPath": "/opt/finsight/audit", "readOnly": True},
          {"name": "temp", "mountPath": "/tmp"}]


def job(name, mode, arguments=None, extra_env=None, spark=False, command=None):
    env = COMMON_ENV + (extra_env or [])
    if spark:
        env += [{"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                {"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
                {"name": "REQUIRE_KUBERNETES_SPARK", "value": "true"},
                {"name": "FINSIGHT_ACK_DIR", "value": "/audit/mongo-acks"},
                {"name": "FINSIGHT_AUDIT_RUN_ID", "value": RUN_ID},
                {"name": "PYSPARK_SUBMIT_ARGS", "value": " ".join([
                    "--master k8s://https://kubernetes.default.svc:443 --deploy-mode client --driver-memory 2g",
                    "--conf spark.driver.host=$(POD_IP) --conf spark.driver.bindAddress=0.0.0.0",
                    "--conf spark.driver.port=7078 --conf spark.driver.blockManager.port=7079",
                    "--conf spark.kubernetes.namespace=finsight --conf spark.kubernetes.driver.pod.name=$(POD_NAME)",
                    "--conf spark.kubernetes.authenticate.driver.serviceAccountName=finsight-spark",
                    "--conf spark.kubernetes.container.image=finsight-spark:0.1.0 --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent",
                    "--conf spark.kubernetes.executor.podTemplateFile=/opt/finsight/audit/executor-template.yaml",
                    "--conf spark.kubernetes.executor.podTemplateContainerName=spark-executor",
                    "--conf spark.executor.instances=2 --conf spark.executor.cores=2 --conf spark.executor.memory=2g",
                    "--conf spark.executor.memoryOverhead=1536m --conf spark.kubernetes.executor.request.cores=1",
                    "--conf spark.kubernetes.executor.limit.cores=2 --conf spark.sql.shuffle.partitions=8",
                    "--conf spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID=finsight-platform-secrets:minio-access-key",
                    "--conf spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY=finsight-platform-secrets:minio-secret-key",
                    "--conf spark.executorEnv.AWS_REGION=us-east-1 pyspark-shell"])}]
    container = {"name": "worker", "image": "finsight-spark:0.1.0" if spark else "finsight-ingestion:k8s-20261213",
      "imagePullPolicy": "IfNotPresent", "command": command or ["python", "/opt/finsight/audit/full_replay_audit.py", mode, *(arguments or [])],
      "envFrom": [{"configMapRef": {"name": "finsight-platform-config"}}]
      + ([{"configMapRef": {"name": "finsight-currency-config"}}] if spark else []), "env": env,
      "volumeMounts": MOUNTS, "resources": {"requests": {"cpu": "500m", "memory": "3Gi" if spark else "512Mi"},
         "limits": {"cpu": "3" if spark else "2", "memory": "3500Mi" if spark else "2Gi"}},
      "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}}
    if mode == "bronze":
        container["resources"]["limits"]["memory"] = "4Gi"
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": NS,
       "labels": {"app.kubernetes.io/part-of": "finsight", "finsight-audit": RUN_ID}},
       "spec": {"backoffLimit": 1, "activeDeadlineSeconds": 14400,
       "template": {"metadata": {"labels": {"finsight-audit": RUN_ID}}, "spec": {"serviceAccountName": "finsight-spark",
          "restartPolicy": "Never", "securityContext": {"runAsNonRoot": True, "runAsUser": 1001 if spark else 100,
              "runAsGroup": 1001 if spark else 101, "fsGroup": 1001}, "volumes": VOLUMES, "containers": [container]}}}}


def status(name):
    response = json.loads(kubectl("get", "job", name, "-o", "json"))
    if response.get("status", {}).get("succeeded"):
        return "complete"
    if any(c["type"] == "Failed" and c["status"] == "True" for c in response.get("status", {}).get("conditions", [])):
        return "failed"
    return "running"


def wait(name):
    while status(name) == "running":
        pods = json.loads(kubectl("get", "pods", "-l", f"finsight-audit={RUN_ID}", "-o", "json"))
        (STATE / "pods-latest.json").write_text(json.dumps(pods, indent=2))
        executors = json.loads(kubectl("get", "pods", "-l", "spark-role=executor", "-o", "json"))
        if executors["items"]:
            # Preserve runtime topology without serializing secret-bearing env values.
            observed = [{"name": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
              "phase": pod["status"]["phase"], "node": pod["spec"].get("nodeName"),
              "images": [{"image": c["image"], "image_id": c.get("imageID"), "ready": c["ready"]}
                         for c in pod["status"].get("containerStatuses", [])]} for pod in executors["items"]]
            (STATE / f"{name}-executors.json").write_text(json.dumps({"observed_at": time.time(), "pods": observed}, indent=2))
        (STATE / "phase.json").write_text(json.dumps({"job": name, "state": "running", "observed_at": time.time()}))
        time.sleep(10)
    output = kubectl("logs", f"job/{name}", "--all-containers=true", "--tail=-1")
    (STATE / f"{name}.log").write_text(output, encoding="utf-8")
    if status(name) != "complete":
        raise RuntimeError(f"{name} failed: {output[-4000:]}")
    print(json.dumps({"job": name, "state": "complete"}), flush=True)


def launch(document):
    existing = subprocess.run(["kubectl", "-n", NS, "get", "job", document["metadata"]["name"], "-o", "name"],
                              capture_output=True, text=True)
    if existing.returncode == 0:
        print(json.dumps({"job": document["metadata"]["name"], "state": "already_submitted"}), flush=True)
        return
    apply(document)
    print(json.dumps({"job": document["metadata"]["name"], "state": "submitted"}), flush=True)


def main():
    executor_template = {"apiVersion": "v1", "kind": "Pod", "metadata": {"labels": {
       "app.kubernetes.io/part-of": "finsight", "app.kubernetes.io/component": "spark-executor", "finsight-audit": RUN_ID}},
       "spec": {"securityContext": {"runAsNonRoot": True, "runAsUser": 1001, "runAsGroup": 1001, "fsGroup": 1001},
       "volumes": VOLUMES, "containers": [{"name": "spark-executor", "volumeMounts": MOUNTS,
          "env": [{"name": "PYTHONPATH", "value": "/opt/finsight/audit:/app"}, {"name": "MONGO_DATABASE", "value": "finsight"},
              {"name": "FINSIGHT_ACK_DIR", "value": "/audit/mongo-acks"}, {"name": "FINSIGHT_AUDIT_RUN_ID", "value": RUN_ID}],
          "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}}]}}
    scripts = {"full_replay_audit.py": (ROOT / "tests/performance/full_replay_audit.py").read_text(),
       "pipeline_probe.py": (ROOT / "tests/performance/pipeline_probe.py").read_text(),
       "sitecustomize.py": (ROOT / "tests/performance/mongo_ack_hook/sitecustomize.py").read_text(),
       "source-id-audit.json": (ROOT / ".tmp/full-replay/full-20261213T112202Z/source-id-audit.json").read_text(),
       "executor-template.yaml": json.dumps(executor_template)}
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "finsight-full-replay-scripts", "namespace": NS}, "data": scripts})
    apply({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "finsight-full-replay-state", "namespace": NS},
           "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "5Gi"}}}})
    gateway_spec = job("unused", "gateway", ["--workers", "4"], [{"name": "FULL_REPLAY_TOPIC", "value": RUN_ID}])["spec"]["template"]
    gateway_spec["metadata"]["labels"] = {"app": "finsight-replay-gateway"}
    gateway_spec["spec"]["restartPolicy"] = "Always"
    gateway_spec["spec"]["containers"][0]["resources"]["limits"]["cpu"] = "4"
    apply({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "finsight-replay-gateway", "namespace": NS},
           "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "finsight-replay-gateway"}}, "template": gateway_spec}})
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": "finsight-replay-gateway", "namespace": NS},
           "spec": {"selector": {"app": "finsight-replay-gateway"}, "ports": [{"port": 8080, "targetPort": 8080}]}})
    kubectl("exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
       "--create", "--if-not-exists", "--topic", RUN_ID, "--partitions", "3", "--replication-factor", "1")
    source = job("finsight-audit-source", "k8s-source", ["--expected", "550562", "--until", "2026-12-13T11:22:02.559518Z",
       "--base", "s3://fin-sight/audits/source-full-20261213"], [{"name": "SOURCE_MINIO_ACCESS_KEY", "value": "finsight-local"},
       {"name": "SOURCE_MINIO_SECRET_KEY", "value": "finsight-local-secret"}])
    launch(source)
    wait("finsight-audit-source")
    # The source transfer is complete; further audit work is entirely inside K8s.
    (STATE / "source-ready").write_text("ready")
    bronze = job(BRONZE_JOB, "bronze", ["--base", BASE, "--run-id", RUN_ID],
       [{"name": "BRONZE_TOPICS", "value": RUN_ID}, {"name": "BRONZE_CONSUMER_GROUP", "value": RUN_ID + "-bronze"}])
    publisher = job("finsight-audit-publisher", "publish", ["--gateway", "http://finsight-replay-gateway:8080", "--workers", "64"])
    launch(bronze)
    launch(publisher)
    wait("finsight-audit-publisher")
    wait(BRONZE_JOB)
    launch(job("finsight-audit-stream", "stream", spark=True, extra_env=[
       {"name": "MARKET_TOPIC", "value": RUN_ID}, {"name": "RUN_ID", "value": RUN_ID}, {"name": "STARTING_OFFSETS", "value": "earliest"},
       {"name": "CHECKPOINT_ROOT", "value": f"{BASE.replace('s3:', 's3a:')}/checkpoints"}]))
    wait("finsight-audit-stream")
    launch(job("finsight-audit-batch", "", spark=True, command=["python", "-m", "spark.jobs.batch.market_batch",
       "--input", BASE.replace("s3:", "s3a:") + "/bronze", "--output", BASE.replace("s3:", "s3a:"), "--run-id", RUN_ID, "--publish-mongo"]))
    wait("finsight-audit-batch")
    launch(job("finsight-audit-verification", "verify", ["--base", BASE, "--run-id", RUN_ID], spark=True))
    wait("finsight-audit-verification")
    (STATE / "phase.json").write_text(json.dumps({"state": "verified", "run_id": RUN_ID, "at": time.time()}))
    print(json.dumps({"state": "verified", "run_id": RUN_ID}), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        (STATE / "phase.json").write_text(json.dumps({"state": "failed", "message": str(error), "at": time.time()}))
        raise
