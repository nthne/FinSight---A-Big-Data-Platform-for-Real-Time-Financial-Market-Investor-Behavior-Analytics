"""Static checks of the Spark-on-Kubernetes wiring (speed layer and batch layer).

A cluster is not needed: these tests read the manifests and the image files
and fail when a setting that Spark only checks at run time is inconsistent.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path, PurePosixPath

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
K8S = ROOT / "deploy" / "k8s"
IMAGE = "finsight-spark:0.1.0"


def load(name: str) -> dict[tuple[str, str], dict]:
    docs = yaml.safe_load_all((K8S / name).read_text(encoding="utf-8"))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs if d}


def submit_conf(container: dict) -> tuple[str, dict[str, str]]:
    env = {e["name"]: e for e in container["env"]}
    args = env["PYSPARK_SUBMIT_ARGS"]["value"].split()
    assert args[-1] == "pyspark-shell"
    master = args[args.index("--master") + 1]
    conf = {}
    for i, arg in enumerate(args):
        if arg == "--conf":
            key, value = args[i + 1].split("=", 1)
            conf[key] = value
    return master, conf


def env_order(container: dict) -> list[str]:
    return [e["name"] for e in container["env"]]


def spark_drivers():
    speed = load("spark.yaml")[("Deployment", "finsight-speed-layer")]["spec"]["template"]["spec"]
    batch = load("batch.yaml")[("CronJob", "finsight-batch")]["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    return {"speed": speed, "batch": batch}


@pytest.mark.parametrize("name", ["speed", "batch"])
def test_drivers_run_spark_on_kubernetes_not_local_mode(name):
    pod = spark_drivers()[name]
    container = pod["containers"][0]
    master, conf = submit_conf(container)
    assert master == "k8s://https://kubernetes.default.svc:443"
    assert pod["serviceAccountName"] == conf["spark.kubernetes.authenticate.driver.serviceAccountName"] == "finsight-spark"
    assert conf["spark.kubernetes.namespace"] == "finsight"
    assert conf["spark.kubernetes.container.image"] == container["image"] == IMAGE
    # Executors connect back to the driver pod; $(VAR) only expands variables defined earlier.
    assert conf["spark.driver.host"] == "$(POD_IP)"
    assert conf["spark.kubernetes.driver.pod.name"] == "$(POD_NAME)"
    order = env_order(container)
    assert order.index("POD_IP") < order.index("PYSPARK_SUBMIT_ARGS")
    assert order.index("POD_NAME") < order.index("PYSPARK_SUBMIT_ARGS")
    ports = {p["containerPort"] for p in container["ports"]}
    assert {int(conf["spark.driver.port"]), int(conf["spark.driver.blockManager.port"])} <= ports


@pytest.mark.parametrize("name", ["speed", "batch"])
def test_executor_template_is_mounted_where_spark_looks_for_it(name):
    pod = spark_drivers()[name]
    container = pod["containers"][0]
    _, conf = submit_conf(container)
    template_path = PurePosixPath(conf["spark.kubernetes.executor.podTemplateFile"])
    mount = next(m for m in container["volumeMounts"] if m["mountPath"] == str(template_path.parent))
    volume = next(v for v in pod["volumes"] if v["name"] == mount["name"])
    config_map = load("spark-rbac.yaml")[("ConfigMap", volume["configMap"]["name"])]
    template = yaml.safe_load(config_map["data"][template_path.name])
    assert template["spec"]["securityContext"]["runAsNonRoot"] is True
    executor = template["spec"]["containers"][0]
    assert executor["name"] == conf["spark.kubernetes.executor.podTemplateContainerName"]
    assert executor["securityContext"]["allowPrivilegeEscalation"] is False
    assert executor["securityContext"]["capabilities"]["drop"] == ["ALL"]


@pytest.mark.parametrize("name", ["speed", "batch"])
def test_executors_get_object_store_credentials_from_the_existing_secret(name):
    _, conf = submit_conf(spark_drivers()[name]["containers"][0])
    secret = next(yaml.safe_load_all((K8S / "secrets.example.yaml").read_text(encoding="utf-8")))
    refs = {k: v for k, v in conf.items() if k.startswith("spark.kubernetes.executor.secretKeyRef.")}
    assert {k.rsplit(".", 1)[1] for k in refs} == {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}
    for value in refs.values():
        secret_name, key = value.split(":")
        assert secret_name == secret["metadata"]["name"]
        assert key in secret["stringData"]


def test_driver_role_is_namespaced_and_cannot_read_secrets():
    docs = load("spark-rbac.yaml")
    role = docs[("Role", "finsight-spark-driver")]
    binding = docs[("RoleBinding", "finsight-spark-driver")]
    assert binding["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "finsight-spark-driver"}
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": "finsight-spark", "namespace": "finsight"}]
    pods = next(r for r in role["rules"] if "pods" in r["resources"])
    assert {"create", "delete", "watch"} <= set(pods["verbs"])
    assert not any("secrets" in r["resources"] for r in role["rules"])


def test_batch_uses_dynamic_allocation_and_runs_the_three_steps_in_order():
    docs = load("batch.yaml")
    cron = docs[("CronJob", "finsight-batch")]
    assert cron["spec"]["concurrencyPolicy"] == "Forbid"
    _, conf = submit_conf(spark_drivers()["batch"]["containers"][0])
    assert conf["spark.dynamicAllocation.enabled"] == "true"
    # No external shuffle service on Kubernetes: executors are only removed once their shuffle data is unused.
    assert conf["spark.dynamicAllocation.shuffleTracking.enabled"] == "true"
    assert int(conf["spark.dynamicAllocation.minExecutors"]) < int(conf["spark.dynamicAllocation.maxExecutors"])
    script = docs[("ConfigMap", "finsight-batch-config")]["data"]["run-batch.sh"]
    steps = [m.group(1) for m in re.finditer(r"python -m ([\w.]+)", script)]
    assert steps == ["spark.jobs.batch.market_batch", "spark.jobs.analytics.advanced_batch", "spark.jobs.serving.batch_views"]
    for module in steps:
        assert (ROOT / (module.replace(".", "/") + ".py")).is_file(), module


def _run_batch_script_with_advanced_status(advanced_status: int) -> subprocess.CompletedProcess:
    bash = shutil.which("sh") or shutil.which("bash")
    if bash is None:
        git_bash = Path("C:/Program Files/Git/bin/bash.exe")
        bash = str(git_bash) if git_bash.is_file() else None
    if bash is None:
        pytest.skip("A POSIX-compatible shell is required to exercise run-batch.sh")

    config = load("batch.yaml")[("ConfigMap", "finsight-batch-config")]
    script = config["data"]["run-batch.sh"]
    mock_python = """\
python() {
  printf 'PYTHON_CALL:%s|%s\\n' "$2" "$*"
  if [ "$2" = "spark.jobs.analytics.advanced_batch" ]; then
    return "$ADVANCED_EXIT_STATUS"
  fi
  return 0
}
"""
    environment = {
        **os.environ,
        "ADVANCED_EXIT_STATUS": str(advanced_status),
        "BRONZE_ROOT": "s3a://test/bronze",
        "BATCH_ROOT": "s3a://test/batch",
    }
    return subprocess.run(
        [bash, "-c", mock_python + script],
        capture_output=True,
        check=False,
        env=environment,
        text=True,
    )


def test_batch_script_continues_when_advanced_analytics_reports_insufficient_data():
    result = _run_batch_script_with_advanced_status(42)

    assert result.returncode == 0, result.stderr
    calls = re.findall(r"^PYTHON_CALL:.*$", result.stdout, flags=re.MULTILINE)
    assert len(calls) == 3
    assert "spark.jobs.serving.batch_views" in calls[-1]
    assert "--advanced-run-id" not in calls[-1]
    assert "advanced analytics skipped" in result.stdout


def test_batch_script_stops_after_unexpected_advanced_analytics_failure():
    result = _run_batch_script_with_advanced_status(17)

    assert result.returncode == 17
    calls = re.findall(r"^PYTHON_CALL:.*$", result.stdout, flags=re.MULTILINE)
    assert len(calls) == 2
    assert "spark.jobs.serving.batch_views" not in result.stdout
    assert "advanced analytics failed with exit code 17" in result.stderr


def test_batch_and_speed_layer_know_the_same_assets():
    batch = json.loads(load("batch.yaml")[("ConfigMap", "finsight-batch-config")]["data"]["batch-config.json"])
    platform = load("configmap.yaml")[("ConfigMap", "finsight-platform-config")]["data"]
    assert batch["known_asset_symbols"] == platform["KNOWN_ASSET_SYMBOLS"].split(",")


def test_image_entrypoint_starts_kubernetes_executors():
    dockerfile = (ROOT / "containers" / "spark" / "Dockerfile").read_text(encoding="utf-8")
    entrypoint = ROOT / "containers" / "spark" / "entrypoint.sh"
    assert 'ENTRYPOINT ["/usr/bin/tini", "--", "/opt/finsight/entrypoint.sh"]' in dockerfile
    assert "SPARK_HOME=/opt/spark" in dockerfile and "PYTHONPATH=/app" in dockerfile
    text = entrypoint.read_bytes()
    assert b"\r\n" not in text, "entrypoint.sh must keep LF line endings"
    assert b"org.apache.spark.scheduler.cluster.k8s.KubernetesExecutorBackend" in text
    bash = shutil.which("bash")
    if bash:
        subprocess.run([bash, "-n", str(entrypoint)], check=True)


def test_batch_metrics_are_exported_charted_and_alerted():
    exporter = (ROOT / "src" / "lib" / "platform-metrics.server.ts").read_text(encoding="utf-8")
    dashboard = json.loads((ROOT / "monitoring" / "dashboards" / "finsight-overview.json").read_text(encoding="utf-8"))
    rules = (ROOT / "monitoring" / "alerts" / "finsight-rules.yaml").read_text(encoding="utf-8")
    expressions = "\n".join(t["expr"] for p in dashboard["panels"] for t in p.get("targets", []))
    for metric in ("finsight_batch_last_success_timestamp_seconds", "finsight_batch_duration_seconds",
                   "finsight_batch_rows", "finsight_lambda_batch_cutoff_timestamp_seconds"):
        assert metric in exporter and metric in expressions, metric
    assert "finsight_batch_last_success_timestamp_seconds" in rules
    assert "or absent(finsight_batch_last_success_timestamp_seconds)" in rules
    assert len({p["id"] for p in dashboard["panels"]}) == len(dashboard["panels"])
    # The atomically active publication manifest is the success/cutoff source.
    views = (ROOT / "spark" / "jobs" / "serving" / "batch_views.py").read_text(encoding="utf-8")
    assert '"cutoffs": cutoffs' in views and '"publication_totals": _metric_values(summary)' in views
