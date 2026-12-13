"""Prepare local Kubernetes secrets without printing credentials or changing .env."""
from __future__ import annotations

import base64
import json
import secrets
import subprocess
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]


def read_secret(name):
    response = subprocess.run(["kubectl", "-n", "finsight", "get", "secret", name, "-o", "json"],
                              capture_output=True, text=True)
    if response.returncode:
        return {}
    return {key: base64.b64decode(value).decode() for key, value in json.loads(response.stdout)["data"].items()}


def main():
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8-sig").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip('"').strip("'")
    current = read_secret("finsight-platform-secrets")
    legacy = read_secret("finsight-ingestion-secrets")
    data = {**legacy, **current}
    for role in ("root", "writer", "reader"):
        data.setdefault(f"mongodb-{role}-username", f"finsight-{role}")
        data.setdefault(f"mongodb-{role}-password", secrets.token_urlsafe(32))
        username = quote(data[f"mongodb-{role}-username"], safe="")
        password = quote(data[f"mongodb-{role}-password"], safe="")
        auth = "admin" if role == "root" else "finsight"
        key = "mongodb-admin-uri" if role == "root" else f"mongodb-{role}-uri"
        data.setdefault(key, f"mongodb://{username}:{password}@mongodb:27017/{auth}?authSource={auth}")
    data.setdefault("gateway-token", env.get("INGESTION_GATEWAY_TOKEN") or secrets.token_urlsafe(32))
    data.setdefault("analytics-user-salt", env.get("ANALYTICS_USER_SALT") or secrets.token_urlsafe(32))
    data.setdefault("grafana-admin-password", secrets.token_urlsafe(32))
    data.setdefault("supabase-url", env["SUPABASE_URL"])
    data.setdefault("supabase-publishable-key", env.get("SUPABASE_PUBLISHABLE_KEY") or env["VITE_SUPABASE_PUBLISHABLE_KEY"])
    data.setdefault("supabase-secret-key", env.get("SUPABASE_SECRET_KEY") or env["SUPABASE_SERVICE_ROLE_KEY"])
    if env.get("ALPHA_VANTAGE_API_KEY"):
        data["alpha-vantage-api-key"] = env["ALPHA_VANTAGE_API_KEY"]
    output = ROOT / ".tmp/k8s/platform-secrets.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {
        "name": "finsight-platform-secrets", "namespace": "finsight"}, "type": "Opaque", "stringData": data}))
    # Public build variables only. The service role/secret key is never a build argument.
    build = {key: env.get(key, "") for key in ("VITE_SUPABASE_URL", "VITE_SUPABASE_PUBLISHABLE_KEY")}
    (output.parent / "public-build-env.json").write_text(json.dumps(build))
    currency = {key: env[key] for key in ("USD_VND_RATE", "USD_VND_RATE_DATE", "USD_VND_RATE_SOURCE") if env.get(key)}
    if len(currency) != 3:
        raise ValueError("Set the three USD_VND_RATE reference settings in .env before starting the collector")
    (output.parent / "currency-config.json").write_text(json.dumps({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "finsight-currency-config", "namespace": "finsight"}, "data": currency}))
    print("Prepared Kubernetes secret manifest and public build settings under .tmp/k8s; no credentials printed.")


if __name__ == "__main__":
    main()
