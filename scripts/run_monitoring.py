"""Start only the monitoring stack and verify the monitored pipeline end to end."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

ROOT = Path(__file__).resolve().parents[1]
PROM = "http://127.0.0.1:19090"
GRAFANA = "http://127.0.0.1:13000"
DASHBOARD = GRAFANA + "/d/flash-ops/flash-sale?orgId=1&kiosk"
CLIENT = build_opener(ProxyHandler({}))
RULES = {"FlashExporterUnavailable", "FlashDependencyDown", "FlashAuditMismatch"}


def get(url):
    with CLIENT.open(url, timeout=5) as res:
        return json.load(res)


def expect(condition, message):
    if not condition:
        raise ValueError(message)


def query(base, expression):
    result = get(base + "/api/v1/query?" + urlencode({"query": expression}))
    expect(result["status"] == "success", "Prometheus query failed")
    vector = result["data"]["result"]
    expect(len(vector) == 1, "Waiting for " + expression)
    return float(vector[0]["value"][1])


def verify(timeout=180):
    until = time.monotonic() + timeout
    last = ""
    while time.monotonic() < until:
        try:
            expect(query(PROM, 'up{job="flash-sale"}') == 1, "Exporter target down")
            expect(query(PROM, "sum(flash_service_ok)") == 6, "Check Airflow, PostgreSQL and Kafka")
            expect(query(PROM, "flash_audit_ok") == 1, "Check the step 11 report and active replay")
            rules = get(PROM + "/api/v1/rules")["data"]["groups"]
            active = {r["name"] for g in rules for r in g["rules"]}
            expect(RULES <= active, "Missing alert rules")
            expect(get(GRAFANA + "/api/health")["database"] == "ok", "Grafana starting")
            board = get(GRAFANA + "/api/dashboards/uid/flash-ops")["dashboard"]
            expect(len(board["panels"]) == 17, "Dashboard provisioning incomplete")
            proxy = GRAFANA + "/api/datasources/proxy/uid/flash-prom"
            expect(query(proxy, "flash_sales_vnd") == 12_488_496_000, "Unexpected Grafana sales")
            print("STEP 12 PASS | 6 live checks | audit matched | 3 alert rules | 17 panels")
            print("Grafana:", DASHBOARD)
            print("Prometheus:", PROM + "/targets")
            return
        except (OSError, ValueError, KeyError, TypeError) as error:
            msg = str(error)
            if msg != last:
                print("[WAIT]", msg, flush=True)
                last = msg
            time.sleep(4)
    raise RuntimeError("Monitoring not ready. Inspect docker compose -f compose.monitoring.yaml logs --tail 30")


def start():
    for name in (".env.serving-reader", "outputs/quality/integration.json", "outputs/kafka/manifest.json"):
        expect((ROOT / name).is_file(), f"Missing {name}. Finish steps 9-11.")
    env = ROOT / ".env.grafana"
    if not env.exists():
        with os.fdopen(os.open(env, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
            f.write("GF_SECURITY_ADMIN_PASSWORD=" + secrets.token_hex(24) + "\n")
    cmd = ["docker", "compose", "-f", "compose.monitoring.yaml"]
    subprocess.run(cmd + ["config", "--quiet"], cwd=ROOT, check=True)
    subprocess.run(cmd + ["up", "-d", "--build"], cwd=ROOT, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    try:
        if not args.check_only:
            start()
        verify()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
        sys.exit(f"[FAIL] {exc}")
