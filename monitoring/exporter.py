"""Collect local service health and read-only flash sale metrics for Prometheus."""
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
from urllib.request import build_opener, ProxyHandler

REPORT = Path("/reports/integration.json")
MANIFEST = Path("/kafka/manifest.json")
READER = Path("/reader")
TOPIC = "flash-sale-events-v1"
FIELDS = ("deliveries", "unique_events", "retries", "delayed", "raw_vnd", "sales_vnd",
          "overcount_vnd", "gold_rows", "minutes", "skus", "stockouts", "payments", "failed")
WEB = build_opener(ProxyHandler({}))


def fetch(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def airflow():
    url = os.environ.get("AIRFLOW_URL", "http://airflow:8080")
    with WEB.open(url + "/api/v2/monitor/health", timeout=2) as res:
        return json.load(res)


def kafka(manifest):
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": os.getenv("BROKER", "kafka:29092"),
                         "allow.auto.create.topics": False, "log_level": 0})
    meta = admin.list_topics(timeout=2)
    topic = meta.topics[TOPIC]
    return (meta.cluster_id == manifest["cluster"] and manifest["topic"] == TOPIC
            and not topic.error and set(topic.partitions) == {0, 1, 2}
            and all(p.leader >= 0 and p.leader in p.isrs for p in topic.partitions.values()))


def postgres():
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(host=os.getenv("DB_HOST", "postgres"), port=int(os.getenv("DB_PORT", 5432)),
                         dbname="flash_sale", user="sale_reader", connect_timeout=2,
                         password=READER.read_text().strip(), row_factory=dict_row,
                         options="-c default_transaction_read_only=on -c statement_timeout=1500") as conn:
        row, = conn.execute("SELECT * FROM serving.v_overview").fetchall()
        return row


def audit_ok(report, manifest, row):
    return (bool(row) and report.get("mode") == "integration" and report.get("state") == "PASS"
            and len(report.get("checks", [])) == 10 and bool(report.get("dag_run_id"))
            and report["replay_id"] == manifest["replay_id"] == row["replay_id"]
            == report["overview"]["replay_id"]
            and all(row[k] == report["overview"][k] for k in FIELDS)
            and row["deliveries"] == row["unique_events"] + row["retries"]
            and row["raw_vnd"] == row["sales_vnd"] + row["overcount_vnd"]
            and row["gold_rows"] == row["minutes"] * row["skus"] == 384)


def probe(name, fn, fallback):
    try:
        return fn()
    except Exception as error:
        print(name, type(error).__name__, flush=True)
        return fallback


def collect():
    health = probe("Airflow", airflow, {})
    manifest = probe("Manifest", lambda: fetch(MANIFEST), {})
    report = probe("Quality", lambda: fetch(REPORT), {})
    row = probe("Serving", postgres, {})
    status = {k: health.get(k, {}).get("status") == "healthy"
              for k in ("scheduler", "metadatabase", "dag_processor", "triggerer")}
    status["postgres"] = bool(row)
    status["kafka"] = probe("Kafka", lambda: kafka(manifest), False)
    valid = probe("Reconciliation", lambda: audit_ok(report, manifest, row), False)
    metrics = []

    def metric(name, value, labels=""):
        metrics.append(f"flash_{name}{labels} {int(value)}")

    for service, ok in status.items():
        metric("service_ok", ok, f'{{service="{service}"}}')
    metric("audit_ok", valid)
    if valid:
        metric("audit_started_seconds", datetime.fromisoformat(report["started_utc"]).timestamp())
        metric("audit_duration_ms", round(report["seconds"] * 1000))
    if row:
        for field in FIELDS:
            metric(field, row[field])
    return ("\n".join(metrics) + "\n").encode()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            return self.send_error(404)
        try:
            body = collect()
        except Exception:
            return self.send_error(503)
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9108), Handler).serve_forever()
