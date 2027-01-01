"""Reconcile a single, existing million-event sale from Kafka through PostgreSQL."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess

from airflow.sdk import dag, task

ROOT = Path(os.getenv("SALE_ROOT", "/project"))
PY = os.getenv("SALE_PYTHON", "/opt/sale/bin/python")
SUBMIT = os.getenv("SALE_SUBMIT", "/opt/spark/bin/spark-submit")


def manifest():
    run = json.loads((ROOT / "outputs/kafka/manifest.json").read_text())["replay_id"]
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("Invalid replay ID")
    return run


def call(run, *args):
    if manifest() != run:
        raise RuntimeError("Kafka replay changed between tasks")
    print(f"Replay {run} | {args[1]}", flush=True)
    subprocess.run(args, cwd=ROOT, check=True, timeout=840, stderr=subprocess.STDOUT)
    if manifest() != run:
        raise RuntimeError("Kafka replay changed while executing a task")
    return run


def spark(run, script):
    return call(run, SUBMIT, "--master", "local[2]", "--driver-memory", "1536m",
                "--conf", "spark.ui.enabled=false", "--conf", "spark.ui.showConsoleProgress=false",
                str(ROOT / "spark" / script))


@dag(dag_id="flash_sale_pipeline", schedule=None, catchup=False, max_active_runs=1,
     start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     default_args={"retries": 1, "retry_delay": timedelta(seconds=20),
                   "execution_timeout": timedelta(minutes=15)},
     tags=["flash-sale", "kafka", "spark", "postgres"],
     description="Verify one bounded replay and publish its Gold metrics")
def flash_sale_pipeline():
    @task
    def validate_inputs():
        return call(manifest(), PY, "scripts/check_kafka.py", "--files-only")

    @task
    def consume_kafka(run):
        return call(run, PY, "scripts/replay_million.py", "consume")

    @task
    def bronze_silver(run):
        spark(run, "stream_sale.py")
        return call(run, PY, "scripts/run_spark.py", "--check-only")

    @task
    def build_gold(run):
        return spark(run, "build_gold.py")

    @task
    def publish_postgres(run):
        return call(run, PY, "scripts/load_serving.py", "--skip-start", "--verify-reload")

    @task
    def reconcile_views(run):
        return call(run, PY, "scripts/audit_airflow.py", run)

    source = validate_inputs()
    kafka = consume_kafka(source)
    silver = bronze_silver(kafka)
    gold = build_gold(silver)
    serving = publish_postgres(gold)
    reconcile_views(serving)


flash_sale_pipeline()
