"""Start the local Airflow stack, trigger one DAG run, and verify that exact run."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import build_opener, ProxyHandler, Request
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
UI = "http://127.0.0.1:18080"
DAG = "flash_sale_pipeline"
TASKS = ["validate_inputs", "consume_kafka", "bronze_silver", "build_gold",
         "publish_postgres", "reconcile_views"]
API = f"/api/v2/dags/{DAG}"
AUTH = ROOT / ".env.airflow.json"
CLIENT = build_opener(ProxyHandler({}))


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def credentials():
    if not AUTH.exists():
        with os.fdopen(os.open(AUTH, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
            json.dump({"flash": secrets.token_hex(18)}, out)
    password = read(AUTH)["flash"]
    require(re.fullmatch("[0-9a-f]{36}", password), "Invalid .env.airflow.json")
    return password


def metadata_env():
    path = ROOT / ".env.airflow-meta"
    if not path.exists():
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            key = secrets.token_hex(24)
            f.write(f"POSTGRES_PASSWORD={key}\n"
                    f"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://"
                    f"airflow_meta:{key}@airflow-meta:5432/airflow_meta\n")
    text = path.read_text(encoding="ascii")
    valid = re.fullmatch(
        r"POSTGRES_PASSWORD=([a-f0-9]{48})\n"
        r"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql\+psycopg2://"
        r"airflow_meta:\1@airflow-meta:5432/airflow_meta\n?", text)
    require(valid, "Invalid .env.airflow-meta. Restore the original local file.")


def request(path, token=None, data=None, method=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(data).encode() if data is not None else None
    req = Request(UI + path, headers=headers, data=body, method=method)
    with CLIENT.open(req, timeout=15) as response:
        return json.load(response)


def login(password):
    return request("/auth/token", data={"username": "flash", "password": password})["access_token"]


def healthy(token):
    checks = request("/api/v2/monitor/health", token)
    return all(checks.get(k, {}).get("status") == "healthy"
               for k in ("scheduler", "metadatabase"))


def trigger(password):
    deadline = time.monotonic() + 300
    token = None
    print("[WAIT] Airflow API, scheduler heartbeat and DAG registration", flush=True)
    while time.monotonic() < deadline:
        try:
            token = token or login(password)
            if not healthy(token):
                time.sleep(4)
                continue
            dag = request(API, token)
            if dag.get("is_paused"):
                request(API, token, {"is_paused": False}, "PATCH")
            break
        except HTTPError as e:
            if e.code not in (404, 502, 503, 504):
                raise
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(4)
    else:
        raise RuntimeError("Airflow not ready after 5 minutes. Inspect scheduler and DAG logs.")
    path = API + "/dagRuns"
    active = request(path + "?state=running&state=queued&limit=2", token)["dag_runs"]
    if active:
        run_id = active[0]["dag_run_id"]
        require(len(active) == 1 and re.fullmatch(r"manual__flash_[0-9a-f]{32}", run_id),
                "Other active runs found. Inspect the Airflow UI before proceeding.")
        print(f"[RESUME] Monitoring {run_id}", flush=True)
    else:
        run_id = "manual__flash_" + uuid4().hex
        print(f"[TRIGGER] {DAG} | {run_id}", flush=True)
        request(path, token, {"dag_run_id": run_id, "logical_date": None})
    path += "/" + run_id
    bad = 0
    last_print = 0
    previous = None
    deadline = time.monotonic() + 3600
    misses = 0
    while time.monotonic() < deadline:
        try:
            ok = healthy(token)
            bad = 0 if ok else bad + 1
            if bad:
                print(f"[WARN] Check scheduler and metadata | {bad}/3", flush=True)
            require(bad < 3, f"Scheduler or metadata unhealthy. Inspect {run_id} and Airflow logs.")
            state = request(path, token)["state"]
            tasks = request(path + "/taskInstances", token)["task_instances"]
            misses = 0
        except (URLError, TimeoutError, ConnectionError) as error:
            misses += 1
            if misses > 6:
                raise
            if getattr(error, "code", None) == 401:
                token = login(password)
            time.sleep(5)
            continue
        status = {task["task_id"]: task["state"] for task in tasks}
        if (state, status) != previous or time.monotonic() - last_print >= 30:
            last_print = time.monotonic()
            print(f"[{state}] " + " | ".join(f"{k}={v}" for k, v in status.items() if v), flush=True)
            previous = (state, status)
        if state == "success":
            require(status == dict.fromkeys(TASKS, "success"), "Unexpected task states")
            return {"dag_id": DAG, "dag_run_id": run_id, "state": state, "tasks": status}
        require(state != "failed", f"Airflow run failed. Open {UI} and inspect failed task logs.")
        time.sleep(5)
    raise RuntimeError(f"Stopped waiting after 1 hour. Check {run_id} in Airflow before retrying.")


def compose(files, *args):
    cmd = ["docker", "compose"]
    for name in files:
        cmd += ["-f", name]
    subprocess.run([*cmd, *args], check=True, cwd=ROOT)


def check_metadata(files, run_id):
    require(re.fullmatch("manual__flash_[0-9a-f]{32}", run_id), "Invalid DAG run ID")
    query = f"""
        DO $check$
        BEGIN
            IF NOT EXISTS (SELECT FROM dag_run WHERE dag_id='{DAG}'
                           AND run_id='{run_id}' AND state='success') THEN
                RAISE EXCEPTION 'Successful DAG run missing in PostgreSQL';
            END IF;
        END
        $check$;
    """
    compose(files, "exec", "-T", "airflow-meta", "psql", "-X", "-qAt",
            "-U", "airflow_meta", "-d", "airflow_meta", "-v", "ON_ERROR_STOP=1", "-c", query)
    print("[OK] Airflow metadata | PostgreSQL | successful run verified", flush=True)


def preflight():
    for name in [".env.serving-admin", ".env.serving-reader", "outputs/kafka/manifest.json",
                 "data/events_10000_42.jsonl", "data/events_1000000_42.jsonl"]:
        require((ROOT / name).is_file(), f"Missing {name}. Complete steps 1-9.")
    run = read(ROOT / "outputs/kafka/manifest.json")["replay_id"]
    require(re.fullmatch("[0-9a-f]{32}", run), "Invalid replay ID")
    return run


def main():
    run = preflight()
    password = credentials()
    metadata_env()
    files = ["compose.yaml", "compose.spark.yaml", "compose.airflow.yaml"]
    compose(files, "config", "--quiet")
    compose(["compose.postgres.yaml"], "up", "-d", "--wait", "--wait-timeout", "180", "postgres")
    compose(files, "up", "-d", "--wait", "--wait-timeout", "180", "kafka", "airflow-meta")
    compose(files, "build", "airflow")
    compose(files, "up", "-d", "--no-deps", "airflow")
    result = trigger(password)
    require(preflight() == run, "Manifest changed since launch")
    info = read(ROOT / "outputs/serving" / run / "summary.json")
    require(info["replay_id"] == run and info["gold_rows"] == 384, "Wrong serving replay")
    check_metadata(files, result["dag_run_id"])
    result.update(replay_id=run, overview=info, metadata_backend="postgresql")
    folder = ROOT / "outputs/airflow" / run
    folder.mkdir(exist_ok=True, parents=True)
    path = folder / (result["dag_run_id"] + ".json")
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"STEP 10 PASS | {len(TASKS)}/{len(TASKS)} tasks | {info['gold_rows']} rows | {info['sales_vnd']:,} VND")
    print("Report:", path.relative_to(ROOT))
    print("Airflow UI:", UI, "| user: flash | password in .env.airflow.json")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.exit(f"[FAIL] {error}")
