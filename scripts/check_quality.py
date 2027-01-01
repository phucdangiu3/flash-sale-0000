"""Read-only checks for one completed seed-42 replay. Writes only a quality report."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]
import check_kafka as broker
import generate_events as generator
import replay_million as replay
from scripts import load_serving as serving, run_airflow as airflow
from spark.build_gold import MINUTES, ZONE, read, check

OUT = ROOT / "outputs"
KEYS = serving.FIELDS[2:-1]
FILES = ["compose.yaml", "compose.spark.yaml", "compose.airflow.yaml"]


def validate_manifest(m):
    check(re.fullmatch("[0-9a-f]{32}", m["replay_id"]), "Invalid replay ID")
    check(m["cluster"] == broker.CLUSTER and m["topic"] == broker.MAIN
          and m["source_sha256"] == replay.SOURCE_HASH, "Unexpected replay source")
    spans = m["partitions"]
    check(len(spans) == 3, "Expected three partition ranges")
    for p, s in enumerate(spans):
        check(all(type(s[k]) is int for k in ("start", "end", "count"))
              and s["start"] >= 0 and 0 < s["count"] <= s["end"] - s["start"]
              and re.fullmatch("[0-9a-f]{64}", s["sha256"]), f"Invalid partition {p}")
    check(sum(s["count"] for s in spans) == replay.TOTAL, "Manifest delivery count")
    return m["replay_id"]


class Grid:
    """Independent event-time calculation. Remember only successful payment IDs."""
    def __init__(self):
        self.cells = {(m, sku): Counter() for m in MINUTES for sku in sorted(replay.ROUTES)}
        self.paid = set()

    def add(self, e):
        slot = (e["event_time_ms"] - generator.START) // 60_000
        check(0 <= slot < len(MINUTES), "Event outside the sale window")
        c = self.cells[MINUTES[slot], e["sku"]]
        c["deliveries"] += 1
        c["delayed"] += e["arrival_time_ms"] - e["event_time_ms"] > 30_000
        kind = e["event_type"]
        if kind == "payment_succeeded":
            amount = e["quantity"] * e["unit_price_vnd"]
            c["raw_vnd"] += amount
            if e["event_id"] in self.paid:
                c["retries"] += 1
                c["overcount_vnd"] += amount
                return
            self.paid.add(e["event_id"])
            c["sales_vnd"] += amount
            c["payments"] += 1
        elif kind == "inventory_opened":
            c["opened"] += e["quantity"]
        elif kind == "payment_failed":
            c["failed"] += 1
        elif kind == "stockout":
            c["stockouts"] += 1
        c["unique_events"] += 1

    def rows(self):
        stock = Counter()
        for (minute, sku), cell in self.cells.items():
            stock[sku] += cell["opened"] - cell["payments"]
            check(stock[sku] >= 0, f"Negative inventory at {minute} {sku}")
            yield dict(minute=minute, sku=sku, remaining=stock[sku],
                       **{k: cell[k] for k in KEYS})


def source_grid(m):
    grid = Grid()
    hashes = [hashlib.sha256() for _ in replay.PARTS]
    counts = Counter()

    def events():
        with replay.SOURCE.open("rb") as stream:
            for line in stream:
                e = json.loads(line)
                p = replay.ROUTES[e["sku"]]
                hashes[p].update(line)
                counts[str(p)] += 1
                grid.add(e)
                yield e

    stats = generator.reconcile(events(), replay.N, 42)
    for p, span in enumerate(m["partitions"]):
        check(hashes[p].hexdigest() == span["sha256"] and counts[str(p)] == span["count"],
              f"Source differs from partition {p}")
    stats["payment_retries"] = stats.pop("retries")
    stats.update(partition_counts=dict(counts), topic=m["topic"], replay_id=m["replay_id"])
    ref = read(OUT / "kafka/summary.json")
    check(all(ref[k] == v for k, v in stats.items()), "Source differs from Kafka summary")
    check(stats["by_type"] == replay.TYPES and stats["deduplicated_vnd"] == 12_488_496_000
          and stats["overcount_vnd"] == replay.EXCESS, "Reference metrics changed")
    return list(grid.rows())


def compare_rows(expected, actual, label):
    check(len(expected) == len(actual), f"{label} row count")
    for i, (want, got) in enumerate(zip(expected, actual), 1):
        if got != want:
            fields = sorted(k for k in want.keys() | got.keys() if want.get(k) != got.get(k))
            raise ValueError(f"{label} row {i} differs on {fields}")


def verify_exports(m, rows):
    run = m["replay_id"]
    report, gold = serving.snapshot()
    compare_rows(rows, gold, "Source vs Gold")
    check(read(OUT / "spark" / run / "summary.json")["timezone"] == ZONE, "Spark timezone")
    overview = dict(report["totals"], replay_id=run, minutes=16, skus=24, gold_rows=384,
                    overcount_pct=round(100 * replay.EXCESS / 12_488_496_000, 2))
    check(read(OUT / "serving" / run / "summary.json") == overview, "Serving summary mismatch")
    offsets = report["checkpoints"]["bronze"]["source"][m["topic"]]
    check(all(offsets[str(p)] >= span["end"] for p, span in enumerate(m["partitions"])),
          "Bronze checkpoint behind manifest")
    return report, overview


def check_run(record, run_id, overview):
    check(re.fullmatch("manual__flash_[0-9a-f]{32}", run_id), "Invalid DAG run ID")
    check(record["dag_id"] == airflow.DAG and record["dag_run_id"] == run_id
          and record["state"] == "success" and record["replay_id"] == overview["replay_id"]
          and record["metadata_backend"] == "postgresql" and record["overview"] == overview,
          "Airflow report belongs to a different run, backend or snapshot")
    check(record["tasks"] == dict.fromkeys(airflow.TASKS, "success"), "Incomplete Airflow tasks")


def latest_run():
    password = read(airflow.AUTH)["flash"]
    token = airflow.login(password)
    check(airflow.healthy(token), "Airflow scheduler or metadata database unhealthy")
    api = airflow.API + "/dagRuns"
    runs = airflow.request(api + "?limit=1&order_by=-run_after", token)["dag_runs"]
    check(runs and runs[0]["state"] == "success", "Latest Airflow run has not succeeded")
    run_id = runs[0]["dag_run_id"]
    check(re.fullmatch("manual__flash_[0-9a-f]{32}", run_id), "Unexpected latest DAG run")
    tasks = airflow.request(f"{api}/{run_id}/taskInstances", token)["task_instances"]
    check(len(tasks) == 6 and {t["task_id"]: t["state"] for t in tasks}
          == dict.fromkeys(airflow.TASKS, "success"), "Latest live task states differ")
    return run_id


def check_airflow(overview, offline):
    folder = OUT / "airflow" / overview["replay_id"]
    if offline:
        saved = list(folder.glob("manual__flash_*.json"))
        check(saved, "Missing Airflow report")
        run_id = max(saved, key=lambda f: f.stat().st_mtime_ns).stem
    else:
        run_id = latest_run()
    check_run(read(folder / (run_id + ".json")), run_id, overview)
    return run_id


def check_kafka(m):
    from confluent_kafka import Consumer, TopicPartition
    topic = m["topic"]
    spans = m["partitions"]
    client = Consumer({"bootstrap.servers": broker.BROKER, "group.id": "flash-quality-" + uuid4().hex,
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False, "auto.offset.reset": "error",
                       "queued.max.messages.kbytes": 32768})
    try:
        meta = client.list_topics(timeout=15)
        check(meta.cluster_id == m["cluster"] and topic in meta.topics, "Wrong broker or topic")
        parts = meta.topics[topic].partitions
        check(set(parts) == set(replay.PARTS) and all(v.leader >= 0 and v.leader in v.isrs
              and len(v.replicas) == 1 for v in parts.values()), "Kafka partition health")
        positions = [TopicPartition(topic, p, s["start"]) for p, s in enumerate(spans)]
        for tp, s in zip(positions, spans):
            low, high = client.get_watermark_offsets(tp, timeout=15)
            check(low <= s["start"] < s["end"] <= high, f"Unavailable offsets on {tp.partition}")
        client.assign(positions)
        active = set(replay.PARTS)
        hashes = [hashlib.sha256() for _ in spans]
        counts = Counter()
        target = m["replay_id"].encode()
        routes = {k.encode(): v for k, v in replay.ROUTES.items()}
        deadline = time.monotonic() + 180
        while active:
            check(time.monotonic() < deadline, f"Kafka timeout on {sorted(active)}")
            for msg in client.consume(3000, timeout=1):
                check(not msg.error(), "Kafka returned a consumer error")
                p = msg.partition()
                if p not in active:
                    continue
                end = spans[p]["end"]
                check(msg.offset() < end, "Kafka offset gap")
                if dict(msg.headers() or []).get("replay_id") == target:
                    raw = msg.value()
                    check(routes.get(msg.key()) == p and json.loads(raw)["sku"].encode() == msg.key(),
                          "Kafka key or routing mismatch")
                    hashes[p].update(raw)
                    hashes[p].update(b"\n")
                    counts[p] += 1
                if msg.offset() + 1 == end:
                    active.remove(p)
                    client.pause([TopicPartition(topic, p)])
        for p, s in enumerate(spans):
            check(counts[p] == s["count"] and hashes[p].hexdigest() == s["sha256"],
                  f"Live Kafka payload mismatch on {p}")
    finally:
        client.close()


def check_state(m, report):
    # Inspect the existing mounted volume without submitting Spark jobs.
    probe = """
import json, sys
from pathlib import Path
sys.path.insert(0, '/project')
from spark.build_gold import checkpoints
m = json.load(sys.stdin)
root = Path('/opt/spark/replays') / m['replay_id']
print(json.dumps(checkpoints(root, m['topic'], m['partitions'])))
"""
    args = ["docker", "compose"]
    for f in FILES:
        args.extend(["-f", f])
    result = subprocess.run(args + ["exec", "-T", "airflow", "/opt/sale/bin/python", "-c", probe],
                            cwd=ROOT, input=json.dumps(m), capture_output=True, text=True, timeout=45)
    check(result.returncode == 0, "Cannot read committed Spark checkpoints via Airflow container")
    check(json.loads(result.stdout) == report["checkpoints"], "Live Spark checkpoints differ from Gold")


def rollups(rows, run):
    minutes, products = [], []
    cumulative = 0
    for m in MINUTES:
        group = [r for r in rows if r["minute"] == m]
        sums = {k: sum(r[k] for r in group) for k in KEYS}
        cumulative += sums["sales_vnd"]
        minutes.append(dict(sums, minute=m, replay_id=run, cumulative_vnd=cumulative,
                            closing_units=sum(r["remaining"] for r in group)))
    for sku in sorted(replay.ROUTES):
        group = [r for r in rows if r["sku"] == sku]
        first = next((r["minute"] for r in group if r["remaining"] == 0), None)
        sums = {k: sum(r[k] for r in group)
                for k in ("stockouts", "retries", "sales_vnd", "overcount_vnd")}
        products.append(dict(sums, sku=sku, replay_id=run, first_empty_minute=first,
                             sold=sum(r["payments"] for r in group), closing_units=group[-1]["remaining"]))
    return minutes, products


def check_database(rows, report, overview):
    reader = (ROOT / ".env.serving-reader").read_text(encoding="ascii").strip()
    check(serving.verify_reader(reader, report) == overview, "Serving overview or permissions changed")
    run = overview["replay_id"]
    minutes, products = rollups(rows, run)
    with serving.connect(serving.READER, reader) as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute("SET LOCAL statement_timeout = '15s'")
        check(serving.verify_views(db, report) == overview, "Active replay changed")
        for label, expected, query in [
            ("v_sku_minute", [dict(r, replay_id=run) for r in rows],
             "SELECT * FROM serving.v_sku_minute ORDER BY minute, sku"),
            ("v_minute", minutes, "SELECT * FROM serving.v_minute ORDER BY minute"),
            ("v_sku", products, "SELECT * FROM serving.v_sku ORDER BY sku")
        ]:
            actual = db.execute(query).fetchall()
            for row in actual:
                for k in ("minute", "first_empty_minute"):
                    if row.get(k) is not None:
                        row[k] = row[k].isoformat(" ")
            compare_rows(expected, actual, label)


def execute(offline):
    start = time.monotonic()
    mode = "files" if offline else "integration"
    report = dict(mode=mode, started_utc=datetime.now(timezone.utc).isoformat(), checks=[],
                  state="FAIL")
    path = OUT / "quality" / (mode + ".json")

    def step(label, fn, *args):
        report["stage"] = label
        print("[RUN]", label, flush=True)
        t = time.monotonic()
        result = fn(*args)
        report["checks"].append(dict(name=label, seconds=round(time.monotonic() - t, 2)))
        print("[OK]", label, flush=True)
        return result

    try:
        manifest_path = OUT / "kafka/manifest.json"
        m = step("Kafka manifest", read, manifest_path)
        run = step("Replay identity and three offset ranges", validate_manifest, m)
        report["replay_id"] = run
        step("Seed-42 reference files", broker.check_files)
        rows = step("JSONL orders, retries, partition hashes and event-time grid", source_grid, m)
        gold, overview = step("Spark exports, Gold hashes and all 384 cells", verify_exports, m, rows)
        dag = step("Airflow report" if offline else "Airflow health, latest run and 6 tasks",
                   check_airflow, overview, offline)
        report["dag_run_id"] = dag
        if not offline:
            step("Kafka live replay, keys and 3 partition hashes", check_kafka, m)
            step("Bronze and Silver checkpoint logs", check_state, m, gold)
            step("PostgreSQL reader and 4 views", check_database, rows, gold, overview)
            check(step("Final Airflow run and health", latest_run) == dag, "DAG changed during checks")
        report["stage"] = "Final snapshot"
        check(read(manifest_path) == m, "Manifest changed during checks")
        check(read(OUT / "gold" / run / "summary.json") == gold, "Gold changed during checks")
        report.update(state="PASS", overview=overview)
        del report["stage"]
    except (Exception, SystemExit) as err:
        # Never include API responses, credentials or connection strings in the saved artifact.
        report["error_type"] = type(err).__name__
        detail = str(err) if type(err) in (ValueError, RuntimeError, FileNotFoundError,
                                           SystemExit, TimeoutError, KeyError) else type(err).__name__
        print(f"[FAIL] {report['stage']} | {detail}", file=sys.stderr)
    finally:
        report["seconds"] = round(time.monotonic() - start, 2)
        replay.write_json(path, report)
        print("Report:", path.relative_to(ROOT), flush=True)
    if report["state"] != "PASS":
        return 1
    label = "FILES PASS" if offline else "STEP 11 PASS"
    print(f"{label} | {len(report['checks'])} checks | {overview['unique_events']:,} unique | "
          f"{len(rows)} rows | {overview['sales_vnd']:,} VND")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files-only", action="store_true", help="Skip live services and check saved files")
    sys.exit(execute(parser.parse_args().files_only))
