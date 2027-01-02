"""Exercise a bounded Kafka recovery and benchmark the verified flash sale locally."""
import argparse
from contextlib import closing, ExitStack
from datetime import datetime, timezone
import hashlib
import json
from math import ceil
import multiprocessing
from pathlib import Path
import platform
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter
from uuid import uuid4

import confluent_kafka as kafka
import psycopg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import check_quality as quality
from scripts.check_quality import broker, check, read, replay, serving

SAVED, IN_FLIGHT, EXPECTED_EXIT = 100_000, 1_000, 75
VIEWS = {
    "v_overview": (1, "SELECT * FROM serving.v_overview"),
    "v_minute": (16, "SELECT * FROM serving.v_minute ORDER BY minute"),
    "v_sku": (24, "SELECT * FROM serving.v_sku ORDER BY sku"),
    "v_sku_minute": (384, "SELECT * FROM serving.v_sku_minute ORDER BY minute, sku"),
}


def deliveries(manifest, offsets):
    """Manual assignments only. Never commit offsets or create topics."""
    topic, spans = manifest["topic"], manifest["partitions"]
    client = kafka.Consumer({
        "bootstrap.servers": broker.BROKER, "group.id": "flash-drill-" + uuid4().hex,
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "error",
        "queued.max.messages.kbytes": 32768,
    })
    try:
        meta = client.list_topics(timeout=15)
        check(meta.cluster_id == manifest["cluster"] and topic in meta.topics, "Wrong Kafka source")
        assigned = []
        for p, span in enumerate(spans):
            tp = kafka.TopicPartition(topic, p, offsets[p])
            low, high = client.get_watermark_offsets(tp, timeout=15)
            check(low <= offsets[p] < span["end"] <= high, f"Unavailable replay on partition {p}")
            assigned.append(tp)
        client.assign(assigned)
        active, target = set(replay.PARTS), manifest["replay_id"].encode()
        cursor = offsets.copy()
        deadline = monotonic() + 300
        while active:
            check(monotonic() < deadline, f"Kafka timeout on partitions {sorted(active)}")
            for msg in client.consume(3000, timeout=1):
                if msg.error():
                    raise kafka.KafkaException(msg.error())
                p, offset = msg.partition(), msg.offset()
                if p not in active:
                    continue
                end = spans[p]["end"]
                check(cursor[p] <= offset < end, f"Unexpected offset on {p}")
                cursor[p] = offset + 1
                if dict(msg.headers() or []).get("replay_id") == target:
                    yield p, offset, msg.key(), msg.value()
                if cursor[p] == end:
                    active.remove(p)
                    client.pause([kafka.TopicPartition(topic, p)])
    finally:
        client.close()


def interrupt(manifest, folder):
    """Persist a prefix, then deliberately exit without saving the next batch."""
    offsets = [span["start"] for span in manifest["partitions"]]
    counts = [0] * len(offsets)
    with closing(deliveries(manifest, offsets.copy())) as stream:
        with ExitStack() as stack:
            files = [stack.enter_context((folder / f"part-{p}").open("xb")) for p in replay.PARTS]
            for _ in range(SAVED):
                p, offset, key, raw = next(stream)
                check(json.loads(raw)["sku"].encode() == key, "Invalid key in prefix")
                files[p].write(raw + b"\n")
                counts[p] += 1
                offsets[p] = offset + 1
        replay.write_json(folder / "checkpoint.json", dict(
            replay_id=manifest["replay_id"], offsets=offsets, counts=counts))
        # Evidence for the parent only. No payloads or recovery cursors are saved here.
        positions = [next(stream)[:2] for _ in range(IN_FLIGHT)]
        replay.write_json(folder / "witness.json", positions)
    raise SystemExit(EXPECTED_EXIT)


def verify_checkpoint(manifest, state, positions):
    spans = manifest["partitions"]
    check(state["replay_id"] == manifest["replay_id"], "Wrong checkpoint replay")
    offsets, counts = state["offsets"], state["counts"]
    check(len(offsets) == len(counts) == len(spans), "Missing checkpoint partition")
    for s, start, n in zip(spans, offsets, counts):
        check(type(start) is int and type(n) is int and 0 <= n < s["count"]
              and s["start"] + n <= start < s["end"] and (n > 0 or start == s["start"]),
              "Invalid checkpoint bounds")
    check(sum(counts) == SAVED, "Prefix count mismatch")
    pending = set(map(tuple, positions))
    check(len(positions) == len(pending) == IN_FLIGHT, "Invalid in-flight witness")
    for p, off in pending:
        check(type(p) is int and type(off) is int and p in replay.PARTS
              and offsets[p] <= off < spans[p]["end"], "Witness outside replay tail")
    return pending


def verify_recovery(manifest, counts, hashes, pending):
    check(not pending, "Unrecovered in-flight deliveries")
    for p, span in enumerate(manifest["partitions"]):
        check(counts[p] == span["count"] and hashes[p].hexdigest() == span["sha256"],
              f"Recovered partition {p} differs from manifest")


def recover(manifest, ref, folder):
    worker = multiprocessing.get_context("spawn").Process(target=interrupt, args=(manifest, folder))
    worker.start()
    try:
        worker.join(timeout=390)
        if worker.is_alive():
            raise TimeoutError("Drill worker timed out")
    finally:
        if worker.is_alive():
            worker.terminate()
            worker.join(timeout=10)
    start = perf_counter()
    check(worker.exitcode == EXPECTED_EXIT, f"Unexpected worker exit {worker.exitcode}")
    state = read(folder / "checkpoint.json")
    pending = verify_checkpoint(manifest, state, read(folder / "witness.json"))
    counts, hashes = [0] * len(replay.PARTS), [hashlib.sha256() for _ in replay.PARTS]
    audit = replay.Audit()
    for p in replay.PARTS:
        with (folder / f"part-{p}").open("rb") as src:
            for line in src:
                event = json.loads(line)
                audit.add(event, event["sku"].encode(), p)
                hashes[p].update(line)
                counts[p] += 1
        check(counts[p] == state["counts"][p], f"Truncated prefix on {p}")
    with closing(deliveries(manifest, state["offsets"])) as stream:
        for p, off, key, raw in stream:
            audit.add(json.loads(raw), key, p)
            hashes[p].update(raw)
            hashes[p].update(b"\n")
            counts[p] += 1
            pending.discard((p, off))
    verify_recovery(manifest, counts, hashes, pending)
    result = audit.finish()
    check(all(ref[k] == v for k, v in result.items()), "Recovered audit differs from step 5")
    check(ref["partition_counts"] == {str(p): n for p, n in enumerate(counts)},
          "Partition counts differ from step 5")
    return dict(worker_exit=worker.exitcode, saved=SAVED, next_offsets=state["offsets"],
                read_after_restart=sum(counts)-SAVED, in_flight_recovered=IN_FLIGHT,
                partition_counts=counts, partition_hashes_verified=len(hashes),
                recovery_seconds=round(perf_counter()-start, 6),
                **{k: v for k, v in result.items() if isinstance(v, int)})


def reject_bad_gold(rows, ref, minutes):
    damaged = [dict(r) for r in rows]
    damaged[0]["sales_vnd"] += 1
    try:
        serving.validate(damaged, ref, minutes)
    except ValueError as exc:
        if str(exc) != "Revenue mismatch":
            raise
    else:
        raise ValueError("Invalid Gold amount accepted")
    return serving.validate(rows, ref, minutes)


def reader():
    password = (ROOT / ".env.serving-reader").read_text(encoding="ascii").strip()
    return serving.connect(serving.READER, password)


def recover_query(report, overview):
    with reader() as db:
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("SET LOCAL statement_timeout = '100ms'")
        try:
            db.execute("SELECT pg_sleep(1)")
        except psycopg.errors.QueryCanceled as exc:
            check(exc.sqlstate == "57014", "Unexpected SQLSTATE")
            start = perf_counter()
            db.rollback()
        else:
            raise ValueError("Expected a statement timeout")
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("SET LOCAL statement_timeout = '15s'")
        check(serving.verify_views(db, report) == overview, "Post-rollback view mismatch")
        return dict(sqlstate="57014", rollback_and_verify_ms=round((perf_counter()-start)*1000, 4))


def latency(samples):
    ordered = sorted(samples)
    check(len(ordered) > 0 and ordered[0] >= 0, "Invalid latency samples")
    return dict(median_ms=round(median(ordered), 5), p95_ms=ordered[ceil(.95*len(ordered))-1],
                samples_ms=samples)


def sql_benchmark(run, repeats):
    samples = {view: [] for view in VIEWS}
    baseline = {}
    with reader() as db:
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("SET LOCAL statement_timeout = '15s'")
        for iteration in range(5 + repeats):
            for view, (size, query) in VIEWS.items():
                start = perf_counter()
                data = db.execute(query).fetchall()
                ms = (perf_counter()-start)*1000
                check(len(data) == size and all(r["replay_id"] == run for r in data),
                      f"Wrong result shape or replay in {view}")
                check(data == baseline.setdefault(view, data), f"Result changed in {view}")
                if iteration >= 5:
                    samples[view].append(round(ms, 5))
    return {name: dict(rows=VIEWS[name][0], **latency(times)) for name, times in samples.items()}


def kafka_benchmark(manifest, rounds):
    n = sum(s["count"] for s in manifest["partitions"])
    runs = []
    for i in range(rounds+1):
        start = perf_counter()
        quality.check_kafka(manifest)
        elapsed = perf_counter()-start
        rate = round(n/elapsed, 2)
        print(f"[Kafka {i or 'warmup'}] {elapsed:.2f}s | {rate:,.0f} deliveries/s", flush=True)
        if i:
            runs.append(dict(seconds=round(elapsed, 6), deliveries_per_s=rate))
    rates = [r["deliveries_per_s"] for r in runs]
    return dict(deliveries_per_scan=n, runs=runs, median_deliveries_per_s=median(rates),
                min_deliveries_per_s=min(rates), max_deliveries_per_s=max(rates))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=3, help="Measured Kafka scans (3-10)")
    parser.add_argument("--samples", type=int, default=40, help="Measured queries per view (20-200)")
    args = parser.parse_args()
    if not (3 <= args.rounds <= 10 and 20 <= args.samples <= 200):
        parser.error("Use 3-10 rounds and 20-200 samples")
    started = datetime.now(timezone.utc)
    manifest = read(replay.MANIFEST)
    run = quality.validate_manifest(manifest)
    out = quality.OUT / "resilience" / run / (started.strftime("%Y%m%dT%H%M%S%fZ") + ".json")
    report = dict(status="running", replay_id=run, started_utc=started.isoformat(),
                  python=platform.python_version(), os=platform.system(), kafka_client=kafka.__version__,
                  psycopg=psycopg.__version__, rounds=args.rounds, samples_per_view=args.samples,
                  kafka_warmups=1, sql_warmups_per_view=5, stage="baseline")
    print("Report:", out.relative_to(ROOT), flush=True)
    replay.write_json(out, report)
    try:
        ref = serving.run_spark.reference()
        gold, rows = serving.snapshot()
        overview = read(quality.OUT / "serving" / run / "summary.json")
        check(ref["replay_id"] == gold["replay_id"] == overview["replay_id"] == run,
              "Mismatched replay IDs")
        quality.check_database(rows, gold, overview)
        report["stage"] = "gold"
        minutes = serving.run_spark.read_table(quality.OUT / "spark" / run / "minute_sales.csv")
        check(reject_bad_gold(rows, ref, minutes) == gold["totals"], "Gold recheck failed")
        report["gold"] = dict(rejected_delta_vnd=1, original_rows_verified=len(rows))
        print("[OK] Gold rejected +1 VND | clean copy verified")
        report["stage"] = "postgres_timeout"
        report["postgres_timeout"] = recover_query(gold, overview)
        print("[OK] PostgreSQL timeout | rollback and 4 views verified")
        report["stage"] = "consumer_recovery"
        replay.write_json(out, report)
        print(f"[DRILL] Isolated consumer | controlled exit after {SAVED:,} + {IN_FLIGHT:,} deliveries",
              flush=True)
        with TemporaryDirectory(prefix="flash-drill-") as tmp:
            rec = report["consumer"] = recover(manifest, ref, Path(tmp))
        quality.check_database(rows, gold, overview)
        print(f"STEP 13 PASS | {IN_FLIGHT:,} in-flight recovered | 3/3 hashes | "
              f"{rec['unique_events']:,} unique | {rec['deduplicated_vnd']:,} VND | "
              f"{rec['recovery_seconds']:.2f}s recovery", flush=True)
        report["stage"] = "kafka_benchmark"
        replay.write_json(out, report)
        speed = report["kafka"] = kafka_benchmark(manifest, args.rounds)
        report["stage"] = "sql_benchmark"
        replay.write_json(out, report)
        views = report["views"] = sql_benchmark(run, args.samples)
        for name, stats in views.items():
            print(f"[{name}] median {stats['median_ms']:.3f} ms | p95 {stats['p95_ms']:.3f} ms")
        report["stage"] = "final_reconciliation"
        check(read(replay.MANIFEST) == manifest and serving.run_spark.reference() == ref
              and serving.snapshot() == (gold, rows), "Replay or published files changed")
        check(read(quality.OUT / "serving" / run / "summary.json") == overview,
              "Published overview file changed")
        quality.check_database(rows, gold, overview)
        report["final_checks"] = dict(gold_hashes=gold["sha256"], views_verified=len(VIEWS),
                                      manifest_unchanged=True, sales_vnd=overview["sales_vnd"])
        report.update(status="pass", stage="complete")
    except Exception as exc:
        report.update(status="fail", error_type=type(exc).__name__)
        print(f"[FAIL] {report['stage']} | {type(exc).__name__}", file=sys.stderr)
        raise
    finally:
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        replay.write_json(out, report)
    print(f"STEP 14 PASS | median {speed['median_deliveries_per_s']:,.0f} deliveries/s | "
          f"4 views x {args.samples} | unchanged totals")
    print("Report:", out.relative_to(ROOT))


if __name__ == "__main__":
    main()
