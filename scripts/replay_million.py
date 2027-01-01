"""Publish and audit one bounded, repeatable Flash Sale replay on local Kafka."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import tempfile
import time
from uuid import uuid4

import check_kafka as lab
from generate_events import ROOT, SKUS

N = 1_000_000
TOTAL, RETRIES, DELAYED, EXCESS, SOURCE_HASH = lab.REFERENCE[N]
SOURCE = ROOT / "data" / "events_1000000_42.jsonl"
OUT = ROOT / "outputs" / "kafka"
MANIFEST = OUT / "manifest.json"
PARTS = range(lab.PARTITIONS)
TYPES = {"inventory_opened": 24, "product_view": 587410, "add_to_cart": 206098,
         "order_created": 103234, "payment_failed": 9715, "payment_succeeded": 72434,
         "stockout": 21085}
PREFIX = "fs1-1000000-42-"
CONFIG = {"bootstrap.servers": lab.BROKER}
ROUTES = {f"SKU-{i+1:02d}": i % len(PARTS) for i in range(SKUS)}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def write_json(path, data):
    path.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        temp = Path(tmp) / path.name
        temp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        temp.replace(path)


def progress(label, count, start):
    if count % 200_000 == 0 or count == TOTAL:
        rate = count / max(time.monotonic() - start, 0.001)
        print(f"[{label}] {count:,}/{TOTAL:,} | {rate:,.0f} messages/s", flush=True)


def publish():
    from confluent_kafka import Producer

    run = uuid4().hex
    print(f"[PRODUCER] {lab.MAIN} | replay_id={run}", flush=True)
    producer = Producer({**CONFIG, "client.id": "flash-sale-producer",
                         "enable.idempotence": True, "acks": "all", "linger.ms": 10,
                         "compression.type": "lz4", "message.timeout.ms": 60000,
                         "queue.buffering.max.messages": 30000})
    start = time.monotonic()
    spans = [{"start": None, "end": None, "count": 0} for _ in PARTS]
    hashes = [hashlib.sha256() for _ in PARTS]
    sent, errors = Counter(), []
    headers = [("replay_id", run.encode())]

    def delivered(error, msg):
        if error:
            if not errors:
                errors.append(str(error))
            return
        span = spans[msg.partition()]
        offset = msg.offset()
        if span["start"] is None:
            span["start"] = offset
        span["end"] = offset + 1
        span["count"] += 1

    source_hash = hashlib.sha256()
    with SOURCE.open("rb") as stream:
        for row, raw in enumerate(stream, 1):
            source_hash.update(raw)
            value = raw.removesuffix(b"\n")
            sku = json.loads(value)["sku"]
            p = ROUTES[sku]
            while True:
                if errors:
                    raise RuntimeError(errors[0])
                try:
                    producer.produce(lab.MAIN, key=sku.encode(), value=value, partition=p,
                                     headers=headers, on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(0.1)
            sent[p] += 1
            hashes[p].update(raw)
            if row % 1000 == 0:
                producer.poll(0)
            progress("queued", row, start)
    pending = producer.flush(90)
    check(not errors and not pending, f"Delivery failure: {errors}, pending={pending}")
    check(source_hash.hexdigest() == SOURCE_HASH and sum(sent.values()) == TOTAL,
          "The input changed during publication")
    for p in PARTS:
        span = spans[p]
        check(span["count"] == sent[p] > 0, f"Incomplete acknowledgements on partition {p}")
        span["sha256"] = hashes[p].hexdigest()
    saved = {"topic": lab.MAIN, "cluster": lab.CLUSTER, "replay_id": run,
             "source_sha256": SOURCE_HASH, "partitions": spans}
    write_json(MANIFEST, saved)
    print(f"STEP 4 PASS | {TOTAL:,} acknowledged | {len(PARTS)} partitions | "
          f"{time.monotonic()-start:.1f}s", flush=True)
    return saved


class Audit:
    """Compact event-ID index plus original business fields for successful payments."""

    def __init__(self):
        self.seen = bytearray(N + 1)
        self.payments = {}
        self.types = Counter()
        self.stock, self.sales, self.units = Counter(), Counter(), Counter()
        self.total = self.retries = self.delayed = self.raw = self.net = 0

    def add(self, event, key, partition):
        sku = event["sku"]
        check(key == sku.encode() and ROUTES.get(sku) == partition, "Wrong key or partition")
        check(event["schema_version"] == 1, "Unexpected event schema")
        lag = event["arrival_time_ms"] - event["event_time_ms"]
        check(lag >= 0, "Negative transport delay")
        self.delayed += lag > 30000
        self.total += 1
        eid = event["event_id"]
        serial = eid.removeprefix(PREFIX)
        check(serial.isascii() and serial.isdigit() and len(serial) <= 7, "Invalid event ID")
        idx = int(serial)
        check(1 <= idx <= N and eid == PREFIX + str(idx), "Invalid event ID")
        kind = event["event_type"]
        check(kind in TYPES, "Unknown event type")
        if kind == "payment_succeeded":
            amount = event["unit_price_vnd"] * event["quantity"]
            self.raw += amount
            payload = event.copy()
            del payload["arrival_time_ms"]
            if self.seen[idx]:
                check(self.payments.get(idx) == payload, "Conflicting payment retry")
                self.retries += 1
                return
            self.payments[idx] = payload
            self.net += amount
            self.sales[sku] += amount
            self.units[sku] += event["quantity"]
        else:
            check(not self.seen[idx], "Unexpected duplicate outside payments")
            if kind == "inventory_opened":
                check(sku not in self.stock, "Duplicate opening stock")
                self.stock[sku] = event["quantity"]
        self.seen[idx] = 1
        self.types[kind] += 1

    def finish(self):
        check(self.total == TOTAL and sum(self.seen) == N, "Missing or additional events")
        check(dict(self.types) == TYPES, "Unique event totals differ from the baseline")
        check((self.retries, self.delayed) == (RETRIES, DELAYED), "Retry or delay mismatch")
        check((self.raw, self.net, self.raw-self.net) == (13007166000, 12488496000, EXCESS),
              "Sales mismatch")
        check(set(self.stock) == set(ROUTES) and not (self.units-self.stock), "Inventory mismatch")
        check(sum(self.sales.values()) == self.net, "SKU sales mismatch")
        return {"deliveries": self.total, "unique_events": sum(self.seen),
                "payment_retries": self.retries, "delayed_over_30s": self.delayed,
                "raw_vnd": self.raw, "deduplicated_vnd": self.net, "overcount_vnd": self.raw-self.net,
                "by_type": dict(self.types),
                "by_sku": {sku: {"sold": self.units[sku], "sales_vnd": self.sales[sku],
                                 "remaining": self.stock[sku]-self.units[sku]} for sku in ROUTES}}


def consume(saved):
    from confluent_kafka import Consumer, TopicPartition

    run = saved["replay_id"]
    spans = saved["partitions"]
    check(saved["source_sha256"] == SOURCE_HASH and saved["topic"] == lab.MAIN
          and saved["cluster"] == lab.CLUSTER and len(spans) == len(PARTS), "Wrong manifest")
    print(f"[CONSUMER] replay_id={run}", flush=True)
    start = time.monotonic()
    audit = Audit()
    hashes = [hashlib.sha256() for _ in PARTS]
    counts = Counter()
    client = Consumer({**CONFIG, "group.id": "flash-sale-bounded-audit",
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "error", "queued.max.messages.kbytes": 32768})
    try:
        assigned = []
        for p, span in enumerate(spans):
            tp = TopicPartition(lab.MAIN, p, span["start"])
            low, high = client.get_watermark_offsets(tp, timeout=15)
            check(low <= span["start"] < span["end"] <= high,
                  f"Partition {p} has lost this replay. Run again with --new-run.")
            assigned.append(tp)
        client.assign(assigned)
        active = set(PARTS)
        deadline = time.monotonic() + 90
        while active:
            if time.monotonic() > deadline:
                raise TimeoutError(f"Consumer stalled on partitions {sorted(active)}")
            for msg in client.consume(3000, timeout=1):
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                p = msg.partition()
                if p not in active:
                    continue
                end = spans[p]["end"]
                check(msg.offset() < end, f"Missing final offset on partition {p}")
                if dict(msg.headers() or []).get("replay_id") == run.encode():
                    raw = msg.value()
                    audit.add(json.loads(raw), msg.key(), p)
                    hashes[p].update(raw)
                    hashes[p].update(b"\n")
                    counts[p] += 1
                    progress("read", audit.total, start)
                    deadline = time.monotonic() + 90
                if msg.offset() == end - 1:
                    active.remove(p)
                    client.pause([TopicPartition(lab.MAIN, p)])
    finally:
        client.close()
    for p in PARTS:
        check(counts[p] == spans[p]["count"] and hashes[p].hexdigest() == spans[p]["sha256"],
              f"Count, order or contents differ on partition {p}")
    result = audit.finish()
    result.update(replay_id=run, topic=lab.MAIN, partition_counts=dict(counts))
    write_json(OUT / "summary.json", result)
    print(f"STEP 5 PASS | {audit.total:,} deliveries | {sum(audit.seen):,} unique"
          f" | {audit.retries:,} retries | {audit.delayed:,} delayed | {time.monotonic()-start:.1f}s")
    print(f"VND | raw={audit.raw:,} | deduplicated={audit.net:,} | overcount={audit.raw-audit.net:,}")
    print("Report: outputs/kafka/summary.json")


def main():
    from confluent_kafka.admin import AdminClient

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["run", "produce", "consume"], nargs="?", default="run")
    parser.add_argument("--new-run", action="store_true", help="Explicitly append another full replay")
    args = parser.parse_args()
    if args.new_run and args.mode == "consume":
        parser.error("consume only reads the existing replay")
    if args.mode == "consume" and not MANIFEST.exists():
        parser.error("Missing manifest. Use run first.")
    if args.mode != "consume":
        lab.check_files()
    lab.ensure_topics(AdminClient(CONFIG))
    if MANIFEST.exists() and not args.new_run:
        saved = json.loads(MANIFEST.read_text(encoding="utf-8"))
        print("STEP 4 REUSE | existing manifest | 0 new messages")
    else:
        saved = publish()
    if args.mode != "produce":
        consume(saved)


if __name__ == "__main__":
    main()
