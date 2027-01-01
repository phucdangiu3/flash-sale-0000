"""Verify both starter files and exercise the local Kafka broker with real delivery data."""
import argparse
import hashlib
import json
import os
import time

from generate_events import ROOT, reconcile

BROKER = "kafka:29092" if os.getenv("SALE_IN_DOCKER") == "1" else "127.0.0.1:19092"
CLUSTER = "bEn0QEwDQOG1iz3-Ob_J2w"
MAIN = "flash-sale-events-v1"
SMOKE = "flash-sale-smoke-v1"
PARTITIONS = 3
REFERENCE = {
    10_000: (10_025, 25, 209, 4_565_000, "c4166d81bfa01875cb87b7e0a413547559a4b6d622e550ba2a137a8d7f148e6b"),
    1_000_000: (1_002_950, 2950, 20139, 518_670_000, "5e9e8e6244ac5d27fe94d001eca05c86fcd460f8a002e5cad877d3684e203339"),
}


def check_files():
    """Compare every byte to the seed-42 Python 3.12 reference, including arrival order."""
    for n, (total, retries, delayed, excess, digest) in REFERENCE.items():
        path = ROOT / "data" / f"events_{n}_42.jsonl"
        if not path.is_file():
            raise SystemExit(f"Missing {path.name}. Run scripts/generate_events.py --events {n} --seed 42")
        with path.open("rb") as src:
            if hashlib.file_digest(src, "sha256").hexdigest() != digest:
                raise SystemExit(f"Unexpected contents in {path.name}. Check the starter, seed and Python version.")
        print(f"[OK] {path.name} | {total:,} deliveries | {retries:,} retries | "
              f"{delayed:,} delayed >30s | {excess:,} VND overcount")
    print("STEP 1 VERIFIED | 2/2 reference files")


def ensure_topics(admin):
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import NewTopic

    current = admin.list_topics(timeout=15)
    if current.cluster_id != CLUSTER:
        raise RuntimeError("Unexpected cluster. Check port 19092 and the Compose project.")
    missing = [NewTopic(name, num_partitions=PARTITIONS, replication_factor=1,
                        config={"retention.ms": "86400000"} if name == SMOKE else {})
               for name in (MAIN, SMOKE) if name not in current.topics]
    if missing:
        for job in admin.create_topics(missing, request_timeout=20).values():
            try:
                job.result(timeout=25)
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        topics = admin.list_topics(timeout=5).topics
        if all(name in topics and not topics[name].error and
               len(topics[name].partitions) == PARTITIONS and
               all(p.leader >= 0 and len(p.replicas) == 1 and p.leader in p.isrs
                   for p in topics[name].partitions.values()) for name in (MAIN, SMOKE)):
            print(f"[OK] {MAIN} + {SMOKE} | {PARTITIONS} partitions each | RF=1")
            return
        time.sleep(1)
    raise RuntimeError("Expected two healthy 3-partition topics, replication factor 1")


def round_trip():
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient

    config = {"bootstrap.servers": BROKER}
    ensure_topics(AdminClient(config))
    lines = (ROOT / "data/events_10000_42.jsonl").read_bytes().splitlines()
    payloads = [(json.loads(line)["sku"].encode(), line) for line in lines]
    producer = Producer({**config, "enable.idempotence": True, "acks": "all",
                         "message.timeout.ms": 30000})
    acknowledged, errors = {}, []

    def receipt(index):
        def save(error, message):
            if error:
                errors.append(str(error))
            else:
                acknowledged[message.partition(), message.offset()] = index
        return save

    for index, (sku, line) in enumerate(payloads):
        producer.produce(SMOKE, key=sku, value=line, on_delivery=receipt(index))
        producer.poll(0)
    pending = producer.flush(40)
    if pending or errors or len(acknowledged) != len(lines):
        raise RuntimeError(f"Delivery failed: pending={pending}, errors={errors[:2]}")
    print(f"[OK] Kafka acknowledged {len(acknowledged):,} messages")

    # Start at this run's acknowledged offsets so previous runs can remain on the broker.
    starts = {}
    for partition, offset in acknowledged:
        starts[partition] = min(starts.get(partition, offset), offset)
    if len(starts) != PARTITIONS:
        raise RuntimeError("The sample did not exercise all three partitions")
    consumer = Consumer({**config, "group.id": "flash-sale-smoke-v1",
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    received = [None] * len(lines)
    try:
        consumer.assign([TopicPartition(SMOKE, p, first) for p, first in starts.items()])
        deadline = time.monotonic() + 60
        while acknowledged and time.monotonic() < deadline:
            for msg in consumer.consume(1000, timeout=1.0):
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                index = acknowledged.pop((msg.partition(), msg.offset()), None)
                if index is None:
                    continue
                if (msg.key(), msg.value()) != payloads[index]:
                    raise RuntimeError(f"Key or value mismatch at input line {index+1}")
                received[index] = json.loads(msg.value())
    finally:
        consumer.close()
    if acknowledged:
        raise RuntimeError(f"Missing {len(acknowledged)} deliveries")
    # Restore input order across partitions before validating the simulated clock.
    stats = reconcile(received, 10_000, 42)
    print(f"STEP 3 PASS | {stats['deliveries']:,} delivered | {stats['unique_events']:,} unique"
          f" | {stats['retries']} retries | {stats['overcount_vnd']:,} VND overcount")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files-only", action="store_true", help="Verify step 1 without Kafka")
    args = parser.parse_args()
    check_files()
    if not args.files_only:
        round_trip()
