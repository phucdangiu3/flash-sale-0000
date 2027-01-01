"""Bounded Structured Streaming for the seed-42 Kafka replay. No host Spark needed."""
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import time

from pyspark.sql import SparkSession, functions as F

TOPIC = "flash-sale-events-v1"
BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
INPUT = Path(os.getenv("REPLAY_INPUT", "/input"))
STORE = Path(os.getenv("REPLAY_STORE", "/opt/spark/replays"))
REPORTS = Path(os.getenv("REPLAY_REPORTS", "/reports"))
SCHEMA = """schema_version INT, event_id STRING, event_type STRING, event_time_ms BIGINT,
sku STRING, session_id BIGINT, order_id STRING, unit_price_vnd BIGINT, quantity INT,
arrival_time_ms BIGINT"""
SOURCE_SHA = "5e9e8e6244ac5d27fe94d001eca05c86fcd460f8a002e5cad877d3684e203339"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def inputs():
    def read(name):
        path = INPUT / name
        require(path.is_file(), f"Missing {path}. Complete steps 4 and 5 first.")
        return json.loads(path.read_text(encoding="utf-8-sig"))

    manifest, reference = read("manifest.json"), read("summary.json")
    run = manifest["replay_id"]
    require(re.fullmatch("[a-f0-9]{32}", run) and run == reference["replay_id"],
            "Replay mismatch. Run scripts/replay_million.py consume again.")
    require(manifest["topic"] == reference["topic"] == TOPIC
            and manifest["cluster"] == "bEn0QEwDQOG1iz3-Ob_J2w"
            and manifest["source_sha256"] == SOURCE_SHA, "Unexpected Kafka input")
    spans = manifest["partitions"]
    require(len(spans) == 3 and sum(s["count"] for s in spans) == 1002950, "Wrong input size")
    for p, span in enumerate(spans):
        require(0 < span["count"] <= span["end"] - span["start"] and span["start"] >= 0
                and span["count"] == reference["partition_counts"][str(p)],
                f"Invalid partition {p}")
    return run, spans, reference


def stream_to_parquet(frame, root, name):
    target = root / name
    checkpoint = root / "checkpoints" / name
    if checkpoint.exists() and not target.exists():
        raise RuntimeError(f"Missing {name} files for this checkpoint")
    query = (frame.writeStream.queryName(name).outputMode("append").format("parquet")
             .option("checkpointLocation", str(checkpoint))
             .trigger(availableNow=True).start(str(target)))
    query.awaitTermination()
    rows = sum(int(p["numInputRows"]) for p in query.recentProgress)
    print(f"[{name}] {rows:,} input rows this invocation", flush=True)
    return target


def land(spark, run, spans, root):
    starts = {str(p): span["start"] for p, span in enumerate(spans)}
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BROKER)
              .option("assign", json.dumps({TOPIC: [0, 1, 2]}))
              .option("startingOffsets", json.dumps({TOPIC: starts}))
              .option("failOnDataLoss", "true").option("includeHeaders", "true")
              .option("maxOffsetsPerTrigger", 200000).load())
    # A checkpoint may advance beyond the selected replay if later replays exist.
    bounds = F.lit(False)
    for p, span in enumerate(spans):
        bounds = bounds | ((F.col("partition") == p) &
                            F.col("offset").between(span["start"], span["end"] - 1))
    selected = source.where(bounds & F.exists(
        "headers", lambda h: (h.key == "replay_id") & (h.value.cast("string") == run)))
    raw = selected.select("partition", "offset", "timestamp", F.lit(run).alias("replay_id"),
                          F.col("key").cast("string").alias("message_key"),
                          F.col("value").cast("string").alias("payload"))
    return stream_to_parquet(raw, root, "bronze")


def fingerprints(rows):
    """Hash JSONL in offset order within each Kafka partition, without collecting the file."""
    import hashlib
    from itertools import groupby
    for part, group in groupby(rows, key=lambda r: r[0]):
        digest, count, first, last = hashlib.sha256(), 0, None, -1
        for _, offset, payload in group:
            if offset <= last:
                raise ValueError("Duplicate or unordered Kafka offsets")
            if first is None:
                first = offset
            last = offset
            digest.update(payload.encode("utf-8"))
            digest.update(b"\n")
            count += 1
        yield part, (first, last + 1, count, digest.hexdigest())


def parse(raw):
    return raw.select("partition", "message_key", "replay_id",
                      F.from_json("payload", SCHEMA, {"mode": "FAILFAST"}).alias("e")).select(
                          "partition", "message_key", "replay_id", "e.*")


def money():
    return F.when(F.col("event_type") == "payment_succeeded",
                  F.col("unit_price_vnd") * F.col("quantity")).otherwise(F.lit(0))


def verify_bronze(raw, spans):
    ordered = (raw.select("partition", "offset", "payload").repartition(3, "partition")
               .sortWithinPartitions("partition", "offset"))
    got = dict(ordered.rdd.mapPartitions(fingerprints).collect())
    for p, s in enumerate(spans):
        expected = (s["start"], s["end"], s["count"], s["sha256"])
        require(got.get(p) == expected, f"Kafka partition {p} differs from the manifest")
    valid = ((F.col("schema_version") == 1) & (F.col("message_key") == F.col("sku")) &
             (F.pmod(F.substring("sku", 5, 2).cast("int") - 1, F.lit(3)) == F.col("partition")) &
             (F.col("arrival_time_ms") >= F.col("event_time_ms")))
    row = parse(raw).agg(
        F.count("*").alias("deliveries"), F.sum(money()).alias("raw_vnd"),
        F.count_if(F.col("arrival_time_ms") - F.col("event_time_ms") > 30000).alias("delayed_over_30s"),
        F.sum(F.when(valid, 0).otherwise(1)).alias("invalid")).first().asDict()
    require(row.pop("invalid") == 0, "Bad routing, schema version or arrival time")
    return row


def silver(spark, bronze, schema, root):
    files = spark.readStream.schema(schema).option("maxFilesPerTrigger", 6).parquet(str(bronze))
    # A finite replay has a bounded ID set. Never expire a key during this replay.
    events = (parse(files).drop("partition", "message_key", "arrival_time_ms")
              .dropDuplicates(["event_id"])
              .withColumn("event_time", F.timestamp_millis("event_time_ms"))
              .withColumn("sales_vnd", money()))
    return stream_to_parquet(events, root, "silver")


def totals(events, stats):
    by_type = {r.event_type: r["count"] for r in events.groupBy("event_type").count().collect()}
    metrics = events.agg(F.countDistinct("event_id").alias("ids"),
                         F.sum("sales_vnd").alias("sales")).first()
    require(metrics.ids == sum(by_type.values()) == 1000000, "Missing or repeated business IDs")
    opening = F.when(F.col("event_type") == "inventory_opened", F.col("quantity")).otherwise(0)
    sold = F.when(F.col("event_type") == "payment_succeeded", F.col("quantity")).otherwise(0)
    sku_rows = events.groupBy("sku").agg(F.sum(sold).alias("sold"),
                F.sum("sales_vnd").alias("sales_vnd"), F.sum(opening-sold).alias("remaining"))
    by_sku = {}
    for sku in sku_rows.collect():
        item = sku.asDict()
        by_sku[item.pop("sku")] = item
    stats.update(unique_events=metrics.ids, by_type=by_type, by_sku=by_sku,
                 payment_retries=stats["deliveries"]-metrics.ids,
                 deduplicated_vnd=metrics.sales, overcount_vnd=stats["raw_vnd"]-metrics.sales)
    return stats


def write_csv(path, rows):
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def publish(events, run, stats, reference):
    for key, value in stats.items():
        require(value == reference[key], f"Spark/Python mismatch for {key}")
    minutes = (events.groupBy(F.date_trunc("minute", "event_time").alias("minute"))
        .agg(F.count("*").alias("unique_events"), F.sum("sales_vnd").alias("sales_vnd"),
             F.count_if(F.col("event_type") == "payment_succeeded").alias("payments"),
             F.count_if(F.col("event_type") == "stockout").alias("stockouts"))
        .orderBy("minute").withColumn("minute", F.date_format("minute", "yyyy-MM-dd HH:mm:ss"))
        .collect())
    require(sum(r.sales_vnd for r in minutes) == stats["deduplicated_vnd"]
            and sum(r.unique_events for r in minutes) == stats["unique_events"],
            "Minute totals do not reconcile")
    folder = REPORTS / run
    folder.mkdir(parents=True, exist_ok=True)
    write_csv(folder / "minute_sales.csv", [r.asDict() for r in minutes])
    write_csv(folder / "inventory.csv", [dict(sku=k, **v) for k, v in sorted(stats["by_sku"].items())])
    stats.update(replay_id=run, topic=TOPIC, partition_counts=reference["partition_counts"],
                 minute_windows=len(minutes), timezone="Asia/Ho_Chi_Minh", matched=True)
    tmp = folder / "summary.json.tmp"
    tmp.write_text(json.dumps(stats, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(folder / "summary.json")


def main():
    start = time.monotonic()
    run, spans, ref = inputs()
    root = STORE / run
    print(f"[Spark] replay_id={run} | {BROKER}", flush=True)
    spark = (SparkSession.builder.appName("FlashSaleReplay")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
             .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", "128")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze = land(spark, run, spans, root)
        raw = spark.read.parquet(str(bronze))
        stats = verify_bronze(raw, spans)
        print(f"STEP 6 PASS | {stats['deliveries']:,} deliveries | 3/3 partition hashes", flush=True)
        clean = silver(spark, bronze, raw.schema, root)
        events = spark.read.parquet(str(clean))
        publish(events, run, totals(events, stats), ref)
        print(f"STEP 7 PASS | {stats['unique_events']:,} unique | {stats['payment_retries']:,} retries"
              f" | {stats['delayed_over_30s']:,} delayed | {len(stats['by_sku'])} SKUs")
        print(f"VND | deduplicated={stats['deduplicated_vnd']:,} | overcount={stats['overcount_vnd']:,}")
        print(f"Reports: outputs/spark/{run}/ | {time.monotonic()-start:.1f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
