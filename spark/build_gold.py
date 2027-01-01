"""Publish one reconciled event-time sales mart per completed flash sale."""
import csv
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

HERE = Path(__file__).resolve().parent
ZONE = "Asia/Ho_Chi_Minh"
MINUTES = [(datetime(2027, 1, 1) + timedelta(minutes=i)).isoformat(" ") for i in range(16)]


def check(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def latest(folder):
    batches = [int(p.name.split(".")[0]) for p in folder.iterdir()
               if p.name.removesuffix(".compact").isdigit()]
    check(batches, f"No batches at {folder}")
    return max(batches)


def checkpoints(root, topic, spans):
    """Read Spark 4.0.1 local checkpoint logs only after both queries have stopped."""
    result = {}
    for name in ("bronze", "silver"):
        cp = root / "checkpoints" / name
        check((cp / "metadata").is_file(), f"Missing {name} checkpoint. Complete steps 6-7 first.")
        batch = latest(cp / "commits")
        check(batch == latest(cp / "offsets") == latest(root / name / "_spark_metadata"),
              f"{name} has an unfinished batch. Finish step 7 before building Gold.")
        commit = (cp / "commits" / str(batch)).read_text().splitlines()
        lines = (cp / "offsets" / str(batch)).read_text().splitlines()
        check(commit[0] == lines[0] == "v1" and isinstance(json.loads(commit[1]), dict),
              "Unsupported checkpoint log")
        offset = json.loads(lines[-1])
        if name == "bronze":
            for part, span in enumerate(spans):
                check(offset[topic][str(part)] >= span["end"], f"Behind Kafka partition {part}")
        else:
            check(offset["logOffset"] == latest(cp / "sources" / "0"), "Silver file log is ahead")
            check((cp / "state" / "0").is_dir(), "Missing deduplication state")
        result[name] = dict(query_id=read(cp / "metadata")["id"], batch=batch, source=offset)
    return result


def validate(rows, ref, minutes):
    inventory = ref["by_sku"]
    keys = [(m, sku) for m in MINUTES for sku in sorted(inventory)]
    check(len(inventory) == 24 and [(r["minute"], r["sku"]) for r in rows] == keys,
          "Unexpected minute/SKU grid")
    check([r["minute"] for r in minutes] == MINUTES, "Step 7 minute grid changed")
    balance = {sku: item["remaining"] + item["sold"] for sku, item in inventory.items()}
    for r in rows:
        check(all(v >= 0 for k, v in r.items() if k not in ("minute", "sku")), "Negative value")
        check(r["deliveries"] == r["unique_events"] + r["retries"]
              and r["delayed"] <= r["deliveries"], "Invalid delivery counts")
        check(r["raw_vnd"] == r["sales_vnd"] + r["overcount_vnd"], "Revenue mismatch")
        balance[r["sku"]] -= r["payments"]
        check(balance[r["sku"]] == r["remaining"], "Incorrect running stock")
    for expected in minutes:
        group = [r for r in rows if r["minute"] == expected["minute"]]
        for key in ("sales_vnd", "payments", "stockouts", "unique_events"):
            check(sum(r[key] for r in group) == int(expected[key]), f"Minute mismatch on {key}")
    for sku, expected in inventory.items():
        group = [r for r in rows if r["sku"] == sku]
        check(balance[sku] == expected["remaining"]
              and sum(r["sales_vnd"] for r in group) == expected["sales_vnd"], f"SKU mismatch {sku}")
    totals = {key: sum(r[key] for r in rows) for key in rows[0]
              if key not in ("minute", "sku", "remaining")}
    targets = dict(unique_events=ref["unique_events"], deliveries=ref["deliveries"],
                   delayed=ref["delayed_over_30s"], retries=ref["payment_retries"],
                   payments=ref["by_type"]["payment_succeeded"], failed=ref["by_type"]["payment_failed"],
                   stockouts=ref["by_type"]["stockout"], sales_vnd=ref["deduplicated_vnd"],
                   raw_vnd=ref["raw_vnd"], overcount_vnd=ref["overcount_vnd"])
    check(totals == targets, "Gold differs from Kafka consumer")
    return totals


def digest(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def publish(frame, rows, summary, target):
    """Stage on the same filesystem. A verified repeat leaves existing files untouched."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as work:
        stage = Path(work) / "publish"
        stage.mkdir()
        table = stage / "sku_minute.csv"
        with table.open("w", encoding="utf-8", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        if target.exists():
            old = read(target / "summary.json")
            hashes = old.pop("sha256")
            check(old == summary and hashes["csv"] == digest(table) == digest(target / table.name)
                  and hashes["parquet"] == digest(target / "sku_minute.parquet"),
                  "Existing Gold files differ. Inspect and move that replay folder before rebuilding.")
            print("GOLD REUSE | verified existing files | 0 rows appended")
            return
        # Use the container filesystem for Spark's output committer.
        parquet = stage / "sku_minute.parquet"
        with tempfile.TemporaryDirectory() as local:
            path = Path(local) / "parts"
            frame.coalesce(1).write.parquet(str(path))
            part, = path.glob("part-*.parquet")
            shutil.copyfile(part, parquet)
        back = frame.sparkSession.read.parquet(str(parquet)).orderBy("minute", "sku")
        check([r.asDict() for r in back.collect()] == rows, "Parquet readback failed")
        report = dict(summary, sha256=dict(csv=digest(table), parquet=digest(parquet)))
        (stage / "summary.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        stage.rename(target)


def main():
    from pyspark.sql import SparkSession, functions as F
    from stream_sale import inputs, parse, STORE, REPORTS

    run, spans, ref = inputs()
    root, reports = STORE / run, REPORTS / run
    step7 = read(reports / "summary.json")
    check(step7["matched"] is True and all(step7[k] == v for k, v in ref.items())
          and step7["timezone"] == ZONE, "Run step 7 for the current replay")
    with (reports / "minute_sales.csv").open(encoding="utf-8-sig", newline="") as f:
        minutes = list(csv.DictReader(f))
    audit = checkpoints(root, ref["topic"], spans)
    print("CHECKPOINT PASS | Bronze + Silver | 3/3 Kafka ends covered", flush=True)
    spark = (SparkSession.builder.appName("FlashSaleGold").config("spark.sql.session.timeZone", ZONE)
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for name in ("bronze", "silver"):
            frame = spark.read.parquet(str(root / name)).where(F.col("replay_id") == run)
            if name == "bronze":
                frame = parse(frame)
            frame.createOrReplaceTempView(name + "_events")
        grid = [(m, sku) for m in MINUTES for sku in sorted(ref["by_sku"])]
        (spark.createDataFrame(grid, ["minute", "sku"])
             .selectExpr("sku", "cast(minute as timestamp) as bucket")
             .createOrReplaceTempView("minute_grid"))
        gold = spark.sql((HERE / "gold.sql").read_text(encoding="utf-8")).cache()
        rows = [r.asDict() for r in gold.orderBy("minute", "sku").collect()]
        totals = validate(rows, ref, minutes)
        check(checkpoints(root, ref["topic"], spans) == audit, "Streaming state changed during build")
        summary = dict(replay_id=run, timezone=ZONE, rows=len(rows), totals=totals,
                       checkpoints=audit, matched=True)
        publish(gold, rows, summary, Path(os.getenv("GOLD_OUTPUT", "/gold")) / run)
        print(f"STEP 8 PASS | {len(rows)} rows | {len(MINUTES)} minutes | 24 SKUs")
        print(f"VND | sales={totals['sales_vnd']:,} | overcount={totals['overcount_vnd']:,}")
        print(f"Reports: outputs/gold/{run}/")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
