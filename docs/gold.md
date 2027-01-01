# Step 8 | Sales and inventory by minute

How much of each product's apparent revenue came from payment retries? Gold reads the completed [Bronze and Silver replay](spark-streaming.md) with Spark SQL. For every SKU and event minute, it compares the delivered value of successful payments with the value counted once per event. This is a batch projection of a completed stream.

## Run

Keep the step 6 Docker image, the named Spark volume and the exported reports. Wait for step 7 to finish. From the repository root in PowerShell, run the following block.

~~~powershell
& {
    $ErrorActionPreference = "Stop"
    $py = ".\.venv\Scripts\python.exe"
    & $py -m unittest discover -s tests
    if ($LASTEXITCODE) { throw "Tests failed" }
    & $py scripts/run_spark.py --check-only
    if ($LASTEXITCODE) { throw "Check the step 7 reports" }
    New-Item -ItemType Directory -Force .\outputs\gold | Out-Null
    docker compose -f compose.yaml -f compose.spark.yaml -f compose.gold.yaml run --rm --no-deps -T spark
    if ($LASTEXITCODE) { throw "Gold failed" }
}
~~~

The Compose override makes the replay volume and reference directories read-only. Only the Gold export needs write access on the host. The job reads persisted Parquet and requires no new Kafka messages. If the local Spark image has been removed, rebuild it with `docker compose -f compose.yaml -f compose.spark.yaml build spark`.

## Data contract

The primary key within a replay is `(minute, sku)`. Each replay has a separate output folder. The fixed seed-42 case covers 24 SKUs and 16 event minutes from 00:00 through 00:15 on 1 January 2027 in Asia/Ho_Chi_Minh. The last minute includes delayed checkout outcomes. The grid preserves minutes without activity. A change in SKU count, sale date or duration requires updating the contract and its tests.

| Fields | Interpretation |
|---|---|
| deliveries, unique_events | All Bronze messages and distinct Silver business events, including inventory openings |
| delayed, retries | Deliveries with transport lag above 30 seconds and excess successful payment messages |
| payments, failed, stockouts | Unique successful, failed and out-of-stock outcomes |
| raw_vnd, sales_vnd, overcount_vnd | Delivered payment amount, deduplicated sales and their difference in integer VND |
| remaining | End-of-minute inventory. Sum across SKUs within one minute only |

The [SQL query](../spark/gold.sql) groups each input independently before joining them. Each successful order consumes one unit in this simulation. Use event time for both sides so a retry arriving later affects the original sale minute.

## Checks and outputs

The job checks the latest Spark 4.0.1 commit, source offset and Parquet sink logs for each stage. Bronze must cover all three Kafka partition ends. Silver must have its recorded source log and state directory. These metadata checks complement the restart test in step 7. Revisit the log reader when upgrading Spark.

Every minute is compared with the step 7 export. Sales and stock are reconciled by SKU against the independent Python consumer. The reference run yields 384 rows, 72,434 purchases, 21,085 stockouts and 12,488,496,000 VND in sales. Counting 2,950 retries would add 518,670,000 VND. SKU-01 ends the opening minute with 324 units and reaches zero in the next minute.

Under `outputs/gold/<replay_id>/`, use `sku_minute.parquet` for analysis, `sku_minute.csv` for inspection and `summary.json` for totals, checkpoint metadata and file hashes. The code reads the written Parquet back before publishing. On a repeat, it recomputes the table, compares the CSV and summary, and verifies both saved file hashes. A mismatch stops publication. Preserve the existing folder for investigation before moving it aside. Keep generated data and Docker volumes out of Git.
