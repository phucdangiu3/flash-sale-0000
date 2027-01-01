# Spark Structured Streaming | Flash Sale 00:00

This pipeline checks whether the Kafka replay yields the same sales and inventory as the Python consumer. It preserves all payment retries in a raw table, then produces one business record per event ID.

## Run on Windows

Use Docker Desktop with Linux containers. Run the [million-event replay](million-replay.md) first. The broker volume and both files under `outputs/kafka/` must belong to that run. Spark runs inside the container. The host launcher uses the Python standard library.

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m unittest discover -s tests
& $py scripts/run_spark.py --verify-restart
~~~

The first build downloads Apache Spark 4.0.1 with Python and the Kafka connector jars. The Dockerfile pins jar versions and verifies their SHA-256 hashes. The launcher merges `compose.spark.yaml` with the existing Compose project and starts Kafka if necessary. It runs Spark in local mode with two worker threads. The Spark container exits after each invocation. Kafka stays running.

| Command after the Python executable | Purpose |
|---|---|
| `scripts/run_spark.py` | Process the replay and validate the exports |
| `scripts/run_spark.py --verify-restart` | Run twice with the same volume and compare the three exported files byte for byte |
| `scripts/run_spark.py --check-only` | Check previously exported reports against the Python reference without starting Docker |

## Step 6 | Preserve and verify deliveries

Spark reads `flash-sale-events-v1` through the private Compose endpoint `kafka:29092`. The job uses the starting offsets for all three partitions in the manifest. It filters the Kafka `replay_id` header and the half-open range from each start offset to its exclusive end. This keeps other replays out of the reports, even when the topic holds several batches.

The Bronze Parquet sink stores the payload, key, partition, offset, broker timestamp and replay ID. Each partition is sorted by offset for verification. Its count, first and last offsets and SHA-256 digest of the original JSON lines must match the producer manifest. The audit also checks the SKU key, routing, schema version and simulated arrival time.

## Step 7 | Count business events once

A second streaming query reads committed Bronze files, parses typed JSON fields and deduplicates on `event_id` with RocksDB state. Silver Parquet stores business fields, event time and successful sales in integer VND. The retry-specific arrival timestamp stays in Bronze. Only successful payments consume stock.

Both streams use AvailableNow to process available records in micro-batches and then stop. An independent checkpoint per stage and replay tracks progress. Each sale has a finite set of one million business IDs. Retaining these keys for the full replay avoids losing a retry at a micro-batch boundary. A permanent, unbounded stream would need a state retention policy.

The 30-second threshold measures synthetic transport delay per delivery. It does not reject events or act as an event-time watermark. After the streams finish, Spark SQL computes one-minute event-time totals in Asia/Ho_Chi_Minh and inventory for all 24 SKUs. The launcher checks the exported files against the independent Python report.

## Reference totals for seed 42

| Measure | Expected |
|---|---:|
| Bronze deliveries | 1,002,950 |
| Silver events | 1,000,000 |
| Repeated payment messages | 2,950 |
| Deliveries delayed over 30 seconds | 20,139 |
| Unique successful payments | 72,434 |
| Gross sum of delivered successes | 13,007,166,000 VND |
| Deduplicated sales | 12,488,496,000 VND |
| Excess from retries | 518,670,000 VND |

## Output and recovery

Find the three reports under `outputs/spark/<replay_id>/`. The summary includes the event counts and reconciled sales. `minute_sales.csv` reports event-time totals. `inventory.csv` reports units sold, remaining stock and sales by SKU. The output folder is ignored by Git.

The `spark-state` named volume contains `<replay_id>/bronze`, `<replay_id>/silver` and both checkpoints under `/opt/spark/replays`. Keep the named volumes and the manifest. Avoid `docker compose down -v` because removing the broker data can invalidate the manifest.

- If a build or job is interrupted, rerun the launcher with the same files. Do not start concurrent jobs against one checkpoint.
- If the broker has expired a replay that was never ingested, publish a fresh batch explicitly with `scripts/replay_million.py run --new-run`, then run Spark. This appends a million-event batch and creates a separate replay ID.
- A clean restart with no new input can show zero input rows. The job still checks the persisted Parquet data and rebuilds the reports. Report equality tests repeatability for this bounded replay.

[Kafka integration](https://spark.apache.org/docs/4.0.1/streaming/structured-streaming-kafka-integration.html) · [Structured Streaming APIs](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html)
