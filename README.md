# Flash Sale 00:00

[![Flash sale checks](https://github.com/phucdangiu3/flash-sale-0000/actions/workflows/quality.yml/badge.svg?branch=main)](https://github.com/phucdangiu3/flash-sale-0000/actions/workflows/quality.yml)
[Architecture](docs/architecture.svg) · [Payment example](docs/data-flow.svg) · [Benchmark samples](docs/windows-benchmark.json) · [Run locally](#run-locally)

**How much revenue would a dashboard overstate if it counted every payment message?** In a simulated midnight sale, 2,950 retries inflated reported sales by **518,670,000 VND (4.15%)**. This pipeline preserves each delivery for audit, counts each successful payment once and verifies the result after a consumer restart.

![Grafana showing six passing checks, raw payments, verified sales and the retry overcount](docs/grafana.webp)

*Grafana during the Windows run. The top row reports service and audit health. The sales figures describe one completed synthetic replay.*

## Sale reconciliation

The Python generator models 24 products and 103,234 orders. Each order ends in a successful payment, a payment failure or a stockout. The three outcomes sum to the order count.

| Seed 42 · one sale | Result |
|---|---:|
| Delivered messages / unique events | 1,002,950 / 1,000,000 |
| Successful payments / failures / stockouts | 72,434 / 9,715 / 21,085 |
| Deliveries more than 30 seconds late | 20,139 |
| Sum of all successful payment deliveries | 13,007,166,000 VND |
| Verified sales by unique event ID | 12,488,496,000 VND |
| Excess divided by verified sales | 4.15% |

A retry changes only the simulated arrival timestamp. The consumer rejects conflicting payment details and duplicate non-payment events. Transport delay measures the difference between arrival time and event time. The pipeline keeps late records.

## Architecture

![Pipeline, orchestration and monitoring paths for one bounded replay](docs/architecture.svg)

- **Kafka 4.2** routes each SKU to one of three partitions. The producer records a replay ID, offset ranges and ordered SHA-256 digests. An independent Python consumer checks every delivery against that manifest.
- **Spark 4.0.1** runs two Structured Streaming queries with separate checkpoints. Bronze retains all deliveries. Silver uses RocksDB state and `event_id` to retain one event per sale replay. Both queries use `AvailableNow` and stop after processing available data.
- **Spark SQL and PostgreSQL 17** build and publish a 16-minute × 24-SKU grid. The loader compares existing exports and verifies that reloading the same snapshot inserts zero rows. Four read-only views expose the latest publication.
- **Airflow 3.2.2** orchestrates six tasks on demand. Generation and publication to Kafka happen before the DAG. A separate PostgreSQL database stores Airflow metadata.
- **Prometheus and Grafana** track service health, the last integration audit and sales. Three alert rules cover exporter loss, dependency failure and reconciliation mismatch.

### Follow one payment

The seed-42 file contains two deliveries of event `fs1-1000000-42-24608`, 648 ms apart. Counting both would add a second sale and incorrectly reduce stock. [Gold SQL](spark/gold.sql) aggregates Bronze and Silver separately by event minute and SKU before joining them to the complete grid. This avoids multiplying rows when two deliveries match one sale.

![Two deliveries of a 109,000 VND payment reconcile to one sale](docs/data-flow.svg)

## Failure recovery and performance

On 2 January 2027, a local Windows run used Python 3.12.4, confluent-kafka 2.12.2 and psycopg 3.3.11. The [recorded measurements](docs/windows-benchmark.json) include the three timed scans and all 160 query samples. The [benchmark guide](docs/recovery-benchmark.md) defines each timer.

| Drill | Observed result |
|---|---|
| Controlled Kafka consumer exit | Saved 100,000 deliveries, read 1,000 more, then exited before checkpointing them. |
| Restart from the temporary checkpoint | Recovered all 1,000 pending positions within 902,950 resumed reads. All three hashes and verified sales matched in **15.47 s**. |
| Alter one Gold cell by 1 VND in memory | The validator rejected the change and rechecked all 384 original rows. |
| Cancel a query after 100 ms | Rollback and verification of four views took **26.13 ms** on the same connection. |

**Kafka scan throughput** reached a median **62,742.73 deliveries/s** over three measured scans after one warm-up. The runs measured 70,971.03, 62,742.73 and 52,747.36 deliveries/s. Each scan includes consumer setup, payload checks, hashing and close. The spread warrants more trials before sizing capacity.

**PostgreSQL query latency** includes execution, transfer and client decoding in one read-only session. Each view had five warm-ups and 40 timed queries. P95 is the 38th sorted observation.

| View | Rows | Median (ms) | P95 (ms) |
|---|---:|---:|---:|
| `v_overview` | 1 | 1.924 | 5.059 |
| `v_minute` | 16 | 1.398 | 2.902 |
| `v_sku` | 24 | 2.017 | 2.647 |
| `v_sku_minute` | 384 | 2.822 | 4.368 |

**Scope.** This is a bounded, single-broker experiment with replication factor one. The recovery drill restarts an isolated consumer. Spark restart verification is a separate test. Broker failover, sustained multi-client traffic and production latency targets remain untested. An always-on stream would need a retention policy for deduplication state.

## Run locally

Use Python 3.12 and PowerShell from the repository root. For the full run, start Docker Desktop with Linux containers and WSL 2. Keep all commands in the same terminal. The virtual environment is called directly.

### Quick check without Docker

~~~powershell
py -3.12 -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.serving.txt
& $py -m pip check
& $py -m unittest discover -s tests
& $py scripts/check_portfolio.py
& $py scripts/generate_events.py --events 10000 --seed 42
~~~

The small replay produces 10,025 deliveries and a 4,565,000 VND overcount. The portfolio check independently recomputes benchmark statistics from the published samples.

### Build a complete replay

Run the quick check first. Stop if a command fails. Keep the Kafka manifest, named volumes and locally generated credentials together across restarts.

~~~powershell
& $py scripts/generate_events.py --events 1000000 --seed 42
docker compose up -d --wait --wait-timeout 180 kafka
& $py scripts/check_kafka.py
& $py scripts/replay_million.py
& $py scripts/run_spark.py --verify-restart
New-Item -ItemType Directory -Force .\outputs\gold | Out-Null
docker compose -f compose.yaml -f compose.spark.yaml -f compose.gold.yaml run --rm --no-deps -T spark
& $py scripts/load_serving.py --verify-reload
~~~

### Orchestrate, monitor and measure

Run one job at a time. Airflow reuses the existing Kafka ranges. The integration check verifies all six DAG tasks, the source, checkpoint logs, Gold cells and serving views. Wait for the audit to pass before starting monitoring.

~~~powershell
& $py -u scripts/run_airflow.py
& $py -u scripts/check_quality.py
& $py -u scripts/run_monitoring.py
& $py -u scripts/recovery_benchmark.py
& $py scripts/check_portfolio.py --benchmark
~~~

Open [Airflow](http://127.0.0.1:18080), [Prometheus targets](http://127.0.0.1:19090/targets) and [Grafana](http://127.0.0.1:13000/d/flash-ops/flash-sale?orgId=1&kiosk) locally. The exporter hostname resolves inside Docker. Generated data, credentials and run reports stay out of Git.

## Continuous integration and delivery

The [GitHub Actions workflow](.github/workflows/quality.yml) runs on pull requests and pushes to `main`. It runs the unit tests, checks documentation and benchmark arithmetic, validates Prometheus rules, generates both reference datasets and compares two reads of the same million-event Kafka replay.

Successful pushes to `main` produce a downloadable source archive and SHA-256 checksum for seven days. For the extended test, select **Actions → Flash sale checks → Run workflow** and leave **extended** enabled. This adds Spark restart, Gold, PostgreSQL reload and the recovery benchmark. Airflow, the live monitoring stack and deployment remain local.

## Implementation guides

| Area | Code | Guide |
|---|---|---|
| Event generation and Kafka | [Generator](scripts/generate_events.py) · [Producer and consumer](scripts/replay_million.py) | [Broker setup](docs/kafka.md) · [Replay](docs/million-replay.md) |
| Streaming and aggregation | [Structured Streaming](spark/stream_sale.py) · [Gold builder](spark/build_gold.py) | [Checkpoints](docs/spark-streaming.md) · [Gold](docs/gold.md) |
| Serving and orchestration | [SQL views](sql/01_serving.sql) · [Airflow DAG](dags/flash_sale_pipeline.py) | [PostgreSQL](docs/postgres-serving.md) · [Airflow](docs/airflow.md) |
| Validation and monitoring | [Integration audit](scripts/check_quality.py) · [Exporter](monitoring/exporter.py) | [Quality](docs/quality.md) · [Monitoring](docs/monitoring.md) |
| Failure testing | [Drill](scripts/recovery_benchmark.py) · [Tests](tests/test_recovery_benchmark.py) | [Methodology](docs/recovery-benchmark.md) |
