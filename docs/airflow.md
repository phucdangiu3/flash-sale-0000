# Local Airflow orchestration

This manual DAG reruns one bounded sale, from the existing Kafka manifest to the four PostgreSQL dashboard views. It uses Airflow 3.2.2, LocalExecutor, a dedicated PostgreSQL 17 metadata service and a single task slot. This configuration is intended for a local development machine.

## Start and monitor

Complete steps 1–9 first. Keep Docker Desktop running in Linux mode, the two source files, the Kafka and Spark volumes, and the PostgreSQL credentials. From the project root in PowerShell, run the launcher.

~~~powershell
& .\.venv\Scripts\python.exe scripts/run_airflow.py
~~~

The launcher starts Kafka and the serving database, waits for the new metadata service and builds Airflow using the Spark service as a build context. It checks the metadata database, scheduler heartbeat and DAG registration before starting a run. If a single run from this launcher is queued or running, the launcher attaches to that run. Use one terminal at a time. Concurrent launches can race.

The monitor prints task changes and repeats the current state roughly every 30 seconds. It checks all six task states, the serving summary and the exact successful run in PostgreSQL before writing an audit file under `outputs/airflow/<replay_id>/<dag_run_id>.json`.

Open [Airflow](http://127.0.0.1:18080) and sign in as **flash**. The local file `.env.airflow.json` holds the generated password under the key `flash`. Keep it private. The UI is bound to loopback. Choose **Dags → flash_sale_pipeline → Runs** and open the run to view its graph, task durations, attempts and logs.

## Execution contract

| Task | What the task verifies |
|---|---|
| validate_inputs | Both seed-42 JSONL files match their reference hashes. |
| consume_kafka | The consumer reads the three partition ranges for the existing manifest and checks payloads and counts. |
| bronze_silver | Spark AvailableNow reopens the shared checkpoints and reconciles the persisted Parquet outputs. Zero new rows is normal on a repeat. |
| build_gold | Spark SQL recomputes the 384 cells and checks any existing CSV and Parquet exports before reuse. |
| publish_postgres | A transactional load and a second pass verify that repeated publication appends zero rows. |
| reconcile_views | The dashboard reader checks the overview, 384 cells, 16 cumulative minute totals and all 24 SKU balances against Gold. |

The generator and Kafka producer are deliberately outside this DAG. Each task receives the same replay ID via XCom. The DAG checks that the active manifest stays on that replay. No step requests a new sale. The DAG has no recurring schedule or backfill, one active run, one retry per failed task after 20 seconds and a 15-minute timeout per attempt. An upstream failure blocks downstream publication. A final reader failure marks the run failed even if the preceding publication already committed.

## Container layout

- The Airflow service shares the Kafka project network and joins the existing serving network. The two endpoint switches in the Python scripts are active only with `SALE_IN_DOCKER=1`. Windows commands retain their original loopback ports.
- Airflow runs under UID 185 so the Spark state stays writable. The Java runtime and Spark connector jars come from the existing Spark image. The sale tasks use a separate Python environment. No Docker socket is mounted.
- The internal service `airflow-meta` stores scheduler state and run history in the `airflow-meta-data` volume. It has no host port. Airflow logs use the separate `airflow-pg-state` volume. The step 9 PostgreSQL server continues to serve analytics. Pipeline output files remain on the host. The local Airflow process has access to the serving admin and reader files for the step 9 loader. Use only trusted project code with this setup.
- Keep all local credentials and generated outputs out of version control. Do not run the producer, other Spark jobs or a separate PostgreSQL loader during an active run.

## Switching from SQLite

The first launch generates a private `.env.airflow-meta` file. Keep it with the local metadata volume. The existing UI password stays in `.env.airflow.json`. Both are ignored by Git. Use `config --quiet` when checking Compose because the expanded configuration contains credentials.

If the old scheduler stopped with `sqlite3.OperationalError: database is locked`, stop the waiting terminal client with Ctrl+C. Confirm no task is still executing before switching. Use the updated launcher above. Compose replaces the Airflow container. The old `airflow-state` volume remains detached and preserves the old SQLite history. The new UI starts with fresh run history. The first new run starts from validation using the same Kafka manifest and Spark checkpoints. Avoid commands that remove volumes.

## Troubleshooting

Use the same Compose files when inspecting the Airflow service.

~~~powershell
$dc = @("compose", "-f", "compose.yaml", "-f", "compose.spark.yaml", "-f", "compose.airflow.yaml")
docker @dc ps
docker @dc exec -T airflow airflow dags list-import-errors
docker @dc logs --tail 60 airflow
~~~

The monitor stops after three consecutive unhealthy scheduler or metadata samples. Stopping the monitor does not cancel a DAG run. Check the failed task's log in the UI. A missing or expired Kafka range requires deliberate recovery at the replay step. For a timeout or lost API connection, inspect the current run before triggering another. The launcher never retries a trigger request automatically. To stop Airflow after the DAG finishes, use `docker @dc stop airflow airflow-meta`. Preserve the volumes.

The host tests run with `python -m unittest discover -s tests` using the step 9 environment. The graph itself runs inside the Airflow container.
