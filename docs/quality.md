# Quality checks for the midnight sale

Run the audit after the step 10 launcher has recorded a successful DAG run. The dataset is the synthetic one-million-event sale with seed 42. These checks are intentionally specific to that fixture.

## Run on Windows

Keep Kafka, the serving PostgreSQL database, Airflow and its metadata database running. Use the same virtual environment and Docker Compose project as step 10. From the repository root run the following in PowerShell.

~~~powershell
& {
    $py = ".\.venv\Scripts\python.exe"
    & $py -m unittest discover -s tests
    if ($LASTEXITCODE) { throw "Unit tests failed" }
    & $py -u scripts/check_quality.py
    if ($LASTEXITCODE) { throw "Quality checks failed" }
}
~~~

The offline unit suite injects faults, including offset gaps, duplicate payments near minute boundaries, stale Airflow results and compensating errors that leave total revenue unchanged. The full audit reads the existing replay. It does not produce messages, commit consumer offsets, trigger Airflow, submit Spark jobs or republish Gold. Run it when no other pipeline job is changing the snapshot.

## Evidence checked

| Boundary | Checks |
|---|---|
| Source and manifest | Verify both seed-42 files. Recompute order outcomes and the three ordered partition digests from the large JSONL file. Support replays whose offsets start above zero. |
| Event time | Calculate each minute and SKU in Python. Count retries and transport delays per delivery. Count successful payments once per event ID. A delay must exceed 30,000 ms. |
| Spark and Gold | Reconcile Kafka summaries, SKU inventory, minute sales and both Gold file hashes. Compare every Gold CSV field to the reconstructed 16 × 24 grid. Read the last committed Bronze and Silver checkpoint logs through the Airflow container. |
| Airflow | Require a healthy scheduler and metadata database. Match the latest DAG run and all six successful tasks to the local report. Check the latest run again at the end. |
| Kafka | Read the saved offset ranges with manual assignment. Verify the cluster, leaders, message keys, replay headers, counts and ordered payload hashes. |
| Serving | Use only the dashboard reader. Verify its privileges and reconcile all four views, including first minute with zero closing inventory, closing inventory and cumulative revenue. |

The 1,002,950 deliveries include 2,950 retries. Counting every successful payment delivery gives 13,007,166,000 VND. Counting each payment once gives 12,488,496,000 VND. The difference is 518,670,000 VND.

The audit verifies Parquet against its saved hash. The Spark job in step 8 handles Parquet readback. This audit inspects checkpoint records without replaying a restart or rescanning Bronze and Silver Parquet.

## Results and failure handling

A complete run prints **STEP 11 PASS** and atomically replaces `outputs/quality/integration.json`. The report includes the replay ID, DAG run ID, per-check timings and verified metrics. A failed check returns a nonzero exit code and records the failing stage. Use the current process exit code and timestamp because an interrupted process can leave an older report on disk.

For local files only, run `& .\.venv\Scripts\python.exe scripts/check_quality.py --files-only`. It checks the most recently modified saved Airflow report for the replay and writes `outputs/quality/files.json`. **FILES PASS** does not certify the live services.

If an audit fails, inspect the first failed stage and keep the original evidence. For an unhealthy scheduler or a missing DAG report, check the [Airflow guide](airflow.md). For unavailable Kafka offsets, inspect the [replay manifest](million-replay.md) before deciding how to recover. Keep all credentials, reports, input data and volumes local.
