# Recovery drills and local performance measurements

Can a consumer restart between checkpoints without losing a sale or counting a payment twice? This exercise uses the existing one-million-event, seed-42 replay. All checks run against the published snapshot.

## Run from the project root

Keep the original Kafka and serving PostgreSQL containers running. Use the host Python environment from step 11. The integration script requires the existing manifest, Kafka summary, Spark and Gold exports, serving summary and local reader configuration. Run it when no DAG or publisher is replacing the active replay. No new packages are required.

~~~powershell
& {
    $py = ".\.venv\Scripts\python.exe"
    & $py -m unittest discover -s tests
    if ($LASTEXITCODE) { throw "Unit tests failed" }
    & $py -u scripts/recovery_benchmark.py
    if ($LASTEXITCODE) { throw "Recovery or benchmark failed" }
}
~~~

The script prints a new UTC-stamped report path under `outputs/resilience/<replay_id>/`. The report remains local. A successful run ends with both `STEP 13 PASS` and `STEP 14 PASS` and a JSON status of `pass`. A failed check exits nonzero. Inspect the failing stage in the newest report and the terminal traceback. An interrupted process can leave a report marked `running`. Rerunning starts an independent drill with a fresh temporary directory.

## Step 13 · Three failure scenarios

| Fault | Recovery evidence |
|---|---|
| Increase one Gold sales cell by 1 VND in memory | The existing validator must raise the revenue mismatch error. All 384 original cells must still validate. |
| Give a one-second sleep query a 100 ms timeout | The reader session receives SQLSTATE 57014, rolls back, and verifies all four views on the same connection. Only this transaction uses the short timeout. |
| Stop a separate Kafka reader between checkpoints | The child closes after a controlled exit request. The parent accepts only exit code 75 and valid checkpoint evidence. A new consumer resumes at the saved next offset of each partition. |

The worker saves the first 100,000 matching deliveries in three temporary partition files. It then reads 1,000 more and records only their partition and offset pairs as test evidence. The recovery cursor comes exclusively from the earlier checkpoint. Every one of those 1,000 positions must appear again in the 902,950 deliveries read after restart. The replay ID separates this sale from other records. Hashes are computed in partition order.

The recovered payloads must match all three original partition counts and SHA-256 digests. The step 5 audit independently checks event IDs, retry payloads, inventory, transport delays and revenue. Expected totals include 1,002,950 deliveries, 1,000,000 unique events, 2,950 payment retries and 12,488,496,000 VND in verified sales. The existing PostgreSQL checks compare the results with Gold before and after the drill and after benchmarking.

The two consumers use manual assignments with auto-creation, offset storage and commits disabled. The script never publishes Kafka records, stops services, changes Spark checkpoints or writes to serving tables. The worker exit models losing uncheckpointed work. Broker failover, abrupt disk failure, Spark crash recovery and a production recovery objective are outside this experiment.

## Step 14 · What the timings mean

| Measurement | Method |
|---|---|
| Consumer recovery seconds | From detection of the child exit through prefix reconstruction, replay of the tail, hash checks and the in-memory sales audit. Excludes the initial fault injection. |
| Kafka deliveries per second | One warm-up scan and three measured scans with fresh consumers. Divide matching deliveries by the full step 11 Kafka check duration, including metadata, reads, JSON key checks, hashing and close. Report each scan and the median, minimum and maximum rates. |
| PostgreSQL latency in ms | A single read-only session rotates through overview, minutes, SKUs and minute-by-SKU detail. Five warm-ups and 40 measured executions per view. Time execute plus fetch including client decoding. Compare all returned rows outside the timed section. |
| PostgreSQL rollback and verification | Time from catching the cancellation through rollback and validation of all four views. |

The p95 is the sample at rank `ceil(0.95 * n)` in ascending order. With 40 observations it is the 38th sample. Raw timings are saved in the JSON report. For longer trials use `--rounds 5 --samples 100`. Keep Docker resource limits, monitoring load, dataset, client versions and sample counts consistent across comparisons. Record CPU, RAM and the commit alongside any published numbers.

These are warm local, single-client measurements. Kafka scan throughput includes retries. It does not measure producer capacity or full pipeline latency. The benchmark passes when verified results stay consistent across all measurements. Timing thresholds require an independently chosen baseline.

## Optional monitoring checks

With the step 12 stack running, use these checks before the drill. Promtool evaluates synthetic exporter, scheduler and audit failures without taking down any live service.

~~~powershell
& .\.venv\Scripts\python.exe scripts/run_monitoring.py --check-only
docker compose -f compose.monitoring.yaml exec -T prometheus promtool test rules /etc/prometheus/rules-test.yml
~~~

If a Kafka range has expired, stop and review the [replay procedure](million-replay.md). A new replay requires rebuilding downstream snapshots for that replay ID. Keep the existing volumes and local credentials intact.
