# Local Kafka replay

A replay tests the payment stream before the full sale is sent. The local lab uses Apache Kafka 4.2.0 in single-node KRaft mode, with one broker acting as controller. It uses a named volume and plaintext on a loopback port. Replication factor 1 is for development only.

| Connection | Address |
|---|---|
| Python on the host | `127.0.0.1:19092` |
| Future consumers on the Compose network | `kafka:29092` |

## Start from the project root

Use Python 3.12, a local virtual environment and Docker Desktop running Linux containers. On Windows use the WSL 2 engine. When starting from a clean clone, run the two generator commands in the root README with seed 42 first. The tests use synthetic data. Keep `data/` and `.venv/` out of Git.

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m unittest discover -s tests -v
& $py scripts/check_kafka.py --files-only
& $py -m pip install -r requirements.txt
docker compose config --quiet
docker compose up -d --wait --wait-timeout 180
docker compose ps
& $py scripts/check_kafka.py
~~~

The file check compares SHA-256 digests of both starter files with the seed-42 reference outputs, including JSON formatting and line endings. If either is missing, generate just that size. For a mismatch, first check for a different generator, seed or Python version. Preserve any custom data before regenerating.

## What a successful check means

1. Both files match the reference runs of 10,000 and 1,000,000 unique events.
2. The client verifies the local cluster ID, creates any missing topics and checks all three partitions on each.
3. The producer sends the small file to `flash-sale-smoke-v1` with SKU as the key. The separate `flash-sale-events-v1` topic stays available for the full replay.
4. The consumer seeks to the offsets acknowledged in this run. It compares each key and value with the source bytes. It reconstructs input order before checking simulated arrival times, since Kafka orders records per partition.
5. The expected 10,025 deliveries represent 10,000 unique events. The 25 intentional payment retries add VND 4,565,000 to a naive sum. Producer idempotence handles producer-level retries. The business event IDs still need deduplication downstream.

## Operate the lab

Run `docker compose stop` to pause the broker. Resume with `docker compose up -d --wait --wait-timeout 180`. Repeating the check appends another sample to the smoke topic and verifies only its own offsets. The smoke topic has a one-day retention setting.

If startup fails, inspect `docker compose logs --tail 80 kafka` and `docker info`. Check that port 19092 is free and the engine is running Linux containers. A transient coordinator-loading warning at first startup can clear automatically. Wait for `STEP 3 PASS` before treating the round trip as successful.
