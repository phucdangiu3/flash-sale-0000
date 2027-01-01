# Flash Sale 00:00 | One million events through Kafka

A simulated sale contains **1,000,000 business events**. The source deliberately resends 2,950 successful payment messages. The broker must preserve all 1,002,950 deliveries so the consumer can measure the cost of counting retries as sales.

## Run on Windows

Use the [local Kafka setup](kafka.md) and the two seed-42 input files from the [project README](../README.md). Run from the repository root after activating the environment or use the interpreter below.

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
docker compose up -d --wait --wait-timeout 180
& $py -m unittest discover -s tests -v
& $py scripts/replay_million.py
~~~

The default command runs the producer and then the consumer. It reuses a completed publication when a local manifest exists. The following options separate the stages.

| Command after the Python executable | Effect |
|---|---|
| `scripts/replay_million.py produce` | Publish if no manifest exists. Save the acknowledged offset ranges. |
| `scripts/replay_million.py consume` | Read the saved ranges again, without publishing. |
| `scripts/replay_million.py run --new-run` | Deliberately append a new batch and audit it. This replaces the local manifest. |

## Delivery and audit

- The producer streams JSONL to `flash-sale-events-v1` using the SKU as the key. The partition number is the zero-based SKU index modulo three. A hot product can skew the distribution.
- Each record carries a `replay_id` header. The JSON value retains the source fields. The producer enables idempotence and uses acknowledgements from all in-sync replicas. The local broker has one replica.
- The manifest records the first offset, exclusive end offset, acknowledgement count and SHA-256 digest of the input lines routed to each partition. It is written only after all deliveries are acknowledged.
- The consumer uses explicit offsets and filters on replay ID. It verifies the key, partition, record count, ordered payload digest and reference metrics. It makes no ordering assumption across partitions.
- The consumer indexes event IDs and compares repeated payments with the first payload, excluding only simulated arrival time. A conflicting payment or repeated non-payment fails the check. A late delivery has a simulated transport delay strictly above 30 seconds. This measure describes the input data, not the running broker's latency.

## Expected results

| Metric | Seed 42 |
|---|---:|
| Messages by partition 0 / 1 / 2 | 479,287 / 262,593 / 261,070 |
| Deliveries delayed over 30 seconds | 20,139 |
| Orders created | 103,234 |
| Successful payments after deduplication | 72,434 |
| Failed payments | 9,715 |
| Stockouts | 21,085 |
| Revenue from all delivered payment successes | VND 13,007,166,000 |
| Revenue after deduplication | VND 12,488,496,000 |
| Excess from retries | **VND 518,670,000** |

## Recovery

Keep `outputs/kafka/manifest.json` and `outputs/kafka/summary.json` local. Compare their replay IDs after a successful run. The summary also reports stock and sales for each of the 24 SKUs. Only successful runs replace the summary.

If the consumer stops, restart with `consume`. It reprocesses the bounded batch from the saved starting offsets. If Kafka has expired the batch, deliberately start a new run. If the producer stops before writing the manifest, partial messages can remain on the broker. A fresh run uses a distinct replay ID. Run one publisher at a time per workspace.

This is a bounded replay on a single development broker. Producer idempotence covers transport retries during a producer session. Removing a local manifest, requesting a new run or losing the broker volume can change which messages are available. Downstream consumers must use replay IDs or durable business keys when combining batches.
