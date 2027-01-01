# Flash Sale 00:00

**How much would a payment dashboard overstate sales if it counted every message?**

This project simulates a midnight sale across 24 products. It creates an offline event stream and checks the saved file against order and inventory rules. The same stream can later be replayed through Kafka to test a streaming consumer.

## Run locally

Use Python 3.12 and PowerShell from the repository root. The generator and tests use the standard library.

~~~powershell
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m unittest discover -s tests -v
& $py scripts/generate_events.py --events 10000 --seed 42
~~~

For the larger replay, run `& $py scripts/generate_events.py --events 1000000 --seed 42`. Allow about 500 MiB of free disk space when regenerating the large file.

## Reference runs

All figures below come from **synthetic data**, using seed 42. A retry is a repeated message about the same payment. No customer is charged again.

| Measure | Small replay | Large replay |
|---|---:|---:|
| Unique events | 10,000 | 1,000,000 |
| Delivered messages | 10,025 | 1,002,950 |
| Payment retries | 25 | 2,950 |
| Deliveries delayed over 30 seconds | 209 | 20,139 |
| Unique successful payments | 738 | 72,434 |
| Orders rejected for lack of stock | 216 | 21,085 |
| Sum of delivered successful payments (VND) | 132,947,000 | 13,007,166,000 |
| Sales after deduplication (VND) | 128,382,000 | 12,488,496,000 |
| Overcount (VND) | **4,565,000** | **518,670,000** |

## Replay contract

- `--events` sets the number of unique events, including opening inventory. The minimum is 1,000. The generator adds retries on top of this count.
- `data/events_<events>_<seed>.jsonl` contains one delivery per line in arrival order. A rerun checks the temporary file before replacing the previous output. Generated files stay out of Git.
- `schema_version` is 1. The stable `event_id` includes the run size, seed and event sequence. Replaying the same file preserves all IDs. A retry changes only `arrival_time_ms`. Use `event_id` for deduplication and `order_id` to check that each order has a single outcome.
- Both timestamps are Unix milliseconds. `event_time_ms` records when the action occurred. `arrival_time_ms` simulates receipt. The sale starts at midnight on 1 January 2027 in UTC+07. A delay over 30 seconds measures transport lag. A streaming engine's watermark may classify the same record differently.
- `sku` identifies a product. `inventory_opened` sets its initial quantity. Each session views a product and may add it to the cart and create an order. A created order ends in exactly one of `payment_succeeded`, `payment_failed` or `stockout`. Only a successful payment consumes one unit.
- `session_id` is local to a replay and is null for opening inventory. `order_id` is null before checkout. `unit_price_vnd` is an integer. Sum it once per unique successful payment. Check stock in event order because a payment may arrive before its order.

## Validation

The generator rereads the JSONL file, checks event coverage, delivery order, retry consistency, order outcomes and stock limits, then prints the reconciled totals. Tests inject missing events and conflicting retries and verify reproducibility and safe reruns.

The simulation models one item per order and a single sale. Timing, demand and stock levels are deliberate stress cases. The local replay establishes a baseline for future Kafka and Spark integration.
