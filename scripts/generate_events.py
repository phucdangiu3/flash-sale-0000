"""Generate and reconcile a replayable midnight flash sale using Python 3.12."""
import argparse
from collections import Counter
from datetime import datetime
import heapq
import json
from pathlib import Path
import random
import tempfile

ROOT = Path(__file__).resolve().parents[1]
START = int(datetime.fromisoformat("2027-01-01T00:00:00+07:00").timestamp() * 1000)
SKUS = 24
TERMINAL = ("payment_succeeded", "payment_failed", "stockout")


def timeline(n, rng):
    """Yield actions in event time. Allocate complete sessions to fit n exactly."""
    for sku in range(1, SKUS + 1):
        yield START, 0, "inventory_opened", sku
    pending = []
    used = SKUS
    session = 0
    while used < n:
        # Quadratic spacing concentrates sessions at opening time.
        f = (used - SKUS) / (n - SKUS)
        t = START + 1 + int(900_000 * (0.2 * f + 0.8 * f * f))
        while pending and pending[0][0] <= t:
            yield heapq.heappop(pending)
        session += 1
        sku = 1 if rng.random() < 0.22 else rng.randint(1, SKUS)
        yield t, session, "product_view", sku
        used += 1
        if used < n and rng.random() < 0.35:
            t += rng.randint(500, 8000)
            heapq.heappush(pending, (t, session, "add_to_cart", sku))
            used += 1
            if n - used >= 2 and rng.random() < 0.5:
                t += rng.randint(500, 5000)
                heapq.heappush(pending, (t, session, "order_created", sku))
                t += rng.randint(100, 3000)
                heapq.heappush(pending, (t, session, "resolve", sku))
                used += 2
    while pending:
        yield heapq.heappop(pending)


def deliveries(n, seed):
    """Emit in arrival order. A retry copies the full business payload."""
    if n < 1000:
        raise ValueError("Use at least 1,000 events")
    run = f"fs1-{n}-{seed}"
    sale = random.Random(f"sale-{seed}")
    network = random.Random(f"wire-{seed}")
    opening = n // (10 * SKUS)
    stock = Counter()
    queue = []

    def drain(until):
        while queue and queue[0][0] <= until:
            arrived, _, event = heapq.heappop(queue)
            yield dict(event, arrival_time_ms=arrived)

    for seq, (t, session, kind, sku) in enumerate(timeline(n, random.Random(seed)), 1):
        yield from drain(t)
        if kind == "inventory_opened":
            stock[sku] = opening
        elif kind == "resolve":
            if not stock[sku]:
                kind = "stockout"
            elif sale.random() < 0.12:
                kind = "payment_failed"
            else:
                kind = "payment_succeeded"
                stock[sku] -= 1
        event = dict(
            schema_version=1, event_id=f"{run}-{seq}", event_type=kind,
            event_time_ms=t, sku=f"SKU-{sku:02d}", session_id=session or None,
            order_id=f"{run}-o{session}" if kind == "order_created" or kind in TERMINAL else None,
            unit_price_vnd=49000 + 10000 * sku,
            quantity=1 if session else opening,
        )
        delay = 0 if not session else network.randint(0, 500)
        if session and network.random() < 0.02:
            delay += network.randint(31000, 100000)
        heapq.heappush(queue, (t + delay, seq, event))
        if kind == "payment_succeeded" and network.random() < 0.04:
            heapq.heappush(queue, (t + delay + network.randint(100, 20000), seq, event))
    yield from drain(float("inf"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def reconcile(rows, n, seed):
    """Verify the serialized stream, allowing a payment to arrive before its order."""
    prefix = f"fs1-{n}-{seed}-"
    seen = bytearray(n + 1)
    opened, sold, counts = Counter(), Counter(), Counter()
    orders, outcomes, paid = {}, {}, {}
    raw = net = retries = late = unique = total = 0
    last = START
    for total, row in enumerate(rows, 1):
        e = dict(row)
        arrival = e.pop("arrival_time_ms")
        require(arrival >= last and arrival >= e["event_time_ms"], "Invalid arrival time")
        last = arrival
        late += arrival - e["event_time_ms"] > 30000
        event_id = e["event_id"]
        idx = int(event_id.removeprefix(prefix))
        require(1 <= idx <= n and event_id == prefix + str(idx), "Unexpected event ID")
        kind, sku, order = e["event_type"], e["sku"], e["order_id"]
        require(kind in ("inventory_opened", "product_view", "add_to_cart", "order_created", *TERMINAL),
                "Unknown event type")
        require(e["schema_version"] == 1 and e["event_time_ms"] >= START, "Invalid envelope")
        price = e["unit_price_vnd"]
        require(1 <= int(sku[4:]) <= SKUS and price == 49000 + 10000 * int(sku[4:]), "Invalid price or SKU")
        if kind == "payment_succeeded":
            raw += price
        if seen[idx]:
            require(paid.get(idx) == e, "Conflicting or invalid retry")
            retries += 1
            continue
        seen[idx] = 1
        unique += 1
        counts[kind] += 1
        if kind == "inventory_opened":
            require(sku not in opened and e["quantity"] == n // (10 * SKUS), "Bad opening stock")
            opened[sku] = e["quantity"]
            continue
        require(sku in opened and e["quantity"] == 1, "Missing inventory or invalid quantity")
        if kind == "order_created" or kind in TERMINAL:
            require(order == f"{prefix}o{e['session_id']}", "Order/session mismatch")
            target = orders if kind == "order_created" else outcomes
            require(order not in target, "Multiple orders or outcomes for one session")
            target[order] = (sku, e["event_time_ms"])
        if kind == "payment_succeeded":
            paid[idx] = e
            sold[sku] += 1
            net += price
    require(unique == n and len(opened) == SKUS, "Missing events or inventory")
    require(orders.keys() == outcomes.keys(), "Missing order or outcome")
    for order, (sku, t) in orders.items():
        out_sku, end = outcomes[order]
        require(sku == out_sku and t < end, "Invalid order outcome")
    require(not (sold - opened), "Oversold stock")
    return dict(unique_events=unique, deliveries=total, retries=retries, delayed_over_30s=late,
                by_type=dict(sorted(counts.items())), raw_vnd=raw, deduplicated_vnd=net,
                overcount_vnd=raw - net)


def generate(path, n, seed):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as folder:
        temp = Path(folder) / "events.jsonl"
        with temp.open("w", encoding="utf-8", newline="\n") as out:
            for event in deliveries(n, seed):
                out.write(json.dumps(event, separators=(",", ":")) + "\n")
        with temp.open(encoding="utf-8") as src:
            stats = reconcile(map(json.loads, src), n, seed)
        temp.replace(path)
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=10000, help="Unique business events, minimum 1000")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    path = ROOT / "data" / f"events_{args.events}_{args.seed}.jsonl"
    report = generate(path, args.events, args.seed)
    print(json.dumps(report, indent=2))
    print(path.relative_to(ROOT))
    print(f"STEP 1 PASS | {report['unique_events']:,} unique | {report['deliveries']:,} deliveries"
          f" | {report['retries']:,} retries | {report['overcount_vnd']:,} VND overcount")
