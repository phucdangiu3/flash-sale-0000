"""Run both Spark steps through Docker Compose, then validate the exported reports."""
import argparse
import csv
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
COMPOSE = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.spark.yaml"]


def require(ok, why):
    if not ok:
        raise ValueError(why)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def reference():
    manifest = read_json(OUT / "kafka" / "manifest.json")
    ref = read_json(OUT / "kafka" / "summary.json")
    run = ref["replay_id"]
    require(re.fullmatch("[0-9a-f]{32}", run) and manifest["replay_id"] == run,
            "Different replay IDs. Run scripts/replay_million.py consume first.")
    return ref


def read_table(path):
    with path.open(encoding="utf-8-sig", newline="") as src:
        return list(csv.DictReader(src))


def verify(folder, ref):
    report = read_json(folder / "summary.json")
    require(report.get("matched") is True, "Spark report is incomplete")
    for name, expected in ref.items():
        require(report[name] == expected, f"Mismatch on {name}")
    minutes = read_table(folder / "minute_sales.csv")
    inventory = read_table(folder / "inventory.csv")
    require(len(inventory) == len(ref["by_sku"]) == 24, "Wrong SKU count")
    by_sku = {r["sku"]: {k: int(r[k]) for k in ("sales_vnd", "remaining", "sold")}
              for r in inventory}
    require(by_sku == ref["by_sku"], "Inventory CSV differs from the consumer report")
    require(len(minutes) == len({r["minute"] for r in minutes}) == report["minute_windows"],
            "Duplicate or missing time windows")
    targets = {"unique_events": ref["unique_events"], "sales_vnd": ref["deduplicated_vnd"],
               "payments": ref["by_type"]["payment_succeeded"], "stockouts": ref["by_type"]["stockout"]}
    for col, total in targets.items():
        require(sum(int(row[col]) for row in minutes) == total, f"Minute CSV mismatch on {col}")
    print(f"[OK] {len(minutes)} minutes | {len(inventory)} SKUs | all consumer metrics matched")
    return [(folder / name).read_bytes() for name in ("summary.json", "inventory.csv", "minute_sales.csv")]


def compose(*args):
    print("[RUN] docker compose", *args, flush=True)
    subprocess.run([*COMPOSE, *args], cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--verify-restart", action="store_true", help="Reopen checkpoints and compare both exports")
    modes.add_argument("--check-only", action="store_true", help="Validate saved exports without Docker")
    args = parser.parse_args()
    ref = reference()
    folder = OUT / "spark" / ref["replay_id"]
    if not args.check_only:
        folder.mkdir(parents=True, exist_ok=True)
        compose("config", "--quiet")
        compose("up", "-d", "--wait", "--wait-timeout", "180", "kafka")
        compose("build", "spark")
        compose("run", "--rm", "--no-deps", "-T", "spark")
    first = verify(folder, ref)
    if args.verify_restart:
        compose("run", "--rm", "--no-deps", "-T", "spark")
        require(first == verify(folder, ref), "Reports changed after restart")
        print("RESTART PASS | 3/3 identical reports")
    print("STEPS 6-7 VERIFIED |", folder.relative_to(ROOT))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"[FAIL] {error}", file=sys.stderr)
        sys.exit(1)
