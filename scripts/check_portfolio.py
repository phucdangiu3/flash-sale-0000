"""Validate the published example offline and optionally check a local recovery report."""
import argparse
import json
from math import ceil, isclose, isfinite
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
VIEWS = {"v_overview": 1, "v_minute": 16, "v_sku": 24, "v_sku_minute": 384}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def positive(number):
    return type(number) in (float, int) and isfinite(number) and number > 0


def validate(report):
    c, k, end = report["consumer"], report["kafka"], report["final_checks"]
    check(c["worker_exit"] == 75 and c["in_flight_recovered"] == 1000
          and c["saved"] == 100000 and c["saved"] + c["read_after_restart"] == c["deliveries"]
          and positive(c["recovery_seconds"]), "Incomplete recovery")
    check(c["partition_hashes_verified"] == 3 and c["partition_counts"] == [479287, 262593, 261070]
          and sum(c["partition_counts"]) == c["deliveries"] == k["deliveries_per_scan"] == 1002950
          and c["unique_events"] == 1000000 and c["payment_retries"] == 2950
          and c["delayed_over_30s"] == 20139, "Delivery or partition mismatch")
    check(c["raw_vnd"] == 13007166000 and c["deduplicated_vnd"] == end["sales_vnd"] == 12488496000
          and c["raw_vnd"]-c["deduplicated_vnd"] == c["overcount_vnd"] == 518670000,
          "Revenue mismatch")
    check(end["manifest_unchanged"] is True and end["views_verified"] == 4
          and report["gold"] == dict(rejected_delta_vnd=1, original_rows_verified=384)
          and report["postgres_timeout"]["sqlstate"] == "57014"
          and positive(report["postgres_timeout"]["rollback_and_verify_ms"]), "Recovery controls failed")
    check(report["kafka_warmups"] == 1 and report["sql_warmups_per_view"] == 5
          and 3 <= report["rounds"] == len(k["runs"]) <= 10, "Unexpected sample design")
    rates = []
    for scan in k["runs"]:
        duration, rate = scan["seconds"], scan["deliveries_per_s"]
        # Durations are stored to six decimals and rates to two decimals.
        check(positive(duration) and positive(rate)
              and abs(rate * duration - c["deliveries"]) <= 0.0051*duration + 0.00000051*rate,
              "Kafka scan rate mismatch")
        rates.append(rate)
    for name, fn in [("min", min), ("median", median), ("max", max)]:
        check(isclose(fn(rates), k[name + "_deliveries_per_s"], rel_tol=0, abs_tol=1e-6),
              "Kafka summary mismatch")
    n = report["samples_per_view"]
    check(20 <= n <= 200 and set(report["views"]) == set(VIEWS), "Unexpected query set")
    for name, rows in VIEWS.items():
        v = report["views"][name]
        times = v["samples_ms"]
        check(len(times) == n and v["rows"] == rows and all(positive(x) for x in times),
              f"Invalid samples for {name}")
        check(round(median(times), 5) == v["median_ms"]
              and sorted(times)[ceil(0.95*n)-1] == v["p95_ms"], f"Latency mismatch for {name}")


def check_local(out):
    manifest = read(out / "kafka/manifest.json")
    run = manifest["replay_id"]
    check(re.fullmatch("[a-f0-9]{32}", run), "Invalid replay ID")
    reports = sorted((out / "resilience" / run).glob("*.json"))
    check(reports, "No benchmark for this replay. Run scripts/recovery_benchmark.py first.")
    latest = read(reports[-1])
    check(latest["status"] == "pass" and latest["stage"] == "complete"
          and latest["replay_id"] == run, "Latest benchmark incomplete or for a different replay")
    validate(latest)
    gold = read(out / "gold" / run / "summary.json")
    check(gold["replay_id"] == run and latest["final_checks"]["gold_hashes"] == gold["sha256"],
          "Benchmark and current Gold digests differ")
    check([s["count"] for s in manifest["partitions"]] == latest["consumer"]["partition_counts"],
          "Local partition counts differ")
    return latest


def check_paths(names):
    for name in names:
        parts = Path(name).parts
        check(not any(p in {"data", "outputs", ".venv", "__pycache__"} or
                      (p.startswith(".env") and p != ".env.example") for p in parts)
              and not name.endswith((".pyc", ".jsonl", ".parquet")), f"Local file in Git: {name}")


def check_docs():
    files = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
    for file in files:
        for link in re.findall(r'\]\(([^)\s]+)\)', file.read_text(encoding="utf-8")):
            if link.startswith(("https://", "http://", "#")):
                continue
            target = (file.parent / link.split("#")[0]).resolve()
            check(target.is_relative_to(ROOT) and target.exists(), f"Broken link in {file.name}: {link}")
    for name in ("architecture", "data-flow"):
        svg = ElementTree.parse(ROOT / "docs" / (name + ".svg")).getroot()
        check(svg.tag.endswith("}svg") and svg.get("viewBox") and svg.find("{*}title") is not None,
              f"Invalid diagram: {name}")
    image = (ROOT / "docs/grafana.webp").read_bytes()
    check(image[:4] == b"RIFF" and image[8:12] == b"WEBP", "Missing WebP dashboard")
    if (ROOT / ".git").exists():
        names = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0")
        check_paths(filter(None, names))


def show(label, data):
    c, k = data["consumer"], data["kafka"]
    print(f"[OK] {label} | {c['recovery_seconds']:.2f}s recovery | "
          f"{k['median_deliveries_per_s']:,.2f} deliveries/s | "
          f"{4*data['samples_per_view']} SQL samples")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark", action="store_true", help="Also verify the latest local replay report")
    args = parser.parse_args()
    check_docs()
    ref = read(ROOT / "docs/windows-benchmark.json")
    validate(ref)
    show("Windows reference", ref)
    if args.benchmark:
        show("Current local replay", check_local(ROOT / "outputs"))
    print("PORTFOLIO PASS | benchmark arithmetic, documentation links and images")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError, ElementTree.ParseError) as exc:
        sys.exit(f"[FAIL] {exc}")
