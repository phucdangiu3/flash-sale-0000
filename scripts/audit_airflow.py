"""Verify the current dashboard via its reader account from the final Airflow task."""
import re
import sys

if __package__:
    from . import load_serving as loader
else:
    import load_serving as loader


def audit(run):
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("Unexpected replay ID")
    report, rows = loader.snapshot()
    loader.check(run == report["replay_id"], "Gold replay changed")
    password = (loader.ROOT / ".env.serving-reader").read_text().strip()
    overview = loader.verify_reader(password, report)
    loader.check(overview == loader.read(loader.OUT / "serving" / run / "summary.json"),
                 "Serving summary differs from live PostgreSQL")
    with loader.connect(loader.READER, password) as db:
        cells = db.execute("SELECT * FROM serving.v_sku_minute ORDER BY minute, sku").fetchall()
        for cell in cells:
            loader.check(cell.pop("replay_id") == run, "Reader returned a different replay")
            cell["minute"] = cell["minute"].isoformat(" ")
        loader.check(cells == rows, "Reader and Gold rows differ")
        history = db.execute("SELECT * FROM serving.v_minute ORDER BY minute").fetchall()
        products = db.execute("SELECT * FROM serving.v_sku ORDER BY sku").fetchall()
    running = 0
    for minute in history:
        label = minute["minute"].isoformat(" ")
        group = [r for r in rows if r["minute"] == label]
        running += sum(r["sales_vnd"] for r in group)
        loader.check(len(group) == 24 and minute["replay_id"] == run and
                     minute["cumulative_vnd"] == running and
                     minute["closing_units"] == sum(r["remaining"] for r in group),
                     f"Incorrect inventory or running sales at {label}")
    for item in products:
        group = [r for r in rows if r["sku"] == item["sku"]]
        loader.check(item["replay_id"] == run and len(group) == 16 and
                     item["closing_units"] == group[-1]["remaining"] and
                     item["sold"] == sum(r["payments"] for r in group) and
                     item["sales_vnd"] == sum(r["sales_vnd"] for r in group),
                     f"Product mismatch for {item['sku']}")
    print(f"READER PASS | {len(cells)} cells | {len(history)} minutes | {len(products)} SKUs | {running:,} VND")
    return overview


if __name__ == "__main__":
    audit(sys.argv[1])
