"""Load a verified, bounded Spark Gold snapshot into local PostgreSQL."""
import argparse
import csv
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import run_spark
from spark.build_gold import check, read, validate, ZONE

OUT = ROOT / "outputs"
FIELDS = "minute sku deliveries unique_events delayed retries payments failed stockouts raw_vnd sales_vnd overcount_vnd remaining".split()
READER = "sale_reader"
COMPOSE = ["docker", "compose", "-f", "compose.postgres.yaml"]


def secret(path, prefix=""):
    if not path.exists():
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="ascii") as out:
            out.write(prefix + secrets.token_hex(24) + "\n")
    value = path.read_text(encoding="ascii").strip()
    check(value.startswith(prefix) and re.fullmatch("[a-f0-9]{48}", value[len(prefix):]),
          f"Invalid local credential format in {path.name}")
    return value[len(prefix):]


def parse_csv(data):
    table = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""))
    check(table.fieldnames == FIELDS, "Unexpected Gold columns")
    rows = []
    for row in table:
        check(None not in row and None not in row.values(), "Incorrect field count")
        for key in FIELDS[2:]:
            row[key] = int(row[key])
        rows.append(row)
    check(len(rows) == 384, "Expected 384 Gold rows")
    return rows


def snapshot():
    ref = run_spark.reference()
    run = ref["replay_id"]
    folder = OUT / "gold" / run
    spark = OUT / "spark" / run
    run_spark.verify(spark, ref)
    report = read(folder / "summary.json")
    check(report["replay_id"] == run and report["matched"] is True
          and report["timezone"] == ZONE and report["rows"] == 384, "Wrong Gold snapshot")
    csv_data = (folder / "sku_minute.csv").read_bytes()
    for ext, data in [("csv", csv_data), ("parquet", (folder / "sku_minute.parquet").read_bytes())]:
        check(hashlib.sha256(data).hexdigest() == report["sha256"][ext], f"Changed Gold {ext}")
    rows = parse_csv(csv_data)
    totals = validate(rows, ref, run_spark.read_table(spark / "minute_sales.csv"))
    check(totals == report["totals"], "Gold summary mismatch")
    print("[OK] Gold | 2/2 hashes | 384 rows | Kafka and Spark totals matched", flush=True)
    return report, rows


def connect(user, password):
    host, port = ("postgres", 5432) if os.getenv("SALE_IN_DOCKER") == "1" else ("127.0.0.1", 55432)
    return psycopg.connect(host=host, port=port, dbname="flash_sale", user=user,
                           password=password, connect_timeout=10, row_factory=dict_row,
                           application_name="flash_sale_serving")


def setup(db, reader_password):
    db.execute("SET LOCAL lock_timeout = '15s'")
    db.execute("SET LOCAL statement_timeout = '60s'")
    db.execute("SELECT pg_advisory_xact_lock(88741109)")
    role = db.execute("SELECT * FROM pg_roles WHERE rolname=%s", (READER,)).fetchone()
    if role is None:
        verifier = db.pgconn.encrypt_password(reader_password.encode(), READER.encode(),
                                               b"scram-sha-256").decode()
        db.execute(sql.SQL("CREATE ROLE sale_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}")
                   .format(sql.Literal(verifier)))
    else:
        with connect(READER, reader_password) as login:
            check(login.info.user == READER, "Reader login failed")
        check(role["rolcanlogin"] and not any(role[k] for k in
              ("rolsuper", "rolcreatedb", "rolcreaterole", "rolreplication", "rolbypassrls")),
              "Unexpected privileges on sale_reader")
    db.execute((ROOT / "sql/01_serving.sql").read_text(encoding="utf-8-sig"))
    db.execute("ALTER ROLE sale_reader IN DATABASE flash_sale SET default_transaction_read_only = on")


def verify_views(db, report):
    overview = db.execute("SELECT * FROM serving.v_overview").fetchall()
    check(len(overview) == 1, "Expected a single active replay")
    info = overview[0]
    expected = dict(report["totals"], replay_id=report["replay_id"], gold_rows=384, minutes=16, skus=24)
    check(all(info[k] == v for k, v in expected.items()), "PostgreSQL totals differ from Gold")
    metrics = db.execute("""
        SELECT (SELECT count(*) FROM serving.v_sku_minute) AS cells,
               (SELECT count(*) FROM serving.v_minute) AS minutes,
               (SELECT count(*) FROM serving.v_sku) AS skus,
               (SELECT cumulative_vnd FROM serving.v_minute ORDER BY minute DESC LIMIT 1) AS total,
               (SELECT sum(sales_vnd) FROM serving.v_sku) AS sales,
               (SELECT sum(closing_units) FROM serving.v_sku) AS stock,
               (SELECT closing_units FROM serving.v_minute ORDER BY minute DESC LIMIT 1) AS closing
    """).fetchone()
    check(metrics["cells"] == 384 and metrics["minutes"] == 16 and metrics["skus"] == 24
          and metrics["sales"] == metrics["total"] == info["sales_vnd"]
          and metrics["stock"] == metrics["closing"], "Inconsistent serving views")
    return {k: float(v) if isinstance(v, Decimal) else v for k, v in info.items()}


def publish(admin, reader, report, rows):
    run = report["replay_id"]
    with connect("postgres", admin) as db:
        setup(db, reader)
        existing = db.execute("SELECT * FROM serving.replays WHERE replay_id=%s", (run,)).fetchone()
        if existing:
            check(existing["csv_sha256"] == report["sha256"]["csv"]
                  and existing["parquet_sha256"] == report["sha256"]["parquet"]
                  and existing["metrics"] == report["totals"]
                  and existing["checkpoints"] == report["checkpoints"],
                  "Existing replay metadata differs. Publication cancelled.")
        else:
            db.execute("""INSERT INTO serving.replays
                (replay_id, csv_sha256, parquet_sha256, metrics, checkpoints)
                VALUES (%s, %s, %s, %s, %s)""",
                (run, report["sha256"]["csv"], report["sha256"]["parquet"],
                 Jsonb(report["totals"]), Jsonb(report["checkpoints"])))
            with db.cursor().copy("COPY serving.sku_minute (replay_id, " +
                                  ", ".join(FIELDS) + ") FROM STDIN") as copy:
                for row in rows:
                    copy.write_row([run] + [row[k] for k in FIELDS])
        stored = db.execute("""SELECT * FROM serving.sku_minute WHERE replay_id=%s
                               ORDER BY minute, sku""", (run,)).fetchall()
        for row in stored:
            row.pop("replay_id")
            row["minute"] = row["minute"].isoformat(" ")
        check(stored == rows, "PostgreSQL row mismatch. No changes committed.")
        current = db.execute("SELECT replay_id FROM serving.replays ORDER BY publication DESC LIMIT 1").fetchone()
        check(current["replay_id"] == run, "Older replay cannot replace the active publication")
        info = verify_views(db, report)
    print("[REUSE] 0 rows appended" if existing else "[COPY] 384 rows committed")
    return info, not existing


def verify_reader(reader, report):
    with connect(READER, reader) as db:
        rights = db.execute("""
          SELECT current_setting('transaction_read_only')='on' AS read_only,
                 has_table_privilege(current_user,'serving.sku_minute','SELECT,INSERT,UPDATE,DELETE') AS base,
                 has_schema_privilege(current_user,'serving','CREATE') AS can_create,
                 EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                         WHERE n.nspname='serving' AND c.relkind='v'
                         AND has_table_privilege(current_user, c.oid, 'INSERT,UPDATE,DELETE')) AS writable
        """).fetchone()
        check(rights == dict(read_only=True, base=False, can_create=False, writable=False),
              "Unexpected reader privileges")
        return verify_views(db, report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-reload", action="store_true", help="Publish twice and verify reuse")
    parser.add_argument("--skip-start", action="store_true", help="Use the already running local service")
    args = parser.parse_args()
    report, rows = snapshot()
    admin = secret(ROOT / ".env.serving-admin", "POSTGRES_PASSWORD=")
    reader = secret(ROOT / ".env.serving-reader")
    if not args.skip_start:
        subprocess.run(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "180", "postgres"],
                       cwd=ROOT, check=True)
    first, _ = publish(admin, reader, report, rows)
    if args.verify_reload:
        second, inserted = publish(admin, reader, report, rows)
        check(not inserted and second == first, "Reload changed the current snapshot")
        print("RELOAD PASS | 384 rows unchanged")
    check(verify_reader(reader, report) == first, "Reader result mismatch")
    folder = OUT / "serving" / report["replay_id"]
    folder.mkdir(parents=True, exist_ok=True)
    tmp = folder / f"summary-{os.getpid()}.tmp"
    tmp.write_text(json.dumps(first, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    tmp.replace(folder / "summary.json")
    print("STEP 9 PASS | 384 rows | 4/4 views | 16 minutes | 24 SKUs | read-only access")
    print(f"VND | sales={first['sales_vnd']:,} | overcount={first['overcount_vnd']:,} "
          f"| excess={first['overcount_pct']:.2f}%")
    print("Report:", (folder / "summary.json").relative_to(ROOT))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError, KeyError, csv.Error, subprocess.CalledProcessError,
            psycopg.Error) as exc:
        sys.exit(f"[FAIL] {exc}")
