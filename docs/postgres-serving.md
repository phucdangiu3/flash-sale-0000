# PostgreSQL analytics serving layer

Step 9 publishes a completed [Gold replay](gold.md) for dashboards. The database runs in its own Compose project, `flash-sale-serving`. Its loopback port 55432 keeps the existing Windows PostgreSQL installation on 5432 independent. No Kafka or Spark jobs start during a load.

## Run from PowerShell

Use the project virtual environment and a running Docker Desktop Linux engine. The loader needs the Kafka manifest and consumer summary, the three step 7 reports and the three step 8 exports for the same replay. A fresh clone requires regenerating these local inputs.

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.serving.txt
& $py -m unittest discover -s tests
& $py scripts/load_serving.py --verify-reload
~~~

The first invocation creates two random passwords locally. Keep both files private and preserve them with the named volume. The existing `.env*` rule ignores them. The admin environment file initializes this dedicated development database. The dashboard uses only the reader. Anyone who can administer Docker on the host has access to the container environment.

| Setting | Value |
|---|---|
| Server | 127.0.0.1 |
| Port | 55432 |
| Database | flash_sale |
| Dashboard user | sale_reader |
| Reader password | Contents of the local file `.env.serving-reader` |
| Admin settings | `.env.serving-admin` |
| Local audit | `outputs/serving/<replay_id>/summary.json` |

Keep these local credentials out of screenshots and Git. If a password file is lost, restore the original from a private backup. Recreating the text file does not reset credentials in a persistent database.

## Publication contract

1. Validate both Gold SHA-256 fingerprints. Reconcile the decoded CSV with the Kafka reference, Spark exports and the step 8 validation rules. Gold already checked Parquet readback. Step 9 loads the CSV copy.
2. Acquire a PostgreSQL transaction advisory lock. Store the replay, source digests and checkpoints in `serving.replays`. Load the 384 cells with Psycopg COPY. The primary key is replay ID, local minute and SKU.
3. Read all stored fields back in key order. Compare them with Gold and check the four views before committing. A failed validation rolls back the publication. The client then reconnects as the dashboard reader for a separate permission and query check.
4. A repeat compares the saved metadata and cells without appending data. A changed snapshot under the same ID or an attempt to reactivate an older publication fails. A new replay retains the prior rows. Views expose only the highest committed publication number.

The script uses the local administrative account for setup and writes. The reader receives SELECT on the four views. The database stores integer VND and event minutes in Asia/Ho_Chi_Minh. All metrics refer to the synthetic seed-42 run.

## Example queries for pgAdmin

~~~sql
SELECT * FROM serving.v_overview;

SELECT minute, sales_vnd, cumulative_vnd, closing_units
FROM serving.v_minute ORDER BY minute;

SELECT sku, sold, stockouts, first_empty_minute, closing_units
FROM serving.v_sku ORDER BY stockouts DESC, sku LIMIT 5;

SELECT minute, sku, retries, raw_vnd, sales_vnd, overcount_vnd
FROM serving.v_sku_minute ORDER BY overcount_vnd DESC, minute, sku LIMIT 10;
~~~

Use the final inventory snapshot for closing stock. Summing remaining stock across time repeats the same units. The consumer recorded 72,434 successful payments. Dividing 518,670,000 VND of retry excess by 12,488,496,000 VND of deduplicated sales gives a 4.15% overstatement.

## Operations

- Run `docker compose -f compose.postgres.yaml ps` to inspect the service and `docker compose -f compose.postgres.yaml stop` to stop it while retaining the volume.
- Rerun the loader to start it again. With an already running service, `--skip-start` skips Docker orchestration.
- If startup fails, inspect `docker compose -f compose.postgres.yaml logs --tail 40 postgres`. Keep the data volume intact. Check whether port 55432 is already occupied.
- If the reported Gold fingerprint changed, investigate the input files before publishing. Do not bypass integrity checks.
