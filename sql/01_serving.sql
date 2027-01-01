-- One transaction per publication, controlled by scripts/load_serving.py.
CREATE SCHEMA IF NOT EXISTS serving;
CREATE TABLE IF NOT EXISTS serving.replays (
    replay_id text PRIMARY KEY CHECK (replay_id ~ '^[a-f0-9]{32}$'),
    publication bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    csv_sha256 text NOT NULL CHECK (csv_sha256 ~ '^[a-f0-9]{64}$'),
    parquet_sha256 text NOT NULL CHECK (parquet_sha256 ~ '^[a-f0-9]{64}$'),
    metrics jsonb NOT NULL,
    checkpoints jsonb NOT NULL
);

-- Local event minute in Asia/Ho_Chi_Minh, matching the Spark CSV.
CREATE TABLE IF NOT EXISTS serving.sku_minute (
    replay_id text REFERENCES serving.replays,
    minute timestamp NOT NULL CHECK (minute = date_trunc('minute', minute)),
    sku text NOT NULL CHECK (sku ~ '^SKU-(0[1-9]|1[0-9]|2[0-4])$'),
    deliveries integer NOT NULL CHECK (deliveries >= 0),
    unique_events integer NOT NULL CHECK (unique_events >= 0),
    delayed integer NOT NULL CHECK (delayed BETWEEN 0 AND deliveries),
    retries integer NOT NULL CHECK (retries >= 0),
    payments integer NOT NULL CHECK (payments >= 0),
    failed integer NOT NULL CHECK (failed >= 0),
    stockouts integer NOT NULL CHECK (stockouts >= 0),
    raw_vnd bigint NOT NULL CHECK (raw_vnd >= 0),
    sales_vnd bigint NOT NULL CHECK (sales_vnd >= 0),
    overcount_vnd bigint NOT NULL CHECK (overcount_vnd >= 0),
    remaining integer NOT NULL CHECK (remaining >= 0),
    PRIMARY KEY (replay_id, minute, sku),
    CHECK (deliveries = unique_events + retries),
    CHECK (raw_vnd = sales_vnd + overcount_vnd),
    CHECK (payments + failed + stockouts <= unique_events)
);
CREATE INDEX IF NOT EXISTS sku_trend ON serving.sku_minute (replay_id, sku, minute);

-- Isolate the latest newly published replay so a comparison run never doubles KPIs.
CREATE OR REPLACE VIEW serving.v_sku_minute AS
SELECT s.* FROM serving.sku_minute s
WHERE replay_id = (SELECT replay_id FROM serving.replays ORDER BY publication DESC LIMIT 1);

CREATE OR REPLACE VIEW serving.v_minute AS
SELECT replay_id, minute, sum(deliveries) AS deliveries, sum(unique_events) AS unique_events,
       sum(delayed) AS delayed, sum(retries) AS retries, sum(payments) AS payments,
       sum(failed) AS failed, sum(stockouts) AS stockouts, sum(raw_vnd)::bigint AS raw_vnd,
       sum(sales_vnd)::bigint AS sales_vnd, sum(overcount_vnd)::bigint AS overcount_vnd,
       sum(remaining) AS closing_units,
       sum(sum(sales_vnd)) OVER (PARTITION BY replay_id ORDER BY minute
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)::bigint AS cumulative_vnd
FROM serving.v_sku_minute GROUP BY replay_id, minute;

CREATE OR REPLACE VIEW serving.v_sku AS
SELECT replay_id, sku, sum(payments) AS sold, sum(stockouts) AS stockouts,
       sum(retries) AS retries, sum(sales_vnd)::bigint AS sales_vnd,
       sum(overcount_vnd)::bigint AS overcount_vnd,
       (array_agg(remaining ORDER BY minute DESC))[1] AS closing_units,
       min(minute) FILTER (WHERE remaining = 0) AS first_empty_minute
FROM serving.v_sku_minute GROUP BY replay_id, sku;

CREATE OR REPLACE VIEW serving.v_overview AS
SELECT replay_id, count(*) AS gold_rows, count(DISTINCT minute) AS minutes,
       count(DISTINCT sku) AS skus, sum(deliveries) AS deliveries,
       sum(unique_events) AS unique_events, sum(delayed) AS delayed,
       sum(retries) AS retries, sum(payments) AS payments, sum(failed) AS failed,
       sum(stockouts) AS stockouts, sum(raw_vnd)::bigint AS raw_vnd,
       sum(sales_vnd)::bigint AS sales_vnd, sum(overcount_vnd)::bigint AS overcount_vnd,
       round(100 * sum(overcount_vnd) / nullif(sum(sales_vnd), 0), 2) AS overcount_pct
FROM serving.v_sku_minute GROUP BY replay_id;

REVOKE ALL ON SCHEMA serving FROM PUBLIC;
GRANT USAGE ON SCHEMA serving TO sale_reader;
GRANT SELECT ON serving.v_sku_minute, serving.v_sku, serving.v_minute,
                serving.v_overview TO sale_reader;
