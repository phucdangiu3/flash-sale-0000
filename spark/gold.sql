-- All amounts are integer VND. Aggregate the two grains BEFORE joining.
WITH delivered AS (
    SELECT sku, date_trunc('minute', timestamp_millis(event_time_ms)) AS bucket,
           count(*) AS deliveries,
           count_if(arrival_time_ms - event_time_ms > 30000) AS delayed,
           count_if(event_type = 'payment_succeeded') AS payment_messages,
           sum(CASE WHEN event_type = 'payment_succeeded'
                    THEN unit_price_vnd * quantity ELSE 0 END) AS raw_vnd
    FROM bronze_events
    GROUP BY 1, 2
), business AS (
    SELECT sku, date_trunc('minute', event_time) AS bucket,
           count(*) AS unique_events,
           count_if(event_type = 'payment_succeeded') AS payments,
           count_if(event_type = 'payment_failed') AS failed,
           count_if(event_type = 'stockout') AS stockouts,
           sum(CASE WHEN event_type = 'inventory_opened' THEN quantity ELSE 0 END) AS received,
           sum(sales_vnd) AS sales_vnd
    FROM silver_events
    GROUP BY 1, 2
), measures AS (
    SELECT g.sku, g.bucket, coalesce(d.deliveries, 0) AS deliveries,
           coalesce(b.unique_events, 0) AS unique_events,
           coalesce(d.delayed, 0) AS delayed,
           coalesce(d.payment_messages, 0) - coalesce(b.payments, 0) AS retries,
           coalesce(b.payments, 0) AS payments, coalesce(b.failed, 0) AS failed,
           coalesce(b.stockouts, 0) AS stockouts, coalesce(b.received, 0) AS received,
           coalesce(d.raw_vnd, 0) AS raw_vnd, coalesce(b.sales_vnd, 0) AS sales_vnd
    FROM minute_grid g
    LEFT JOIN delivered d USING (sku, bucket)
    LEFT JOIN business b USING (sku, bucket)
)
SELECT date_format(bucket, 'yyyy-MM-dd HH:mm:ss') AS minute, sku,
       deliveries, unique_events, delayed, retries, payments, failed, stockouts,
       raw_vnd, sales_vnd, raw_vnd - sales_vnd AS overcount_vnd,
       sum(received - payments) OVER (
           PARTITION BY sku ORDER BY bucket ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS remaining
FROM measures
ORDER BY minute, sku
