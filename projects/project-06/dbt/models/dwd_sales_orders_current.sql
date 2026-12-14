{{ config(materialized='table', file_format='iceberg') }}
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY updated_at DESC, ingest_time DESC, ingest_batch_id DESC
  ) AS rn
  FROM {{ source('demo_ingest_20261022', 'ods_sales_orders') }}
)


    
    
SELECT order_id, status, amount, updated_at, ingest_batch_id, ingest_time
FROM ranked WHERE rn = 1