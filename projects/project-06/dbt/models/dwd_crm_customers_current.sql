{{ config(materialized='table', file_format='iceberg') }}
WITH latest_batch AS (
  SELECT ingest_batch_id
  FROM {{ source('demo_ingest_20261022', 'ods_crm_customers') }}
  GROUP BY ingest_batch_id
  ORDER BY MAX(ingest_time) DESC, ingest_batch_id DESC
  LIMIT 1
)
SELECT customer_id, segment, updated_at, ingest_batch_id, ingest_time
FROM {{ source('demo_ingest_20261022', 'ods_crm_customers') }}
WHERE ingest_batch_id = (SELECT ingest_batch_id FROM latest_batch)