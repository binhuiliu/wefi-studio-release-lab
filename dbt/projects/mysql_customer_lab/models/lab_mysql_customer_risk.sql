{{ config(materialized='table', file_format='iceberg') }}

select customer_id, business_date, upper(risk_level) as risk_level
from {{ source('ods', 'lab_mysql_customer') }}
