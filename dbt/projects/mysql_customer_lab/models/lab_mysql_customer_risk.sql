{{ config(materialized='table', file_format='iceberg') }}

select customer_id, business_date
from {{ source('ods', 'lab_mysql_customer') }}
