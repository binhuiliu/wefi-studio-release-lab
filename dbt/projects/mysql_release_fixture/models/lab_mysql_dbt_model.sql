{{ config(materialized='table') }}

select customer_id, upper(risk_level) as risk_level
from {{ source('mysql_dbt_fixture', 'input') }}
