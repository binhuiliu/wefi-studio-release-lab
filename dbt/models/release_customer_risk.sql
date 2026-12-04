{{ config(
    materialized='incremental',
    unique_key='customer_id',
    incremental_strategy='delete+insert'
) }}

select
    input.id as customer_id,
    input.risk_level,
    input.source_system
from {{ source('ods', 'release_customer') }} as input
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as current_row
    where current_row.customer_id = input.id
      and current_row.risk_level is not distinct from input.risk_level
      and current_row.source_system is not distinct from input.source_system
)
{% endif %}
