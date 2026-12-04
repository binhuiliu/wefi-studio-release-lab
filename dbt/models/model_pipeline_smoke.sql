{{ config(materialized='table') }}

{% set sample_limit = var('lab_customer_sample_limit') | int %}

with customers as (
    select row_number() over (order by id) as customer_position
    from {{ source('ods', 'release_customer') }}
)
select
    count(*) as source_rows,
    '{{ var("release_label") }}' as release_label,
    {{ sample_limit }} as sample_limit,
    count(*) filter (where customer_position <= {{ sample_limit }}) as sample_rows
from customers
