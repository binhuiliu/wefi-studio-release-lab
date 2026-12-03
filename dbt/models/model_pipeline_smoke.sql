{{ config(materialized='table') }}

select
    count(*) as source_rows,
    '{{ var("release_label") }}' as release_label
from {{ source('ods', 'release_customer') }}
