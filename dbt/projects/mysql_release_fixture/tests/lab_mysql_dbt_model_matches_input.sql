with outcome as (
    select count(*) as result_count,
           sum(case when customer_id = 1 and risk_level = 'LOW' then 1 else 0 end) as correct_low,
           sum(case when customer_id = 5 and risk_level = 'HIGH' then 1 else 0 end) as correct_high
    from {{ ref('lab_mysql_dbt_model') }}
)
select result_count, correct_low, correct_high
from outcome
where result_count <> 2 or coalesce(correct_low, 0) <> 1 or coalesce(correct_high, 0) <> 1
