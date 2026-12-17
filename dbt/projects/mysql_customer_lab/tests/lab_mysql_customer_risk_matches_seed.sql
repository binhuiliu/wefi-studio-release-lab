with seed as (
    select 1 as customer_id, date '2026-12-05' as business_date, 'HIGH' as risk_level
    union all select 2, date '2026-12-05', 'LOW'
    union all select 1, date '2026-12-06', 'MEDIUM'
    union all select 3, date '2026-12-06', 'HIGH'
    union all select 1, date '2026-12-07', 'LOW'
    union all select 5, date '2026-12-07', 'HIGH'
),
actual as (
    select customer_id, business_date, risk_level
    from {{ ref('lab_mysql_customer_risk') }}
),
-- Preserve the fixed migration checks and validate later batches against the ingested ODS.
ods as (
    select customer_id, business_date, upper(risk_level) as risk_level
    from {{ source('ods', 'lab_mysql_customer') }}
),
expected_days as (
    select business_date from ods
    union
    select business_date from actual
    union
    select date '2026-12-07'
    where exists (
        select 1 from actual
        where business_date = date '2026-12-06' and risk_level is null
    )
),
expected as (
    select seed.customer_id, seed.business_date,
           case when legacy.customer_id is not null then cast(null as string)
                else seed.risk_level end as risk_level
    from seed
    inner join expected_days days
        on seed.business_date = days.business_date
    left join actual legacy
        on seed.customer_id = legacy.customer_id
       and seed.business_date = legacy.business_date
       and legacy.business_date = date '2026-12-06'
       and legacy.risk_level is null
    union all
    select customer_id, business_date, risk_level
    from ods
    where business_date > date '2026-12-07'
),
unexpected as (
    select * from actual
    except all
    select * from expected
),
missing as (
    select * from expected
    except all
    select * from actual
)
select 1 as data_mismatch
where not exists (select 1 from actual)
   or not exists (select 1 from ods)
   or exists (
       select 1 from ods
       group by customer_id, business_date
       having count(*) > 1
   )
   or exists (select 1 from missing)
   or exists (select 1 from unexpected)
