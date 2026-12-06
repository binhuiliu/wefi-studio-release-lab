with seed as (
    select 1 as customer_id, date '2026-12-05' as business_date, 'HIGH' as risk_level
    union all select 2, date '2026-12-05', 'LOW'
    union all select 1, date '2026-12-06', 'MEDIUM'
    union all select 3, date '2026-12-06', 'HIGH'
),
actual as (
    select customer_id, business_date, risk_level
    from {{ ref('lab_mysql_customer_risk') }}
),
expected as (
    select seed.*
    from seed
    inner join (select distinct business_date from actual) days
        on seed.business_date = days.business_date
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
   or exists (select 1 from missing)
   or exists (select 1 from unexpected)
