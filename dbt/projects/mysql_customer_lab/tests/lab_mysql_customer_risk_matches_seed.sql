select 1 as no_data where not exists (select 1 from {{ ref('lab_mysql_customer_risk') }})
