select 1 as data_mismatch
where (select count(*) from {{ ref('lab_mysql_customer_risk') }}) <> 2
   or (select count(*) from {{ ref('lab_mysql_customer_risk') }}
       where (customer_id = 1 and risk_level = 'HIGH')
          or (customer_id = 2 and risk_level = 'LOW')) <> 2
