CREATE DATABASE IF NOT EXISTS lab_mysql_dbt_ods;
CREATE DATABASE IF NOT EXISTS lab_mysql_dbt_ads;

CREATE TABLE lab_mysql_dbt_ods.fixture_input (
    customer_id BIGINT NOT NULL PRIMARY KEY,
    risk_level VARCHAR(16) NOT NULL
);

INSERT INTO lab_mysql_dbt_ods.fixture_input (customer_id, risk_level)
VALUES (1, 'low'), (5, 'high');
