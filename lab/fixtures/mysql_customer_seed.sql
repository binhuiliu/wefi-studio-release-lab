CREATE TABLE customer (
  customer_id BIGINT NOT NULL,
  business_date DATE NOT NULL,
  risk_level VARCHAR(20),
  PRIMARY KEY (customer_id, business_date)
);

INSERT INTO customer (customer_id, business_date, risk_level)
VALUES (1, '2026-12-05', 'high'),
       (2, '2026-12-05', 'low'),
       (3, '2026-12-04', 'excluded');
