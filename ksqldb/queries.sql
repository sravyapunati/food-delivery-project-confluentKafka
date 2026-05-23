-- Run inside ksqldb-cli

-- 1. Stream over the orders topic (JSON)
CREATE STREAM orders_stream (
  orderId    VARCHAR,
  userId     VARCHAR,
  restaurant VARCHAR,
  amount     DOUBLE,
  city       VARCHAR,
  `timestamp` VARCHAR
) WITH (
  KAFKA_TOPIC='orders',
  VALUE_FORMAT='JSON',
  PARTITIONS=3
);

SET 'auto.offset.reset' = 'earliest';

-- 2. Total orders per restaurant
CREATE TABLE orders_per_restaurant AS
  SELECT restaurant, COUNT(*) AS total_orders
  FROM orders_stream
  GROUP BY restaurant
  EMIT CHANGES;

-- 3. Revenue per city
CREATE TABLE revenue_per_city AS
  SELECT city, SUM(amount) AS total_revenue
  FROM orders_stream
  GROUP BY city
  EMIT CHANGES;

-- 4. Live high-value orders
CREATE STREAM high_value_orders AS
  SELECT * FROM orders_stream WHERE amount > 1000
  EMIT CHANGES;

-- Inspect:
-- SELECT * FROM orders_per_restaurant EMIT CHANGES;
-- SELECT * FROM revenue_per_city EMIT CHANGES;
