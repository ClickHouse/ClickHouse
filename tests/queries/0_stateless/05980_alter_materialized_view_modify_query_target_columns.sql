-- ALTER TABLE ... MODIFY QUERY of a materialized view with a TO table checks the columns of the new SELECT like CREATE MATERIALIZED VIEW.

SET allow_materialized_view_with_bad_select = 0;

CREATE TABLE orders (order_id UInt64, customer String, created_at DateTime) ENGINE = MergeTree ORDER BY order_id;
CREATE TABLE payments (payment_id UInt64, order_id UInt64, amount Float64) ENGINE = MergeTree ORDER BY payment_id;
CREATE TABLE enriched (payment_id UInt64, order_id UInt64, created_at DateTime, customer String, amount Float64) ENGINE = MergeTree ORDER BY payment_id;

-- The JOIN names the column `o.order_id`, which is not a column of `enriched`.
CREATE MATERIALIZED VIEW mv TO enriched AS
SELECT p.payment_id, o.order_id, o.created_at, o.customer, p.amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id; -- { serverError THERE_IS_NO_COLUMN }

CREATE MATERIALIZED VIEW mv TO enriched AS
SELECT p.payment_id AS payment_id, o.order_id AS order_id, o.created_at AS created_at, o.customer AS customer, p.amount AS amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id;

ALTER TABLE mv MODIFY QUERY
SELECT p.payment_id, o.order_id, o.created_at, o.customer, p.amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id; -- { serverError THERE_IS_NO_COLUMN }

-- The view keeps the query it had.
INSERT INTO orders VALUES (1, 'alice', '2026-01-01 00:00:00');
INSERT INTO payments VALUES (10, 1, 9.5);
SELECT * FROM enriched;

-- As in CREATE, the setting allows a column that is not in the target table, but not a query without any.
SET allow_materialized_view_with_bad_select = 1;
ALTER TABLE mv MODIFY QUERY
SELECT p.payment_id, o.order_id, o.created_at, o.customer, p.amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id;
ALTER TABLE mv MODIFY QUERY SELECT payment_id AS id FROM payments; -- { serverError THERE_IS_NO_COLUMN }

-- A refreshable view is checked regardless of the setting.
CREATE TABLE enriched_rmv AS enriched;
CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR APPEND TO enriched_rmv EMPTY AS
SELECT p.payment_id AS payment_id, o.order_id AS order_id, o.created_at AS created_at, o.customer AS customer, p.amount AS amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id;
ALTER TABLE rmv MODIFY QUERY
SELECT p.payment_id, o.order_id, o.created_at, o.customer, p.amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id; -- { serverError THERE_IS_NO_COLUMN }
ALTER TABLE rmv MODIFY QUERY
SELECT p.payment_id AS payment_id, o.order_id AS order_id, o.created_at AS created_at, o.customer AS customer, p.amount * 2 AS amount
FROM payments AS p INNER JOIN orders AS o ON p.order_id = o.order_id;

-- As in CREATE, a nonexistent target table is an error unless the setting is set.
CREATE TABLE gone AS enriched;
CREATE MATERIALIZED VIEW mv_gone TO gone AS SELECT payment_id FROM payments;
DROP TABLE gone;
SET allow_materialized_view_with_bad_select = 0;
ALTER TABLE mv_gone MODIFY QUERY SELECT payment_id FROM payments WHERE payment_id > 0; -- { serverError UNKNOWN_TABLE }
SET allow_materialized_view_with_bad_select = 1;
ALTER TABLE mv_gone MODIFY QUERY SELECT payment_id FROM payments WHERE payment_id > 0;

DROP TABLE mv;
DROP TABLE rmv;
DROP TABLE mv_gone;
DROP TABLE enriched;
DROP TABLE enriched_rmv;
DROP TABLE orders;
DROP TABLE payments;
