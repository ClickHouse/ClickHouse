-- A `CHECK` constraint holds only for the rows checked on `INSERT`, so the constraint optimizer must not rely on it.
-- https://github.com/ClickHouse/ClickHouse/issues/141462

SET convert_query_to_cnf = 1, optimize_using_constraints = 1;

DROP TABLE IF EXISTS t_fk_fact;
DROP TABLE IF EXISTS t_fk_dim;
DROP TABLE IF EXISTS t_added;
DROP TABLE IF EXISTS t_updated;
DROP TABLE IF EXISTS t_day;
DROP TABLE IF EXISTS t_assume;

-- A `CHECK` that reads another table, which then changes.
CREATE TABLE t_fk_dim (id UInt32) ENGINE = Memory;
INSERT INTO t_fk_dim VALUES (1), (2), (3);
CREATE TABLE t_fk_fact (dim_id UInt32, CONSTRAINT fk CHECK dim_id IN (SELECT id FROM t_fk_dim)) ENGINE = Memory;
INSERT INTO t_fk_fact VALUES (1), (2), (3);

TRUNCATE TABLE t_fk_dim;
INSERT INTO t_fk_dim VALUES (1);

SELECT 'not in', dim_id FROM t_fk_fact WHERE dim_id NOT IN (SELECT id FROM t_fk_dim) ORDER BY dim_id;
SELECT 'in', dim_id FROM t_fk_fact WHERE dim_id IN (SELECT id FROM t_fk_dim) ORDER BY dim_id;

-- The table that the `CHECK` reads is dropped.
DROP TABLE t_fk_dim;
SELECT 'after drop', dim_id FROM t_fk_fact WHERE dim_id = 2;

-- `ADD CONSTRAINT` does not check the rows already stored.
CREATE TABLE t_added (x Int32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_added VALUES (5);
ALTER TABLE t_added ADD CONSTRAINT c CHECK x > 10;
SELECT 'added', count() FROM t_added WHERE x <= 10;

-- A mutation does not check the rows it changes.
CREATE TABLE t_updated (x Int32, CONSTRAINT c CHECK x > 10) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_updated VALUES (20);
ALTER TABLE t_updated UPDATE x = 5 WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'updated', count() FROM t_updated WHERE x <= 10;

-- A `CHECK` with `today()`: the row is inserted where the date is later than in the zone of the query.
CREATE TABLE t_day (d Date, CONSTRAINT not_future CHECK d <= today()) ENGINE = Memory;
SET session_timezone = 'Pacific/Kiritimati';
INSERT INTO t_day SELECT today();
SET session_timezone = 'Pacific/Pago_Pago';
SELECT 'today', count() FROM t_day WHERE d > today();
SET session_timezone = DEFAULT;

-- An `ASSUME` is still used by the optimizer: the filter is removed for it, and kept for a `CHECK`.
CREATE TABLE t_assume (x Int32, CONSTRAINT c ASSUME x > 10) ENGINE = Memory;
SELECT 'assume', count() FROM (EXPLAIN QUERY TREE SELECT x FROM t_assume WHERE x <= 10) WHERE explain ILIKE '%function_name: lessOrEquals%';
SELECT 'check', count() FROM (EXPLAIN QUERY TREE SELECT x FROM t_added WHERE x <= 10) WHERE explain ILIKE '%function_name: lessOrEquals%';

DROP TABLE t_fk_fact;
DROP TABLE t_added;
DROP TABLE t_updated;
DROP TABLE t_day;
DROP TABLE t_assume;
