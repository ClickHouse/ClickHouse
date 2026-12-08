-- Tags: no-random-merge-tree-settings

SET optimize_use_materialized_columns_in_primary_key = 1;

DROP TABLE IF EXISTS t_mat_pk;
CREATE TABLE t_mat_pk (uid UInt8, name String, name_len UInt64 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY (name_len, name) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk (uid, name) VALUES (1, 'John');
INSERT INTO t_mat_pk (uid, name) VALUES (2, 'Ksenia');
INSERT INTO t_mat_pk (uid, name) VALUES (3, 'Alice');

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';
SELECT name FROM t_mat_pk WHERE length(name) < 5;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT uid FROM t_mat_pk WHERE name = 'Alice') WHERE explain LIKE '%Condition:%';
SELECT uid FROM t_mat_pk WHERE name = 'Alice';
SELECT uid FROM t_mat_pk WHERE NOT (length(name) < 5) ORDER BY uid;
-- A condition on the column itself uses the original key.
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT uid FROM t_mat_pk WHERE name_len = 6) WHERE explain LIKE '%Condition:%';
SELECT uid FROM t_mat_pk WHERE name_len = 6;

-- The stored value is not the expression's value when the types differ (UInt8 wraps around): not used.
DROP TABLE IF EXISTS t_mat_pk_narrow;
CREATE TABLE t_mat_pk_narrow (name String, name_len UInt8 MATERIALIZED length(name)) ENGINE = MergeTree ORDER BY name_len;
INSERT INTO t_mat_pk_narrow (name) VALUES ('John');
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT name FROM t_mat_pk_narrow WHERE length(name) < 5) WHERE explain LIKE '%Condition:%';

-- A non-deterministic expression: not used.
DROP TABLE IF EXISTS t_mat_pk_rand;
CREATE TABLE t_mat_pk_rand (x UInt64, r UInt64 MATERIALIZED rand()) ENGINE = MergeTree ORDER BY r;
INSERT INTO t_mat_pk_rand (x) VALUES (1);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT x FROM t_mat_pk_rand WHERE rand() > 0) WHERE explain LIKE '%Condition:%';

-- A range on the source column, through the monotonic expression.
DROP TABLE IF EXISTS t_mat_pk_date;
CREATE TABLE t_mat_pk_date (ts DateTime('UTC'), d Date MATERIALIZED toDate(ts), uid UInt64) ENGINE = MergeTree ORDER BY (d, uid) SETTINGS index_granularity = 1;
INSERT INTO t_mat_pk_date SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 * 7, number FROM numbers(100);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_mat_pk_date WHERE ts >= '2024-01-05 00:00:00' AND ts < '2024-01-06 00:00:00') WHERE explain LIKE '%Condition:%';
SELECT count(), sum(uid) FROM t_mat_pk_date WHERE ts >= '2024-01-05 00:00:00' AND ts < '2024-01-06 00:00:00';

DROP TABLE t_mat_pk;
DROP TABLE t_mat_pk_narrow;
DROP TABLE t_mat_pk_rand;
DROP TABLE t_mat_pk_date;
