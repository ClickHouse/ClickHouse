-- A DEFAULT or MATERIALIZED expression that names a flattened Nested by its prefix
-- reads all members of it for parts written before the column was added.

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_key;
DROP TABLE IF EXISTS t_vertical;
DROP TABLE IF EXISTS t_filled;
DROP TABLE IF EXISTS t_materialized;
DROP TABLE IF EXISTS t_cycle;
DROP TABLE IF EXISTS t_not_member;
DROP TABLE IF EXISTS t_lambda;
DROP TABLE IF EXISTS t_alias;

CREATE TABLE t_compact (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_compact VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_compact ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT c FROM t_compact;

CREATE TABLE t_wide (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_wide VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_wide ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT c FROM t_wide;

CREATE TABLE t_key (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_key VALUES (1, [3, 4], ['x', 'y']);
ALTER TABLE t_key ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT k, c FROM t_key;
SELECT count() FROM t_key WHERE c = '3x,4y';
SELECT count() FROM t_key PREWHERE c = '3x,4y';

-- A vertical merge reads the column alone.
CREATE TABLE t_vertical (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;
INSERT INTO t_vertical VALUES (1, [3, 4], ['x', 'y']);
ALTER TABLE t_vertical ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
INSERT INTO t_vertical (k, n.a, n.b) VALUES (2, [5], ['z']);
OPTIMIZE TABLE t_vertical FINAL;
SELECT k, c FROM t_vertical ORDER BY k;
SELECT uniqExact(name), countIf(column = 'c') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_vertical' AND active;

-- A member the part does not store gets the sizes of its siblings.
CREATE TABLE t_filled (`n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_filled VALUES ([3, 4]);
ALTER TABLE t_filled ADD COLUMN `n.b` Array(String);
ALTER TABLE t_filled ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT c FROM t_filled;

CREATE TABLE t_materialized (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_materialized VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_materialized ADD COLUMN c String MATERIALIZED arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT c FROM t_materialized;

-- The default of a member names its own prefix.
CREATE TABLE t_cycle (`n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_cycle VALUES ([3, 4]);
ALTER TABLE t_cycle ADD COLUMN `n.b` Array(UInt64) DEFAULT arrayMap(e -> e.a + 1, n);
ALTER TABLE t_cycle ADD COLUMN c UInt64 DEFAULT length(n);
SELECT n.b FROM t_cycle;
SELECT c FROM t_cycle;

-- A dotted column that is not an `Array` is not a member of `n`.
CREATE TABLE t_not_member (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_not_member VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_not_member ADD COLUMN `n.bad` UInt64 DEFAULT throwIf(1);
ALTER TABLE t_not_member ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(e -> concat(toString(e.a), e.b), n), ',');
SELECT c FROM t_not_member;

-- A lambda parameter named like the Nested does not evaluate the default of a member.
CREATE TABLE t_lambda (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lambda VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_lambda ADD COLUMN `n.z` Array(UInt8) DEFAULT arrayMap(x -> throwIf(x > 0), `n.a`);
ALTER TABLE t_lambda ADD COLUMN c String DEFAULT arrayStringConcat(arrayMap(n -> toString(n), [1, 2]), ',');
SELECT c FROM t_lambda;

-- An alias named like the Nested does not evaluate the default of a member.
CREATE TABLE t_alias (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_alias VALUES (2, [3, 4], ['x', 'y']);
ALTER TABLE t_alias ADD COLUMN `n.z` Array(UInt8) DEFAULT arrayMap(x -> throwIf(x > 0), `n.a`);
ALTER TABLE t_alias ADD COLUMN c UInt64 DEFAULT (k AS n) * n;
SELECT c FROM t_alias;

DROP TABLE t_compact;
DROP TABLE t_wide;
DROP TABLE t_key;
DROP TABLE t_vertical;
DROP TABLE t_filled;
DROP TABLE t_materialized;
DROP TABLE t_cycle;
DROP TABLE t_not_member;
DROP TABLE t_lambda;
DROP TABLE t_alias;
