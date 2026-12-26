-- Tags: no-fasttest
-- no-fasttest: needs the SZ3 library.

-- A MATERIALIZED key column is computed before a lossy codec changes the column it reads, so its expression must not
-- replace it in the key. Each table first shows that the codec changed the values, then finds the row of the most
-- changed one by its value.

SET enable_sz3_codec = 1;
SET enable_subcolumn_codecs = 1;
SET optimize_use_materialized_columns_in_primary_key = 1;

DROP TABLE IF EXISTS t_mat_pk_lossy;
DROP TABLE IF EXISTS t_mat_pk_lossy_array;
DROP TABLE IF EXISTS t_mat_pk_lossy_subcolumn;
DROP TABLE IF EXISTS t_mat_pk_lossy_added;
DROP TABLE IF EXISTS t_mat_pk_lossy_projection;

CREATE TABLE t_mat_pk_lossy (x Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)), original Float64, m UInt64 MATERIALIZED cityHash64(x))
ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_mat_pk_lossy (x, original) SELECT number * 0.001 + sin(number) * 0.0001 AS v, v FROM numbers(1024);
SELECT countIf(x != original) > 0 FROM t_mat_pk_lossy;
WITH (SELECT argMax(x, abs(x - original)) FROM t_mat_pk_lossy) AS needle SELECT count() >= 1 FROM t_mat_pk_lossy WHERE x = needle;

-- The codec of an array applies to its elements.
CREATE TABLE t_mat_pk_lossy_array (a Array(Float64) CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)), original Array(Float64), m UInt64 MATERIALIZED cityHash64(a))
ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_mat_pk_lossy_array (a, original) SELECT [number * 0.001 + sin(number) * 0.0001] AS v, v FROM numbers(1024);
SELECT countIf(a != original) > 0 FROM t_mat_pk_lossy_array;
WITH (SELECT argMax(a, abs(a[1] - original[1])) FROM t_mat_pk_lossy_array) AS needle SELECT count() >= 1 FROM t_mat_pk_lossy_array WHERE a = needle;

-- A codec of a subcolumn.
CREATE TABLE t_mat_pk_lossy_subcolumn (t Tuple(v Float64, k UInt64), original Float64, m UInt64 MATERIALIZED cityHash64(t), CODEC t.v (SZ3('ALGO_INTERP', 'ABS', 0.01)))
ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_mat_pk_lossy_subcolumn (t, original) SELECT (number * 0.001 + sin(number) * 0.0001, number) AS v, v.1 FROM numbers(1024);
SELECT countIf(t.v != original) > 0 FROM t_mat_pk_lossy_subcolumn;
WITH (SELECT argMax(t, abs(t.v - original)) FROM t_mat_pk_lossy_subcolumn) AS needle SELECT count() >= 1 FROM t_mat_pk_lossy_subcolumn WHERE t = needle;

-- A lossy codec added later: the merge compresses the column with it and copies the key column.
CREATE TABLE t_mat_pk_lossy_added (x Float64, original Float64, m UInt64 MATERIALIZED cityHash64(x))
ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_mat_pk_lossy_added (x, original) SELECT number * 0.001 + sin(number) * 0.0001 AS v, v FROM numbers(1024);
ALTER TABLE t_mat_pk_lossy_added MODIFY COLUMN x Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01));
OPTIMIZE TABLE t_mat_pk_lossy_added FINAL;
SELECT countIf(x != original) > 0 FROM t_mat_pk_lossy_added;
WITH (SELECT argMax(x, abs(x - original)) FROM t_mat_pk_lossy_added) AS needle SELECT count() >= 1 FROM t_mat_pk_lossy_added WHERE x = needle;

-- A projection is built from the decoded column, and its columns have no codecs.
CREATE TABLE t_mat_pk_lossy_projection (k UInt64, x Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01)), original Float64, m UInt64 MATERIALIZED cityHash64(x))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_mat_pk_lossy_projection (k, x, original) SELECT number, number * 0.001 + sin(number) * 0.0001 AS v, v FROM numbers(1024);
ALTER TABLE t_mat_pk_lossy_projection ADD PROJECTION p (SELECT x, m ORDER BY m);
ALTER TABLE t_mat_pk_lossy_projection MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT countIf(x != original) > 0 FROM t_mat_pk_lossy_projection;
WITH (SELECT argMax(x, abs(x - original)) FROM t_mat_pk_lossy_projection) AS needle
SELECT count() >= 1 FROM t_mat_pk_lossy_projection WHERE x = needle SETTINGS optimize_use_projections = 1;

DROP TABLE t_mat_pk_lossy;
DROP TABLE t_mat_pk_lossy_array;
DROP TABLE t_mat_pk_lossy_subcolumn;
DROP TABLE t_mat_pk_lossy_added;
DROP TABLE t_mat_pk_lossy_projection;
