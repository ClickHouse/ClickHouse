-- Lazy materialization finds its row index by the name `__global_row_index`,
-- so a column of that name must keep the query on the regular plan.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_optimize_lazy_materialization_for_file = 1;

DROP TABLE IF EXISTS t_str;
DROP TABLE IF EXISTS t_u64;
DROP TABLE IF EXISTS t_file_str;
DROP TABLE IF EXISTS t_file_u64;
DROP TABLE IF EXISTS t_ctl;
DROP TABLE IF EXISTS t_file_ctl;

CREATE TABLE t_str (__global_row_index String, a UInt32, b String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_str VALUES ('hello', 1, 'x'), ('world', 2, 'y');
SELECT __global_row_index, a, b FROM t_str ORDER BY __global_row_index LIMIT 1;

CREATE TABLE t_u64 (__global_row_index UInt64, a UInt32, b String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_u64 VALUES (100, 1, 'x'), (200, 2, 'y');
SELECT __global_row_index, a, b FROM t_u64 ORDER BY __global_row_index LIMIT 1;
SELECT a, b FROM t_u64 WHERE __global_row_index > 150 ORDER BY b LIMIT 1 SETTINGS optimize_move_to_prewhere = 0;

CREATE TABLE t_file_str (__global_row_index String, a UInt32, b String) ENGINE = File(Parquet);
INSERT INTO t_file_str VALUES ('hello', 1, 'x'), ('world', 2, 'y');
SELECT __global_row_index, a, b FROM t_file_str ORDER BY __global_row_index LIMIT 1;
SELECT __global_row_index, a, b FROM t_file_str ORDER BY b DESC LIMIT 1;

CREATE TABLE t_file_u64 (__global_row_index UInt64, a UInt32, b String) ENGINE = File(Parquet);
INSERT INTO t_file_u64 VALUES (100, 1, 'x'), (200, 2, 'y');
SELECT __global_row_index, a, b FROM t_file_u64 ORDER BY b DESC LIMIT 1;

CREATE TABLE t_ctl (x String, a UInt32, b String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_ctl VALUES ('hello', 1, 'x'), ('world', 2, 'y');

CREATE TABLE t_file_ctl (x String, a UInt32, b String) ENGINE = File(Parquet);
INSERT INTO t_file_ctl VALUES ('hello', 1, 'x'), ('world', 2, 'y');

-- The lazy read step is in the plan of the control table and not in the plan of the table with the column.
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT x, a, b FROM t_ctl ORDER BY x LIMIT 1) SETTINGS enable_parallel_replicas = 0; -- a parallel replicas plan has no single read
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT __global_row_index, a, b FROM t_str ORDER BY __global_row_index LIMIT 1) SETTINGS enable_parallel_replicas = 0;
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT x, a, b FROM t_file_ctl ORDER BY b DESC LIMIT 1);
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT __global_row_index, a, b FROM t_file_str ORDER BY b DESC LIMIT 1);

DROP TABLE t_str;
DROP TABLE t_u64;
DROP TABLE t_file_str;
DROP TABLE t_file_u64;
DROP TABLE t_ctl;
DROP TABLE t_file_ctl;
