-- Tags: no-parallel-replicas, no-replicated-database
-- EXPLAIN WHATIF obeys the limits that a read checks before it reads, as the SELECT does

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t4;
DROP TABLE IF EXISTS t_conc;

CREATE TABLE t4 (p UInt8, a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY a
    SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t4 SELECT number % 4, number, number % 100 FROM numbers(40000);
CREATE HYPOTHETICAL INDEX i ON t4 (b) TYPE minmax GRANULARITY 1;

SELECT count() FROM t4 WHERE b = 42 SETTINGS max_partitions_to_read = 1; -- { serverError TOO_MANY_PARTITIONS }
EXPLAIN WHATIF SELECT count() FROM t4 WHERE b = 42 SETTINGS max_partitions_to_read = 1; -- { serverError TOO_MANY_PARTITIONS }

SELECT '-- within the limit';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT count() FROM t4 WHERE b = 42 SETTINGS max_partitions_to_read = 4)
WHERE match(explain, '^ +status:');

SELECT '-- the statement leaves the table admitted to max_concurrent_queries';
CREATE TABLE t_conc (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS max_concurrent_queries = 1, min_marks_to_honor_max_concurrent_queries = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_conc SELECT number, number % 100 FROM numbers(1000);
CREATE HYPOTHETICAL INDEX i ON t_conc (b) TYPE minmax GRANULARITY 1;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT count() FROM t_conc WHERE b = 42) WHERE match(explain, '^ +status:');
SELECT count() FROM t_conc WHERE b = 42;

DROP TABLE t4;
DROP TABLE t_conc;
