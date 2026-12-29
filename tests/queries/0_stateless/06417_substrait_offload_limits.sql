-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

-- A backend does not check the limits of ClickHouse, so a step with a limit stays in ClickHouse.

SET substrait_backend = 'substrait_unreachable_backend';

-- The test profile sets these limits.
SET max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0;
SET max_rows_to_group_by = 0, max_rows_to_sort = 0, max_bytes_to_sort = 0;
SET max_rows_in_distinct = 0, max_bytes_in_distinct = 0, max_rows_in_join = 0, max_bytes_in_join = 0;

DROP TABLE IF EXISTS t_substrait_offload_limits;
CREATE TABLE t_substrait_offload_limits (k Int64, v Int64) ENGINE = File(Parquet);
INSERT INTO t_substrait_offload_limits VALUES (1, 1);

SELECT 'Without limits the whole query is offloaded';
SELECT countIf(explain LIKE '%Aggregating%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_limits GROUP BY k ORDER BY k);
SELECT countIf(explain LIKE '%Distinct%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT DISTINCT k FROM t_substrait_offload_limits);
SELECT countIf(explain LIKE '%Join%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT a.v FROM t_substrait_offload_limits AS a INNER JOIN t_substrait_offload_limits AS b ON a.k = b.k);

SELECT 'max_rows_to_group_by keeps the aggregation, and the sorting above it';
SELECT countIf(explain LIKE '%Aggregating%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_limits GROUP BY k ORDER BY k SETTINGS max_rows_to_group_by = 10);

SELECT 'max_rows_to_sort keeps the sorting';
SELECT countIf(explain LIKE '%Aggregating%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_limits GROUP BY k ORDER BY k SETTINGS max_rows_to_sort = 10);

SELECT 'max_rows_in_distinct keeps the DISTINCT';
SELECT countIf(explain LIKE '%Distinct%') > 0, countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT DISTINCT k FROM t_substrait_offload_limits SETTINGS max_rows_in_distinct = 10);

SELECT 'max_rows_in_join keeps the join';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT a.v FROM t_substrait_offload_limits AS a INNER JOIN t_substrait_offload_limits AS b ON a.k = b.k SETTINGS max_rows_in_join = 10);

SELECT 'max_rows_to_read keeps the read, so nothing is offloaded';
SELECT countIf(explain LIKE '%ReadFromFile%'), countIf(explain LIKE '%ReadFromSubstraitBackend%')
FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_limits GROUP BY k ORDER BY k SETTINGS max_rows_to_read = 10);

DROP TABLE t_substrait_offload_limits;
