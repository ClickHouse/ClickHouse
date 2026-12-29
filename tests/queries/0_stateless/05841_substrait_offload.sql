-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

-- The test profile sets limits, and a step with a limit is not offloaded.
SET max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_substrait_offload_parquet;
CREATE TABLE t_substrait_offload_parquet (k Int64, v Int64) ENGINE = File(Parquet);
INSERT INTO t_substrait_offload_parquet VALUES (1, 1);

DROP TABLE IF EXISTS t_substrait_offload_merge_tree;
CREATE TABLE t_substrait_offload_merge_tree (k Int64, v Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_offload_merge_tree VALUES (1, 1);

SELECT 'Without a backend nothing is offloaded';
SELECT count() FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_parquet GROUP BY k) WHERE explain LIKE '%ReadFromSubstraitBackend%';

SELECT 'With a backend a part of the plan that reads a Parquet file runs in the backend';
SELECT count() FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_parquet GROUP BY k SETTINGS substrait_backend = 'substrait_unreachable_backend') WHERE explain LIKE '%ReadFromSubstraitBackend%';

SELECT 'A read of a MergeTree table stays on CPU';
SELECT count() FROM (EXPLAIN SELECT k, sum(v) FROM t_substrait_offload_merge_tree GROUP BY k SETTINGS substrait_backend = 'substrait_unreachable_backend') WHERE explain LIKE '%ReadFromSubstraitBackend%';

DROP TABLE t_substrait_offload_parquet;
DROP TABLE t_substrait_offload_merge_tree;
