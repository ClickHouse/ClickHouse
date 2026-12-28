-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- A redundant JSON type hint in the query condition must not crash partial-skip-index planning:
-- the stripped filter DAG has to outlive the condition analysis that produced it, so both the
-- index-disabled and the index-enabled read of the same query must return the same row.

SET allow_experimental_partial_skip_indexes = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_json_hint;
CREATE TABLE t_json_hint (id UInt64, p UInt8, j JSON(a UInt32), INDEX i id TYPE minmax WHERE p = 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_json_hint VALUES (1, 1, '{"a":1}');
SELECT count() FROM t_json_hint WHERE id = 1 AND p = 1 AND j.a.:`UInt32` = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_json_hint WHERE id = 1 AND p = 1 AND j.a.:`UInt32` = 1 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
DROP TABLE t_json_hint;