-- Compatibility setting for the fix of FINAL leaking onto other tables of a JOIN
-- (https://github.com/ClickHouse/ClickHouse/pull/108979).

-- The setting `analyzer_compatibility_apply_final_to_all_joined_tables` has an effect only when
-- the analyzer is enabled. The old analyzer has different semantics of FINAL in JOIN (it ignores
-- FINAL on the right table), so pin the analyzer explicitly.

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;

CREATE TABLE t_left (id Int64, right_id Int64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY id;
CREATE TABLE t_right (id Int64, attr String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY id;

SYSTEM STOP MERGES t_left;
SYSTEM STOP MERGES t_right;

-- One logical row per table, two unmerged versions each (separate parts).
INSERT INTO t_left VALUES (1, 10, 1);
INSERT INTO t_left VALUES (1, 10, 2);
INSERT INTO t_right VALUES (10, 'car', 1);
INSERT INTO t_right VALUES (10, 'car', 2);

SELECT 'FINAL on the left table only, default behavior';
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id;

SELECT 'FINAL on the left table only, compatibility setting enabled';
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;

SELECT 'FINAL on the left table only, compatibility with an older version';
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS compatibility = '26.5';

SELECT 'FINAL on both tables is unaffected by the setting';
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r FINAL ON r.id = l.right_id;
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r FINAL ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;

SELECT 'FINAL on the right table only does not leak to the left table even with the setting';
SELECT count() FROM t_left AS l INNER JOIN t_right AS r FINAL ON r.id = l.right_id;
SELECT count() FROM t_left AS l INNER JOIN t_right AS r FINAL ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;

SELECT 'FINAL on the left table only, compatibility setting enabled, query plan serialized for a shard';
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 1;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;

SELECT 'A Merge table applies only its own modifiers, with and without a serialized query plan';
DROP TABLE IF EXISTS t_right_merge;
CREATE TABLE t_right_merge AS t_right ENGINE = Merge(currentDatabase(), '^t_right$');
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL INNER JOIN t_right_merge AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL INNER JOIN t_right_merge AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 1;
DROP TABLE t_right_merge;

SELECT 'A joined table function without its own modifiers, compatibility setting enabled, query plan serialized for a shard';
SET allow_experimental_time_series_table = 1;
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64);
-- One part with two versions of one row of the ReplacingMergeTree tags table.
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) (id, metric_name, tags)
SETTINGS optimize_on_insert = 0 VALUES (10, 'm', map()), (10, 'm', map());
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL
INNER JOIN timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 1;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL
INNER JOIN timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_left) AS l FINAL
INNER JOIN timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) AS r ON r.id = l.right_id
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;
DROP TABLE ts;

SELECT 'FINAL on the left table only, compatibility setting enabled, distributed query plan';
SELECT count() FROM t_left AS l FINAL INNER JOIN t_right AS r ON r.id = l.right_id
SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0, max_rows_to_group_by = 0;

DROP TABLE t_left;
DROP TABLE t_right;
