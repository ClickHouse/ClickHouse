-- Tags: no-fasttest
-- Replicas rebuild the fragment's functions with the settings of its read, so a query whose view or subquery has its own
-- value of a setting that changes a function's result is read on one node.

DROP VIEW IF EXISTS v_basic_05998;
DROP VIEW IF EXISTS v_best_05998;
DROP VIEW IF EXISTS v_basic_filter_05998;
DROP VIEW IF EXISTS v_locate_05998;
DROP VIEW IF EXISTS v_plain_05998;
DROP VIEW IF EXISTS v_json_quote_05998;
DROP VIEW IF EXISTS v_json_tuple_05998;
DROP VIEW IF EXISTS v_null_in_05998;
DROP VIEW IF EXISTS v_qbit_05998;
DROP VIEW IF EXISTS v_tostart_05998;
DROP VIEW IF EXISTS v_set_unlimited_05998;
DROP VIEW IF EXISTS v_set_limited_05998;
DROP TABLE IF EXISTS t_05998;
DROP TABLE IF EXISTS t2_05998;
DROP TABLE IF EXISTS s_05998;
DROP TABLE IF EXISTS j_05998;
DROP TABLE IF EXISTS n_05998;
DROP TABLE IF EXISTS q_05998;
DROP TABLE IF EXISTS ti_05998;

CREATE TABLE t_05998 (id UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_05998 VALUES (1, '1970-08-23 11:48:22'), (2, '2026-01-02 00:00:00');
CREATE TABLE t2_05998 (id UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t2_05998 VALUES (1, '1970-08-23 11:48:22'), (2, '2026-01-02 00:00:00');
CREATE TABLE s_05998 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO s_05998 VALUES ('abc');
CREATE TABLE j_05998 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO j_05998 VALUES ('[1,2]');
CREATE TABLE n_05998 (x Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO n_05998 VALUES (NULL), (1);
CREATE TABLE q_05998 (id UInt32, v QBit(Float32, 4)) ENGINE = MergeTree ORDER BY id;
INSERT INTO q_05998 VALUES (1, [1, 2, 3, 4]);
CREATE TABLE ti_05998 (id UInt64, d DateTime('Asia/Tokyo')) ENGINE = MergeTree ORDER BY id;
INSERT INTO ti_05998 VALUES (1, '1970-01-01 10:00:00');

-- `'20260102'` is 2026-01-02 00:00:00 with `best_effort` and the Unix time 20260102 = 1970-08-23 11:48:22 with `basic`.
CREATE VIEW v_basic_05998 AS SELECT * FROM t_05998 SETTINGS cast_string_to_date_time_mode = 'basic';
CREATE VIEW v_best_05998 AS SELECT * FROM t_05998 SETTINGS cast_string_to_date_time_mode = 'best_effort';
CREATE VIEW v_basic_filter_05998 AS SELECT * FROM t_05998 WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'basic';
CREATE VIEW v_locate_05998 AS SELECT * FROM s_05998 SETTINGS function_locate_has_mysql_compatible_argument_order = 0;
CREATE VIEW v_plain_05998 AS SELECT * FROM t_05998;
CREATE VIEW v_json_quote_05998 AS SELECT * FROM t_05998 SETTINGS output_format_json_quote_64bit_integers = 0;
CREATE VIEW v_json_tuple_05998 AS SELECT * FROM j_05998 SETTINGS json_extract_named_tuples_as_objects = 1;
CREATE VIEW v_null_in_05998 AS SELECT * FROM n_05998 SETTINGS transform_null_in = 0;
CREATE VIEW v_qbit_05998 AS SELECT * FROM q_05998 SETTINGS qbit_one_bit_symmetric_distance = 1;
CREATE VIEW v_tostart_05998 AS SELECT * FROM ti_05998 SETTINGS to_start_of_interval_preserves_argument_type = 0;
CREATE VIEW v_set_unlimited_05998 AS SELECT * FROM t_05998 SETTINGS max_rows_in_set = 0;
CREATE VIEW v_set_limited_05998 AS SELECT * FROM t_05998 SETTINGS max_rows_in_set = 1;

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
-- Without the local plan every read goes to a remote replica.
SET parallel_replicas_local_plan = 0;
SET session_timezone = 'UTC', use_statistics_for_part_pruning = 0, use_skip_indexes = 0, use_query_condition_cache = 0,
    cast_string_to_date_time_mode = 'best_effort';

SELECT 'outer filter over a view', count() FROM v_basic_05998 WHERE d < '20260102';
SELECT 'outer filter over a subquery', count() FROM (SELECT * FROM t_05998 SETTINGS cast_string_to_date_time_mode = 'basic') WHERE d < '20260102';
SELECT 'outer lambda filter', count() FROM v_basic_05998 WHERE arrayExists(x -> x < '20260102', [d]);
-- A set that index analysis has not built is shipped as the plan of its subquery.
SELECT 'IN subquery', count() FROM t_05998
WHERE id IN (SELECT id FROM t2_05998 WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'basic')
SETTINGS use_index_for_in_with_subqueries = 0;
SELECT 'UNION ALL branches', count()
FROM (SELECT * FROM v_basic_filter_05998 UNION ALL (SELECT * FROM t2_05998 WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'best_effort'))
SETTINGS cast_string_to_date_time_mode = 'basic';
SELECT 'nested subquery', count()
FROM (SELECT * FROM (SELECT * FROM t_05998 SETTINGS cast_string_to_date_time_mode = 'best_effort') WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'basic');
SELECT 'locate', sum(locate('b', s)) FROM v_locate_05998 SETTINGS function_locate_has_mysql_compatible_argument_order = 1;
SELECT 'inverse', count() FROM v_best_05998 WHERE d < '20260102' SETTINGS cast_string_to_date_time_mode = 'basic';
SELECT 'format setting', min(toJSONString(id)) FROM v_json_quote_05998 SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT 'json_extract_named_tuples_as_objects', sum(tupleElement(JSONExtract(s, 'Tuple(a UInt8, b UInt8)'), 'a'))
FROM v_json_tuple_05998 SETTINGS json_extract_named_tuples_as_objects = 0;
SELECT 'transform_null_in', count() FROM v_null_in_05998 WHERE x IN (NULL, 2) SETTINGS transform_null_in = 1;
SELECT 'qbit_one_bit_symmetric_distance', round(sum(L2DistanceTransposed(v, [3.5, -1, 0.001, -0.75]::Array(Float32), 1)), 4)
FROM v_qbit_05998 SETTINGS qbit_one_bit_symmetric_distance = 0;
SELECT 'to_start_of_interval_preserves_argument_type T1', sum(toUInt32(toStartOfInterval(d, INTERVAL 1 DAY)))
FROM v_tostart_05998 SETTINGS to_start_of_interval_preserves_argument_type = 1;
SELECT 'to_start_of_interval_preserves_argument_type T2', count() FROM v_tostart_05998
WHERE toUInt32(toStartOfInterval(d, INTERVAL 1 DAY)) = 0 SETTINGS to_start_of_interval_preserves_argument_type = 1;
-- `break` stops after the first block, which has one row.
SELECT 'set limit S1', groupArray(id) FROM v_set_unlimited_05998
WHERE id IN (SELECT number + 1 FROM numbers(2) SETTINGS max_block_size = 1, max_threads = 1)
SETTINGS max_rows_in_set = 1, set_overflow_mode = 'break';
SELECT 'set limit S3', count() FROM v_set_limited_05998 WHERE id IN (SELECT number FROM numbers(3));

-- Only a scope with its own value of a setting keeps the query local.
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT count() FROM v_basic_05998 WHERE d < '20260102');
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT count() FROM v_plain_05998 WHERE d < '20260102');
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT count() FROM (SELECT * FROM t_05998) WHERE d < '20260102');
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT count() FROM t_05998 WHERE d < '20260102');
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%')
FROM (EXPLAIN SELECT count() FROM (SELECT * FROM t_05998 SETTINGS max_threads = 1) WHERE d < '20260102');

DROP VIEW v_basic_05998;
DROP VIEW v_best_05998;
DROP VIEW v_basic_filter_05998;
DROP VIEW v_locate_05998;
DROP VIEW v_plain_05998;
DROP VIEW v_json_quote_05998;
DROP VIEW v_json_tuple_05998;
DROP VIEW v_null_in_05998;
DROP VIEW v_qbit_05998;
DROP VIEW v_tostart_05998;
DROP VIEW v_set_unlimited_05998;
DROP VIEW v_set_limited_05998;
DROP TABLE t_05998;
DROP TABLE t2_05998;
DROP TABLE s_05998;
DROP TABLE j_05998;
DROP TABLE n_05998;
DROP TABLE q_05998;
DROP TABLE ti_05998;
