-- Tags: no-parallel, no-parallel-replicas, no-random-detach
-- Tag no-parallel: the query condition cache is server-wide, and an ATTACH TABLE of any MergeTree table in a concurrent test clears it
-- Tag no-parallel-replicas: with parallel replicas the replicas run the join, and the local read has no runtime filter
-- no-random-detach: the second queries expect hits on query condition cache entries the first ones wrote, and a reattached table starts with an empty cache

-- The query condition cache records the granules that the static WHERE conditions of a join exclude when the
-- PREWHERE also holds a join runtime filter, and never the granules that only the runtime filter emptied.
-- Each case uses its own IN list, so it has its own cache entries.

SET use_query_condition_cache = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET enable_multiple_prewhere_read_steps = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

-- The join key `k` is not in the sorting key, so only the query condition cache can skip granules of `probe`.
CREATE TABLE probe (k UInt64, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO probe SELECT number, repeat('x', 16) FROM numbers(20000);
CREATE TABLE build (k UInt64, pad String) ENGINE = Memory;
INSERT INTO build SELECT k, repeat('x', 16) FROM (SELECT arrayJoin([7, 100, 5000, 12345, 101, 5001, 12346, 107, 5007, 12352]) AS k);

SELECT 'the runtime filter shares PREWHERE with the static condition';
SELECT count() > 0 FROM (EXPLAIN actions = 1, pretty = 0
    SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 12345))
WHERE explain ILIKE '%Prewhere filter column: and(in(%k, %), \_\_applyFilter(%k))%';

SELECT 'join with a runtime filter';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 12345)
SETTINGS log_comment = 'qcc_rf_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 12345)
SETTINGS log_comment = 'qcc_rf_2';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 12346)
SETTINGS enable_join_runtime_filters_index_analysis = 0, log_comment = 'qcc_rf_no_index_analysis_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 12346)
SETTINGS enable_join_runtime_filters_index_analysis = 0, log_comment = 'qcc_rf_no_index_analysis_2';

SELECT 'granules emptied by the runtime filter alone are not recorded';
-- Of the IN list only 100 is on the build side, so the runtime filter alone empties the granules of 5004 and 12349.
-- The always-true `p.k != b.k + 1` keeps the runtime filter enabled. The plain reads consult the join's entry.
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k AND p.k != b.k + 1
WHERE p.k IN (100, 5004, 12349)
SETTINGS max_block_size = 128, join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SELECT count() FROM probe WHERE k IN (100, 5004, 12349) SETTINGS log_comment = 'qcc_rf_emptied_check';
SELECT count() FROM probe WHERE k IN (100, 5004, 12349) SETTINGS use_query_condition_cache = 0;

SELECT 'a column named like the qualified name of another column';
CREATE TABLE collide (k UInt64, `__table1.k` UInt64, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO collide SELECT number, 20000 - number, repeat('x', 16) FROM numbers(20000);
CREATE TABLE collide_build (k UInt64) ENGINE = Memory;
INSERT INTO collide_build VALUES (1), (2), (19998), (19999);
SELECT count() FROM collide AS a INNER JOIN collide_build AS b ON a.k = b.k WHERE a.`__table1.k` IN (1, 2) AND b.k IN (1, 2);
SELECT count() FROM collide AS a INNER JOIN collide_build AS b ON a.k = b.k WHERE a.k IN (1, 2) AND b.k IN (1, 2);
SELECT count() FROM collide AS a INNER JOIN collide_build AS b ON a.k = b.k WHERE a.k IN (1, 2) AND b.k IN (1, 2)
SETTINGS use_query_condition_cache = 0;

SELECT 'a PREWHERE read in a single step records nothing';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (107, 5007, 12352)
SETTINGS enable_multiple_prewhere_read_steps = 0, log_comment = 'qcc_single_step_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (107, 5007, 12352)
SETTINGS enable_multiple_prewhere_read_steps = 0, log_comment = 'qcc_single_step_2';

SELECT 'the runtime filter of an ANTI join';
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k WHERE p.k IN (101, 5002, 12353, 14)
SETTINGS log_comment = 'qcc_anti_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k WHERE p.k IN (101, 5002, 12353, 14)
SETTINGS log_comment = 'qcc_anti_2';
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k WHERE p.k IN (101, 5002, 12353, 14)
SETTINGS use_query_condition_cache = 0;

SELECT 'a runtime filter ordered before the static condition';
-- The IN list is on the sorting key, so PREWHERE runs the runtime filter first. The granule of '7000' (j = 0) also holds
-- '7001'-'7003', which pass the runtime filter and fail the IN list: the runtime filter thinned it, so it is not recorded.
CREATE TABLE probe_sorted (j UInt8, s String, pad String) ENGINE = MergeTree ORDER BY s
SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO probe_sorted SELECT number % 200, toString(number), repeat('x', 16) FROM numbers(20000);
CREATE TABLE build_small_key (j UInt8) ENGINE = Memory;
INSERT INTO build_small_key VALUES (1), (2), (3);
SELECT count() > 0 FROM (EXPLAIN actions = 1, pretty = 0
    SELECT count(), sum(length(p.pad)) FROM probe_sorted AS p INNER JOIN build_small_key AS b ON p.j = b.j
    WHERE p.s IN ('1', '2', '202', '5003', '7000') SETTINGS allow_reorder_prewhere_conditions = 1)
WHERE explain ILIKE '%Prewhere filter column: and(\_\_applyFilter(%j), in(%s, %))%';
SELECT count(), sum(length(p.pad)) FROM probe_sorted AS p INNER JOIN build_small_key AS b ON p.j = b.j
WHERE p.s IN ('1', '2', '202', '5003', '7000') SETTINGS allow_reorder_prewhere_conditions = 1;
SELECT count() FROM probe_sorted WHERE s IN ('1', '2', '202', '5003', '7000');
SELECT count() FROM probe_sorted WHERE s IN ('1', '2', '202', '5003', '7000') SETTINGS use_query_condition_cache = 0;

SELECT 'control: no join';
SELECT count(), sum(length(pad)) FROM probe WHERE k IN (103, 5003, 12348) SETTINGS log_comment = 'qcc_no_join_1';
SELECT count(), sum(length(pad)) FROM probe WHERE k IN (103, 5003, 12348) SETTINGS log_comment = 'qcc_no_join_2';

SELECT 'query condition cache hits and pruned reads';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0 AS hit, read_rows < 1000 AS pruned
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase() AND log_comment LIKE 'qcc\_%'
ORDER BY log_comment;
