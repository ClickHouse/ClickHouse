-- Tags: distributed

-- A 1-byte threshold spills `DISTINCT` and `LIMIT BY` from the first chunk, unless a remote input may never end.
SET max_threads = 1, max_block_size = 20, max_untracked_memory = 0, prefer_localhost_replica = 0;
SET max_bytes_ratio_before_external_distinct = 0, max_bytes_before_external_distinct = 1;
SET max_bytes_ratio_before_external_limit_by = 0, max_bytes_before_external_limit_by = 1;
SET max_execution_time = 20, timeout_overflow_mode = 'break';

-- Endless remote streams stay in memory; the outer `LIMIT` (on the initiator due to the window, beyond a block) ends the query.
SELECT sum(rn) FROM (SELECT row_number() OVER () AS rn FROM remote('127.0.0.{1,2}', system.numbers) LIMIT 1 BY rn LIMIT 1000);
SELECT sum(rn) FROM (SELECT DISTINCT row_number() OVER () AS rn FROM remote('127.0.0.{1,2}', system.numbers) LIMIT 1000);
-- A shard that reads remote streams itself cannot know whether they end.
SELECT sum(rn) FROM
(
    SELECT row_number() OVER () AS rn FROM remote('127.0.0.{1,2}', view(SELECT number FROM remote('127.0.0.{3,4}', system.numbers)))
    LIMIT 1 BY rn LIMIT 1000
);

-- A multiway merge join reads all its inputs together, so its output never ends when one of them never ends.
SELECT countIf(explain LIKE '%ExternalDistinctTransform%') = 0 FROM
(
    EXPLAIN PIPELINE SELECT DISTINCT a.number FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number
    JOIN generateRandom('number UInt64', 1) AS c ON b.number = c.number
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_multiway_merge = 1,
        query_plan_optimize_join_order_randomize = 0
);
SELECT countIf(explain LIKE '%MultiwayMergeJoin%') = 1 FROM
(
    EXPLAIN SELECT DISTINCT a.number FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number
    JOIN generateRandom('number UInt64', 1) AS c ON b.number = c.number
    SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_multiway_merge = 1,
        query_plan_optimize_join_order_randomize = 0
);

-- Remote streams that end still spill, also with a skipped shard and with unused parallel replicas cancelled.
DROP TABLE IF EXISTS t_bounded;
CREATE TABLE t_bounded (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_bounded SELECT number FROM numbers(1000);

SELECT count() FROM (SELECT row_number() OVER () AS rn FROM remote('127.0.0.{1,2}', currentDatabase(), t_bounded) LIMIT 1 BY rn % 10)
SETTINGS log_comment = '06037/limit_by';
SELECT count() FROM (SELECT DISTINCT row_number() OVER () % 10 FROM remote('127.0.0.{1,2}', currentDatabase(), t_bounded))
SETTINGS log_comment = '06037/distinct';
SELECT count() FROM (SELECT row_number() OVER () AS rn FROM remote('127.0.0.{1,2},127.0.0.1:1', currentDatabase(), t_bounded) LIMIT 1 BY rn % 10)
SETTINGS skip_unavailable_shards = 1, send_logs_level = 'fatal', log_comment = '06037/skipped_shard';
SELECT count() FROM (SELECT row_number() OVER () AS rn FROM t_bounded LIMIT 1 BY rn % 10)
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, log_comment = '06037/parallel_replicas';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ExternalLimitByWritePart'] + ProfileEvents['ExternalDistinctWritePart'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND is_initial_query
    AND current_database = currentDatabase() AND log_comment LIKE '06037/%'
ORDER BY log_comment;

DROP TABLE t_bounded;
