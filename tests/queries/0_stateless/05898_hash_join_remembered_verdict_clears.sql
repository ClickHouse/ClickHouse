-- When a join drops its right blocks and reads many times more rows than it has keys, it stores that verdict in the statistics
-- cache. Its next run then ends its wait at the first block and builds in several rounds. A run over unique keys must clear
-- the verdict, so that the runs after it build in one round.

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r (k UInt64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO l SELECT number FROM numbers(2000);
INSERT INTO r SELECT number % 1000 FROM numbers(1000000);

SET join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET parallel_hash_join_threshold = 0, collect_hash_table_stats_during_joins = 1, enable_join_runtime_filters = 0;
-- Small blocks keep the keys still being fed into the key estimate under one window of the repeat-key check, so the check never
-- fires on unique keys.
SET max_block_size = 1024, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_join_to_in = 0, join_use_nulls = 0, enable_parallel_replicas = 0;

-- 1000 keys, each repeated 1000 times.
SELECT 'repeats', count(), sum(l.k) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = '05898_repeats_1';
SELECT 'repeats', count(), sum(l.k) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = '05898_repeats_2';

TRUNCATE TABLE r;
INSERT INTO r SELECT number + 1000 FROM numbers(1000000);

-- The first run over unique keys still acts on the stored verdict.
SELECT 'unique', count(), sum(l.k) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = '05898_unique_1';
SELECT 'unique', count(), sum(l.k) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = '05898_unique_2';
SELECT 'unique', count(), sum(l.k) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = '05898_unique_3';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, if(rounds > 1, 'several rounds', toString(rounds))
FROM
(
    SELECT log_comment, ProfileEvents['HashJoinBuildRounds'] AS rounds
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase() AND type = 'QueryFinish'
        AND log_comment IN ('05898_repeats_1', '05898_repeats_2', '05898_unique_1', '05898_unique_2', '05898_unique_3')
)
ORDER BY log_comment;

DROP TABLE l;
DROP TABLE r;
