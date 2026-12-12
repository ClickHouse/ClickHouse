-- The right blocks of a hash join wait for the round that builds its tables. `join_algorithm = 'auto'` and the legacy size
-- limits of `grace_hash` check the limits themselves, so they count the tables of the waiting keys too: the join switches
-- to a `partial_merge` join or splits its bucket once the built tables and those of the waiting keys are over the
-- limits together.

SET log_queries = 1;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
-- With a spill threshold `auto` builds a `SpillingHashJoin` instead.
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_threads = 1;

-- The tables of 1M keys take 32 MiB, so the join switches before any round builds them.
SELECT 'auto, switched before the tables are built';
SELECT count(), sum(r.v)
FROM numbers(0, 1000000, 1000) AS l
INNER JOIN (SELECT number, number AS v FROM numbers(1000000)) AS r USING (number)
SETTINGS log_comment = '06037_auto_estimate', join_algorithm = 'auto', max_block_size = 65536, max_bytes_in_join = 20000000;

-- The last block comes after the last estimate of the keys, which still fit tables of half the size, so only the tables
-- that the round built show that the join is over the limit.
SELECT 'auto, switched after the tables are built';
SELECT count(), sum(r.v)
FROM numbers(0, 289799, 290) AS l
INNER JOIN (SELECT number, number AS v FROM numbers(289799)) AS r USING (number)
SETTINGS log_comment = '06037_auto_built', join_algorithm = 'auto', max_block_size = 17047, max_bytes_in_join = 16000000;

-- The totals of the right side come before the end of the build, and a switch after it must keep them.
SELECT 'auto, switched after the tables are built, with the totals of the right side';
SELECT l.number, r.v
FROM numbers(3) AS l
INNER JOIN (SELECT number, sum(number) AS v FROM numbers(289799) GROUP BY number WITH TOTALS) AS r USING (number)
ORDER BY l.number
SETTINGS log_comment = '06037_auto_totals', join_algorithm = 'auto', max_block_size = 16384, max_rows_in_join = 280000,
    group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0;

SELECT 'legacy grace_hash, split before the tables are built';
SELECT count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(300000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(300000)) AS r USING (k)
SETTINGS log_comment = '06037_grace_estimate', join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_block_size = 8192,
    legacy_join_size_limits_trigger_spilling = 1, max_bytes_in_join = 10000000, grace_hash_join_initial_buckets = 1;

SELECT 'legacy grace_hash, split after the tables are built';
SELECT count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(289799)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers(289799)) AS r USING (k)
SETTINGS log_comment = '06037_grace_built', join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_block_size = 17047,
    legacy_join_size_limits_trigger_spilling = 1, max_bytes_in_join = 16000000, grace_hash_join_initial_buckets = 1;

SYSTEM FLUSH LOGS query_log;
-- `HashJoinBuildRounds` counts the rounds that started: a switch before them runs none, and a bucket of `grace_hash` that is
-- split before its tables are built runs one.
SELECT log_comment, used_join_algorithms, ProfileEvents['HashJoinBuildRounds']
FROM system.query_log
WHERE current_database = currentDatabase()
  AND type = 'QueryFinish'
  AND event_date >= yesterday()
  AND log_comment IN ('06037_auto_estimate', '06037_auto_built', '06037_auto_totals', '06037_grace_estimate', '06037_grace_built')
ORDER BY log_comment;
