-- The right rows take 400 MB and repeat their keys. A round frees the blocks that only repeat keys, so it must not wait for a
-- million rows when the join passes the spill threshold or could take the memory that the query has left.
SET max_threads = 1, max_block_size = 5000, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, grace_hash_join_initial_buckets = 1,
    max_bytes_ratio_before_external_join = 0;

-- Past the spill threshold. All rows have one key, so no split can divide the bucket.
SELECT 'one key', count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 40000000, max_memory_usage = 0,
    log_comment = '06524_past_spill_threshold';

SYSTEM FLUSH LOGS query_log;
SELECT 'one key, memory', memory_usage < 200000000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06524_past_spill_threshold' AND type = 'QueryFinish';

-- The spill threshold is above the memory limit.
SET max_memory_usage = 200000000, max_bytes_before_external_join = 1000000000;

SELECT 'four build streams', count(), sum(length(r.v)) FROM (SELECT 0 AS k) AS l ANY LEFT JOIN
(
    SELECT number % 10 AS k, repeat('x', 4000) AS v FROM numbers_mt(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_threads = 4, max_block_size = 500;

-- The rows with distinct keys take 120 MB, so memory runs low after few repeated keys.
SELECT 'few repeated keys', count(), sum(length(r.v)) FROM (SELECT 0 AS k) AS l ANY LEFT JOIN
(
    SELECT number % 30000 AS k, repeat('x', 4000) AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_block_size = 1000;

-- Four blocks of 20 MB, then two of 140 MB. A large block fits only if a round has freed the blocks before it.
SELECT 'growing blocks', count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM (SELECT arrayJoin(range(if(number < 4, 5000, 35000))) FROM numbers(6))
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_block_size = 1;

-- `max_bytes_in_join` makes the join split its buckets. The files of too many buckets take more than the memory limit.
SELECT 'size limit that spills', count(), sum(l.k) FROM (SELECT number AS k FROM numbers(10)) AS l LEFT SEMI JOIN
(
    SELECT number % 1000 AS k FROM numbers(1000000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', legacy_join_size_limits_trigger_spilling = 1, max_bytes_in_join = 100000;
