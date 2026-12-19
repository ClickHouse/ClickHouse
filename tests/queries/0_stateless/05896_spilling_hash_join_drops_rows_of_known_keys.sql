-- After an early round, a join that keeps one row per key drops the rows whose keys the tables hold before it stores a block.
-- The rows with new keys wait for the next round, and a block that does not fit moves the join to disk.

SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET max_block_size = 8192, max_threads = 4;

-- 100 rows per key: an early round fills the tables, then the rows of the later blocks are dropped before they are stored.
SELECT 'any left, repeated keys', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(100000)) AS l
ANY LEFT JOIN (SELECT number % 30000 AS k, number % 30000 AS v FROM numbers_mt(3000000)) AS r ON l.k = r.k
SETTINGS log_comment = 'drk_any_repeated';

SELECT 'left semi, repeated keys', count()
FROM (SELECT number AS k FROM numbers(100000)) AS l
LEFT SEMI JOIN (SELECT number % 30000 AS k FROM numbers_mt(3000000)) AS r ON l.k = r.k
SETTINGS log_comment = 'drk_semi_repeated';

-- The keys repeat, then a million new ones come and wait for the last round.
SELECT 'any left, new keys later', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000) UNION ALL SELECT number AS k FROM numbers(2000000, 1000000)) AS l
ANY LEFT JOIN (SELECT if(number < 2000000, number % 30000, number) AS k, k AS v FROM numbers(3000000)) AS r ON l.k = r.k
SETTINGS max_threads = 1, log_comment = 'drk_any_new_keys';

-- The same with a threshold that the new keys cross: the join moves to disk.
SELECT 'any left, new keys spill', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000000) UNION ALL SELECT number AS k FROM numbers(2000000, 1000000)) AS l
ANY LEFT JOIN (SELECT if(number < 2000000, number % 30000, number) AS k, k AS v FROM numbers(3000000)) AS r ON l.k = r.k
SETTINGS max_threads = 1, max_bytes_before_external_join = '30Mi', log_comment = 'drk_any_spill';

-- `max_rows_in_join` runs a round after the first block, which brings keys 0 to 999. The second block brings key 1000
-- among 8191 rows of known keys, with values too long for the 1 MiB threshold: the join stays in memory only if it drops
-- those rows before it stores the block.
SELECT 'one new key under size limits',
    countIf(l.k = 1000 AND r.v = concat(repeat('x', 256), '8192'))
FROM (SELECT number AS k FROM numbers(1001)) AS l
ANY LEFT JOIN
(
    SELECT if(number = 8192, 1000, number % 1000) AS k,
        concat(repeat('x', if(number < 8192, 0, 256)), toString(number)) AS v
    FROM numbers(16384)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_rows_in_join = 2048,
    max_bytes_in_join = '8Mi', join_overflow_mode = 'throw', max_bytes_before_external_join = '1Mi',
    log_comment = 'drk_row_limit';

SYSTEM FLUSH LOGS query_log;

SELECT replaceOne(log_comment, 'drk_', ''),
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0 OR ProfileEvents['HashJoinBuildRounds'] BETWEEN 1 AND 10,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'drk_%'
ORDER BY event_time_microseconds;
