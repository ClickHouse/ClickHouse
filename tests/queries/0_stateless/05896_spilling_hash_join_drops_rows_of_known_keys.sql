-- After an early round, a join that keeps one row per key drops the rows whose keys the tables hold before it stores a block.
-- The rows with new keys wait for the next round, and a block that does not fit moves the join to disk.

SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET max_block_size = 8192, max_threads = 4;
-- A join with `max_rows_in_join` or `max_bytes_in_join` stores every row, and the test profile sets both.
SET max_rows_in_join = 0, max_bytes_in_join = 0;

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

SYSTEM FLUSH LOGS query_log;

-- Few rounds: each one waits for at least as many rows as the rounds took before it, the rows dropped before they were stored included.
SELECT replaceOne(log_comment, 'drk_', ''),
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0 OR ProfileEvents['HashJoinBuildRounds'] BETWEEN 1 AND 10,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'drk_%'
ORDER BY event_time_microseconds;
