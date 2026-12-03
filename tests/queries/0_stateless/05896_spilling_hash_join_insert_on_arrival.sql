-- A join with a spill threshold that keeps one row per key inserts its blocks on arrival once an early round finds that new
-- keys stopped coming. A block that fills the tables goes back to waiting, and one that does not fit moves the join to disk.

SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';
SET max_block_size = 8192, max_threads = 4;
-- A join with `max_rows_in_join` or `max_bytes_in_join` does not insert on arrival, and the test profile sets both.
SET max_rows_in_join = 0, max_bytes_in_join = 0;

-- 100 rows per key: the early rounds drop the blocks, then the blocks go in on arrival.
SELECT 'any left, repeated keys', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(100000)) AS l
ANY LEFT JOIN (SELECT number % 30000 AS k, number % 30000 AS v FROM numbers_mt(3000000)) AS r ON l.k = r.k
SETTINGS log_comment = 'ioa_any_repeated';

SELECT 'left semi, repeated keys', count()
FROM (SELECT number AS k FROM numbers(100000)) AS l
LEFT SEMI JOIN (SELECT number % 30000 AS k FROM numbers_mt(3000000)) AS r ON l.k = r.k
SETTINGS log_comment = 'ioa_semi_repeated';

SELECT 'left anti, repeated keys', count()
FROM (SELECT number AS k FROM numbers(100000)) AS l
LEFT ANTI JOIN (SELECT number % 30000 AS k FROM numbers_mt(3000000)) AS r ON l.k = r.k
SETTINGS log_comment = 'ioa_anti_repeated';

-- The keys repeat, then a million new ones come: the inserts on arrival fill the tables, and the blocks wait again.
SELECT 'any left, new keys later', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(2000000)) AS l
ANY LEFT JOIN (SELECT if(number < 2000000, number % 30000, number) AS k, k AS v FROM numbers(3000000)) AS r ON l.k = r.k
SETTINGS max_threads = 1, log_comment = 'ioa_any_new_keys';

-- The same with a threshold that the new keys cross: the join moves to disk during the inserts on arrival.
SELECT 'any left, new keys spill', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(2000000)) AS l
ANY LEFT JOIN (SELECT if(number < 2000000, number % 30000, number) AS k, k AS v FROM numbers(3000000)) AS r ON l.k = r.k
SETTINGS max_threads = 1, max_bytes_before_external_join = '30Mi', log_comment = 'ioa_any_spill';

SYSTEM FLUSH LOGS query_log;

-- Few rounds: each one takes at least as many rows as the rounds before it, and the inserts on arrival take the rest.
SELECT replaceOne(log_comment, 'ioa_', ''),
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0 OR ProfileEvents['HashJoinRounds'] BETWEEN 1 AND 10,
    ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'ioa_%'
ORDER BY event_time_microseconds;
