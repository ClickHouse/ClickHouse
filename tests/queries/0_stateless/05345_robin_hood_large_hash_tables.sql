-- Tags: long, no-tsan
-- no-tsan: the queries run in a single thread, so TSan has nothing to check, and they are too slow under it
-- Large two-level hash tables switch to the Robin Hood mode with a higher load factor.
-- Check that aggregation, `uniqExact` and `JOIN` stay correct with millions of keys.

-- 9 million keys is about 35 thousand keys per bucket, above the switching point of 32768.
-- With a single thread, the per-thread table is the whole table, so it becomes large too.
-- The queries are kept small, because the test is run many times in parallel in the flaky check.
SET max_threads = 1, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_rows_to_read = 0;

SELECT 'UInt64 keys';
SELECT count(), min(c), max(c)
FROM (SELECT intHash64(number) AS k, count() AS c FROM numbers(9000000) GROUP BY k);

SELECT 'Keys with the same low bits';
SELECT count(), min(c), max(c)
FROM (SELECT number * 65536 AS k, count() AS c FROM numbers(9000000) GROUP BY k);

SELECT 'String keys';
SELECT count(), min(c), max(c)
FROM (SELECT toString(number) AS s, count() AS c FROM numbers(9000000) GROUP BY s);

SELECT 'uniqExact';
SELECT uniqExact(number) FROM numbers(9000000);

SELECT 'Merge of two large uniqExact states';
-- The states are read back as two-level sets with about 35 thousand keys per bucket each: together they outnumber
-- the cells of a bucket.
DROP TABLE IF EXISTS t_uniq_exact_states;
CREATE TABLE t_uniq_exact_states (s AggregateFunction(uniqExact, UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_uniq_exact_states SELECT uniqExactState(number) FROM numbers(9000000);
INSERT INTO t_uniq_exact_states SELECT uniqExactState(number + 9000000) FROM numbers(9000000);
SELECT uniqExactMerge(s) FROM t_uniq_exact_states;
DROP TABLE t_uniq_exact_states;

SELECT 'Merge of two-level states';
-- With `prefer_localhost_replica = 1` the single thread aggregates the local shard and does not finish the handshake
-- with the remote one in time, so the remote server closes the connection after `handshake_timeout_milliseconds`.
SELECT count(), sum(c) FROM (SELECT number AS k, count() AS c FROM remote('127.0.0.{1,2}', numbers(9000000)) GROUP BY k)
SETTINGS prefer_localhost_replica = 0;

SELECT 'JOIN';
-- Only `parallel_hash` uses two-level maps, plain `hash` uses one-level maps.
-- The two-level map is shared by all slots, so its buckets are large even with a single thread.
SELECT count(), sum(r) FROM numbers(9000000) AS l
INNER JOIN (SELECT number * 2 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS join_algorithm = 'parallel_hash';

SELECT 'JOIN with and without the Robin Hood mode';
-- `enable_robin_hood_hash_for_joins` lets the buckets of the two-level map switch to the Robin Hood mode, which halves them.
-- `hash_join_layout = 'parallel'` keeps the two-level map: with `auto`, an estimate of the right side below
-- `parallel_hash_join_threshold` (from the plan or from the hash table statistics of earlier joins) picks the one-level map,
-- which has no Robin Hood mode and uses more memory than either.
SET join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', query_plan_join_swap_table = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS enable_robin_hood_hash_for_joins = 1, log_comment = '05345_join_robin_hood';
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS enable_robin_hood_hash_for_joins = 0, log_comment = '05345_join_no_robin_hood';
SYSTEM FLUSH LOGS query_log;
SELECT
    (SELECT max(memory_usage) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND type = 'QueryFinish' AND log_comment = '05345_join_no_robin_hood')
    > 1.2 * (SELECT max(memory_usage) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND type = 'QueryFinish' AND log_comment = '05345_join_robin_hood');

SELECT 'JOIN with a spill threshold, with and without the Robin Hood mode';
-- A join with a spill threshold sizes its buckets for the keys in a round, so the Robin Hood mode halves them there too.
SET max_bytes_before_external_join = 100000000000, max_bytes_ratio_before_external_join = 0;
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS enable_robin_hood_hash_for_joins = 1, log_comment = '05345_spilling_join_robin_hood';
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS enable_robin_hood_hash_for_joins = 0, log_comment = '05345_spilling_join_no_robin_hood';
SYSTEM FLUSH LOGS query_log;
SELECT
    (SELECT max(memory_usage) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND type = 'QueryFinish' AND log_comment = '05345_spilling_join_no_robin_hood')
    > 1.2 * (SELECT max(memory_usage) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND type = 'QueryFinish' AND log_comment = '05345_spilling_join_robin_hood'),
    (SELECT min(ProfileEvents['HashJoinRounds']) FROM system.query_log WHERE event_date >= yesterday()
        AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '05345_spilling_join_%') > 0;
