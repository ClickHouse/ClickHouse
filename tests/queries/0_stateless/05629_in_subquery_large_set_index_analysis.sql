-- Index analysis sorts a set of `IN` with at least 262144 elements on several threads. Each key type below gets
-- a set of 300000 elements that matches two narrow ranges of the key, so the primary key must prune, and the
-- pruning must neither drop matching rows nor differ from the single-threaded sort.
-- Random settings limits: max_bytes_before_external_set=(0, 0); max_bytes_ratio_before_external_set=(0, 0)
-- The sets stay in memory: index analysis does not use a set written to disk while it is built.

DROP TABLE IF EXISTS t_u64, t_str, t_nullable, t_tuple, t_partitioned;

CREATE TABLE t_u64 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE t_str (k String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE t_nullable (k Nullable(String)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024, allow_nullable_key = 1;
CREATE TABLE t_tuple (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 1024;

INSERT INTO t_u64 SELECT number FROM numbers(600000);
INSERT INTO t_str SELECT leftPad(toString(number), 7, '0') FROM numbers(600000);
INSERT INTO t_nullable SELECT if(number >= 590000, NULL, leftPad(toString(number), 7, '0')) FROM numbers(600000);
INSERT INTO t_tuple SELECT intDiv(number, 1000), number % 1000 FROM numbers(600000);

-- The set: [50000, 200000) and [350000, 500000), in a scrambled order.
DROP VIEW IF EXISTS set_numbers;
CREATE VIEW set_numbers AS SELECT n + 50000 + intDiv(n, 150000) * 150000 AS x FROM (SELECT number * 7919 % 300000 AS n FROM numbers(300000));

-- Neither free memory nor CPU slots may lower the threads of the pool, so its use does not depend on the load of the server.
SET max_threads_min_free_memory_per_thread = 0, use_concurrency_control_for_indexes = 0;

SELECT 'UInt64';
SELECT count() FROM t_u64 WHERE k IN (SELECT x FROM set_numbers) SETTINGS max_threads = 8;
SELECT g8.granules = g1.granules, g8.selected < g8.total
FROM
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules, toUInt64(splitByChar('/', granules)[1]) AS selected, toUInt64(splitByChar('/', granules)[2]) AS total
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_u64 WHERE k IN (SELECT x FROM set_numbers) SETTINGS max_threads = 8, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g8,
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_u64 WHERE k IN (SELECT x FROM set_numbers) SETTINGS max_threads = 1, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g1;

SELECT 'String';
SELECT count() FROM t_str WHERE k IN (SELECT leftPad(toString(x), 7, '0') FROM set_numbers) SETTINGS max_threads = 8;
SELECT g8.granules = g1.granules, g8.selected < g8.total
FROM
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules, toUInt64(splitByChar('/', granules)[1]) AS selected, toUInt64(splitByChar('/', granules)[2]) AS total
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_str WHERE k IN (SELECT leftPad(toString(x), 7, '0') FROM set_numbers) SETTINGS max_threads = 8, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g8,
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_str WHERE k IN (SELECT leftPad(toString(x), 7, '0') FROM set_numbers) SETTINGS max_threads = 1, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g1;

SELECT 'Nullable(String)';
SELECT count() FROM t_nullable WHERE k IN (SELECT if(x = 50000, NULL, leftPad(toString(x), 7, '0')) FROM set_numbers) SETTINGS max_threads = 8, transform_null_in = 1;
SELECT g8.granules = g1.granules, g8.selected < g8.total
FROM
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules, toUInt64(splitByChar('/', granules)[1]) AS selected, toUInt64(splitByChar('/', granules)[2]) AS total
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_nullable WHERE k IN (SELECT if(x = 50000, NULL, leftPad(toString(x), 7, '0')) FROM set_numbers) SETTINGS max_threads = 8, transform_null_in = 1, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g8,
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_nullable WHERE k IN (SELECT if(x = 50000, NULL, leftPad(toString(x), 7, '0')) FROM set_numbers) SETTINGS max_threads = 1, transform_null_in = 1, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g1;

SELECT 'Tuple';
SELECT count() FROM t_tuple WHERE (a, b) IN (SELECT intDiv(x, 1000), x % 1000 FROM set_numbers) SETTINGS max_threads = 8;
SELECT g8.granules = g1.granules, g8.selected < g8.total
FROM
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules, toUInt64(splitByChar('/', granules)[1]) AS selected, toUInt64(splitByChar('/', granules)[2]) AS total
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_tuple WHERE (a, b) IN (SELECT intDiv(x, 1000), x % 1000 FROM set_numbers) SETTINGS max_threads = 8, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g8,
    (SELECT trimBoth(splitByString('Granules:', explain)[2]) AS granules
     FROM (EXPLAIN indexes = 1 SELECT count() FROM t_tuple WHERE (a, b) IN (SELECT intDiv(x, 1000), x % 1000 FROM set_numbers) SETTINGS max_threads = 1, use_query_condition_cache = 0)
     WHERE explain ILIKE '%Granules: %/%') AS g1;

SELECT 'Constant folding';
-- With `use_constant_folding_in_index_analysis`, each partition gets its own condition, built on a thread of the parallel
-- per-part analysis. Such a condition sorts its own copy of the set of a tuple on one thread, so the query runs at most
-- `max_threads_for_indexes` sort jobs at a time.
-- A set whose rows are already in order, ascending or descending, is sorted on one thread, and so is any set with
-- `max_threads_for_indexes = 1`.
CREATE TABLE t_partitioned (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_partitioned SELECT intDiv(number, 100000), number FROM numbers(600000);
SET log_queries = 1, log_query_threads = 1, log_queries_min_query_duration_ms = 0;
SELECT count() FROM t_partitioned WHERE k IN (SELECT x FROM set_numbers)
SETTINGS max_threads = 4, max_threads_for_indexes = 4, use_query_condition_cache = 0, use_constant_folding_in_index_analysis = 0, log_comment = '05629_no_folding';
SELECT count() FROM t_partitioned WHERE (k, p) IN (SELECT x, intDiv(x, 100000) FROM set_numbers)
SETTINGS max_threads = 4, max_threads_for_indexes = 4, use_query_condition_cache = 0, use_constant_folding_in_index_analysis = 1, log_comment = '05629_folding';
SELECT count() FROM t_partitioned WHERE k IN (SELECT number * 2 FROM numbers(300000))
SETTINGS max_threads = 4, max_threads_for_indexes = 4, use_query_condition_cache = 0, use_constant_folding_in_index_analysis = 0, log_comment = '05629_sorted';
SELECT count() FROM t_partitioned WHERE k IN (SELECT (299999 - number) * 2 FROM numbers(300000))
SETTINGS max_threads = 4, max_threads_for_indexes = 4, use_query_condition_cache = 0, use_constant_folding_in_index_analysis = 0, log_comment = '05629_reversed';
SELECT count() FROM t_partitioned WHERE k IN (SELECT x FROM set_numbers)
SETTINGS max_threads = 4, max_threads_for_indexes = 1, use_query_condition_cache = 0, use_constant_folding_in_index_analysis = 0, log_comment = '05629_one_index_thread';
SYSTEM FLUSH LOGS query_log, query_thread_log;
-- A row of `query_thread_log` spans one job of the pool, so the running sum over its starts and ends counts the concurrent jobs.
-- The sum is per `query_id`: a parallel replica runs a query of its own, with its own `max_threads_for_indexes`.
SELECT
    log_comment,
    coalesce(peak_sort_jobs, 0) > 0 AS sorted_on_pool,
    coalesce(peak_sort_jobs, 0) <= 4 AS within_max_threads_for_indexes
FROM system.query_log
LEFT JOIN
(
    SELECT initial_query_id, max(running) AS peak_sort_jobs
    FROM
    (
        SELECT initial_query_id, sum(delta) OVER (PARTITION BY query_id ORDER BY time, delta) AS running
        FROM system.query_thread_log
        ARRAY JOIN [query_start_time_microseconds, event_time_microseconds] AS time, [1, -1] AS delta
        WHERE event_date >= yesterday() AND thread_name = 'SortBlock'
    )
    GROUP BY initial_query_id
) AS sorts ON query_log.query_id = sorts.initial_query_id
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('05629_no_folding', '05629_folding', '05629_sorted', '05629_reversed', '05629_one_index_thread')
ORDER BY log_comment DESC;

DROP VIEW set_numbers;
DROP TABLE t_u64, t_str, t_nullable, t_tuple, t_partitioned;
