-- With one key column, the right rows with a NULL key all go to the same bucket, so no split can separate them. A bucket
-- of only such rows is not split, also when several streams load it from disk at once. A bucket of NULL keys and one key of
-- another scatter hash can still be split: the key moves apart from the NULL rows. A split that cannot separate the rows
-- would repeat on every block up to `grace_hash_join_max_buckets`.

SET query_plan_join_swap_table = 0, max_block_size = 65409, join_algorithm = 'grace_hash',
    grace_hash_join_max_buckets = 1024, max_bytes_in_join = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = '16Mi';

SELECT 'all NULL', count(), sum(r.id)
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1;

SELECT 'all NULL, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
    RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1;

SELECT 'all NULL, parallel load', count(), sum(r.id)
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk
SETTINGS max_threads = 4, hash_join_layout = 'parallel', grace_hash_join_initial_buckets = 2,
    log_comment = 'grace_null_key_bucket_parallel_load';

SELECT 'all NULL, parallel load, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
    RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 4, hash_join_layout = 'parallel', grace_hash_join_initial_buckets = 2;

SELECT 'one key and NULL keys', count(), sum(r.id), countIf(l.nk = 1)
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1;

SELECT 'one key and NULL keys, split', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) BETWEEN 1 AND 4 FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
    RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, number AS id FROM numbers(4000000)) AS r
    ON l.nk = r.nk
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1;

-- `UInt64` 3753373677 has the scatter hash of NULL, so no split moves it apart from the NULL rows.
SELECT 'a key with the scatter hash of NULL, and NULL keys', count(), sum(r.v)
FROM (SELECT toNullable(toUInt64(3753373677)) AS k) AS l
FULL JOIN (SELECT if(number % 2, NULL, toNullable(toUInt64(3753373677))) AS k, number AS v FROM numbers(4000000)) AS r USING (k)
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'a key with the scatter hash of NULL, and NULL keys, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(toUInt64(3753373677)) AS k) AS l
    FULL JOIN (SELECT if(number % 2, NULL, toNullable(toUInt64(3753373677))) AS k, number AS v FROM numbers(4000000)) AS r
    USING (k)
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

-- `UInt64` 17092401795654553301 and 14392628833942398689 have one scatter hash, so no split moves them apart.
SELECT 'two keys with one scatter hash', count(), sum(r.v)
FROM (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k FROM numbers(2)) AS l
INNER JOIN (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k, number AS v FROM numbers(4000000)) AS r
USING (k)
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'two keys with one scatter hash, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k FROM numbers(2)) AS l
    INNER JOIN (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k, number AS v FROM numbers(4000000)) AS r
    USING (k)
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

-- With two key columns, or rows that the `ON` filter rejects, the rows without a key can share one scatter hash with each
-- other and with a key. Such a bucket is not split, while rows without a key that differ in another key part still split.
SELECT 'NULL and a constant key part', count(), sum(r.v)
FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, toUInt64(0) AS b, number AS v FROM numbers(1000000)) AS r USING (a, b)
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'NULL and a constant key part, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
    FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, toUInt64(0) AS b, number AS v FROM numbers(1000000)) AS r USING (a, b)
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'one key, rows rejected by the ON filter', count(), sum(r.v)
FROM (SELECT toUInt64(0) AS a) AS l
FULL JOIN (SELECT toUInt64(0) AS a, number AS v FROM numbers(1000000)) AS r ON l.a = r.a AND r.v % 2 = 0
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'one key, rows rejected by the ON filter, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toUInt64(0) AS a) AS l
    FULL JOIN (SELECT toUInt64(0) AS a, number AS v FROM numbers(1000000)) AS r ON l.a = r.a AND r.v % 2 = 0
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'NULL and distinct key parts', count(), sum(r.v)
FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, number AS b, number AS v FROM numbers(1000000)) AS r USING (a, b)
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

SELECT 'NULL and distinct key parts, split', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) > 0 FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
    FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, number AS b, number AS v FROM numbers(1000000)) AS r USING (a, b)
)
WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 1, grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 64;

-- The parallel query loaded a bucket with several streams.
SYSTEM FLUSH LOGS query_log;
SELECT 'parallel layout', ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'grace_null_key_bucket_parallel_load';
