-- With one key column, all right rows with a `NULL` key go to one bucket, so no split can separate them. Such a bucket
-- is not split, also when several streams load it. A bucket of `NULL` keys and a key of another scatter hash still
-- splits. A split that separates nothing would repeat on every block up to `grace_hash_join_max_buckets`.

SET query_plan_join_swap_table = 0, max_block_size = 65409, join_algorithm = 'grace_hash',
    grace_hash_join_max_buckets = 1024, max_bytes_in_join = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = '16Mi', max_threads = 1, grace_hash_join_initial_buckets = 1;

CREATE VIEW null_rows AS SELECT r.id AS v
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk;
SELECT 'all NULL', count(), sum(v) FROM null_rows;
SELECT 'all NULL, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM null_rows) WHERE explain LIKE '%rehashes%';

SELECT 'all NULL, parallel load', count(), sum(v) FROM null_rows
SETTINGS max_threads = 4, hash_join_layout = 'parallel', grace_hash_join_initial_buckets = 2,
    log_comment = 'grace_null_key_bucket_parallel_load';
SELECT 'all NULL, parallel load, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM null_rows) WHERE explain LIKE '%rehashes%'
SETTINGS max_threads = 4, hash_join_layout = 'parallel', grace_hash_join_initial_buckets = 2;
DROP VIEW null_rows;

CREATE VIEW one_and_null AS SELECT l.nk AS matched, r.id AS v
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk;
SELECT 'one key and NULL keys', count(), sum(v), countIf(matched = 1) FROM one_and_null;
SELECT 'one key and NULL keys, split', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) BETWEEN 1 AND 4
FROM (EXPLAIN ANALYZE SELECT count() FROM one_and_null) WHERE explain LIKE '%rehashes%';
DROP VIEW one_and_null;

-- `UInt64` 3753373677 has the scatter hash of NULL, so no split moves it apart from the NULL rows.
SET grace_hash_join_max_buckets = 64;
CREATE VIEW same_hash AS SELECT r.v AS v
FROM (SELECT toNullable(toUInt64(3753373677)) AS k) AS l
FULL JOIN (SELECT if(number % 2, NULL, toNullable(toUInt64(3753373677))) AS k, number AS v FROM numbers(4000000)) AS r USING (k);
SELECT 'a key with the scatter hash of NULL, and NULL keys', count(), sum(v) FROM same_hash;
SELECT 'a key with the scatter hash of NULL, and NULL keys, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM same_hash) WHERE explain LIKE '%rehashes%';
DROP VIEW same_hash;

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
CREATE VIEW fixed_part AS SELECT r.v AS v
FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, toUInt64(0) AS b, number AS v FROM numbers(1000000)) AS r USING (a, b);
SELECT 'NULL and a constant key part', count(), sum(v) FROM fixed_part;
SELECT 'NULL and a constant key part, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM fixed_part) WHERE explain LIKE '%rehashes%';
DROP VIEW fixed_part;

CREATE VIEW masked_rows AS SELECT r.v AS v
FROM (SELECT toUInt64(0) AS a) AS l
FULL JOIN (SELECT toUInt64(0) AS a, number AS v FROM numbers(1000000)) AS r ON l.a = r.a AND r.v % 2 = 0;
SELECT 'one key, rows rejected by the ON filter', count(), sum(v) FROM masked_rows;
SELECT 'one key, rows rejected by the ON filter, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM masked_rows) WHERE explain LIKE '%rehashes%';
DROP VIEW masked_rows;

CREATE VIEW varying_part AS SELECT r.v AS v
FROM (SELECT toNullable(toUInt64(0)) AS a, toUInt64(0) AS b) AS l
FULL JOIN (SELECT CAST(NULL AS Nullable(UInt64)) AS a, number AS b, number AS v FROM numbers(1000000)) AS r USING (a, b);
SELECT 'NULL and distinct key parts', count(), sum(v) FROM varying_part;
SELECT 'NULL and distinct key parts, split', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) > 0
FROM (EXPLAIN ANALYZE SELECT count() FROM varying_part) WHERE explain LIKE '%rehashes%';
DROP VIEW varying_part;

-- The parallel query loaded a bucket with several streams.
SYSTEM FLUSH LOGS query_log;
SELECT 'parallel layout', ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'grace_null_key_bucket_parallel_load';
