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
-- The default join algorithm switches to a grace hash join when it spills.
SELECT 'all NULL, default algorithm', count(), sum(v) FROM null_rows
SETTINGS join_algorithm = DEFAULT, log_comment = 'grace_null_key_bucket_default_algorithm';
DROP VIEW null_rows;

CREATE VIEW one_and_null AS SELECT l.nk AS matched, r.id AS v
FROM (SELECT toNullable(number) AS nk FROM numbers(10)) AS l
RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk;
SELECT 'one key and NULL keys', count(), sum(v), countIf(matched = 1) FROM one_and_null;
SELECT 'one key and NULL keys, split', toFloat64(extract(explain, 'rehashes ([0-9.]+)')) BETWEEN 1 AND 4
FROM (EXPLAIN ANALYZE SELECT count() FROM one_and_null) WHERE explain LIKE '%rehashes%';
DROP VIEW one_and_null;

-- With four buckets at most, each of them also holds many keys. After two splits no other split is allowed, so the join
-- keeps the buckets as they are.
CREATE VIEW keys_and_null AS SELECT l.nk AS matched, r.id AS v
FROM (SELECT toNullable(number) AS nk FROM numbers(1000)) AS l
RIGHT JOIN (SELECT if(number % 2, NULL, toNullable(number)) AS nk, number AS id FROM numbers(4000000)) AS r ON l.nk = r.nk;
SELECT 'many keys and NULL keys', count(), sum(v), countIf(matched = v) FROM keys_and_null SETTINGS grace_hash_join_max_buckets = 4;
SELECT 'many keys and NULL keys, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM keys_and_null) WHERE explain LIKE '%rehashes%' SETTINGS grace_hash_join_max_buckets = 4;
DROP VIEW keys_and_null;

-- `UInt64` 17092401795654553301 and 14392628833942398689 have one scatter hash, so no split moves them apart.
CREATE VIEW two_keys AS SELECT r.v AS v
FROM (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k FROM numbers(2)) AS l
INNER JOIN (SELECT if(number % 2, toUInt64(17092401795654553301), toUInt64(14392628833942398689)) AS k, number AS v FROM numbers(4000000)) AS r
USING (k);
SELECT 'two keys with one scatter hash', count(), sum(v) FROM two_keys;
SELECT 'two keys with one scatter hash, rehashes', toFloat64(extract(explain, 'rehashes ([0-9.]+)'))
FROM (EXPLAIN ANALYZE SELECT count() FROM two_keys) WHERE explain LIKE '%rehashes%';
DROP VIEW two_keys;

-- No bucket fits under this threshold. The join splits up to the maximum number of buckets and goes on.
SELECT 'threshold of one byte', count() FROM numbers(10000) AS l INNER JOIN numbers(10000) AS r ON l.number = r.number
SETTINGS max_bytes_before_external_join = 1, grace_hash_join_max_buckets = 4;

-- The parallel query loaded a bucket with several streams.
SYSTEM FLUSH LOGS query_log;
SELECT 'parallel layout', ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'grace_null_key_bucket_parallel_load';
SELECT 'switched to grace hash', ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'grace_null_key_bucket_default_algorithm';
