-- Tags: no-random-settings
-- Tag no-random-settings: the sizes below are chosen so that the bucket has to be split, and settings that change the size of a block
-- or of the hash table would move them.
-- A bucket of a grace hash join that holds one key and rows without a key (a key part is NULL) can still be split, also when
-- several streams of the query pipeline load the bucket from disk at once (`hash_join_layout = 'parallel'`).
--
-- The second of the two buckets gets half of the rows with a NULL key part (about 17 MiB), which are added without a split
-- while the bucket is below half of the threshold, and then the rows of the key (1, 1) (about 23 MiB), which alone stay
-- below it. The bucket has to be split.

-- Any `max_bytes_in_join` keeps the load of a bucket on one stream, and `tests/config/users.d/limits.yaml` sets it.
SET query_plan_join_swap_table = 0, max_threads = 2, max_block_size = 65409, max_memory_usage = '400Mi', max_rows_to_read = 0,
    join_algorithm = 'grace_hash', hash_join_layout = 'parallel', max_bytes_in_join = 0, grace_hash_join_initial_buckets = 2,
    grace_hash_join_max_buckets = 1024, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '64Mi';

SELECT count(), sum(l.id), sum(r.id) FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, if(number < 2000000, number, 1) AS id FROM numbers(2650000)) AS r
ON l.nk = r.nk AND l.id = r.id
SETTINGS log_comment = 'parallel_bucket_load_rows_without_keys';

SELECT toFloat64(extract(explain, 'rehashes ([0-9.]+)')) > 0 FROM
(
    EXPLAIN ANALYZE
    SELECT count() FROM (SELECT number AS nk, number AS id FROM numbers(10)) AS l
    RIGHT JOIN (SELECT if(number < 2000000, NULL, toNullable(toUInt64(1))) AS nk, if(number < 2000000, number, 1) AS id FROM numbers(2650000)) AS r
    ON l.nk = r.nk AND l.id = r.id
)
WHERE explain LIKE '%rehashes%'
SETTINGS log_comment = 'parallel_bucket_load_rows_without_keys';

-- Both queries loaded a bucket with several streams.
SYSTEM FLUSH LOGS query_log;
SELECT count(), min(ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0) FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'parallel_bucket_load_rows_without_keys';
