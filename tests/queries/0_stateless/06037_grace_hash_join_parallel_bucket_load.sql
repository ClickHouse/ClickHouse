-- A grace hash join with hash_join_layout = 'parallel' loads a bucket from disk with several streams of the query pipeline at once,
-- also when the bucket splits during that load (four keys hold half of the right rows). The results must match the in-memory hash join.

DROP VIEW IF EXISTS l;
DROP VIEW IF EXISTS r;
CREATE VIEW l AS SELECT number * 3 AS k FROM numbers(100000);
CREATE VIEW r AS SELECT if(number < 200000, number, number % 4) AS k, concat(toString(number), repeat('x', 90)) AS s, number AS n FROM numbers(400000);

-- Any max_bytes_in_join keeps a bucket load on one stream, and tests/config/users.d/limits.yaml sets it to 10G.
SET max_threads = 8, hash_join_layout = 'parallel', join_use_nulls = 0, query_plan_join_swap_table = 0, max_bytes_ratio_before_external_join = 0,
    grace_hash_join_initial_buckets = 2, join_algorithm = 'grace_hash', max_bytes_before_external_join = 24000000, max_bytes_in_join = 0;

SELECT 'inner', count(), sum(cityHash64(l.k, r.s)) FROM l INNER JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_inner';
SELECT 'left', count(), sum(cityHash64(l.k, r.s)) FROM l LEFT JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_left';
SELECT 'right', count(), sum(cityHash64(l.k, r.s)) FROM l RIGHT JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_right';
SELECT 'full', count(), sum(cityHash64(l.k, r.s)) FROM l FULL JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_full';
SELECT 'anti_left', count(), sum(cityHash64(l.k, r.s)) FROM l LEFT ANTI JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_anti_left';

-- The row that ANY and SEMI pick may differ between runs: check that it matches, not which one it is.
SELECT 'semi_left', count(), sum(cityHash64(l.k)), countIf(if(r.n < 200000, r.n = l.k, r.n % 4 = l.k) AND r.s = concat(toString(r.n), repeat('x', 90))), uniqExact(l.k, r.n)
FROM l LEFT SEMI JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_semi_left';
SELECT 'any_left', count(), sum(cityHash64(l.k)), countIf(if(r.n < 200000, r.n = l.k, r.n % 4 = l.k) AND r.s = concat(toString(r.n), repeat('x', 90))), uniqExact(l.k, r.n)
FROM l LEFT ANY JOIN r ON l.k = r.k SETTINGS log_comment = 'parallel_bucket_load_any_left';

-- The streams of the pipeline do the load, so a pipeline of one stream loads every bucket the old way, into a hash table of one part.
SELECT 'one_stream', count(), sum(cityHash64(l.k, r.s)) FROM l INNER JOIN r ON l.k = r.k SETTINGS max_threads = 1, log_comment = 'serial_bucket_load_one_stream';

-- A query that needs only a part of the result: the pipeline finishes before the join has given all its delayed blocks.
SELECT 'limit', count() FROM (SELECT l.k FROM l INNER JOIN r ON l.k = r.k LIMIT 150000);

SYSTEM FLUSH LOGS query_log;
SELECT count(), min(ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0) FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'parallel_bucket_load_%';
SELECT count(), max(ProfileEvents['HashJoinBuiltWithParallelLayout']), min(ProfileEvents['HashJoinBuiltWithSerialLayout'] > 1) FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'serial_bucket_load_one_stream';

-- With hash_join_layout = 'auto', parallel_hash_join_threshold decides for each bucket, from the number of rows written to it.
SELECT 'auto_parallel', count(), sum(cityHash64(l.k, r.s)) FROM l INNER JOIN r ON l.k = r.k
SETTINGS hash_join_layout = 'auto', parallel_hash_join_threshold = 1000, log_comment = 'auto_bucket_load_parallel';
SELECT 'auto_serial', count(), sum(cityHash64(l.k, r.s)) FROM l INNER JOIN r ON l.k = r.k
SETTINGS hash_join_layout = 'auto', parallel_hash_join_threshold = 1000000000, log_comment = 'auto_bucket_load_serial';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['HashJoinBuiltWithParallelLayout'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'auto_bucket_load_%' ORDER BY log_comment;

DROP VIEW l;
DROP VIEW r;
