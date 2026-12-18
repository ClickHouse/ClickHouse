-- While no bucket has split, a grace hash join does not scatter the blocks that it reads back from the file of a bucket:
-- every row in that file belongs to the bucket. Here a bucket splits in the middle of its load, read by one stream and by
-- several streams. No right row may be lost or joined twice, so the results must match those of the in-memory hash join.
--
-- With two buckets, keys 0 and 1 both go to bucket 1, which splits into buckets 1 and 3 (key 0 stays, key 1 moves).
-- Bucket 0 gets only light keys, so it does not split while the right side arrives. Bucket 1 splits once, while it is
-- loaded: its 201000 rows do not fit under the threshold, and the 100000 rows of one key do.

DROP VIEW IF EXISTS l;
DROP VIEW IF EXISTS r;
CREATE VIEW l AS SELECT number AS k FROM numbers(1000);
CREATE VIEW r AS SELECT if(number < 2000, number + 2, number % 2) AS k, number AS v, concat(toString(number), repeat('x', 90)) AS s
FROM numbers(202000);

-- Any `max_bytes_in_join` keeps a bucket load on one stream, and `tests/config/users.d/limits.yaml` sets it to 10G.
SET max_threads = 8, max_block_size = 8192, join_use_nulls = 0, query_plan_join_swap_table = 0, max_bytes_in_join = 0,
    grace_hash_join_initial_buckets = 2, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 25000000;

SELECT 'inner', 'hash', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l INNER JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0;
SELECT 'inner', 'grace serial', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l INNER JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', log_comment = 'split_during_load_inner_serial';
SELECT 'inner', 'grace parallel', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l INNER JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'parallel', log_comment = 'split_during_load_inner_parallel';

SELECT 'right', 'hash', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l RIGHT JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0;
SELECT 'right', 'grace serial', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l RIGHT JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'serial', log_comment = 'split_during_load_right_serial';
SELECT 'right', 'grace parallel', count(), sum(r.v), uniqExact(r.s), sum(l.k) FROM l RIGHT JOIN r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', hash_join_layout = 'parallel', log_comment = 'split_during_load_right_parallel';

-- Bucket 1 splits once, during its load: buckets 0, 1 and 3 are built, and bucket 2 stays empty. Bucket 0 is built as
-- one part while the right side arrives.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['HashJoinBuiltWithSerialLayout'] + ProfileEvents['HashJoinBuiltWithParallelLayout'],
    ProfileEvents['HashJoinBuiltWithParallelLayout']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'split_during_load_%'
ORDER BY log_comment;

DROP VIEW l;
DROP VIEW r;
