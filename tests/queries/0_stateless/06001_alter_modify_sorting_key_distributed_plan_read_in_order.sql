-- Tags: no-parallel, no-fasttest, no-shared-merge-tree
-- no-parallel, no-fasttest: a fail point that changes every distributed plan with a read in order
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A distributed plan passes a read in order as the length of a prefix of the sorting key, and the server that gets the plan
-- applies it to the sorting key that its table has. ALTER TABLE ... MODIFY ORDER BY changes the sorting key, and the servers
-- apply the change one after another, so the prefix itself is passed as well: a server whose table has another sorting key
-- refuses the plan instead of giving the rows in another order.
-- The same for a read with FINAL: its buckets are ranges of the primary key, and the rows of a bucket are merged
-- by the sorting key, so the keys are passed with the plan, and a server whose table has other keys refuses it.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_dist_plan;

-- Three parts with interleaved ranges of both columns, so an ordered result needs a merge across the parts.
CREATE TABLE t_modify_key_dist_plan (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, merge_parts_with_previous_sorting_key = 0;
SYSTEM STOP MERGES t_modify_key_dist_plan;
INSERT INTO t_modify_key_dist_plan SELECT number * 3, 90000 - number * 3 FROM numbers(30000);
INSERT INTO t_modify_key_dist_plan SELECT number * 3 + 1, 90000 - number * 3 - 1 FROM numbers(30000);
INSERT INTO t_modify_key_dist_plan SELECT number * 3 + 2, 90000 - number * 3 - 2 FROM numbers(30000);

SET max_rows_to_group_by = 0;
SET distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3;
SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, distributed_plan_fallback_to_local_execution = 0;
SET automatic_parallel_replicas_mode = 0;
SET optimize_read_in_order = 1, read_in_order_use_virtual_row = 0;
SET distributed_plan_read_in_order = 1;

SELECT '-- the prefix of the sorting key is passed with the plan';
SELECT k FROM t_modify_key_dist_plan ORDER BY k LIMIT 5;
SELECT k FROM t_modify_key_dist_plan ORDER BY k DESC LIMIT 5;

SELECT '-- a plan that was built for another sorting key is refused';
SYSTEM ENABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;
SELECT k FROM t_modify_key_dist_plan ORDER BY k LIMIT 5; -- { serverError METADATA_MISMATCH }
SYSTEM DISABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;
SELECT k FROM t_modify_key_dist_plan ORDER BY k LIMIT 5;

SELECT '-- after the sorting key is changed, the parts with the previous one are read in the order of the new one';
ALTER TABLE t_modify_key_dist_plan MODIFY ORDER BY v;
INSERT INTO t_modify_key_dist_plan SELECT 90000 + number, 90001 + number FROM numbers(10);
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_dist_plan' AND active GROUP BY ALL ORDER BY ALL
SETTINGS make_distributed_plan = 0;
SELECT v FROM t_modify_key_dist_plan ORDER BY v LIMIT 5;
SELECT v FROM t_modify_key_dist_plan ORDER BY v DESC LIMIT 5;
SELECT sum(v), count() FROM (SELECT v FROM t_modify_key_dist_plan ORDER BY v LIMIT 1000);
SELECT k FROM t_modify_key_dist_plan ORDER BY k LIMIT 5;

SYSTEM ENABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;
SELECT v FROM t_modify_key_dist_plan ORDER BY v LIMIT 5; -- { serverError METADATA_MISMATCH }
SYSTEM DISABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;

DROP TABLE t_modify_key_dist_plan;

SELECT '-- a read with FINAL is split into buckets by the primary key, and the keys are passed with the plan';
DROP TABLE IF EXISTS t_modify_key_dist_plan_final;

-- Two parts with the same keys and different versions.
CREATE TABLE t_modify_key_dist_plan_final (pk UInt64, version UInt64, val String) ENGINE = ReplacingMergeTree(version) ORDER BY pk;
SYSTEM STOP MERGES t_modify_key_dist_plan_final;
INSERT INTO t_modify_key_dist_plan_final SELECT number, 1, 'old' FROM numbers(100000);
INSERT INTO t_modify_key_dist_plan_final SELECT number, 2, 'new' FROM numbers(100000);

SELECT count(), sum(version), uniqExact(pk) FROM t_modify_key_dist_plan_final FINAL;

SELECT '-- a plan with FINAL that was built for other keys is refused';
SYSTEM ENABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;
SELECT count(), sum(version), uniqExact(pk) FROM t_modify_key_dist_plan_final FINAL; -- { serverError METADATA_MISMATCH }
SYSTEM DISABLE FAILPOINT distributed_plan_read_in_order_with_another_sorting_key;
SELECT count(), sum(version), uniqExact(pk) FROM t_modify_key_dist_plan_final FINAL;

DROP TABLE t_modify_key_dist_plan_final;
