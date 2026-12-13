-- Covers the MergingAggregated branch of QueryPlanOptimizations::enableMemoryBoundMerging. When a
-- Distributed table reads from another Distributed table, the local child of the top Union is a
-- MergingAggregated step and not an Aggregating step, so aggregation in order is not enforced and
-- the shard steps get an order only when the shard query is shipped as a serialized query plan.
--
-- Expected behaviour: the setting description of enable_memory_bound_merging_of_aggregation_results
-- ("the remote servers send the partial results sorted by these keys, and the initiator merges them
-- in order") -- the merge strategy changes, the aggregate must not. Per
-- docs/reference/engines/table-engines/special/distributed.mdx, "SELECT queries are sent to all
-- shards", and both shards of test_cluster_two_shards point at the same table, so each row is
-- counted twice; with two nested Distributed tables, four times.
--
-- The fixture is built so that the initiator merges in many batches, not one: 20000 distinct keys
-- with group_by_two_level_threshold = 1000 make FinishAggregatingInOrderAlgorithm flush many times,
-- and each flush is merged on its own (MergingAggregatedBucketTransform is an ISimpleTransform: one
-- ChunksToMerge in, one block out, one Aggregator::mergeBlocks call). A key whose partial states
-- straddled two flushes -- which is what a missing order on the shard steps produces -- would come
-- out as two rows with partial counts, so count() would exceed 20000 and min(c) would drop below 4.
-- The number of result blocks is asserted, so the test cannot silently degrade to a single batch.

drop table if exists d_outer;
drop table if exists d_inner;
drop table if exists t;

create table t (a UInt64) engine = MergeTree order by a;
insert into t select number from numbers(20000);

create table d_inner as t engine = Distributed(test_cluster_two_shards, currentDatabase(), t);
create table d_outer as t engine = Distributed(test_cluster_two_shards, currentDatabase(), d_inner);

set enable_memory_bound_merging_of_aggregation_results = 1;
set optimize_aggregation_in_order = 1;
set optimize_read_in_order = 1;
set prefer_localhost_replica = 1;
set read_in_order_two_level_merge_threshold = 1000;
set distributed_aggregation_memory_efficient = 1;
set distributed_group_by_no_merge = 0;
set enable_parallel_replicas = 0;
set max_threads = 4;
set max_block_size = 500;
set aggregation_in_order_max_block_bytes = 1048576;
set group_by_two_level_threshold = 1000;
set group_by_two_level_threshold_bytes = 100000;

-- 20000 keys, one row each, read through two nested two-shard clusters: 4 rows per key.
-- 20000 groups, keys 0..19999 (sum 199990000), every group complete with its 4 rows.
select count(), sum(a), min(c), max(c)
from (select a, count() as c from d_outer group by a)
settings serialize_query_plan = 0;

-- Same, and with the shard plan serialized the shard steps carry the order, so the result arrives
-- in more than one block: more than one independent merge batch over the same 20000 groups.
select uniqExact(bn) > 1, count(), sum(a), min(c), max(c)
from (select a, count() as c, blockNumber() as bn from d_outer group by a)
settings serialize_query_plan = 1;

select a, count() from d_outer group by a order by a limit 3 settings serialize_query_plan = 0;
select a, count() from d_outer group by a order by a limit 3 settings serialize_query_plan = 1;

drop table d_outer;
drop table d_inner;
drop table t;
