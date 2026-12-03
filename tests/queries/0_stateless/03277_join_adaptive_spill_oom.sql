-- Tags: no-asan, no-tsan
create table adaptive_spill_03277_1 (`k` String, `x` String ) Engine=Memory;
create table adaptive_spill_03277_2 (`k` String, `x` String ) Engine=Memory;
create table adaptive_spill_03277_3 (`k` String, `x` String ) Engine=Memory;

insert into adaptive_spill_03277_1 select cast(rand() as String) as k, cast(rand() as String) as x from numbers(1000000);
insert into adaptive_spill_03277_2 select cast(rand() as String) as k, cast(rand() as String) as x from numbers(1000000);
insert into adaptive_spill_03277_3 select cast(rand() as String) as k, cast(rand() as String) as x from numbers(1000000);

set max_threads=1;
set join_algorithm='grace_hash';
set max_memory_usage=314572800;
set enable_parallel_replicas=0; -- parallel replicas distribute data across nodes, reducing per-node memory
set grace_hash_join_initial_buckets=1; -- more initial buckets split the right side, reducing per-bucket memory
set collect_hash_table_stats_during_joins=0;
-- don't limit the memory usage for join
set max_bytes_in_join=0;
-- keep the join's own spill threshold out of reach, so that only the memory limit can make it spill
set max_bytes_before_external_join='100Gi';
set max_bytes_ratio_before_external_join=0;
-- 05458 runs these queries with packed keys.
set enable_packed_string_keys_in_hash_join = 0;

-- The join order and side under which the scheduler spills here.
set query_plan_optimize_join_order_randomize = 0;
set query_plan_join_swap_table = 'auto';

-- A join sizes its tables for all its keys at once, so it fits under the memory limit by itself.
set enable_adaptive_memory_spill_scheduler=false;
select t1.k, t2.x, t3.x from adaptive_spill_03277_1 as t1 left join adaptive_spill_03277_2 as t2 on t1.k = t2.k left join adaptive_spill_03277_3 as t3 on t1.k = t3.k Format Null
settings log_comment = '03277_no_scheduler';

set enable_adaptive_memory_spill_scheduler=true;
select t1.k, t2.x, t3.x from adaptive_spill_03277_1 as t1 left join adaptive_spill_03277_2 as t2 on t1.k = t2.k left join adaptive_spill_03277_3 as t3 on t1.k = t3.k Format Null
settings log_comment = '03277_scheduler';

-- One bucket and a threshold out of reach: rows on disk mean a split, and a join that fits splits only when the scheduler
-- asks. Count bytes, not files: every bucket creates its two temporary files up front, empty or not.
system flush logs query_log;
select log_comment, ProfileEvents['ExternalJoinUncompressedBytes'] > 0 from system.query_log
where current_database = currentDatabase() and log_comment in ('03277_no_scheduler', '03277_scheduler')
    and type = 'QueryFinish' and event_date >= yesterday()
order by log_comment;

drop table if exists adaptive_spill_03277_1;
drop table if exists adaptive_spill_03277_2;
drop table if exists adaptive_spill_03277_3;
