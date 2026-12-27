-- The child plan of `merge()` is optimized more than once, and the shard plans of `ReadFromRemote` were changed every time.

create table t (a UInt64) engine = MergeTree order by a;
insert into t select number from numbers(1000);

create table d_inner as t engine = Distributed(test_cluster_two_shards, currentDatabase(), t);
create table d_outer as t engine = Distributed(test_cluster_two_shards, currentDatabase(), d_inner);

set enable_memory_bound_merging_of_aggregation_results = 1;
set optimize_aggregation_in_order = 1;
set prefer_localhost_replica = 1;

select count(), sum(a), min(c), max(c)
from (select a, count() as c from merge(currentDatabase(), '^d_outer$') group by a)
settings serialize_query_plan = 0;

select count(), sum(a), min(c), max(c)
from (select a, count() as c from merge(currentDatabase(), '^d_outer$') group by a)
settings serialize_query_plan = 1;

drop table d_outer;
drop table d_inner;
drop table t;
