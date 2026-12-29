-- Tags: no-parallel-replicas, no-object-storage, no-random-detach, no-darwin
-- no-random-detach: test checks profile events
-- no-darwin: the test asserts on ProfileEvents['OSReadBytes'], which is populated via Linux taskstats only.

set min_bytes_to_use_direct_io = 0;

drop table if exists 03595_data;

-- min_bytes_for_full_part_storage=0 forces full storage: a packed part is read from a single
-- data.packed archive, bypassing the per-file pread_threadpool/O_DIRECT path this test checks.
create table 03595_data (key UInt32, val String) engine = MergeTree order by key
settings min_bytes_for_full_part_storage = 0
as
select number, 'val-' || number from numbers(100000);

select * from 03595_data
format Null
settings
    local_filesystem_read_method = 'pread_threadpool',
    min_bytes_to_use_direct_io = 1,
    log_query_threads = 1,
    use_uncompressed_cache = 0,
    use_columns_cache = 0;

-- If previous query was running w/o O_DIRECT (due to some bug) it may fill pagecache,
-- and then subsequent query will read from cache (if it will ignore O_DIRECT flag as well) with RWF_NOWAIT,
-- so let's make sure that this is not the case.
-- `use_columns_cache = 0` is needed for the same reason as `use_uncompressed_cache = 0`: the columns
-- cache would serve the repeated read from the deserialized columns of the first one, so the second
-- query would not issue any read syscall and `OSReadBytes` would stay at zero for its threads.
select * from 03595_data
format Null
settings
    local_filesystem_read_method = 'pread_threadpool',
    min_bytes_to_use_direct_io = 1,
    log_query_threads = 1,
    use_uncompressed_cache = 0,
    use_columns_cache = 0;

system flush logs query_log, query_thread_log;

with queries as (
    select query_id, row_number() over(order by event_time_microseconds) as ordinal
    from system.query_log
    where event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
     and current_database = currentDatabase()
     and query_kind = 'Select'
     and Settings['min_bytes_to_use_direct_io'] = '1'
)
-- The threads doing the reads depend on randomized settings: without a prefetch the data is read
-- synchronously by the query threads (`QueryPullPipeEx` or `QueryPipelineEx`), prefetches go to
-- `ThreadPoolRead`, and the marks are read by `LoadMarksThread` unless they are already cached.
-- So only check that every query read from the disk, which it cannot avoid with O_DIRECT.
select queries.ordinal, sum(ProfileEvents['OSReadBytes']) > 0 as disk_reading
from system.query_thread_log qtl
    join queries
        on queries.query_id = qtl.query_id
where qtl.event_date >= yesterday() AND qtl.event_time >= now() - 600 AND current_database = currentDatabase()
  and query_id in (select query_id from queries)
  and ProfileEvents['OSReadBytes'] > 0
group by 1
order by 1;

drop table 03595_data;
