-- Tags: no-parallel, no-replicated-database, no-random-detach
-- Tag no-parallel: due to attaching to system.query_log
-- Tag no-replicated-database: Replicated database will has extra queries
-- Tag no-random-detach: the test checks the queries in `system.query_log`, and the internal `ATTACH TABLE` queries
--   are logged there
-- Disable force_primary_key_reverse_order: tests materialized views with system logs, output depends on key direction
SET force_primary_key_reverse_order = 0;

-- Attach MV to system.query_log and check that writing query_log will not fail

set log_queries=1;

drop table if exists log_proxy_02572;
drop table if exists push_to_logs_proxy_mv_02572;

-- create log tables
system flush logs query_log;
create table log_proxy_02572 as system.query_log engine=Distributed('test_shard_localhost', currentDatabase(), 'receiver_02572');
create materialized view push_to_logs_proxy_mv_02572 to log_proxy_02572 as select * from system.query_log;

select 1 format Null;
system flush logs query_log;
system flush logs query_log;

drop table log_proxy_02572;
drop table push_to_logs_proxy_mv_02572;

set log_queries=0;

system flush logs query_log;
-- lower() to pass through clickhouse-test "exception" check
select replaceAll(query, '\n', '\\n'), lower(type::String), errorCodeToName(exception_code)
    from system.query_log
    where event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    -- `script_query_number` is the client's statement counter, the same on a statement's `QueryStart` and `QueryFinish` rows.
    order by script_query_number, type
    format CSV;
