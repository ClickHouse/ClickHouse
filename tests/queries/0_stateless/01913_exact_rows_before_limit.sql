-- Tags: no-parallel, no-random-merge-tree-settings

drop table if exists test_rows_compact_part;
create table test_rows_compact_part(f1 int,f2 int)  engine=MergeTree partition by f1 order by f2 settings min_bytes_for_wide_part=10485760;
insert into test_rows_compact_part select  0,arrayJoin(range(10000)) ;
insert into test_rows_compact_part select  1,arrayJoin(range(10000));
-- Without `exact_rows_before_limit` the value is the rows that were read before the limit was reached, which with parallel
-- replicas depends on how many of them sent a row by then: one replica reads here.
select 0 from test_rows_compact_part limit 1 FORMAT JSONCompact settings exact_rows_before_limit = 0,output_format_write_statistics = 0, enable_parallel_replicas = 0;
-- With parallel replicas the exact value misses the rows read by the local replica on this branch
-- (https://github.com/ClickHouse/ClickHouse/issues/113279, fixed since 26.11), so it is checked without them too.
select 0 from test_rows_compact_part limit 1 FORMAT JSONCompact settings exact_rows_before_limit = 1, output_format_write_statistics = 0, enable_parallel_replicas = 0;
drop table if exists test_rows_compact_part;


drop table if exists test_rows_wide_part;
create table test_rows_wide_part(f1 int,f2 int)  engine=MergeTree partition by f1 order by f2 settings min_bytes_for_wide_part=0;
insert into test_rows_wide_part select  0,arrayJoin(range(10000)) ;
insert into test_rows_wide_part select  1,arrayJoin(range(10000));
select 0 from test_rows_wide_part limit 1 FORMAT JSONCompact settings exact_rows_before_limit = 0,output_format_write_statistics = 0, enable_parallel_replicas = 0;
select 0 from test_rows_wide_part limit 1 FORMAT JSONCompact settings exact_rows_before_limit = 1, output_format_write_statistics = 0, enable_parallel_replicas = 0;
drop table if exists test_rows_compact_part;