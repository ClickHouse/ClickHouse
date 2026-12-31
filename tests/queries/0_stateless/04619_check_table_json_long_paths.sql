-- Test for issue #100153: `CHECK TABLE` reported healthy parts as broken for `JSON`
-- columns with paths longer than the filesystem name limit, because probing the raw
-- substream file name threw `File name too long` before the hashed name was tried.

set enable_json_type = 1;

-- A local full part checked with buffered reads (`check_part_use_direct_io = 0`) resolves
-- each substream through `DiskLocal::existsFile`, which probes the overlong raw name first.
-- The direct I/O path resolves streams from a directory listing and never reaches that probe.
drop table if exists t_04619;
create table t_04619 (j JSON) engine = MergeTree order by tuple()
    settings min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, replace_long_file_name_to_hash = 1,
    check_part_use_direct_io = 0;

insert into t_04619 select toJSONString(map(repeat('a', 300), 42));

select 'check result';
check table t_04619 settings check_query_single_value_result = 1;

drop table t_04619;

-- The same layout checked with direct I/O.
drop table if exists t_04619_direct;
create table t_04619_direct (j JSON) engine = MergeTree order by tuple()
    settings min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, replace_long_file_name_to_hash = 1,
    check_part_use_direct_io = 1;

insert into t_04619_direct select toJSONString(map(repeat('a', 300), 42));

select 'check result direct';
check table t_04619_direct settings check_query_single_value_result = 1;

drop table t_04619_direct;

-- A packed part stores substreams as virtual files inside one archive, so a long raw name
-- without hashing is valid there even on a local disk.
drop table if exists t_04619_packed;
create table t_04619_packed (j JSON) engine = MergeTree order by tuple()
    settings min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 1073741824, replace_long_file_name_to_hash = 0;

insert into t_04619_packed select toJSONString(map(repeat('a', 300), 42));

select 'check result packed';
check table t_04619_packed settings check_query_single_value_result = 1;

drop table t_04619_packed;
