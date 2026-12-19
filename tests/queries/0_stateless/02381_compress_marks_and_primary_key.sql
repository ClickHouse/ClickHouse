-- Tags: no-random-merge-tree-settings
-- add_minmax_index_for_numeric_columns=0: Different sizes

SET optimize_trivial_insert_select = 1;

drop table if exists test_02381;
create table test_02381(a UInt64, b UInt64) ENGINE = MergeTree order by (a, b) SETTINGS compress_marks = false, compress_primary_key = false, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'basic', auto_statistics_types = '', add_minmax_index_for_numeric_columns=0;
insert into test_02381 select number, number * 10 from system.numbers limit 1000000;

drop table if exists test_02381_compress;
create table test_02381_compress(a UInt64, b UInt64) ENGINE = MergeTree order by (a, b)
    SETTINGS compress_marks = true, compress_primary_key = true, marks_compression_codec = 'ZSTD(3)', primary_key_compression_codec = 'ZSTD(3)', marks_compress_block_size = 65536, primary_key_compress_block_size = 65536, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'basic', auto_statistics_types = '', add_minmax_index_for_numeric_columns=0;
insert into test_02381_compress select number, number * 10 from system.numbers limit 1000000;

select * from test_02381_compress where a = 1000 limit 1;
optimize table test_02381_compress final;
select * from test_02381_compress where a = 1000 limit 1;

-- Compare the sizes on disk. The tables hold the same data, so the compressed marks are several times smaller,
-- and the rest of the part is smaller as well, because the primary key is compressed.
-- The exact sizes are not checked, because they depend on the versions of the compression libraries.
select
    sumIf(rows, table = 'test_02381') as rows_plain,
    sumIf(rows, table = 'test_02381_compress') as rows_compressed,
    3 * sumIf(marks_bytes, table = 'test_02381_compress') < sumIf(marks_bytes, table = 'test_02381') as marks_are_smaller,
    sumIf(bytes_on_disk - marks_bytes, table = 'test_02381_compress') < sumIf(bytes_on_disk - marks_bytes, table = 'test_02381') as primary_key_is_smaller
from system.parts_columns where active and database = currentDatabase() and table like 'test_02381%';

-- Switch to compressed and uncompressed
-- Test wide part
alter table test_02381 modify setting compress_marks=true, compress_primary_key=true;
insert into test_02381 select number, number * 10 from system.numbers limit 1000000;

alter table test_02381_compress modify setting compress_marks=false, compress_primary_key=false;
insert into test_02381_compress select number, number * 10 from system.numbers limit 1000000;

select * from test_02381_compress where a = 10000 limit 1;
optimize table test_02381_compress final;
select * from test_02381_compress where a = 10000 limit 1;

select * from test_02381 where a = 10000 limit 1;
optimize table test_02381 final;
select * from test_02381 where a = 10000 limit 1;

-- The tables have swapped the settings: now `test_02381` is the one with the compressed marks and primary key.
select
    sumIf(rows, table = 'test_02381') as rows_compressed,
    sumIf(rows, table = 'test_02381_compress') as rows_plain,
    3 * sumIf(marks_bytes, table = 'test_02381') < sumIf(marks_bytes, table = 'test_02381_compress') as marks_are_smaller,
    sumIf(bytes_on_disk - marks_bytes, table = 'test_02381') < sumIf(bytes_on_disk - marks_bytes, table = 'test_02381_compress') as primary_key_is_smaller
from system.parts_columns where active and database = currentDatabase() and table like 'test_02381%';

drop table if exists test_02381;
drop table if exists test_02381_compress;

-- Test compact part
drop table if exists test_02381_compact;
create table test_02381_compact (a UInt64, b String) ENGINE = MergeTree order by (a, b) SETTINGS auto_statistics_types = '';

insert into test_02381_compact values (1, 'Hello');
alter table test_02381_compact modify setting compress_marks = true, compress_primary_key = true;
insert into test_02381_compact values (2, 'World');

select * from test_02381_compact order by a;
optimize table test_02381_compact final;
select * from test_02381_compact order by a;

drop table if exists test_02381_compact;
