drop table if exists data_r1;
drop table if exists data_r2;
create table data_r1 (key Int) engine=ReplicatedMergeTree('/tables/{database}', 'r1') order by tuple();
create table data_r2 engine=ReplicatedMergeTree('/tables/{database}', 'r2') order by tuple();
show create data_r2 format LineAsString;

-- The other attributes of the columns are kept when the replica is loaded again.
set enable_subcolumn_codecs = 1;
drop table if exists attrs_r1;
drop table if exists attrs_r2;
create table attrs_r1
(
    key Int,
    d DateTime,
    s String COMMENT 'payload' CODEC(ZSTD(5)),
    t String TTL d + interval 1 day,
    n UInt64 STATISTICS(tdigest),
    lc LowCardinality(Nullable(String)) CODEC(ZSTD(1)),
    w String SETTINGS (min_compress_block_size = 16777216),
    tp Tuple(a UInt64, b String),
    e String EPHEMERAL,
    m String DEFAULT e,
    CODEC tp.a (ZSTD(3))
) engine=ReplicatedMergeTree('/tables/{database}_attrs', 'r1') order by key;
create table attrs_r2 engine=ReplicatedMergeTree('/tables/{database}_attrs', 'r2') order by key;
detach table attrs_r2;
attach table attrs_r2;
select is_readonly from system.replicas where database = currentDatabase() and table = 'attrs_r2';
select name, compression_codec, comment from system.columns where database = currentDatabase() and table = 'attrs_r2' and (compression_codec != '' or comment != '') order by position;
insert into attrs_r2 (key, d, s, e) settings insert_keeper_max_retries = 0, insert_keeper_fault_injection_probability = 0, async_insert = 0 values (1, '2100-01-01 00:00:00', 'a', 'b');
select key, s, m from attrs_r2;
