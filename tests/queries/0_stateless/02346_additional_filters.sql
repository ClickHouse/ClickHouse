-- Tags: distributed
-- Disable force_primary_key_reverse_order: tests additional_table_filters on MergeTree, output row order depends on key direction
SET force_primary_key_reverse_order = 0;

drop table if exists table_1;
drop table if exists table_2;
drop table if exists v_numbers;
drop table if exists mv_table;

SET max_rows_to_read = 0;

create table table_1 (x UInt32, y String) engine = MergeTree order by x;
insert into table_1 values (1, 'a'), (2, 'bb'), (3, 'ccc'), (4, 'dddd');

CREATE TABLE distr_table (x UInt32, y String) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), 'table_1');

-- { echoOn }

select * from table_1;
select * from table_1 settings additional_table_filters={'table_1' : 'x != 2'};
select * from table_1 settings additional_table_filters={'table_1' : 'x != 2 and x != 3'};
select x from table_1 settings additional_table_filters={'table_1' : 'x != 2'};
select y from table_1 settings additional_table_filters={'table_1' : 'x != 2'};
select * from table_1 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select * from table_1 prewhere x != 4 settings additional_table_filters={'table_1' : 'x != 2'};
select * from table_1 prewhere x != 4 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 prewhere x != 4 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 prewhere x != 4 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select y from table_1 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select y from table_1 prewhere x != 4 settings additional_table_filters={'table_1' : 'x != 2'};
select y from table_1 prewhere x != 4 where x != 3 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 where x != 2 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 prewhere x != 2 settings additional_table_filters={'table_1' : 'x != 2'};
select x from table_1 prewhere x != 2 where x != 2 settings additional_table_filters={'table_1' : 'x != 2'};

select * from remote('127.0.0.{1,2}', system.one) settings additional_table_filters={'system.one' : 'dummy = 0'};
select * from remote('127.0.0.{1,2}', system.one) settings additional_table_filters={'system.one' : 'dummy != 0'};

select * from distr_table settings additional_table_filters={'distr_table' : 'x = 2'};
select * from distr_table settings additional_table_filters={'distr_table' : 'x != 2 and x != 3'};

select * from system.numbers limit 5;
select * from system.numbers as t limit 5 settings additional_table_filters={'t' : 'number % 2 != 0'};
select * from system.numbers limit 5 settings additional_table_filters={'system.numbers' : 'number != 3'};
select * from system.numbers limit 5 settings additional_table_filters={'system.numbers':'number != 3','table_1':'x!=2'};
select * from (select number from system.numbers limit 5 union all select x from table_1) order by number settings additional_table_filters={'system.numbers':'number != 3','table_1':'x!=2'};
select number, x, y from (select number from system.numbers limit 5) f any left join (select x, y from table_1) s on f.number = s.x order by all settings additional_table_filters={'system.numbers' : 'number != 3', 'table_1' : 'x != 2'};
select b + 1 as c from (select a + 1 as b from (select x + 1 as a from table_1)) settings additional_table_filters={'table_1' : 'x != 2 and x != 3'};
select dummy from system.one SETTINGS additional_table_filters = {'system.one':'dummy in (select number from numbers(2))'};

-- { echoOff }

create view v_numbers as select number + 1 as x from system.numbers limit 5;

-- { echoOn }
select * from v_numbers;
select * from v_numbers settings additional_table_filters={'system.numbers' : 'number != 3'};
select * from v_numbers settings additional_table_filters={'v_numbers' : 'x != 3'};
select * from v_numbers settings additional_table_filters={'system.numbers' : 'number != 3', 'v_numbers' : 'x != 3'};

-- { echoOff }

create table table_2 (x UInt32, y String) engine = MergeTree order by x;
insert into table_2 values (4, 'dddd'), (5, 'eeeee'), (6, 'ffffff'), (7, 'ggggggg');

create materialized view mv_table to table_2 (x UInt32, y String) as select * from table_1;

-- additional filter for inner tables for Materialized View does not work because it does not create internal interpreter
-- probably it is expected
-- { echoOn }
select * from mv_table;
select * from mv_table settings additional_table_filters={'mv_table' : 'x != 5'};
select * from mv_table settings additional_table_filters={'table_1' : 'x != 5'};
select * from mv_table settings additional_table_filters={'table_2' : 'x != 5'};

-- { echoOff }

create table m_table (x UInt32, y String) engine = Merge(currentDatabase(), '^table_');

-- additional filter for inner tables for Merge does not work because it does not create internal interpreter
-- probably it is expected
-- { echoOn }
select * from m_table order by x;
select * from m_table order by x settings additional_table_filters={'table_1' : 'x != 2'};
select * from m_table order by x  settings additional_table_filters={'table_2' : 'x != 5'};
select * from m_table order by x  settings additional_table_filters={'table_1' : 'x != 2', 'table_2' : 'x != 5'};
select * from m_table order by x  settings additional_table_filters={'table_1' : 'x != 4'};
select * from m_table order by x  settings additional_table_filters={'table_2' : 'x != 4'};
select * from m_table order by x  settings additional_table_filters={'table_1' : 'x != 4', 'table_2' : 'x != 4'};
select * from m_table order by x  settings additional_table_filters={'m_table' : 'x != 4'};
select * from m_table order by x  settings additional_table_filters={'m_table' : 'x != 4', 'table_1' : 'x != 2', 'table_2' : 'x != 5'};

-- additional_result_filter

select * from table_1 settings additional_result_filter='x != 2';
select *, x != 2 from table_1 settings additional_result_filter='x != 2';
select * from table_1 where x != 1 settings additional_result_filter='x != 2';
select * from table_1 where x != 1 settings additional_result_filter='x != 2 and x != 3';
select * from table_1 prewhere x != 3 where x != 1 settings additional_result_filter='x != 2';

select * from table_1 limit 3 settings additional_result_filter='x != 2';

select x + 1 from table_1 settings additional_result_filter='`plus(x, 1)` != 2';

select * from (select x + 1 as a, y from table_1 union all select x as a, y from table_1) order by a, y settings additional_result_filter='a = 3';
select * from (select x + 1 as a, y from table_1 union all select x as a, y from table_1) order by a, y settings additional_result_filter='a != 3';

select * from table_1 order by x settings additional_result_filter='x in (select number from numbers(3))';
select count() as c from table_1 settings additional_result_filter='c in (select 4)';
select count() as c from table_1 settings additional_result_filter='c in (select 3)';

-- { echoOff }

drop table if exists atf_merge_outer;
drop table if exists atf_merge;
drop table if exists atf_merge2;
drop table if exists atf_merge_dist;
drop table if exists atf_merge_big;
drop table if exists atf_remote_dist;
drop table if exists atf_remote_dist2;
drop table if exists atf_big_dist;
drop table if exists atf_local;
drop table if exists atf_remote;
drop table if exists atf_big;
drop table if exists atf_merge_phys;
drop table if exists atf_phys_dist;
drop table if exists atf_phys;
drop table if exists atf_local_coin;

create table atf_local (key Int32, value Int32) engine = MergeTree order by key;
create table atf_remote (key Int32, value Int32) engine = MergeTree order by key;
insert into atf_local values (1, 10), (2, 20);
insert into atf_remote values (5, 50), (6, 60);
create table atf_remote_dist as atf_remote engine = Distributed(test_shard_localhost, currentDatabase(), atf_remote);
create table atf_remote_dist2 as atf_remote engine = Distributed(test_cluster_two_shards, currentDatabase(), atf_remote);
create table atf_merge as atf_local engine = Merge(currentDatabase(), '^(atf_local|atf_remote_dist)$');
create table atf_merge2 as atf_local engine = Merge(currentDatabase(), '^(atf_local|atf_remote_dist2)$');
create table atf_merge_dist as atf_local engine = Merge(currentDatabase(), '^atf_remote_dist2$');
create table atf_merge_outer as atf_local engine = Merge(currentDatabase(), '^atf_merge$');

-- additional_table_filters of a Merge table applies to all its tables, also next to a Distributed one
-- { echoOn }
select key, value from atf_merge order by key settings additional_table_filters = {'atf_merge' : 'value >= 20'};
select value >= 20, count() from atf_merge group by 1 order by 1 settings additional_table_filters = {'atf_merge' : 'value >= 20'};
select key, value from atf_merge order by key settings additional_table_filters = {'atf_merge' : 'value >= 20', 'atf_local' : 'value < 20'};
select count() from atf_merge2 settings additional_table_filters = {'atf_merge2' : 'value >= 20'};
select count() from merge(currentDatabase(), '^(atf_local|atf_remote_dist)$') as m settings additional_table_filters = {'m' : 'value >= 20'};
select count() from atf_merge_outer settings additional_table_filters = {'atf_merge_outer' : 'value >= 20'};
select count() from atf_merge_dist settings additional_table_filters = {'atf_merge_dist' : 'value >= 55'};
select count() > 0 from (explain select count() from atf_merge_dist settings additional_table_filters = {'atf_merge_dist' : 'value >= 20'}) where explain ilike '%MergingAggregated%';

-- { echoOff }

create table atf_big (key Int32, value Int32, coin UInt8 alias rand64() % 2, tup Tuple(b UInt8), `tup.b` UInt8 alias rand64() % 2) engine = MergeTree order by key;
insert into atf_big (key, value) select number, number from numbers(100000);
create table atf_big_dist as atf_big engine = Distributed(test_shard_localhost, currentDatabase(), atf_big);
create table atf_merge_big as atf_big engine = Merge(currentDatabase(), '^(atf_local|atf_big_dist)$');

-- the filter is applied once: a non-deterministic filter keeps about half of the rows
-- { echoOn }
select count() between 45000 and 55000 from atf_merge_big settings additional_table_filters = {'atf_merge_big' : 'rand64() % 2 = 0'};
select count() between 45000 and 55000 from atf_merge_big array join [1] as one settings additional_table_filters = {'atf_merge_big' : 'rand64() % 2 = 0'};
select count() between 45000 and 55000 from atf_merge_big settings additional_table_filters = {'atf_merge_big' : 'coin = 0'};
select count() between 45000 and 55000 from atf_merge_big settings additional_table_filters = {'atf_merge_big' : '`tup.b` = 0'};
select count() between 45000 and 55000 from atf_merge_big settings additional_table_filters = {'atf_merge_big' : 'arrayReduce(\'groupArraySample(1)\', [0, 1])[1] = 0'};

-- { echoOff }

create table atf_local_coin (key Int32, value Int32, coin UInt8) engine = MergeTree order by key;
insert into atf_local_coin values (1, 10, 1);
create table atf_phys as atf_local_coin;
insert into atf_phys select number, number, number % 2 from numbers(100000);
create table atf_phys_dist (key Int32, value Int32, coin UInt8 alias rand64() % 2) engine = Distributed(test_shard_localhost, currentDatabase(), atf_phys);
create table atf_merge_phys as atf_local_coin engine = Merge(currentDatabase(), '^(atf_local_coin|atf_phys_dist)$');

-- also when only the underlying table declares the ALIAS column
-- { echoOn }
select count() between 45000 and 55000 from atf_merge_phys settings additional_table_filters = {'atf_merge_phys' : 'coin = 0'};
