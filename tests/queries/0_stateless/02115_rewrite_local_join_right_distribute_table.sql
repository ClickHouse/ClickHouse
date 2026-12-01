-- Tags: global, no-parallel, no-random-detach
-- no-random-detach: test uses Distributed tables with local tables
-- Disable force_primary_key_reverse_order: Query plan output depends on sort direction
SET force_primary_key_reverse_order = 0;

CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};

DROP TABLE IF EXISTS t1_local;
DROP TABLE IF EXISTS t2_local;
DROP TABLE IF EXISTS t1_all;
DROP TABLE IF EXISTS t2_all;

create table t1_local(a Int32) engine=MergeTree() order by a;
create table t2_local as t1_local;

create table t1_all as t1_local engine Distributed(test_cluster_two_shards_localhost, {CLICKHOUSE_DATABASE_1:Identifier}, t1_local, rand());
create table t2_all as t2_local engine Distributed(test_cluster_two_shards_localhost, {CLICKHOUSE_DATABASE_1:Identifier}, t2_local, rand());

insert into t1_local values (1), (2), (3);
insert into t2_local values (1), (2), (3);

set distributed_product_mode = 'local';
select * from t1_all t1 where t1.a in (select t2.a from t2_all t2);
explain syntax select t1.* from t1_all t1 join t2_all t2 on t1.a = t2.a;
select t1.* from t1_all t1 join t2_all t2 on t1.a = t2.a ORDER BY t1.a;

SELECT '-';

set distributed_product_mode = 'global';
select * from t1_all t1 where t1.a in (select t2.a from t2_all t2);
explain syntax select t1.* from t1_all t1 join t2_all t2 on t1.a = t2.a;
select t1.* from t1_all t1 join t2_all t2 on t1.a = t2.a ORDER BY t1.a;

DROP TABLE t1_local;
DROP TABLE t2_local;
DROP TABLE t1_all;
DROP TABLE t2_all;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
