-- Tags: no-parallel-replicas
-- `background_insert_max_retries` limits the number of failed attempts to send a file,
-- after that the file is marked as broken (moved to the `broken` subdirectory).

drop table if exists data;
drop table if exists dist;

-- The remote table has no `value` column, so every attempt to send fails with a non-broken error.
create table data (key Int) engine=Null();

set prefer_localhost_replica=0;
set distributed_foreground_insert=0;

select 'without batching';
create table dist (key Int, value Int) engine=Distributed(test_shard_localhost, currentDatabase(), data, 1) settings background_insert_max_retries=3, background_insert_batch=0;
-- disable send in background to make the test behavior deterministic
system stop distributed sends dist;

insert into dist values (1, 1);
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';
-- the third failed attempt marks the file as broken
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';
-- nothing to send anymore
system flush distributed dist;
drop table dist;

select 'with batching';
create table dist (key Int, value Int) engine=Distributed(test_shard_localhost, currentDatabase(), data, 1) settings background_insert_max_retries=2, background_insert_batch=1;
system stop distributed sends dist;

insert into dist values (1, 1);
insert into dist values (2, 2);
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';
-- the second failed attempt marks the whole batch as broken
system flush distributed dist;
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';
system flush distributed dist;
drop table dist;

select 'unlimited';
create table dist (key Int, value Int) engine=Distributed(test_shard_localhost, currentDatabase(), data, 1) settings background_insert_max_retries=0, background_insert_batch=0;
system stop distributed sends dist;

insert into dist values (1, 1);
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
system flush distributed dist; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';
drop table dist;

drop table data;

-- A successful send after failed attempts does not lose the data.
drop table if exists ephemeral;
create table ephemeral (key Int, value Int) engine=MergeTree PARTITION BY key ORDER BY tuple();
create table dist (key Int, value Int) engine=Distributed(test_shard_localhost, currentDatabase(), ephemeral, 1) settings background_insert_max_retries=3, background_insert_batch=0;
system stop distributed sends dist;

select 'retry succeeds';
insert into dist settings max_partitions_per_insert_block = 1 values (1,1),(2,2),(3,3);
system flush distributed dist settings max_partitions_per_insert_block = 1; -- { serverError TOO_MANY_PARTS }
system flush distributed dist settings max_partitions_per_insert_block = 1; -- { serverError TOO_MANY_PARTS }
system flush distributed dist settings max_partitions_per_insert_block = 100;
select count() from ephemeral;
select data_files, broken_data_files from system.distribution_queue where database = currentDatabase() and table = 'dist';

drop table dist;
drop table ephemeral;
