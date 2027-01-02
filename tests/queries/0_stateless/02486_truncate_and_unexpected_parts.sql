-- Tags: no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: `REPLACE PARTITION` and `ATTACH PARTITION FROM` are not supported

create table rmt (n int) engine=ReplicatedMergeTree('/test/02468/{database}', '1') order by tuple() partition by n % 2 settings replicated_max_ratio_of_wrong_parts=0, max_suspicious_broken_parts=0, max_suspicious_broken_parts_bytes=0;
create table rmt1 (n int) engine=ReplicatedMergeTree('/test/02468/{database}', '2') order by tuple() partition by n % 2 settings replicated_max_ratio_of_wrong_parts=0, max_suspicious_broken_parts=0, max_suspicious_broken_parts_bytes=0;

system stop cleanup rmt;
system stop merges rmt1;

insert into rmt select * from numbers(10) settings max_block_size=1, max_insert_threads=1;

alter table rmt drop partition id '0';
truncate table rmt1;

system sync replica rmt;
system sync replica rmt1;

detach table rmt sync;
detach table rmt1 sync;

attach table rmt;
attach table rmt1;

insert into rmt values (1);
insert into rmt1 values (2);
system sync replica rmt;
system sync replica rmt1;

select *, _table from merge(currentDatabase(), '') order by  _table, (*,);
select 0;

create table rmt2 (n int) engine=ReplicatedMergeTree('/test/02468/{database}2', '1') order by tuple() partition by n % 2 settings replicated_max_ratio_of_wrong_parts=0, max_suspicious_broken_parts=0, max_suspicious_broken_parts_bytes=0;

system stop cleanup rmt;
system stop merges rmt1;
insert into rmt select * from numbers(10) settings max_block_size=1, max_insert_threads=1;
system sync replica rmt1 lightweight;

-- `rmt2` is empty at this point; the test intentionally clears `rmt`'s partition `0` via
-- a replace from an empty source. Issue #23727 made this a per-query opt-in to prevent
-- accidental data loss; this test continues to exercise the intentional-clear case.
alter table rmt replace partition id '0' from rmt2 settings allow_replace_partition_from_empty_source = 1;
alter table rmt1 move partition id '1' to table rmt2;

detach table rmt sync;
detach table rmt1 sync;

attach table rmt;
attach table rmt1;

insert into rmt values (1);
insert into rmt1 values (2);
system sync replica rmt;
system sync replica rmt1;
system sync replica rmt2;

select *, _table from merge(currentDatabase(), '') order by _table, (*,);


create table rmt3 (n int) engine=ReplicatedMergeTree('/test/02468/{database}3', '1') order by tuple() settings replicated_max_ratio_of_wrong_parts=0, max_suspicious_broken_parts=0, max_suspicious_broken_parts_bytes=0;
set insert_keeper_fault_injection_probability=0;
insert into rmt3 values (1);
insert into rmt3 values (2);
insert into rmt3 values (3);

system stop cleanup rmt3;
system sync replica rmt3 pull;
alter table rmt3 drop part 'all_1_1_0';
optimize table rmt3 final;

detach table rmt3 sync;
attach table rmt3;

select * from rmt3 order by n;
