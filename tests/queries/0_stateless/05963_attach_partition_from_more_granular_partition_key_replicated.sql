-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag no-shared-merge-tree: it is implemented for `MergeTree` and `ReplicatedMergeTree` only.
-- Tag no-simple-replicated-merge-tree: `REPLACE PARTITION` and `ATTACH PARTITION FROM` are not supported

-- A partition of a table can be attached or moved to a `ReplicatedMergeTree` table with a different partition key
-- if all rows of the partition belong to one partition of the destination table.
-- The other replicas of the destination table get the parts with the partition of the destination table:
-- they clone the parts of the source table in the same way, or fetch them from the replica that has executed the query.

SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_daily_r1;
DROP TABLE IF EXISTS t_daily_r2;
DROP TABLE IF EXISTS t_monthly_r1;
DROP TABLE IF EXISTS t_monthly_r2;
DROP TABLE IF EXISTS t_none_r1;
DROP TABLE IF EXISTS t_none_r2;
DROP TABLE IF EXISTS t_daily_plain;

CREATE TABLE t_daily_r1 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_daily', 'r1') PARTITION BY toDate(time) ORDER BY id;
CREATE TABLE t_daily_r2 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_daily', 'r2') PARTITION BY toDate(time) ORDER BY id;

CREATE TABLE t_monthly_r1 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_monthly', 'r1') PARTITION BY toYYYYMM(time) ORDER BY id;
CREATE TABLE t_monthly_r2 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_monthly', 'r2') PARTITION BY toYYYYMM(time) ORDER BY id;

CREATE TABLE t_none_r1 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_none', 'r1') ORDER BY id;
CREATE TABLE t_none_r2 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_none', 'r2') ORDER BY id;

CREATE TABLE t_daily_plain (time DateTime('UTC'), id UInt64, value String) ENGINE = MergeTree PARTITION BY toDate(time) ORDER BY id;

-- Four days in two months, and two parts in the first day.
INSERT INTO t_daily_r1 SELECT toDateTime('2026-01-30 00:00:00', 'UTC') + number * 3600, number, toString(number) FROM numbers(96);
INSERT INTO t_daily_r1 SELECT toDateTime('2026-01-30 00:30:00', 'UTC') + number * 3600, 1000 + number, toString(number) FROM numbers(24);
SYSTEM SYNC REPLICA t_daily_r2;

SELECT 'ATTACH PARTITION FROM: the other replica clones the parts of the source table';

-- The parts of the replicas are compared below, so they must not be merged yet.
SYSTEM STOP MERGES t_monthly_r1;
SYSTEM STOP MERGES t_monthly_r2;
-- A repeated `ATTACH` is deduplicated by the parts of the source table, so they must not be merged as well.
SYSTEM STOP MERGES t_daily_r1;
SYSTEM STOP MERGES t_daily_r2;

ALTER TABLE t_monthly_r1 ATTACH PARTITION '2026-01-30' FROM t_daily_r1;
ALTER TABLE t_monthly_r1 ATTACH PARTITION '2026-02-01' FROM t_daily_r1;
SYSTEM SYNC REPLICA t_monthly_r2;

SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r1 GROUP BY _partition_id ORDER BY _partition_id;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM t_monthly_r2 WHERE toYYYYMM(time) = 202601;
SELECT count() FROM t_monthly_r2 WHERE time >= '2026-02-01 00:00:00';

-- The parts of both replicas are the same.
SELECT count() FROM
(
    SELECT name, hash_of_all_files FROM system.parts WHERE database = currentDatabase() AND table = 't_monthly_r1' AND active
    EXCEPT
    SELECT name, hash_of_all_files FROM system.parts WHERE database = currentDatabase() AND table = 't_monthly_r2' AND active
);
CHECK TABLE t_monthly_r1;
CHECK TABLE t_monthly_r2;

SYSTEM START MERGES t_monthly_r1;
SYSTEM START MERGES t_monthly_r2;

SELECT 'The same partition is not attached twice';

ALTER TABLE t_monthly_r1 ATTACH PARTITION '2026-01-30' FROM t_daily_r1;
SYSTEM SYNC REPLICA t_monthly_r2;
SELECT count() FROM t_monthly_r1;
SELECT count() FROM t_monthly_r2;

SYSTEM START MERGES t_daily_r1;
SYSTEM START MERGES t_daily_r2;

SELECT 'ATTACH PARTITION FROM: the other replica fetches the parts if it has no source table';

-- The source table is not replicated, and it is dropped before the other replica executes the entry.
INSERT INTO t_daily_plain SELECT toDateTime('2026-03-05 00:00:00', 'UTC') + number * 3600, 2000 + number, toString(number) FROM numbers(24);
SYSTEM STOP REPLICATION QUEUES t_monthly_r2;
ALTER TABLE t_monthly_r1 ATTACH PARTITION '2026-03-05' FROM t_daily_plain;
DROP TABLE t_daily_plain SYNC;
SYSTEM START REPLICATION QUEUES t_monthly_r2;
SYSTEM SYNC REPLICA t_monthly_r2;

SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r1 GROUP BY _partition_id ORDER BY _partition_id;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;
CHECK TABLE t_monthly_r2;

SELECT 'The parts are valid on disk';

DETACH TABLE t_monthly_r2 SYNC;
ATTACH TABLE t_monthly_r2;
SELECT _partition_id, count() FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;

OPTIMIZE TABLE t_monthly_r1 FINAL;
SYSTEM SYNC REPLICA t_monthly_r2;
SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;

SELECT 'All partitions, to a table without a partition key';

ALTER TABLE t_none_r1 ATTACH PARTITION ALL FROM t_daily_r1;
SYSTEM SYNC REPLICA t_none_r2;
SELECT _partition_id, count(), min(time), max(time) FROM t_none_r2 GROUP BY _partition_id ORDER BY _partition_id;
SELECT count() FROM (SELECT * FROM t_none_r2 EXCEPT SELECT * FROM t_daily_r1);
SELECT count() FROM (SELECT * FROM t_daily_r1 EXCEPT SELECT * FROM t_none_r2);
CHECK TABLE t_none_r2;

SELECT 'MOVE PARTITION TO TABLE';

ALTER TABLE t_monthly_r1 DROP PARTITION 202602;
ALTER TABLE t_daily_r1 MOVE PARTITION '2026-02-02' TO TABLE t_monthly_r1;
SYSTEM SYNC REPLICA t_monthly_r2;
SYSTEM SYNC REPLICA t_daily_r2;

SELECT _partition_id, count(), min(time), max(time) FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;
SELECT _partition_id, count() FROM t_daily_r1 GROUP BY _partition_id ORDER BY _partition_id;
SELECT _partition_id, count() FROM t_daily_r2 GROUP BY _partition_id ORDER BY _partition_id;
CHECK TABLE t_monthly_r2;

SELECT 'The partition must belong to one partition of the destination table';

DROP TABLE IF EXISTS t_weekly_r1;
CREATE TABLE t_weekly_r1 (time DateTime('UTC'), id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963/t_weekly', 'r1') PARTITION BY toMonday(time) ORDER BY id;

-- The week of 2026-03-30 is in two months, and the other weeks are in one.
INSERT INTO t_weekly_r1 VALUES ('2026-03-31 12:00:00', 1, 'a'), ('2026-04-01 12:00:00', 2, 'b');
INSERT INTO t_weekly_r1 VALUES ('2026-04-07 12:00:00', 3, 'c'), ('2026-04-14 12:00:00', 4, 'd'), ('2026-04-21 12:00:00', 5, 'e'), ('2026-05-05 12:00:00', 6, 'f');

ALTER TABLE t_monthly_r1 ATTACH PARTITION '2026-03-30' FROM t_weekly_r1; -- { serverError BAD_ARGUMENTS }
-- Nothing is attached if one of the partitions cannot be attached.
ALTER TABLE t_monthly_r1 ATTACH PARTITION ALL FROM t_weekly_r1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_weekly_r1 MOVE PARTITION '2026-03-30' TO TABLE t_monthly_r1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_monthly_r1 REPLACE PARTITION 202601 FROM t_daily_r1; -- { serverError BAD_ARGUMENTS }

SELECT count() FROM t_weekly_r1;
SYSTEM SYNC REPLICA t_monthly_r2;
SELECT _partition_id, count() FROM t_monthly_r2 GROUP BY _partition_id ORDER BY _partition_id;

DROP TABLE t_weekly_r1;
DROP TABLE t_daily_r1;
DROP TABLE t_daily_r2;
DROP TABLE t_monthly_r1;
DROP TABLE t_monthly_r2;
DROP TABLE t_none_r1;
DROP TABLE t_none_r2;
