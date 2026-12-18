-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the metadata of ReplicatedMergeTree in ZooKeeper

-- How a primary key that is defined explicitly, or not, gets to the other replicas of a ReplicatedMergeTree table
-- with ALTER TABLE ... MODIFY PRIMARY KEY / MODIFY ORDER BY.

SET allow_experimental_modify_sorting_key = 1;
SET alter_sync = 2;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_modify_pk_r1 SYNC;
DROP TABLE IF EXISTS t_modify_pk_r2 SYNC;
DROP TABLE IF EXISTS t_modify_pk_empty_r1 SYNC;
DROP TABLE IF EXISTS t_modify_pk_empty_r2 SYNC;
DROP TABLE IF EXISTS t_modify_pk_lag_r1 SYNC;
DROP TABLE IF EXISTS t_modify_pk_lag_r2 SYNC;

SELECT '-- MODIFY PRIMARY KEY with the columns that the primary key already has makes it explicitly defined';
CREATE TABLE t_modify_pk_r1 (a UInt64, b UInt64, c UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk', 'r1') ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_pk_r2 (a UInt64, b UInt64, c UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk', 'r2') ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_pk_r1 SELECT number, number, number FROM numbers(1000);
ALTER TABLE t_modify_pk_r1 MODIFY PRIMARY KEY (a, b);
SHOW CREATE TABLE t_modify_pk_r1;
SHOW CREATE TABLE t_modify_pk_r2;
SYSTEM SYNC REPLICA t_modify_pk_r2;
SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_pk_r2' AND active ORDER BY name;
-- The table has no previous keys, so a replica with a version of ClickHouse that does not know about them can read its metadata.
SELECT value LIKE 'metadata format version: 1\n%' FROM system.zookeeper
WHERE path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_pk_r1') AND name = 'metadata';

-- So it does not follow the sorting key anymore: it has to remain its prefix.
ALTER TABLE t_modify_pk_r2 MODIFY ORDER BY (b, a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_pk_r2 MODIFY ORDER BY (a, b, c);
SHOW CREATE TABLE t_modify_pk_r1;
SHOW CREATE TABLE t_modify_pk_r2;
DETACH TABLE t_modify_pk_r1 SYNC;
ATTACH TABLE t_modify_pk_r1;
SELECT count(), sum(a) FROM t_modify_pk_r1 WHERE a < 100;

SELECT '-- a primary key that was defined explicitly becomes the same as the sorting key';
CREATE TABLE t_modify_pk_empty_r1 (a UInt64, b UInt64, c UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk_empty', 'r1') PRIMARY KEY a ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_pk_empty_r2 (a UInt64, b UInt64, c UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk_empty', 'r2') PRIMARY KEY a ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_pk_empty_r1 SELECT number, number, number FROM numbers(1000);
ALTER TABLE t_modify_pk_empty_r1 MODIFY PRIMARY KEY tuple(), MODIFY ORDER BY tuple();
SHOW CREATE TABLE t_modify_pk_empty_r1;
SHOW CREATE TABLE t_modify_pk_empty_r2;

-- The table can be loaded again.
DETACH TABLE t_modify_pk_empty_r1 SYNC;
ATTACH TABLE t_modify_pk_empty_r1;
DETACH TABLE t_modify_pk_empty_r2 SYNC;
ATTACH TABLE t_modify_pk_empty_r2;
SHOW CREATE TABLE t_modify_pk_empty_r2;

INSERT INTO t_modify_pk_empty_r2 SELECT number + 1000, number, number FROM numbers(1000);
SYSTEM SYNC REPLICA t_modify_pk_empty_r1;
SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_pk_empty_r1' AND active ORDER BY name;
SELECT count(), sum(a) FROM t_modify_pk_empty_r1 WHERE a < 100;
SELECT count(), sum(a) FROM t_modify_pk_empty_r2 WHERE a < 100;

ALTER TABLE t_modify_pk_empty_r2 MODIFY PRIMARY KEY c, MODIFY ORDER BY (c, b);
SHOW CREATE TABLE t_modify_pk_empty_r1;
-- A table with previous keys has another format version of the metadata: an older version of ClickHouse refuses to read it.
SELECT value LIKE 'metadata format version: 2\n%' FROM system.zookeeper
WHERE path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_pk_empty_r1') AND name = 'metadata';

SELECT '-- a replica that has not applied the change of the sorting key does not accept mutations';
CREATE TABLE t_modify_pk_lag_r1 (a UInt64, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk_lag', 'r1') ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_pk_lag_r2 (a UInt64, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk_lag', 'r2') ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_pk_lag_r1 VALUES (1, 20), (2, 10);
SYSTEM SYNC REPLICA t_modify_pk_lag_r2;
SYSTEM STOP REPLICATION QUEUES t_modify_pk_lag_r1;
ALTER TABLE t_modify_pk_lag_r2 MODIFY ORDER BY x SETTINGS alter_sync = 1;
-- The mutation would be checked against the keys that this replica has, where `x` is not a key column.
ALTER TABLE t_modify_pk_lag_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 0; -- { serverError CANNOT_ASSIGN_ALTER }
SYSTEM START REPLICATION QUEUES t_modify_pk_lag_r1;
SYSTEM SYNC REPLICA t_modify_pk_lag_r1;
ALTER TABLE t_modify_pk_lag_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 0; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE t_modify_pk_lag_r1 UPDATE a = a + 100 WHERE 1 SETTINGS mutations_sync = 2; -- { serverError CANNOT_UPDATE_COLUMN }
OPTIMIZE TABLE t_modify_pk_lag_r1 FINAL;
SYSTEM SYNC REPLICA t_modify_pk_lag_r2;
ALTER TABLE t_modify_pk_lag_r1 UPDATE a = a + 100 WHERE 1 SETTINGS mutations_sync = 2;
SELECT * FROM t_modify_pk_lag_r2 ORDER BY x;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table LIKE 't_modify_pk_lag%' AND NOT is_done;

DROP TABLE t_modify_pk_r1 SYNC;
DROP TABLE t_modify_pk_r2 SYNC;
DROP TABLE t_modify_pk_lag_r1 SYNC;
DROP TABLE t_modify_pk_lag_r2 SYNC;
DROP TABLE t_modify_pk_empty_r1 SYNC;
DROP TABLE t_modify_pk_empty_r2 SYNC;
