-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the replicas of ReplicatedMergeTree

-- ALTER does not change a column that a previous sorting key depends on, and does not set a TTL for it, while the table has
-- data parts with that key: its mutation would change a key column of these parts. A replica knows the keys of the parts
-- that it has. If it still has parts to get from other replicas, it does not know their keys, so it refuses such an ALTER
-- for the columns of any previous sorting key until it has the parts.

SET allow_experimental_modify_sorting_key = 1;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_modify_key_alter_lag_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_alter_lag_r2 SYNC;

CREATE TABLE t_modify_key_alter_lag_r1 (a UInt64, x UInt64, d Date)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_alter_lag', 'r1') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

CREATE TABLE t_modify_key_alter_lag_r2 (a UInt64, x UInt64, d Date)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_alter_lag', 'r2') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

-- The first replica applies the change of the sorting key, but it does not get the part that has the previous one.
SYSTEM STOP FETCHES t_modify_key_alter_lag_r1;
INSERT INTO t_modify_key_alter_lag_r2 VALUES (1, 20, '2100-01-01'), (2, 10, '2100-01-01');
ALTER TABLE t_modify_key_alter_lag_r2 MODIFY ORDER BY a SETTINGS alter_sync = 2;

SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_alter\\_lag\\_r%' ORDER BY name;
SELECT table, name, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_alter\\_lag\\_r%' AND active ORDER BY table, name;

SELECT '-- the replica without the part does not alter a column of the previous sorting key';
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN x UInt64 TTL d + INTERVAL 1 DAY; -- { serverError CANNOT_ASSIGN_ALTER }
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN x String; -- { serverError CANNOT_ASSIGN_ALTER }
ALTER TABLE t_modify_key_alter_lag_r1 DROP COLUMN x; -- { serverError CANNOT_ASSIGN_ALTER }

SELECT '-- another column is altered';
-- Without a mutation: the replica cannot do it for a part that it does not have.
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN d Date TTL d + INTERVAL 1 DAY SETTINGS alter_sync = 2, materialize_ttl_after_modify = 0;
SELECT count() FROM system.tables
WHERE database = currentDatabase() AND name = 't_modify_key_alter_lag_r2' AND create_table_query LIKE '%`d` Date TTL d + toIntervalDay(1)%';

SELECT '-- with the part, the replica knows that it has the previous sorting key';
SYSTEM START FETCHES t_modify_key_alter_lag_r1;
SYSTEM SYNC REPLICA t_modify_key_alter_lag_r1;
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN x UInt64 TTL d + INTERVAL 1 DAY; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT a, x FROM t_modify_key_alter_lag_r1 ORDER BY a;

SELECT '-- after a merge has rewritten the part with the current sorting key, the column can be altered';
OPTIMIZE TABLE t_modify_key_alter_lag_r1 FINAL;
SYSTEM SYNC REPLICA t_modify_key_alter_lag_r2;
SELECT table, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_alter\\_lag\\_r%' AND active ORDER BY table;
ALTER TABLE t_modify_key_alter_lag_r1 MODIFY COLUMN x String SETTINGS alter_sync = 2, mutations_sync = 2;
SELECT a, x, toTypeName(x) FROM t_modify_key_alter_lag_r1 ORDER BY a;
SELECT a, x, toTypeName(x) FROM t_modify_key_alter_lag_r2 ORDER BY a;

DROP TABLE t_modify_key_alter_lag_r1 SYNC;
DROP TABLE t_modify_key_alter_lag_r2 SYNC;
