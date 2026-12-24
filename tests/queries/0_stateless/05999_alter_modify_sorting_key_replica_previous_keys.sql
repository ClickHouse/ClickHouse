-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the metadata of ReplicatedMergeTree in Keeper

-- A replica is created with the keys that the table has, including the previous ones. The previous keys are compared
-- with the ones in Keeper as keys, not as text: a previous primary key that is not written explicitly is the same
-- as one that repeats the previous sorting key.

SET allow_experimental_modify_sorting_key = 1;
SET insert_keeper_fault_injection_probability = 0;
-- The previous keys of the second replica are written by hand, so the keys have the directions that are written.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_replica_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_replica_r2 SYNC;
DROP TABLE IF EXISTS t_modify_key_replica_r3 SYNC;

CREATE TABLE t_modify_key_replica_r1 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_replica', 'r1') ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_replica_r1 VALUES (1, 20), (2, 10);
ALTER TABLE t_modify_key_replica_r1 MODIFY PRIMARY KEY b, MODIFY ORDER BY b;

SELECT extractAll(value, '(metadata format version: \\d+|previous sorting keys: [^\\n]*)') FROM system.zookeeper
WHERE path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_key_replica_r1') AND name = 'metadata';

SELECT '-- a replica with the same previous keys written in another way';
CREATE TABLE t_modify_key_replica_r2 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_replica', 'r2')
PRIMARY KEY b ORDER BY b PREVIOUS PRIMARY KEY a ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

SYSTEM SYNC REPLICA t_modify_key_replica_r2;
SELECT table, name, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_replica\\_r%' AND active ORDER BY table, name;
SELECT a, b FROM t_modify_key_replica_r2 ORDER BY a;
-- The primary index of the part is used with the previous primary key on the new replica.
SELECT a, b FROM t_modify_key_replica_r2 WHERE a = 2;

SELECT '-- the replica is attached again';
DETACH TABLE t_modify_key_replica_r2 SYNC;
ATTACH TABLE t_modify_key_replica_r2;
INSERT INTO t_modify_key_replica_r2 VALUES (3, 5);
SYSTEM SYNC REPLICA t_modify_key_replica_r1;
SELECT a, b FROM t_modify_key_replica_r1 ORDER BY b;

SELECT '-- a replica with other previous keys is refused';
CREATE TABLE t_modify_key_replica_r3 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_replica', 'r3')
PRIMARY KEY b ORDER BY b PREVIOUS ORDER BY (a, b); -- { serverError METADATA_MISMATCH }

CREATE TABLE t_modify_key_replica_r3 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_replica', 'r3')
PRIMARY KEY b ORDER BY b; -- { serverError METADATA_MISMATCH }

DROP TABLE t_modify_key_replica_r1 SYNC;
DROP TABLE t_modify_key_replica_r2 SYNC;
