-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the replicas of ReplicatedMergeTree

-- The ALTER that changes the sorting key for the first time makes the current key a previous one. It cannot alter
-- a column of that key in the same query, also on a replica that does not have the data parts sorted by that key yet:
-- such an ALTER would leave a part that arrives later with a key column changed by the mutation of the ALTER.

SET allow_experimental_modify_sorting_key = 1;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_modify_key_first_lag_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_first_lag_r2 SYNC;

CREATE TABLE t_modify_key_first_lag_r1 (a UInt64, x UInt32, d Date)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_first_lag', 'r1') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

CREATE TABLE t_modify_key_first_lag_r2 (a UInt64, x UInt32, d Date)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_first_lag', 'r2') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

-- The first replica does not get the part, which is sorted by the current key.
SYSTEM STOP FETCHES t_modify_key_first_lag_r1;
INSERT INTO t_modify_key_first_lag_r2 VALUES (1, 20, '2100-01-01'), (2, 10, '2100-01-01');

ALTER TABLE t_modify_key_first_lag_r1 MODIFY ORDER BY a, MODIFY COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_first_lag_r1 MODIFY ORDER BY a, MODIFY COLUMN x UInt64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_first_lag_r1 MODIFY ORDER BY a, DROP COLUMN x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_modify_key_first_lag_r1 MODIFY ORDER BY a, MODIFY COLUMN x UInt32 TTL d + INTERVAL 1 DAY; -- { serverError ILLEGAL_COLUMN }

SELECT name, sorting_key FROM system.tables
WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_first\\_lag\\_r%' ORDER BY name;

SYSTEM START FETCHES t_modify_key_first_lag_r1;
SYSTEM SYNC REPLICA t_modify_key_first_lag_r1;
SELECT a, x, toTypeName(x) FROM t_modify_key_first_lag_r1 ORDER BY a;
SELECT table, mutation_id FROM system.mutations WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_first\\_lag\\_r%';

DROP TABLE t_modify_key_first_lag_r1 SYNC;
DROP TABLE t_modify_key_first_lag_r2 SYNC;
