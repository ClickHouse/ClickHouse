-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the metadata of ReplicatedMergeTree in ZooKeeper

-- ALTER TABLE ... MODIFY ORDER BY / MODIFY PRIMARY KEY to arbitrary keys with ReplicatedMergeTree:
-- the previous keys are a part of the metadata of the table that all the replicas share.

SET allow_experimental_modify_sorting_key = 1;
SET alter_sync = 2;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_modify_key_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_r2 SYNC;

CREATE TABLE t_modify_key_r1 (a UInt64, b UInt64, c String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key', 'r1') PARTITION BY intDiv(b, 10000) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

CREATE TABLE t_modify_key_r2 (a UInt64, b UInt64, c String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key', 'r2') PARTITION BY intDiv(b, 10000) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_r1 SELECT number % 100, number, toString(number) FROM numbers(10000);
SYSTEM SYNC REPLICA t_modify_key_r2;

ALTER TABLE t_modify_key_r1 MODIFY ORDER BY (b, a);

SELECT '-- both replicas have the new keys and the previous ones';
SHOW CREATE TABLE t_modify_key_r1;
SHOW CREATE TABLE t_modify_key_r2;
SELECT value LIKE '%previous sorting keys: PREVIOUS ORDER BY (a, b)%' FROM system.zookeeper WHERE path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_key_r1') AND name = 'metadata';

INSERT INTO t_modify_key_r2 SELECT number % 100, number + 10000, toString(number + 10000) FROM numbers(10000);
SYSTEM SYNC REPLICA t_modify_key_r1;

SELECT '-- the parts';
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r1' AND active ORDER BY name;
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r2' AND active ORDER BY name;

SELECT '-- the primary index of every part is used with the key of the part on both replicas';
SELECT count(), sum(b) FROM t_modify_key_r1 WHERE a = 5 SETTINGS max_rows_to_read = 11000;
SELECT count(), sum(b) FROM t_modify_key_r2 WHERE a = 5 SETTINGS max_rows_to_read = 11000;
SELECT count(), sum(a) FROM t_modify_key_r1 WHERE b = 12345 SETTINGS max_rows_to_read = 11000;
SELECT count(), sum(a) FROM t_modify_key_r2 WHERE b = 12345 SETTINGS max_rows_to_read = 11000;
SELECT b, a FROM t_modify_key_r1 ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT b, a FROM t_modify_key_r2 ORDER BY b DESC, a DESC LIMIT 3 SETTINGS optimize_read_in_order = 1;

SELECT '-- a replica is loaded with the previous keys, and its metadata is the same as in ZooKeeper';
DETACH TABLE t_modify_key_r2 SYNC;
ATTACH TABLE t_modify_key_r2;
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r2' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key_r2 WHERE a = 5 SETTINGS max_rows_to_read = 11000;

SELECT '-- a mutation keeps the order and the primary index of a part';
ALTER TABLE t_modify_key_r1 DELETE WHERE b % 1000 = 7 SETTINGS mutations_sync = 2;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r1' AND active ORDER BY name;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r2' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key_r2 WHERE a = 5 SETTINGS max_rows_to_read = 11000;

SELECT '-- a merge writes the rows with the current sorting key, and the replicas have the same parts';
OPTIMIZE TABLE t_modify_key_r2 FINAL;
SYSTEM SYNC REPLICA t_modify_key_r1;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r1' AND active ORDER BY name;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r2' AND active ORDER BY name;
SELECT arraySort(groupArray((b, a))) = groupArray((b, a)) FROM (SELECT b, a FROM t_modify_key_r1 WHERE _partition_id = '0' ORDER BY _part_offset);
SELECT arraySort(groupArray((b, a))) = groupArray((b, a)) FROM (SELECT b, a FROM t_modify_key_r2 WHERE _partition_id = '0' ORDER BY _part_offset);
SELECT count(), sum(b) FROM t_modify_key_r1 WHERE a = 5;
SELECT count(), sum(a) FROM t_modify_key_r1 WHERE b = 2345 SETTINGS max_rows_to_read = 500;
SELECT count(), sum(a) FROM t_modify_key_r2 WHERE b = 2345 SETTINGS max_rows_to_read = 500;

SELECT '-- the primary key';
ALTER TABLE t_modify_key_r2 MODIFY PRIMARY KEY b;
SHOW CREATE TABLE t_modify_key_r1;
INSERT INTO t_modify_key_r1 SELECT number % 100, number + 20000, toString(number + 20000) FROM numbers(1000);
SYSTEM SYNC REPLICA t_modify_key_r2;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_r2' AND active ORDER BY name;
SELECT count(), sum(a) FROM t_modify_key_r2 WHERE b IN (2345, 12345, 20345);

SELECT '-- the columns of a previous sorting key';
-- The existing parts are sorted by a shorter sorting key as well, so it is not a new version of the sorting key.
ALTER TABLE t_modify_key_r1 MODIFY ORDER BY b;
ALTER TABLE t_modify_key_r1 DROP COLUMN a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
OPTIMIZE TABLE t_modify_key_r1 FINAL;
SYSTEM SYNC REPLICA t_modify_key_r2;
ALTER TABLE t_modify_key_r1 DROP COLUMN a SETTINGS mutations_sync = 2;
SHOW CREATE TABLE t_modify_key_r2;
SELECT count(), sum(b) FROM t_modify_key_r2;
SELECT count() FROM t_modify_key_r2 WHERE b IN (2345, 12345, 20345);

DROP TABLE t_modify_key_r1 SYNC;
DROP TABLE t_modify_key_r2 SYNC;
