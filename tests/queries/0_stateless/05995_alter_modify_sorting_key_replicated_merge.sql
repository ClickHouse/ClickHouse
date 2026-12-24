-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the merges that the replicas of ReplicatedMergeTree execute

-- A merge that was assigned before ALTER TABLE ... MODIFY ORDER BY can be executed by one replica before it applies
-- the change of the sorting key, and by another replica after that. The first one writes the part with the previous
-- sorting key, the second one would write it with the new one. The replicas compare what they have got, as for any merge:
-- the one that is late downloads the part of the other, so both have the same part, which tells its version of the sorting key.

SET allow_experimental_modify_sorting_key = 1;
SET insert_keeper_fault_injection_probability = 0;
-- The test looks at the order of rows in the parts, so the keys have the directions that are written.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_merge_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_merge_r2 SYNC;

CREATE TABLE t_modify_key_merge_r1 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_merge', 'r1') ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0, always_fetch_merged_part = 0,
    prefer_fetch_merged_part_size_threshold = 10737418240, prefer_fetch_merged_part_time_threshold = 3600;

CREATE TABLE t_modify_key_merge_r2 (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_merge', 'r2') ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0, always_fetch_merged_part = 0,
    prefer_fetch_merged_part_size_threshold = 10737418240, prefer_fetch_merged_part_time_threshold = 3600;

-- The second replica gets the data parts, but it does not execute merges for now.
SYSTEM STOP MERGES t_modify_key_merge_r2;
INSERT INTO t_modify_key_merge_r1 SELECT number, 100 - number FROM numbers(50);
INSERT INTO t_modify_key_merge_r1 SELECT number + 50, 50 - number FROM numbers(50);
SYSTEM SYNC REPLICA t_modify_key_merge_r2 LIGHTWEIGHT;

-- The first replica executes the merge with the sorting key `a`. The second one keeps it in its queue.
OPTIMIZE TABLE t_modify_key_merge_r1 FINAL;
-- Both replicas apply the change of the sorting key.
ALTER TABLE t_modify_key_merge_r1 MODIFY ORDER BY b SETTINGS alter_sync = 2;

SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_merge\\_r%' ORDER BY name;
SELECT table, name, rows, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_merge\\_r%' AND active ORDER BY table, name;

SELECT '-- the second replica executes the merge after the change of the sorting key, and ends up with the part of the first one';
SYSTEM START MERGES t_modify_key_merge_r2;
SYSTEM SYNC REPLICA t_modify_key_merge_r2;

SELECT table, name, rows, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_merge\\_r%' AND active ORDER BY table, name;
SELECT name, count(), uniqExact(hash_of_all_files), uniqExact(sorting_key_version) FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_merge\\_r%' AND active GROUP BY name ORDER BY name;

SELECT count(), sum(a), sum(b) FROM t_modify_key_merge_r1;
SELECT count(), sum(a), sum(b) FROM t_modify_key_merge_r2;
-- The rows of the part are in the order of the previous sorting key on both replicas, as its version tells.
SELECT arraySort(groupArray(a)) = groupArray(a) FROM (SELECT a FROM t_modify_key_merge_r1 ORDER BY _part_offset);
SELECT arraySort(groupArray(a)) = groupArray(a) FROM (SELECT a FROM t_modify_key_merge_r2 ORDER BY _part_offset);
SELECT b, a FROM t_modify_key_merge_r2 ORDER BY b, a LIMIT 3;

SELECT '-- the next merge writes the part with the new sorting key on both replicas';
OPTIMIZE TABLE t_modify_key_merge_r2 FINAL;
SYSTEM SYNC REPLICA t_modify_key_merge_r1;
SELECT name, count(), uniqExact(hash_of_all_files), uniqExact(sorting_key_version), any(sorting_key_version) FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_merge\\_r%' AND active GROUP BY name ORDER BY name;
SELECT arraySort(groupArray(b)) = groupArray(b) FROM (SELECT b FROM t_modify_key_merge_r1 ORDER BY _part_offset);
SELECT count(), sum(a), sum(b) FROM t_modify_key_merge_r1;

DROP TABLE t_modify_key_merge_r1 SYNC;
DROP TABLE t_modify_key_merge_r2 SYNC;
