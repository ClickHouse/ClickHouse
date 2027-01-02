-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: relies on `ReplicatedMergeTree` attaching a detached part with its old metadata version, so that
-- the rename reaches it only through the rename map of the next mutation

-- A CLEAR COLUMN of a column renamed while its partition was detached did not recompute the MATERIALIZED
-- columns that depend on it: the attached part learns the rename only from its metadata version.

SET mutations_sync = 2, alter_sync = 2;

-- Partition 0 is a compact part and partition 1 a wide one. Both store `b`, and `q` only as a missing-column marker.
DROP TABLE IF EXISTS t_clear SYNC;
CREATE TABLE t_clear
(
    p UInt8, k UInt32,
    b UInt32, a UInt32 MATERIALIZED b + 1, a2 UInt32 MATERIALIZED a * 2,
    q UInt32, c UInt32 MATERIALIZED q + 1,
    INDEX ia a TYPE minmax GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_clear', 'r1') PARTITION BY p ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 2, min_level_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    index_granularity = 1, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_clear (p, k, b, q) VALUES (0, 1, 41, 0), (1, 1, 41, 0), (1, 2, 41, 0);
SELECT partition, part_type, has(groupArray(column), 'b'), has(groupArray(column), 'q') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_clear' AND active GROUP BY ALL ORDER BY ALL;
ALTER TABLE t_clear MODIFY COLUMN q DEFAULT 99;
ALTER TABLE t_clear DETACH PARTITION ALL;
ALTER TABLE t_clear RENAME COLUMN b TO x, RENAME COLUMN q TO r;
ALTER TABLE t_clear ATTACH PARTITION ALL;
SELECT 'attached', p, k, x, a, a2, r, c FROM t_clear ORDER BY p, k;
ALTER TABLE t_clear CLEAR COLUMN x, CLEAR COLUMN r;
SELECT 'cleared', p, k, x, a, a2, r, c FROM t_clear ORDER BY p, k;
SELECT 'index', count() FROM t_clear WHERE a = 1 SETTINGS force_data_skipping_indices = 'ia', use_skip_indexes = 1, use_query_condition_cache = 0;
CHECK TABLE t_clear SETTINGS check_query_single_value_result = 1;
DROP TABLE t_clear SYNC;

-- The attached parts are merged while the CLEAR is pending: `b` is stored, `q` is only a marker, and a new column took the name of `d`.
DROP TABLE IF EXISTS t_merge SYNC;
CREATE TABLE t_merge
(
    k UInt32,
    b UInt32, a UInt32 MATERIALIZED b + 1,
    q UInt32, c UInt32 MATERIALIZED if(isNull(q), 1, 42),
    d UInt32, e UInt32 MATERIALIZED d + 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_merge', 'r1') ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
    max_replicated_mutations_in_queue = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
SYSTEM STOP MERGES t_merge;
INSERT INTO t_merge (k, b, q, d) VALUES (1, 41, 0, 41);
INSERT INTO t_merge (k, b, q, d) VALUES (2, 41, 0, 41);
ALTER TABLE t_merge DETACH PARTITION tuple();
ALTER TABLE t_merge RENAME COLUMN b TO x, RENAME COLUMN q TO r, RENAME COLUMN d TO y;
ALTER TABLE t_merge MODIFY COLUMN r Nullable(UInt32), ADD COLUMN d UInt32 DEFAULT 7;
ALTER TABLE t_merge ATTACH PARTITION tuple();
ALTER TABLE t_merge CLEAR COLUMN x, CLEAR COLUMN r, CLEAR COLUMN y SETTINGS mutations_sync = 0, alter_sync = 0;
-- A merge sees the pending CLEAR only after the replica has applied its metadata version.
SYSTEM SYNC REPLICA t_merge;
SYSTEM START MERGES t_merge;
OPTIMIZE TABLE t_merge FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_merge' AND command LIKE '%CLEAR COLUMN%' AND NOT is_done;
ALTER TABLE t_merge MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_merge DELETE WHERE k = 3;
SELECT 'merged', k, x, a, r, c, y, e, d FROM t_merge ORDER BY k;
DROP TABLE t_merge SYNC;
