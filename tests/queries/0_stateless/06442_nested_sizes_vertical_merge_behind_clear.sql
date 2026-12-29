-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: `max_replicated_mutations_in_queue` holds the CLEAR back until the merge is done.
-- Tag no-replicated-database: the merge and the CLEAR are ordered on a single replica.

-- A vertical merge ahead of a pending CLEAR writes all members of the `Nested` with the sizes that they share.

DROP TABLE IF EXISTS t_sizes_vertical SYNC;
CREATE TABLE t_sizes_vertical (id UInt64, `n.a` Array(UInt32))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_sizes_vertical', '1') ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, max_replicated_mutations_in_queue = 0,
    merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200, max_bytes_to_merge_at_max_space_in_pool = 1,
    max_bytes_to_merge_at_min_space_in_pool = 1, -- only OPTIMIZE merges
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 1;

INSERT INTO t_sizes_vertical VALUES (1, [10, 20]), (2, []);
ALTER TABLE t_sizes_vertical ADD COLUMN `n.b` Array(UInt32) SETTINGS alter_sync = 2;
INSERT INTO t_sizes_vertical VALUES (3, [7], [8]);

ALTER TABLE t_sizes_vertical CLEAR COLUMN `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM SYNC REPLICA t_sizes_vertical; -- applies the metadata of the CLEAR
SELECT 'pending', id, `n.a`, `n.b` FROM t_sizes_vertical ORDER BY id;
OPTIMIZE TABLE t_sizes_vertical FINAL SETTINGS optimize_throw_if_noop = 1, alter_sync = 2;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_sizes_vertical' AND NOT is_done;
SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm, length(merged_from) FROM system.part_log
WHERE database = currentDatabase() AND table = 't_sizes_vertical' AND event_type = 'MergeParts';

-- Rewrites the part with the sizes that the merge wrote.
ALTER TABLE t_sizes_vertical MODIFY SETTING max_replicated_mutations_in_queue = 16;
ALTER TABLE t_sizes_vertical DELETE WHERE id = 2 SETTINGS mutations_sync = 2;
SELECT 'finished', id, `n.a`, `n.b` FROM t_sizes_vertical ORDER BY id;

DROP TABLE t_sizes_vertical SYNC;
