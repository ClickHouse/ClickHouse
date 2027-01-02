-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- `CLEAR COLUMN n` of a Nested group is a mutation of every column `n.x`. While it is not finished,
-- the sorting key cannot be changed to a key that depends on one of these columns: the mutation
-- could not be applied to the parts that a merge has written with the new key.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_clear_nested;

-- The parts are in the Compact format: in a Wide part, `CLEAR COLUMN` of a whole Nested group leaves the values,
-- see https://github.com/ClickHouse/ClickHouse/issues/137299
CREATE TABLE t_modify_key_clear_nested (a UInt64, b UInt64, n Nested(x UInt64, y UInt64))
ENGINE = MergeTree ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

SYSTEM STOP MERGES t_modify_key_clear_nested;

INSERT INTO t_modify_key_clear_nested VALUES (1, 30, [100], [1]), (2, 20, [200], [2]), (3, 10, [300], [3]);

ALTER TABLE t_modify_key_clear_nested CLEAR COLUMN n SETTINGS alter_sync = 0;

SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_clear_nested' AND NOT is_done;

-- The mutation names the group, and the key names a column of the group.
ALTER TABLE t_modify_key_clear_nested MODIFY ORDER BY n.x; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_clear_nested MODIFY ORDER BY (b, n.y); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key_clear_nested MODIFY ORDER BY length(n.x); -- { serverError BAD_ARGUMENTS }

SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_clear_nested';

-- Another column is fine.
ALTER TABLE t_modify_key_clear_nested MODIFY ORDER BY b;

SYSTEM START MERGES t_modify_key_clear_nested;

-- It waits for the mutation that clears the columns as well.
ALTER TABLE t_modify_key_clear_nested DELETE WHERE a = 0 SETTINGS mutations_sync = 2;

SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_clear_nested' AND NOT is_done;

-- Now the key can depend on the columns of the group.
ALTER TABLE t_modify_key_clear_nested MODIFY ORDER BY (b, n.x);

SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_clear_nested';

OPTIMIZE TABLE t_modify_key_clear_nested FINAL;

SELECT a, b, n.x, n.y FROM t_modify_key_clear_nested ORDER BY b;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_clear_nested' AND NOT is_done;

DROP TABLE t_modify_key_clear_nested;
