-- Tags: no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to an arbitrary key yet
-- no-replicated-database: DETACH PARTITION and ATTACH PARTITION of the detached parts

-- A data part keeps a column named `_part_offset` that was dropped from the table while the part was detached.
-- After the sorting key is changed, such a part has to be sorted with the offsets of its rows, and its column would hide
-- the virtual column: `FINAL` and the merge refuse it instead of keeping another row of the rows with equal keys.

SET allow_experimental_modify_sorting_key = 1, allow_reserved_column_names = 1;
-- The rows with equal new keys are ordered by their positions in the part, so the part has to keep the order of `a`.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_detached_part_offset;

CREATE TABLE t_detached_part_offset (a UInt64, b UInt64, _part_offset UInt64)
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_detached_part_offset VALUES (1, 1, 3), (2, 1, 2), (3, 1, 1);
ALTER TABLE t_detached_part_offset DETACH PARTITION tuple();
ALTER TABLE t_detached_part_offset DROP COLUMN _part_offset;
ALTER TABLE t_detached_part_offset MODIFY ORDER BY b;
ALTER TABLE t_detached_part_offset ATTACH PARTITION tuple();

SELECT a, b FROM t_detached_part_offset FINAL; -- { serverError NOT_IMPLEMENTED }
OPTIMIZE TABLE t_detached_part_offset FINAL; -- { serverError NOT_IMPLEMENTED }
SELECT a, b FROM t_detached_part_offset ORDER BY a;

-- A part without such a column is sorted with the offsets of its rows: the last row wins.
DROP TABLE t_detached_part_offset;
CREATE TABLE t_detached_part_offset (a UInt64, b UInt64)
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_detached_part_offset VALUES (1, 1), (2, 1), (3, 1);
ALTER TABLE t_detached_part_offset MODIFY ORDER BY b;
SELECT a, b FROM t_detached_part_offset FINAL;
OPTIMIZE TABLE t_detached_part_offset FINAL;
SELECT a, b FROM t_detached_part_offset;

DROP TABLE t_detached_part_offset;
