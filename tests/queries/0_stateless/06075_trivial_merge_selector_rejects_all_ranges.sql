-- The 'Trivial' merge selector walks the partitions from the one with the most parts, looks at
-- windows of 10 consecutive parts and restarts a window when the next part has a lower level.
-- Here no window fits into max_bytes_to_merge_at_max_space_in_pool, so no merge can be assigned
-- and OPTIMIZE is a no-op that optimize_throw_if_noop turns into CANNOT_ASSIGN_OPTIMIZE.
-- Expected behaviour: docs/en/sql-reference/statements/optimize.md (optimize_throw_if_noop),
-- docs/en/operations/settings/merge-tree-settings.md (merge_selector_algorithm,
-- max_bytes_to_merge_at_max_space_in_pool).
-- Known issue, not asserted here: the selector skips an eligible 10-part partition that follows a
-- partition beginning with a level drop, https://github.com/ClickHouse/ClickHouse/issues/139336 .
-- The expected result below is the same whether or not that issue is fixed, because no window of
-- either partition fits into the one-byte limit.

DROP TABLE IF EXISTS t_trivial_selector;

CREATE TABLE t_trivial_selector (p UInt8, k UInt64)
ENGINE = MergeTree
PARTITION BY p
ORDER BY p
SETTINGS merge_selector_algorithm = 'Trivial',
         -- one byte: no range of parts ever fits, so neither a background merge nor OPTIMIZE
         -- can assign one and the layout built below stays as it is
         max_bytes_to_merge_at_max_space_in_pool = 1,
         min_age_to_force_merge_seconds = 0,
         min_age_to_force_merge_on_partition_only = 0,
         parts_to_delay_insert = 1000,
         parts_to_throw_insert = 2000;

-- Partition 0 gets 11 parts: one part of level 1 (merged with FINAL, which has no size limit),
-- then 10 parts of level 0. The level drop after the first part restarts the window.
INSERT INTO t_trivial_selector VALUES (0, 1);
INSERT INTO t_trivial_selector VALUES (0, 2);
OPTIMIZE TABLE t_trivial_selector PARTITION 0 FINAL SETTINGS optimize_throw_if_noop = 1;

INSERT INTO t_trivial_selector VALUES (0, 3);
INSERT INTO t_trivial_selector VALUES (0, 4);
INSERT INTO t_trivial_selector VALUES (0, 5);
INSERT INTO t_trivial_selector VALUES (0, 6);
INSERT INTO t_trivial_selector VALUES (0, 7);
INSERT INTO t_trivial_selector VALUES (0, 8);
INSERT INTO t_trivial_selector VALUES (0, 9);
INSERT INTO t_trivial_selector VALUES (0, 10);
INSERT INTO t_trivial_selector VALUES (0, 11);
INSERT INTO t_trivial_selector VALUES (0, 12);

-- Partition 1 gets 10 parts of level 0: a second partition that the selector reaches only after
-- it gave up on the larger one.
INSERT INTO t_trivial_selector VALUES (1, 13);
INSERT INTO t_trivial_selector VALUES (1, 14);
INSERT INTO t_trivial_selector VALUES (1, 15);
INSERT INTO t_trivial_selector VALUES (1, 16);
INSERT INTO t_trivial_selector VALUES (1, 17);
INSERT INTO t_trivial_selector VALUES (1, 18);
INSERT INTO t_trivial_selector VALUES (1, 19);
INSERT INTO t_trivial_selector VALUES (1, 20);
INSERT INTO t_trivial_selector VALUES (1, 21);
INSERT INTO t_trivial_selector VALUES (1, 22);

SELECT 'rows', count() FROM t_trivial_selector;
SELECT 'parts', count(), countIf(level = 1) FROM system.parts
WHERE active AND database = currentDatabase() AND table = 't_trivial_selector';

-- Both partitions hold enough parts for a window, but every window is rejected by the size
-- constraint, so the selector returns nothing.
OPTIMIZE TABLE t_trivial_selector SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

-- Nothing was merged: the same rows in the same number of parts.
SELECT 'rows after', count() FROM t_trivial_selector;
SELECT 'parts after', count(), countIf(level = 1) FROM system.parts
WHERE active AND database = currentDatabase() AND table = 't_trivial_selector';

DROP TABLE t_trivial_selector;
