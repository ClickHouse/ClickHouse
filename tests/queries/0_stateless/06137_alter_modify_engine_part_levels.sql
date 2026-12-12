-- Tags: no-shared-merge-tree
-- ^ no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

-- A non-zero level of a part is a proof that the engine of the table has merged its rows: reading
-- with FINAL and merges do not look for duplicate keys inside such a part. The parts that exist when
-- ALTER TABLE ... MODIFY ENGINE takes effect were merged by another engine, so their levels must not
-- be taken for such a proof, while the parts that the new engine merges must be.

SET allow_experimental_alter_modify_engine = 1;
SET async_insert = 0;
SET optimize_on_insert = 1;
SET optimize_throw_if_noop = 0;

SELECT '-- MergeTree to ReplacingMergeTree';

DROP TABLE IF EXISTS t_levels_replacing;
CREATE TABLE t_levels_replacing (p UInt8, k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k;

-- One part of a non-zero level with two rows of one key: a merge of MergeTree keeps both.
INSERT INTO t_levels_replacing VALUES (0, 1, 100), (0, 1, 200), (0, 2, 300);
OPTIMIZE TABLE t_levels_replacing FINAL;
SELECT 'parts', count(), sum(rows), min(level) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_replacing' AND active;

ALTER TABLE t_levels_replacing MODIFY ENGINE = ReplacingMergeTree(v);
DETACH TABLE t_levels_replacing;
ATTACH TABLE t_levels_replacing;

SELECT 'final', count(), sum(v) FROM t_levels_replacing FINAL;
SELECT 'final, no merge across partitions', count(), sum(v) FROM t_levels_replacing FINAL SETTINGS do_not_merge_across_partitions_select_final = 1;
SELECT 'final, no split of ranges', count(), sum(v) FROM t_levels_replacing FINAL SETTINGS split_parts_ranges_into_intersecting_and_non_intersecting_final = 0;
SELECT 'final, vertical', count(), sum(v) FROM t_levels_replacing FINAL SETTINGS enable_vertical_final = 1;
SELECT 'final, not vertical', count(), sum(v) FROM t_levels_replacing FINAL SETTINGS enable_vertical_final = 0;
SELECT 'final, in order', k, v FROM t_levels_replacing FINAL ORDER BY k LIMIT 10 SETTINGS optimize_read_in_order = 1;

-- What is known about the levels is stored, so another load of the table changes nothing.
DETACH TABLE t_levels_replacing;
ATTACH TABLE t_levels_replacing;
SELECT 'final after another load', count(), sum(v) FROM t_levels_replacing FINAL;

-- The only part of the partition has a non-zero level, but it is not merged by this engine,
-- so `optimize_skip_merged_partitions` does not skip it.
OPTIMIZE TABLE t_levels_replacing PARTITION 0 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'merged', count(), sum(v) FROM t_levels_replacing;

-- Now it is merged by this engine, and it is skipped: the part stays the same.
CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_replacing' AND active;
OPTIMIZE TABLE t_levels_replacing PARTITION 0 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'skipped', (SELECT arraySort(groupArray(name)) FROM parts_before) = (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_replacing' AND active);
DROP TABLE parts_before;

-- So is a part that the new engine merges on insert.
INSERT INTO t_levels_replacing VALUES (1, 3, 1), (1, 3, 2);
SELECT 'inserted, merged on insert', count(), sum(v) FROM t_levels_replacing WHERE p = 1;
CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_replacing' AND active;
OPTIMIZE TABLE t_levels_replacing PARTITION 1 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'skipped', (SELECT arraySort(groupArray(name)) FROM parts_before) = (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_replacing' AND active);
DROP TABLE parts_before;

-- And a part that is not merged on insert is not.
INSERT INTO t_levels_replacing SETTINGS optimize_on_insert = 0 VALUES (2, 4, 1), (2, 4, 2);
SELECT 'inserted, not merged on insert', count(), sum(v) FROM t_levels_replacing WHERE p = 2;
OPTIMIZE TABLE t_levels_replacing PARTITION 2 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'merged', count(), sum(v) FROM t_levels_replacing WHERE p = 2;

DROP TABLE t_levels_replacing;

SELECT '-- MergeTree to SummingMergeTree, with a merge while the change is pending';

DROP TABLE IF EXISTS t_levels_summing;
CREATE TABLE t_levels_summing (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_levels_summing VALUES (1, 1), (1, 2), (2, 10);
ALTER TABLE t_levels_summing MODIFY ENGINE = SummingMergeTree;

-- The table works as MergeTree until it is loaded again, so this merge does not sum anything,
-- and its result has a higher level than the parts had at the time of the ALTER.
INSERT INTO t_levels_summing VALUES (1, 4), (2, 20), (2, 30);
OPTIMIZE TABLE t_levels_summing FINAL;
OPTIMIZE TABLE t_levels_summing FINAL;
SELECT 'pending', count(), sum(v) FROM t_levels_summing;

DETACH TABLE t_levels_summing;
ATTACH TABLE t_levels_summing;

SELECT 'final', k, v FROM t_levels_summing FINAL ORDER BY k;
SELECT 'final, no merge across partitions', k, v FROM t_levels_summing FINAL ORDER BY k SETTINGS do_not_merge_across_partitions_select_final = 1;
OPTIMIZE TABLE t_levels_summing FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'merged', k, v FROM t_levels_summing ORDER BY k;

DROP TABLE t_levels_summing;

SELECT '-- MergeTree to CollapsingMergeTree to ReplacingMergeTree';

DROP TABLE IF EXISTS t_levels_twice;
CREATE TABLE t_levels_twice (k UInt64, sign Int8) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_levels_twice VALUES (1, 1), (1, -1), (2, -1), (2, 1);
OPTIMIZE TABLE t_levels_twice FINAL;

ALTER TABLE t_levels_twice MODIFY ENGINE = CollapsingMergeTree(sign);
DETACH TABLE t_levels_twice;
ATTACH TABLE t_levels_twice;

-- The rows of key 1 cancel each other. The rows of key 2 are a cancel row followed by a state row,
-- which is not a pair: FINAL shows the state row, and a merge of CollapsingMergeTree keeps both rows.
SELECT 'collapsing, final', k, sign FROM t_levels_twice FINAL ORDER BY k, sign;
OPTIMIZE TABLE t_levels_twice FINAL;
SELECT 'collapsing, merged', k, sign FROM t_levels_twice ORDER BY k, sign;

-- The second change: the part that CollapsingMergeTree has merged is not merged for ReplacingMergeTree.
ALTER TABLE t_levels_twice MODIFY ENGINE = ReplacingMergeTree;
DETACH TABLE t_levels_twice;
ATTACH TABLE t_levels_twice;

SELECT 'replacing, final', k, sign FROM t_levels_twice FINAL ORDER BY k;
OPTIMIZE TABLE t_levels_twice FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'replacing, merged', k, sign FROM t_levels_twice ORDER BY k;

DROP TABLE t_levels_twice;

SELECT '-- The same merge semantics: the levels stay trusted';

DROP TABLE IF EXISTS t_levels_same;
CREATE TABLE t_levels_same (k UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;

INSERT INTO t_levels_same VALUES (1, 100), (1, 200);
OPTIMIZE TABLE t_levels_same FINAL;

ALTER TABLE t_levels_same MODIFY ENGINE = ReplacingMergeTree(v);
DETACH TABLE t_levels_same;
ATTACH TABLE t_levels_same;

CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_same' AND active;
OPTIMIZE TABLE t_levels_same FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'skipped', (SELECT arraySort(groupArray(name)) FROM parts_before) = (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_same' AND active);
DROP TABLE parts_before;
SELECT 'final', count(), sum(v) FROM t_levels_same FINAL;

DROP TABLE t_levels_same;
