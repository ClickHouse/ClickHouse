-- Tags: no-shared-merge-tree
-- ^ no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

-- After ALTER TABLE ... MODIFY ENGINE the levels of the parts written by the previous engine are not
-- a proof that their rows are merged (see 06137_alter_modify_engine_part_levels). A part carries its
-- level when it leaves the table and comes back, or goes to another table: through `detached`,
-- through a backup, and through ATTACH PARTITION FROM. The level must not become trusted on the way.

SET allow_experimental_alter_modify_engine = 1;
SET async_insert = 0;
SET optimize_on_insert = 1;
SET optimize_throw_if_noop = 0;

SELECT '-- A part detached before the change and attached after it';

DROP TABLE IF EXISTS t_levels_detached;
CREATE TABLE t_levels_detached (p UInt8, k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k;

-- The detached part has a higher level than every part that stays in the table.
INSERT INTO t_levels_detached VALUES (1, 1, 100), (1, 1, 200);
OPTIMIZE TABLE t_levels_detached PARTITION 1 FINAL;
OPTIMIZE TABLE t_levels_detached PARTITION 1 FINAL;
ALTER TABLE t_levels_detached DETACH PARTITION 1;
INSERT INTO t_levels_detached VALUES (0, 5, 500);

ALTER TABLE t_levels_detached MODIFY ENGINE = ReplacingMergeTree(v);
DETACH TABLE t_levels_detached;
ATTACH TABLE t_levels_detached;

ALTER TABLE t_levels_detached ATTACH PARTITION 1;
SELECT 'final', count(), sum(v) FROM t_levels_detached FINAL;
SELECT 'final, no merge across partitions', count(), sum(v) FROM t_levels_detached FINAL SETTINGS do_not_merge_across_partitions_select_final = 1;
OPTIMIZE TABLE t_levels_detached PARTITION 1 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'merged', count(), sum(v) FROM t_levels_detached;

-- A part that the new engine has merged keeps being merged after DETACH and ATTACH.
ALTER TABLE t_levels_detached DETACH PARTITION 1;
ALTER TABLE t_levels_detached ATTACH PARTITION 1;
CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_detached' AND active;
OPTIMIZE TABLE t_levels_detached PARTITION 1 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'skipped', (SELECT arraySort(groupArray(name)) FROM parts_before) = (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_detached' AND active);
DROP TABLE parts_before;

DROP TABLE t_levels_detached;

SELECT '-- A backup of a table whose engine was changed';

DROP TABLE IF EXISTS t_levels_backup;
DROP TABLE IF EXISTS t_levels_restored;
DROP TABLE IF EXISTS t_levels_restored_pending;
CREATE TABLE t_levels_backup (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_levels_backup VALUES (1, 100), (1, 200);
OPTIMIZE TABLE t_levels_backup FINAL;

ALTER TABLE t_levels_backup MODIFY ENGINE = ReplacingMergeTree(v);

-- While the change is pending: the backup has the new engine in the definition of the table.
BACKUP TABLE t_levels_backup TO Memory('06138_levels_pending') FORMAT Null;
RESTORE TABLE t_levels_backup AS t_levels_restored_pending FROM Memory('06138_levels_pending') FORMAT Null;
SELECT 'restored, pending', engine FROM system.tables WHERE database = currentDatabase() AND name = 't_levels_restored_pending';
SELECT 'restored, pending, plain', count(), sum(v) FROM t_levels_restored_pending;
SELECT 'restored, pending, final', count(), sum(v) FROM t_levels_restored_pending FINAL;
OPTIMIZE TABLE t_levels_restored_pending FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'restored, pending, merged', count(), sum(v) FROM t_levels_restored_pending;

DETACH TABLE t_levels_backup;
ATTACH TABLE t_levels_backup;

-- After the change is applied.
BACKUP TABLE t_levels_backup TO Memory('06138_levels') FORMAT Null;
RESTORE TABLE t_levels_backup AS t_levels_restored FROM Memory('06138_levels') FORMAT Null;
SELECT 'restored, plain', count(), sum(v) FROM t_levels_restored;
SELECT 'restored, final', count(), sum(v) FROM t_levels_restored FINAL;
OPTIMIZE TABLE t_levels_restored FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'restored, merged', count(), sum(v) FROM t_levels_restored;

DROP TABLE t_levels_restored;
DROP TABLE t_levels_restored_pending;

SELECT '-- A part attached from a table whose engine was changed';

DROP TABLE IF EXISTS t_levels_adopted;
CREATE TABLE t_levels_adopted AS t_levels_backup;
SELECT 'engines', (SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_levels_backup'), (SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_levels_adopted');

ALTER TABLE t_levels_adopted ATTACH PARTITION tuple() FROM t_levels_backup;
SELECT 'adopted, plain', count(), sum(v) FROM t_levels_adopted;
SELECT 'adopted, final', count(), sum(v) FROM t_levels_adopted FINAL;
OPTIMIZE TABLE t_levels_adopted FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'adopted, merged', count(), sum(v) FROM t_levels_adopted;

-- A part that the source table has merged by its current engine is adopted as a merged one.
DROP TABLE IF EXISTS t_levels_adopted_merged;
CREATE TABLE t_levels_adopted_merged AS t_levels_backup;
OPTIMIZE TABLE t_levels_backup FINAL;
ALTER TABLE t_levels_adopted_merged ATTACH PARTITION tuple() FROM t_levels_backup;
CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_adopted_merged' AND active;
OPTIMIZE TABLE t_levels_adopted_merged FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'adopted merged, skipped', (SELECT arraySort(groupArray(name)) FROM parts_before) = (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_levels_adopted_merged' AND active);
DROP TABLE parts_before;
SELECT 'adopted merged, final', count(), sum(v) FROM t_levels_adopted_merged FINAL;

DROP TABLE t_levels_adopted_merged;
DROP TABLE t_levels_adopted;
DROP TABLE t_levels_backup;
