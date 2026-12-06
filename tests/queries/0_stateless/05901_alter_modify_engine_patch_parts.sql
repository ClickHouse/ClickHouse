-- Tags: no-shared-merge-tree
-- ^ no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

-- SummingMergeTree, AggregatingMergeTree and GraphiteMergeTree do not support patch parts, so they do not
-- refuse DETACH PARTITION with unapplied patches. MODIFY ENGINE to them is refused while such patches exist,
-- otherwise detaching and attaching a partition after the reload would silently revert the updates.

SET allow_experimental_alter_modify_engine = 1;
SET enable_lightweight_update = 1;
SET async_insert = 0;

DROP TABLE IF EXISTS t_modify_engine_patches;
CREATE TABLE t_modify_engine_patches (k UInt32, Path String, Time DateTime('UTC'), Value Float64, Version UInt32)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 1;

SYSTEM STOP MERGES t_modify_engine_patches;
INSERT INTO t_modify_engine_patches VALUES (1, 'a', '2020-01-01 00:00:00', 10, 1);
INSERT INTO t_modify_engine_patches VALUES (2, 'b', '2020-01-01 00:00:00', 10, 1);
UPDATE t_modify_engine_patches SET Value = 20 WHERE k = 1;

ALTER TABLE t_modify_engine_patches MODIFY ENGINE = SummingMergeTree; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_modify_engine_patches MODIFY ENGINE = AggregatingMergeTree; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_modify_engine_patches MODIFY ENGINE = GraphiteMergeTree('graphite_rollup'); -- { serverError SUPPORT_IS_DISABLED }
SELECT 'engine', engine FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_engine_patches';

-- Accepted once a merge has applied the patches, and the update survives DETACH / ATTACH PARTITION after the reload.
SYSTEM START MERGES t_modify_engine_patches;
OPTIMIZE TABLE t_modify_engine_patches FINAL;
ALTER TABLE t_modify_engine_patches MODIFY ENGINE = SummingMergeTree;
DETACH TABLE t_modify_engine_patches;
ATTACH TABLE t_modify_engine_patches;
SELECT 'engine', engine FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_engine_patches';

ALTER TABLE t_modify_engine_patches DETACH PARTITION tuple();
ALTER TABLE t_modify_engine_patches ATTACH PARTITION tuple();
SELECT k, Value FROM t_modify_engine_patches ORDER BY k;

DROP TABLE t_modify_engine_patches;

-- A target that supports patch parts keeps the guard, so MODIFY ENGINE to it is not refused.
CREATE TABLE t_modify_engine_patches (k UInt32, v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_modify_engine_patches;
INSERT INTO t_modify_engine_patches VALUES (1, 10);
UPDATE t_modify_engine_patches SET v = 20 WHERE k = 1;

ALTER TABLE t_modify_engine_patches MODIFY ENGINE = ReplacingMergeTree;
DETACH TABLE t_modify_engine_patches;
ATTACH TABLE t_modify_engine_patches;
SYSTEM STOP MERGES t_modify_engine_patches;
SELECT 'engine', engine FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_engine_patches';
ALTER TABLE t_modify_engine_patches DETACH PARTITION tuple(); -- { serverError SUPPORT_IS_DISABLED }
SELECT k, v FROM t_modify_engine_patches;

DROP TABLE t_modify_engine_patches;
