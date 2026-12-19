-- Tags: no-replicated-database, no-shared-merge-tree
-- Tag no-replicated-database, no-shared-merge-tree: replicated and shared tables remove the dropped parts at once

-- A long old_parts_lifetime, so that a kept part cannot age out while the test runs.
CREATE TABLE t_drop (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_drop_part (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_detach (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_replace (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_replace_merged (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_immediate (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_compat (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_src (k UInt32) ENGINE = MergeTree ORDER BY k;

SYSTEM STOP MERGES t_drop;
SYSTEM STOP MERGES t_drop_part;
SYSTEM STOP MERGES t_detach;
SYSTEM STOP MERGES t_replace;
SYSTEM STOP MERGES t_immediate;
SYSTEM STOP MERGES t_compat;

INSERT INTO t_drop VALUES (1), (2), (3);
INSERT INTO t_drop_part VALUES (1);
INSERT INTO t_drop_part VALUES (2);
INSERT INTO t_detach VALUES (1), (2), (3);
INSERT INTO t_replace VALUES (1), (2), (3);
INSERT INTO t_immediate VALUES (1), (2), (3);
INSERT INTO t_compat VALUES (1), (2), (3);
INSERT INTO t_src VALUES (4), (5);

ALTER TABLE t_drop DROP PARTITION tuple();
ALTER TABLE t_drop_part DROP PART 'all_1_1_0';
ALTER TABLE t_detach DETACH PARTITION tuple();
ALTER TABLE t_replace REPLACE PARTITION tuple() FROM t_src;
ALTER TABLE t_immediate DROP PARTITION tuple() SETTINGS drop_partition_removes_parts_immediately = 1;
ALTER TABLE t_compat DROP PARTITION tuple() SETTINGS compatibility = '26.11';

SELECT count() FROM t_drop;
SELECT k FROM t_drop_part ORDER BY k;
SELECT k FROM t_replace ORDER BY k;
SELECT count() FROM t_immediate;
SELECT count() FROM t_compat;

-- The removed parts stay on disk as inactive parts, unless asked to remove them at once.
SELECT table, name FROM system.parts
WHERE database = currentDatabase() AND table != 't_replace_merged' AND NOT active AND rows > 0 AND remove_time > toDateTime(0)
ORDER BY table, name;

-- The empty part that covers the dropped part is kept as well.
SELECT countIf(rows = 0), countIf(rows > 0) FROM system.parts WHERE database = currentDatabase() AND table = 't_drop';

SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_detach';
ALTER TABLE t_detach ATTACH PARTITION tuple();
SELECT count() FROM t_detach;

-- The parts outdated by an earlier merge keep their own removal time.
INSERT INTO t_replace_merged VALUES (1);
INSERT INTO t_replace_merged VALUES (2);
OPTIMIZE TABLE t_replace_merged FINAL;
SYSTEM STOP MERGES t_replace_merged;
ALTER TABLE t_replace_merged REPLACE PARTITION tuple() FROM t_src;
SELECT count() >= 3, countIf(remove_time = toDateTime(0)) FROM system.parts
WHERE database = currentDatabase() AND table = 't_replace_merged' AND NOT active AND rows > 0;

-- A reload does not bring the removed rows back.
DETACH TABLE t_drop;
ATTACH TABLE t_drop;
DETACH TABLE t_drop_part;
ATTACH TABLE t_drop_part;
DETACH TABLE t_replace;
ATTACH TABLE t_replace;
SELECT count() FROM t_drop;
SELECT k FROM t_drop_part ORDER BY k;
SELECT k FROM t_replace ORDER BY k;

-- Neither does a merge after the reload.
SYSTEM START MERGES t_replace;
INSERT INTO t_replace VALUES (6);
OPTIMIZE TABLE t_replace FINAL;
SELECT k FROM t_replace ORDER BY k;
DETACH TABLE t_replace;
ATTACH TABLE t_replace;
SELECT k FROM t_replace ORDER BY k;

-- A table in the deprecated format gets no covering part on REPLACE PARTITION, so the replaced part is not kept.
SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE t_replace_legacy (d Date, k UInt32) ENGINE = MergeTree(d, k, 8192);
CREATE TABLE t_src_legacy (d Date, k UInt32) ENGINE = MergeTree(d, k, 8192);
SYSTEM STOP MERGES t_replace_legacy;
INSERT INTO t_replace_legacy VALUES ('2020-01-01', 1);
INSERT INTO t_src_legacy VALUES ('2020-01-01', 2);
ALTER TABLE t_replace_legacy REPLACE PARTITION 202001 FROM t_src_legacy;
SELECT k FROM t_replace_legacy ORDER BY k;
SELECT countIf(remove_time > toDateTime(0)) FROM system.parts
WHERE database = currentDatabase() AND table = 't_replace_legacy' AND NOT active AND rows > 0;

-- After a reload the kept empty covering part is not active, so it is not detached again and it is not a source part.
CREATE TABLE t_detach_twice (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
SYSTEM STOP MERGES t_detach_twice;
INSERT INTO t_detach_twice VALUES (1), (2), (3);
ALTER TABLE t_detach_twice DETACH PARTITION tuple();
DETACH TABLE t_detach_twice;
ATTACH TABLE t_detach_twice;
ALTER TABLE t_detach_twice DETACH PARTITION tuple();
ALTER TABLE t_detach_twice ATTACH PARTITION tuple();
SELECT count() FROM t_detach_twice;

CREATE TABLE t_src_dropped (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_src_truncated (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_dst (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_src_dropped VALUES (1);
INSERT INTO t_src_truncated VALUES (1);
INSERT INTO t_dst VALUES (100);
ALTER TABLE t_src_dropped DROP PARTITION tuple();
TRUNCATE TABLE t_src_truncated;
DETACH TABLE t_src_dropped;
ATTACH TABLE t_src_dropped;
DETACH TABLE t_src_truncated;
ATTACH TABLE t_src_truncated;
ALTER TABLE t_dst REPLACE PARTITION tuple() FROM t_src_dropped SETTINGS allow_replace_partition_from_empty_source = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_dst REPLACE PARTITION tuple() FROM t_src_truncated SETTINGS allow_replace_partition_from_empty_source = 0; -- { serverError BAD_ARGUMENTS }
SELECT k FROM t_dst;

-- The empty covering part stays on disk while the parts it covers are not loaded yet.
CREATE TABLE t_slow_load (k UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
    sleep_before_loading_outdated_parts_ms = 4000;
INSERT INTO t_slow_load VALUES (1);
ALTER TABLE t_slow_load DROP PARTITION tuple();
DETACH TABLE t_slow_load;
ATTACH TABLE t_slow_load;
SELECT sleep(2) FORMAT Null;
DETACH TABLE t_slow_load;
ATTACH TABLE t_slow_load;
SELECT count() FROM t_slow_load;
