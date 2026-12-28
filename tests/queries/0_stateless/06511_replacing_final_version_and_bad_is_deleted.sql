-- ReplacingMergeTree with FINAL over several parts: the row with the greatest `ver` wins
-- (docs/reference/engines/table-engines/mergetree-family/replacingmergetree.mdx: "with ver - the row
-- with the biggest ver 'wins'"), and a merge that meets an `is_deleted` value outside {0, 1} is
-- rejected with INCORRECT_DATA (src/Storages/MergeTree/MergeTreeSettings.cpp, setting
-- add_implicit_is_deleted_column_constraint_for_replacing_engine: "inserts into a ReplacingMergeTree
-- table reject rows whose `is_deleted` column is not `0` or `1`. A part with another value cannot be
-- merged."; docs, section `is_deleted`: `1` is a "deleted" row, `0` is a "state" row).

SET optimize_on_insert = 0;
SET do_not_merge_across_partitions_select_final = 0;
SET enable_automatic_decision_for_merging_across_partitions_for_final = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_threads = 1;

DROP TABLE IF EXISTS t_replacing_ver;

CREATE TABLE t_replacing_ver (p UInt8, k UInt32, v UInt32, ver UInt32)
ENGINE = ReplacingMergeTree(ver)
PARTITION BY p
ORDER BY k
SETTINGS index_granularity = 8192;

-- The two partitions hold interleaving key ranges, [1, 3] and [2, 4], and no key of one partition
-- occurs in the other one, so only replacement inside a partition decides the result below.
INSERT INTO t_replacing_ver VALUES (0, 1, 10, 1), (0, 3, 30, 1);
INSERT INTO t_replacing_ver VALUES (0, 1, 11, 2);
INSERT INTO t_replacing_ver VALUES (1, 2, 20, 1), (1, 4, 40, 1);
INSERT INTO t_replacing_ver VALUES (1, 2, 21, 2);

-- Leaves one merged part per partition, so the FINAL below merges two parts of level > 0.
OPTIMIZE TABLE t_replacing_ver FINAL;

-- k = 1 keeps v = 11 (ver 2 beats ver 1) and k = 2 keeps v = 21, the other two keys are unique.
SELECT k, v FROM t_replacing_ver FINAL ORDER BY k;

DROP TABLE t_replacing_ver;

DROP TABLE IF EXISTS t_replacing_is_deleted;

CREATE TABLE t_replacing_is_deleted (k UInt32, v UInt32, ver UInt32, is_deleted UInt8)
ENGINE = ReplacingMergeTree(ver, is_deleted)
ORDER BY k
SETTINGS index_granularity = 8192, add_implicit_is_deleted_column_constraint_for_replacing_engine = 0;

-- The insert-time check is off, so the invalid value reaches the part and the merge rejects it.
INSERT INTO t_replacing_is_deleted VALUES (1, 10, 1, 0), (2, 20, 1, 2);

SELECT k, v FROM t_replacing_is_deleted FINAL ORDER BY k; -- { serverError INCORRECT_DATA }

DROP TABLE t_replacing_is_deleted;
