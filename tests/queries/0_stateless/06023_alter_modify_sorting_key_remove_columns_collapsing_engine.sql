-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- ALTER TABLE ... MODIFY ORDER BY can remove the last columns of the sorting key if the primary key stays a prefix of it:
-- the existing data parts are still sorted by the new key. But an engine that merges the rows with equal values
-- of the sorting key into one relies on the rows of a merged part being different by it, and rows that were different
-- become equal by the shorter key. With `allow_experimental_modify_sorting_key`, such an ALTER starts a new version
-- of the sorting key, so the existing parts are not taken for merged: FINAL collapses their rows, and merges rewrite them.

SET allow_experimental_modify_sorting_key = 1;
-- The test is about the order of rows in the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_shorter_replacing;
DROP TABLE IF EXISTS t_modify_key_shorter_summing;
DROP TABLE IF EXISTS t_modify_key_shorter_ordinary;

SELECT '-- ReplacingMergeTree';
CREATE TABLE t_modify_key_shorter_replacing (a UInt64, b UInt64, v UInt64)
ENGINE = ReplacingMergeTree PRIMARY KEY a ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_shorter_replacing VALUES (1, 1, 1), (1, 2, 2), (2, 1, 3);
OPTIMIZE TABLE t_modify_key_shorter_replacing FINAL;

ALTER TABLE t_modify_key_shorter_replacing MODIFY ORDER BY a;

SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_shorter_replacing';
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_shorter_replacing' AND active GROUP BY ALL ORDER BY ALL;
SELECT count() FROM t_modify_key_shorter_replacing;
SELECT a, b, v FROM t_modify_key_shorter_replacing FINAL ORDER BY a;

INSERT INTO t_modify_key_shorter_replacing VALUES (1, 3, 4);
SELECT a, b, v FROM t_modify_key_shorter_replacing FINAL ORDER BY a;

OPTIMIZE TABLE t_modify_key_shorter_replacing FINAL;
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_shorter_replacing' AND active GROUP BY ALL ORDER BY ALL;
SELECT a, b, v FROM t_modify_key_shorter_replacing ORDER BY a;

SELECT '-- SummingMergeTree';
CREATE TABLE t_modify_key_shorter_summing (a UInt64, b UInt64, v UInt64)
ENGINE = SummingMergeTree PRIMARY KEY a ORDER BY (a, b)
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key_shorter_summing VALUES (1, 1, 1), (1, 2, 2), (2, 1, 3);
OPTIMIZE TABLE t_modify_key_shorter_summing FINAL;

ALTER TABLE t_modify_key_shorter_summing MODIFY ORDER BY a;

SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_shorter_summing' AND active GROUP BY ALL ORDER BY ALL;
SELECT a, v FROM t_modify_key_shorter_summing FINAL ORDER BY a;
OPTIMIZE TABLE t_modify_key_shorter_summing FINAL;
SELECT a, v FROM t_modify_key_shorter_summing ORDER BY a;

SELECT '-- MergeTree: the rows are not merged, so the existing parts satisfy the shorter key';
CREATE TABLE t_modify_key_shorter_ordinary (a UInt64, b UInt64, v UInt64)
ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, b);

INSERT INTO t_modify_key_shorter_ordinary VALUES (1, 1, 1), (1, 2, 2), (2, 1, 3);
ALTER TABLE t_modify_key_shorter_ordinary MODIFY ORDER BY a;

SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_shorter_ordinary';
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_shorter_ordinary' AND active GROUP BY ALL ORDER BY ALL;
SELECT count() FROM t_modify_key_shorter_ordinary;

SELECT '-- adding columns to the end of the key does not make rows equal';
ALTER TABLE t_modify_key_shorter_replacing ADD COLUMN c UInt64, MODIFY ORDER BY (a, c);
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_shorter_replacing' AND active GROUP BY ALL ORDER BY ALL;

DROP TABLE t_modify_key_shorter_replacing;
DROP TABLE t_modify_key_shorter_summing;
DROP TABLE t_modify_key_shorter_ordinary;
