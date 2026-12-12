-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A merge sorts its source parts that have a previous sorting key. The consecutive ones are sorted together,
-- and the rows with equal values of the sorting key stay in the order of the parts, as in a merge of sorted parts:
-- ReplacingMergeTree without a version keeps the row of the last part.

SET allow_experimental_modify_sorting_key = 1;
SET optimize_on_insert = 0;
-- The test shows which of the rows of a part with equal values of the new sorting key is kept: the last one
-- in the order of the part, which is the order of the previous sorting key as it is written here.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_order;
DROP TABLE IF EXISTS t_modify_key_order_external;
DROP TABLE IF EXISTS t_modify_key_order_between;
DROP TABLE IF EXISTS t_modify_key_order_source;

CREATE TABLE t_modify_key_order (a UInt64, b UInt64, part String)
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_order;

-- Three parts with the previous sorting key `a`. Every value of `b` is in each of them, in different rows by `a`.
INSERT INTO t_modify_key_order SELECT number, number % 100, 'first' FROM numbers(1000);
INSERT INTO t_modify_key_order SELECT number + 1000, (number + 50) % 100, 'second' FROM numbers(1000);
INSERT INTO t_modify_key_order SELECT number + 2000, (number + 70) % 100, 'third' FROM numbers(1000);

ALTER TABLE t_modify_key_order MODIFY ORDER BY b;

SELECT '-- before the merge';
SELECT count(), uniqExact(b) FROM t_modify_key_order;
SELECT part, count() FROM t_modify_key_order FINAL GROUP BY part ORDER BY part;
SELECT b, a, part FROM t_modify_key_order FINAL ORDER BY b LIMIT 3;

SYSTEM START MERGES t_modify_key_order;
OPTIMIZE TABLE t_modify_key_order FINAL;

SELECT '-- the last row of the last part is kept for every value of the sorting key';
SELECT count(), uniqExact(b) FROM t_modify_key_order;
SELECT part, count() FROM t_modify_key_order GROUP BY part ORDER BY part;
SELECT b, a, part FROM t_modify_key_order ORDER BY b LIMIT 3;
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_order' AND active;

SELECT '-- a part with the current sorting key between the parts with the previous one';
CREATE TABLE t_modify_key_order_between (a UInt64, b UInt64, part String)
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_key_order_source AS t_modify_key_order_between;

SYSTEM STOP MERGES t_modify_key_order_between;
INSERT INTO t_modify_key_order_between SELECT number, number % 100, 'first' FROM numbers(1000);
INSERT INTO t_modify_key_order_source SELECT number + 1000, (number + 50) % 100, 'second' FROM numbers(1000);
ALTER TABLE t_modify_key_order_between MODIFY ORDER BY b;
ALTER TABLE t_modify_key_order_source MODIFY ORDER BY b;
INSERT INTO t_modify_key_order_between SELECT number + 2000, (number + 70) % 100, 'third' FROM numbers(1000);
-- The part of the other table comes after the part with the current sorting key, with the previous one.
ALTER TABLE t_modify_key_order_between ATTACH PARTITION tuple() FROM t_modify_key_order_source;
SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_order_between' AND active ORDER BY name;
SELECT part, count() FROM t_modify_key_order_between FINAL GROUP BY part ORDER BY part;

SYSTEM START MERGES t_modify_key_order_between;
OPTIMIZE TABLE t_modify_key_order_between FINAL;
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_order_between' AND active;
SELECT part, count() FROM t_modify_key_order_between GROUP BY part ORDER BY part;
SELECT b, a, part FROM t_modify_key_order_between ORDER BY b LIMIT 3;

SELECT '-- the same with the rows sorted on disk';
CREATE TABLE t_modify_key_order_external (a UInt64, b UInt64, part String)
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0,
    merge_max_bytes_before_external_sort = 1, merge_max_block_size = 128;

SYSTEM STOP MERGES t_modify_key_order_external;
INSERT INTO t_modify_key_order_external SELECT number, number % 100, 'first' FROM numbers(10000);
INSERT INTO t_modify_key_order_external SELECT number + 10000, (number + 50) % 100, 'second' FROM numbers(10000);
INSERT INTO t_modify_key_order_external SELECT number + 20000, (number + 70) % 100, 'third' FROM numbers(10000);
ALTER TABLE t_modify_key_order_external MODIFY ORDER BY b;
SYSTEM START MERGES t_modify_key_order_external;
OPTIMIZE TABLE t_modify_key_order_external FINAL;

SELECT count(), uniqExact(b) FROM t_modify_key_order_external;
SELECT part, count() FROM t_modify_key_order_external GROUP BY part ORDER BY part;
SELECT b, a, part FROM t_modify_key_order_external ORDER BY b LIMIT 3;
SELECT arraySort(groupArray(b)) = groupArray(b) FROM (SELECT b FROM t_modify_key_order_external ORDER BY _part_offset);

DROP TABLE t_modify_key_order;
DROP TABLE t_modify_key_order_external;
DROP TABLE t_modify_key_order_between;
DROP TABLE t_modify_key_order_source;
