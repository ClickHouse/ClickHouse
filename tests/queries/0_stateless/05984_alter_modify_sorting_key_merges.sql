-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- Merges of data parts that were written with different versions of the sorting key:
-- the rows of the parts with a previous sorting key are sorted by the current one before merging.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_merges;

-- The thresholds make every merge vertical when it can be, and make the sorting use temporary files on disk.
CREATE TABLE t_modify_key_merges
(
    a UInt64, b UInt64, c String,
    PROJECTION p_agg (SELECT b % 10, count(), sum(a) GROUP BY b % 10),
    PROJECTION p_ord (SELECT a, b, c ORDER BY c)
)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, merge_max_bytes_before_external_sort = 30000,
    merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_merges;

INSERT INTO t_modify_key_merges SELECT number, cityHash64(number) % 1000, toString(number % 300) FROM numbers(5000);
INSERT INTO t_modify_key_merges SELECT number + 5000, cityHash64(number + 1) % 1000, toString(number % 300) FROM numbers(5000);

ALTER TABLE t_modify_key_merges MODIFY ORDER BY (b, a);

INSERT INTO t_modify_key_merges SELECT number + 10000, cityHash64(number + 2) % 1000, toString(number % 300) FROM numbers(5000);

SELECT '-- before the merge';
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_merges' AND active ORDER BY name;
SELECT count(), sum(a), sum(b), sum(cityHash64(c)) FROM t_modify_key_merges;
SELECT b % 10 AS k, count(), sum(a) FROM t_modify_key_merges GROUP BY k ORDER BY k LIMIT 3;
SELECT a, b FROM t_modify_key_merges WHERE c = '77' ORDER BY a LIMIT 3;
SELECT count() FROM t_modify_key_merges WHERE b = 500;

SELECT '-- the parts with the previous and with the current sorting key are merged together';
SYSTEM START MERGES t_modify_key_merges;
OPTIMIZE TABLE t_modify_key_merges FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_merges' AND active ORDER BY name;
SELECT count(), sum(a), sum(b), sum(cityHash64(c)) FROM t_modify_key_merges;
SELECT arraySort(groupArray((b, a))) = groupArray((b, a)) FROM (SELECT b, a FROM t_modify_key_merges ORDER BY _part_offset);
SELECT b % 10 AS k, count(), sum(a) FROM t_modify_key_merges GROUP BY k ORDER BY k LIMIT 3;
SELECT a, b FROM t_modify_key_merges WHERE c = '77' ORDER BY a LIMIT 3;
SELECT count() FROM t_modify_key_merges WHERE b = 500 SETTINGS max_rows_to_read = 1000;

SELECT '-- the parts with the current sorting key are merged as usual';
INSERT INTO t_modify_key_merges SELECT number + 15000, cityHash64(number + 3) % 1000, toString(number % 300) FROM numbers(5000);
OPTIMIZE TABLE t_modify_key_merges FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_merges' AND active ORDER BY name;
SELECT arraySort(groupArray((b, a))) = groupArray((b, a)) FROM (SELECT b, a FROM t_modify_key_merges ORDER BY _part_offset);

SYSTEM FLUSH LOGS part_log;
SELECT rows, merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 't_modify_key_merges' AND event_type = 'MergeParts' AND part_type != 'Unknown'
ORDER BY event_time_microseconds;

DROP TABLE t_modify_key_merges;

SELECT '-- a single part of a partition is merged to get the current sorting key';
DROP TABLE IF EXISTS t_modify_key_single;
CREATE TABLE t_modify_key_single (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO t_modify_key_single SELECT number, 1000 - number FROM numbers(1000);
INSERT INTO t_modify_key_single SELECT number + 1000, 2000 - number FROM numbers(1000);
OPTIMIZE TABLE t_modify_key_single FINAL;
ALTER TABLE t_modify_key_single MODIFY ORDER BY b;
SELECT rows, level, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_single' AND active;
OPTIMIZE TABLE t_modify_key_single FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT rows, level, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_single' AND active;
OPTIMIZE TABLE t_modify_key_single FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT rows, level, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_single' AND active;
SELECT arraySort(groupArray(b)) = groupArray(b) FROM (SELECT b FROM t_modify_key_single ORDER BY _part_offset);
DROP TABLE t_modify_key_single;

SELECT '-- the rows are collapsed by the current sorting key';
DROP TABLE IF EXISTS t_modify_key_summing;
CREATE TABLE t_modify_key_summing (k1 UInt64, k2 UInt64, v UInt64) ENGINE = SummingMergeTree(v) ORDER BY (k1, k2) SETTINGS merge_parts_with_previous_sorting_key = 0;
SYSTEM STOP MERGES t_modify_key_summing;
INSERT INTO t_modify_key_summing SELECT number % 10, number % 100, 1 FROM numbers(1000);
INSERT INTO t_modify_key_summing SELECT number % 10, number % 100, 10 FROM numbers(1000);
ALTER TABLE t_modify_key_summing MODIFY ORDER BY k1;
INSERT INTO t_modify_key_summing SELECT number % 20, number % 100, 100 FROM numbers(1000);
SELECT sum(v) FROM t_modify_key_summing;
SELECT count(), sum(v) FROM t_modify_key_summing FINAL;
SYSTEM START MERGES t_modify_key_summing;
OPTIMIZE TABLE t_modify_key_summing FINAL;
SELECT count(), sum(v) FROM t_modify_key_summing;
SELECT k1, v FROM t_modify_key_summing ORDER BY k1 LIMIT 3;
SELECT k1, v FROM t_modify_key_summing ORDER BY k1 DESC LIMIT 3;
DROP TABLE t_modify_key_summing;
