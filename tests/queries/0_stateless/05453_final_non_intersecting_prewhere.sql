-- `optimize_move_to_prewhere_if_final_non_intersecting` applies cheap conditions of WHERE as PREWHERE to the key ranges that
-- FINAL reads without merging.

SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, optimize_move_to_prewhere_if_final_non_intersecting = 1;
SET enable_analyzer = 1, optimize_on_insert = 1, query_plan_optimize_lazy_final = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_final_prewhere;
CREATE TABLE t_final_prewhere (key UInt64, v UInt64, flag UInt8, s String, ver UInt64, is_deleted UInt8)
ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY key SETTINGS index_granularity = 128;
SYSTEM STOP MERGES t_final_prewhere;
-- With `optimize_on_insert`, an insert creates a merged part (level 1). The second part has newer versions of a few keys, so
-- FINAL merges the ranges around them and reads the others without merging. Both parts have rows that FINAL hides.
INSERT INTO t_final_prewhere SELECT number, number * 7 % 1000, number % 3 = 0, toString(number), 1, number % 97 = 0 FROM numbers(20000);
INSERT INTO t_final_prewhere SELECT number, number * 11 % 1000, number % 2, 'new', 2, number % 5 = 0 FROM numbers(5000, 300);

SELECT 'The conditions that are applied';
-- `key % 3 = 0` goes to the PREWHERE of all ranges. A condition that can throw, is expensive or not deterministic is not applied.
SELECT trimLeft(explain) FROM
(
    EXPLAIN actions = 1 SELECT * FROM t_final_prewhere FINAL
    WHERE key % 3 = 0 AND v % 10 = 3 AND toUInt64(s) > 0 AND s LIKE '%1%' AND rand() % 2 = 0 AND flag
)
WHERE explain LIKE '%non-intersecting FINAL ranges%';

SELECT 'The same rows as without the setting';
SELECT count(), sum(cityHash64(*)) FROM t_final_prewhere FINAL WHERE v % 10 = 3;
SELECT count(), sum(cityHash64(*)) FROM t_final_prewhere FINAL WHERE v % 10 = 3 SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0;
-- Together with a condition on the sorting key in PREWHERE, and with a condition that is a column.
SELECT count(), sum(cityHash64(*)) FROM t_final_prewhere FINAL WHERE key % 3 = 0 AND v % 10 = 3 AND flag;
SELECT count(), sum(cityHash64(*)) FROM t_final_prewhere FINAL WHERE key % 3 = 0 AND v % 10 = 3 AND flag SETTINGS optimize_move_to_prewhere_if_final_non_intersecting = 0;
-- An explicit PREWHERE returns its condition, which is a constant, as a full column on all ranges. The other conditions are moved
-- after an explicit PREWHERE only with `optimize_prewhere_after_pushdown`.
SELECT count(), sum(c), sum(key) FROM (SELECT key, ignore(key) = 0 AS c FROM t_final_prewhere FINAL PREWHERE c WHERE v % 10 = 3) SETTINGS optimize_prewhere_after_pushdown = 1;
SELECT count(), sum(c), sum(key) FROM (SELECT key, ignore(key) = 0 AS c FROM t_final_prewhere FINAL PREWHERE c WHERE v % 10 = 3) SETTINGS optimize_prewhere_after_pushdown = 1, optimize_move_to_prewhere_if_final_non_intersecting = 0;

SELECT 'Not applied before a row policy that is applied after FINAL';
DROP ROW POLICY IF EXISTS t_final_prewhere_policy ON t_final_prewhere;
CREATE ROW POLICY t_final_prewhere_policy ON t_final_prewhere USING v < 500 TO ALL;
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_final_prewhere FINAL WHERE v % 10 = 3 SETTINGS apply_row_policy_after_final = 1)
WHERE explain LIKE '%non-intersecting FINAL ranges%';
DROP ROW POLICY t_final_prewhere_policy ON t_final_prewhere;

DROP TABLE t_final_prewhere;

SELECT 'Not applied to a comparison of arrays, which is expensive, but to one of strings';
DROP TABLE IF EXISTS t_final_prewhere_array;
CREATE TABLE t_final_prewhere_array (key UInt64, a Array(UInt64), s String) ENGINE = ReplacingMergeTree ORDER BY key;
INSERT INTO t_final_prewhere_array SELECT number, [number], toString(number) FROM numbers(10);
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT * FROM t_final_prewhere_array FINAL WHERE a != [1] AND s != 'x')
WHERE explain LIKE '%non-intersecting FINAL ranges%';
DROP TABLE t_final_prewhere_array;

SELECT 'Not applied to a column whose default the reader computes before PREWHERE drops rows';
DROP TABLE IF EXISTS t_final_prewhere_default;
CREATE TABLE t_final_prewhere_default (key UInt64, payload String) ENGINE = ReplacingMergeTree ORDER BY key;
INSERT INTO t_final_prewhere_default SELECT number, toString(number) FROM numbers(10);
ALTER TABLE t_final_prewhere_default ADD COLUMN b UInt64 DEFAULT intDiv(1, key);
SELECT sum(key), sum(length(payload)) FROM t_final_prewhere_default FINAL WHERE key != 0 AND b > 0 SETTINGS enable_multiple_prewhere_read_steps = 0;
DROP TABLE t_final_prewhere_default;

SELECT 'Patch parts match rows by the sorting key, whose strings the scan must not replace';
DROP TABLE IF EXISTS t_final_prewhere_patch;
CREATE TABLE t_final_prewhere_patch (k String, v Int64, payload String) ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS index_granularity = 32, min_bytes_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
SYSTEM STOP MERGES t_final_prewhere_patch;
INSERT INTO t_final_prewhere_patch SELECT leftPad(toString(number), 6, '0'), number, 'x' FROM numbers(1000);
DELETE FROM t_final_prewhere_patch WHERE k = '000035' SETTINGS lightweight_delete_mode = 'lightweight_update';
SELECT count(), sum(length(payload)) FROM t_final_prewhere_patch FINAL WHERE k LIKE '%35' AND v >= 0 SETTINGS apply_string_filters_during_scan = 1;
DROP TABLE t_final_prewhere_patch;
