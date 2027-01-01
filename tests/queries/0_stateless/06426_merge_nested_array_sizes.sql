-- A merge of AggregatingMergeTree, SummingMergeTree and CoalescingMergeTree calculates each array on its own, so it can give the arrays of a
-- `Nested` structure different sizes. With `share_nested_offsets = 1` such a part would be corrupted, so it must not be written.

SET optimize_on_insert = 0;

SELECT 'CoalescingMergeTree, an array in the key, Wide';
CREATE TABLE t_coalescing (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = CoalescingMergeTree ORDER BY (k, `n.a`[1])
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_coalescing VALUES (1, [5], [50]);
INSERT INTO t_coalescing VALUES (1, [5, 6], [60, 70]), (2, [7], [80]);
OPTIMIZE TABLE t_coalescing FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT * FROM t_coalescing ORDER BY ALL;

INSERT INTO t_coalescing SETTINGS optimize_on_insert = 1 VALUES (3, [5], [50]), (3, [5, 6], [60, 70]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT count() FROM t_coalescing WHERE k = 3;

SELECT 'CoalescingMergeTree, an array in the key, Compact';
CREATE TABLE t_compact (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = CoalescingMergeTree ORDER BY (k, `n.a`[1])
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_compact VALUES (1, [5], [50]);
INSERT INTO t_compact VALUES (1, [5, 6], [60, 70]), (2, [7], [80]);
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
OPTIMIZE TABLE t_compact FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT * FROM t_compact ORDER BY ALL;

INSERT INTO t_compact SETTINGS optimize_on_insert = 1 VALUES (3, [5], [50]), (3, [5, 6], [60, 70]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT count() FROM t_compact WHERE k = 3;

SELECT 'SummingMergeTree, an array in the key';
CREATE TABLE t_summing
(
    k UInt32,
    v UInt64,
    `n.a` SimpleAggregateFunction(anyLast, Array(UInt64)),
    `n.b` SimpleAggregateFunction(anyLast, Array(UInt64))
)
ENGINE = SummingMergeTree ORDER BY (k, `n.a`[1])
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_summing VALUES (1, 1, [5], [50]);
INSERT INTO t_summing VALUES (1, 1, [5, 6], [60, 70]), (2, 1, [7], [80]);
OPTIMIZE TABLE t_summing FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT * FROM t_summing ORDER BY ALL;

SELECT 'An added array with a DEFAULT of another size';
CREATE TABLE t_default (k UInt32, v UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_default VALUES (1, 1, [1, 2], [10, 20]);
ALTER TABLE t_default ADD COLUMN `n.x` Array(String) DEFAULT ['z'];
OPTIMIZE TABLE t_default FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT k, v, `n.a`, `n.b` FROM t_default;

SELECT 'A copy with share_nested_offsets = 0 can be merged';
CREATE TABLE t_copy (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = CoalescingMergeTree ORDER BY (k, `n.a`[1])
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_copy SELECT * FROM t_coalescing ORDER BY ALL;
OPTIMIZE TABLE t_copy FINAL;
SELECT * FROM t_copy ORDER BY ALL;

SELECT 'Key expressions with names like arrays of one structure';
CREATE TABLE t_key_expression (k UInt32, v UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY (k, arrayDistinct(`n.a`), arrayDistinct(`n.b`))
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_key_expression VALUES (1, 1, [1, 1], [1, 2]);
INSERT INTO t_key_expression VALUES (1, 2, [1, 1], [1, 2]);
INSERT INTO t_key_expression SETTINGS optimize_on_insert = 1 VALUES (1, 4, [1, 1], [1, 2]), (1, 8, [1, 1], [1, 2]);
OPTIMIZE TABLE t_key_expression FINAL;
SELECT * FROM t_key_expression;

SELECT 'A summed map';
CREATE TABLE t_map (k UInt32, `sMap.id` Array(UInt32), `sMap.v` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_map SETTINGS optimize_on_insert = 1 VALUES (1, [1], [10]), (1, [2], [20]);
INSERT INTO t_map VALUES (1, [2, 3], [1, 2]);
OPTIMIZE TABLE t_map FINAL;
SELECT * FROM t_map;

SELECT 'An added array that no part stores';
CREATE TABLE t_absent (k UInt32, v UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
ENGINE = SummingMergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_absent VALUES (1, 1, [1, 2], [10, 20]);
ALTER TABLE t_absent ADD COLUMN `n.x` Array(String);
OPTIMIZE TABLE t_absent FINAL;
SELECT * FROM t_absent;

-- A projection with aggregation is merged like a part of AggregatingMergeTree, whatever the engine of the table is.
SELECT 'An aggregate projection with arrays in the key';
CREATE TABLE t_projection
(
    k UInt32,
    `n.a` Array(UInt64),
    `n.b` Array(UInt64),
    PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), count() GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`))
)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_projection VALUES (1, [1, 1], [1, 2]), (2, [3, 4], [5, 5]);
INSERT INTO t_projection VALUES (1, [1, 1], [1, 2]), (2, [3, 4], [5, 5]);
OPTIMIZE TABLE t_projection FINAL;
SELECT arrayDistinct(`n.a`) AS a, arrayDistinct(`n.b`) AS b, count() FROM t_projection GROUP BY a, b ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;

DROP TABLE t_coalescing;
DROP TABLE t_compact;
DROP TABLE t_summing;
DROP TABLE t_default;
DROP TABLE t_copy;
DROP TABLE t_key_expression;
DROP TABLE t_map;
DROP TABLE t_absent;
DROP TABLE t_projection;
