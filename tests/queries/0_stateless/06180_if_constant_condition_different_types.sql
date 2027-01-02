-- Constant-condition `if` and 3-argument `multiIf` fold across differing branch types
-- to `_CAST(chosen_branch, supertype)` when `_CAST` preserves `if` semantics, pruning the dead branch.

SET enable_analyzer = 1;
SET optimize_multiif_to_if = 1, optimize_if_chain_to_multiif = 0,
    optimize_if_transform_strings_to_enum = 0,
    optimize_if_transform_const_strings_to_lowcardinality = 0,
    optimize_inverse_dictionary_lookup = 1;

DROP TABLE IF EXISTS t_if_const_diff_types;
DROP DICTIONARY IF EXISTS d_if_const_diff_types;

CREATE TABLE t_if_const_diff_types
(
    id UInt64,
    a_u8 UInt8,
    a_u16 UInt16,
    b_u32 UInt32,
    b_nu32 Nullable(UInt32),
    arr_u16 Array(UInt16),
    arr_u32 Array(UInt32),
    lc_str LowCardinality(String),
    str String,
    fs FixedString(4),
    d Date,
    dt DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO t_if_const_diff_types VALUES
    (1, 1, 10, 100, 1000, [1, 2], [100000, 200000], '42', '42', 'ab', '2140-01-01', '2025-01-02 03:04:05'),
    (2, 2, 20, 200, NULL, [3, 4], [300000, 400000], 'hi', 'hi', 'cd', '2025-06-15', '2025-06-15 12:00:00');

CREATE DICTIONARY d_if_const_diff_types (id UInt64, v String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);

-- Rewrite to `_CAST` and prune dead-branch columns from `MergeTree` scans.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(1, a_u16, b_u32) FROM t_if_const_diff_types;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(0, b_u32, a_u16) FROM t_if_const_diff_types;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT multiIf(1, a_u16, b_u32) FROM t_if_const_diff_types SETTINGS optimize_multiif_to_if = 0;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(1, arr_u16, arr_u32) FROM t_if_const_diff_types;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(1, if(1, a_u8, a_u16), b_u32) FROM t_if_const_diff_types;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(dictHas('d_if_const_diff_types', 1), arr_u32, arr_u16) FROM t_if_const_diff_types;

-- Without parallel replicas, because the plan of `ReadFromParallelReplicas` prints the header with the original expression.
SELECT
    (SELECT countIf(explain LIKE '%b_u32%') FROM (EXPLAIN PLAN actions = 1 SELECT if(1, a_u16, b_u32) FROM t_if_const_diff_types SETTINGS enable_parallel_replicas = 0)),
    (SELECT countIf(explain LIKE '%b_u32%') FROM (EXPLAIN PLAN actions = 1 SELECT multiIf(1, a_u16, b_u32) FROM t_if_const_diff_types SETTINGS optimize_multiif_to_if = 0, enable_parallel_replicas = 0)),
    (SELECT countIf(explain LIKE '%arr_u32%') FROM (EXPLAIN PLAN actions = 1 SELECT if(1, arr_u16, arr_u32) FROM t_if_const_diff_types SETTINGS enable_parallel_replicas = 0)),
    (SELECT countIf(explain LIKE '%a_u16%' OR explain LIKE '%b_u32%') FROM (EXPLAIN PLAN actions = 1 SELECT if(1, if(1, a_u8, a_u16), b_u32) FROM t_if_const_diff_types SETTINGS enable_parallel_replicas = 0));

-- Folded values and result types (scalars, `Array`, `Nullable`, `LowCardinality`, `Bool -> UInt8`, `NULL`).
SELECT
    id,
    if(1, a_u16, b_u32) AS r1, toTypeName(r1),
    if(1, arr_u16, arr_u32) AS r2, toTypeName(r2),
    if(1, a_u16, b_nu32) AS r3, toTypeName(r3),
    if(1, lc_str, str) AS r4, toTypeName(r4)
FROM t_if_const_diff_types
ORDER BY id;

SELECT
    if(0, materialize(toUInt8(5)), materialize(true)) AS b_to_u8, toTypeName(b_to_u8),
    if(1, materialize(NULL), materialize(toUInt32(7))) AS null_u32, toTypeName(null_u32);

-- `FixedString -> String` guard: keep trailing NUL padding (do not fold to `_CAST` which trims it).
SELECT hex(if(1, fs, str)), hex(if(1, toNullable(fs), str)), hex(if(1, toLowCardinality(fs), str))
FROM t_if_const_diff_types WHERE id = 1;

-- `UInt8 -> Bool` guard: keep raw byte (do not fold to `_CAST` which normalizes 2 -> 1).
SELECT toUInt8(if(0, false, materialize(toUInt8(2)))), toUInt8(if(materialize(0), false, materialize(toUInt8(2))));
-- Also for a `Bool` reached by removing `LowCardinality`: `_CAST` normalizes `Bool -> Bool`, `if` keeps the raw byte.
WITH toLowCardinality(materialize(reinterpret(toUInt8(2), 'Bool'))) AS x SELECT toUInt8(if(0, false, x)), toUInt8(if(materialize(0), false, x));

-- Temporal overflow guard: `Date` ('2140-01-01') -> `DateTime` stays saturated under `ignore`/`throw` and folds under `saturate`.
SELECT if(1, d, dt) = if(materialize(1), d, dt) FROM t_if_const_diff_types WHERE id = 1 SETTINGS date_time_overflow_behavior = 'ignore';
SELECT if(1, d, dt) = if(materialize(1), d, dt) FROM t_if_const_diff_types WHERE id = 1 SETTINGS date_time_overflow_behavior = 'throw';
SELECT
    if(1, d, dt) = if(materialize(1), d, dt),
    (SELECT countIf(explain LIKE '%_CAST%') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(1, d, dt) FROM t_if_const_diff_types SETTINGS date_time_overflow_behavior = 'saturate'))
FROM t_if_const_diff_types WHERE id = 1 SETTINGS date_time_overflow_behavior = 'saturate';

-- `Variant` / `Dynamic` guards (`LowCardinality` and string-inference settings) vs safe folding.
SELECT id, if(1, lc_str, b_u32) = if(materialize(1), lc_str, b_u32)
FROM t_if_const_diff_types ORDER BY id SETTINGS use_variant_as_common_type = 1;

SELECT
    variantType(if(1, str, b_u32)),
    dynamicType(if(1, str, CAST(b_u32, 'Dynamic')))
FROM t_if_const_diff_types WHERE id = 1
SETTINGS use_variant_as_common_type = 1, cast_string_to_variant_use_inference = 1, cast_string_to_dynamic_use_inference = 1;

SELECT countIf(explain LIKE '%b_u32%')
FROM (EXPLAIN PLAN actions = 1 SELECT if(1, str, b_u32) FROM t_if_const_diff_types SETTINGS use_variant_as_common_type = 1, cast_string_to_variant_use_inference = 0, enable_parallel_replicas = 0);

-- `group_by_use_nulls` (`convertToNullable` on folded `_CAST`) and `ROLLUP` key-merge guard.
SELECT if(1, a_u16, b_u32) AS k, toTypeName(k), count()
FROM t_if_const_diff_types
GROUP BY if(1, a_u16, b_u32) WITH ROLLUP
ORDER BY k NULLS LAST
SETTINGS group_by_use_nulls = 1;

SELECT CAST(a_u16, 'UInt32') AS k1, if(1, a_u16, b_u32) AS k2, grouping(k1, k2) AS g, count()
FROM t_if_const_diff_types
GROUP BY ROLLUP(k1, k2)
ORDER BY g, k1 NULLS LAST, k2 NULLS LAST
SETTINGS group_by_use_nulls = 1;

-- Distributed execution (`foldConstantCast` keeps initiator and shard action names aligned).
SELECT id, if(1, a_u16, b_u32) AS r, toTypeName(r)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_const_diff_types)
ORDER BY id;

SELECT id, if(dictGet('d_if_const_diff_types', 'v', id) = 'missing', b_u32, toUInt16(7)) AS r, toTypeName(r)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_const_diff_types)
ORDER BY id;

DROP DICTIONARY d_if_const_diff_types;
DROP TABLE t_if_const_diff_types;
