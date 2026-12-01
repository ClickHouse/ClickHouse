-- Random settings limits: index_granularity=(100, None); index_granularity_bytes=(100000, None)
-- Regression test: when statistics are enabled, the PREWHERE optimizer must
-- combine selectivity (estimated_row_count) with I/O cost (columns_size)
-- using the classic cost / (1 - selectivity) rule, not sort by selectivity alone.
--
-- Without this fix, the auto-collected Uniq statistic on `modality` (2 distinct
-- values → 50% selectivity) makes the optimizer place the expensive Map-key
-- predicate first because its default 1% selectivity looks "more selective",
-- ignoring that the Map column is ~500x more expensive to read.

SET optimize_functions_to_subcolumns = 0;
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;
SET use_statistics = 1;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_prewhere_stats_cost;
CREATE TABLE t_prewhere_stats_cost (id UInt64, modality LowCardinality(String), h Map(String, String))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, default_compression_codec = 'LZ4';

-- Split `modality` 50/50: the reject-count ratio is then ~2x while the Map column dwarfs the
-- scalar, so the cost gap dominates and cheap-filter-first stays stable under randomized serialization.
INSERT INTO t_prewhere_stats_cost
SELECT number, if(number % 2 = 0, 'active', ''), map('k', repeat('v', 300), 'k2', repeat('w', 300))
FROM numbers(200000);
OPTIMIZE TABLE t_prewhere_stats_cost FINAL;

SELECT '-- with statistics: cheap filter is placed before the expensive Map predicate';
SELECT position(explain, 'modality') > 0 AND position(explain, 'modality') < position(explain, 'arrayElement') AS cheap_first
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_stats_cost WHERE modality = '' AND h['k'] = 'nope'
) WHERE explain LIKE '%Prewhere filter column%';

SELECT '-- correctness: result is the same regardless of ordering';
SELECT count() FROM t_prewhere_stats_cost WHERE modality = '' AND h['k'] = 'nope';
SELECT count() FROM t_prewhere_stats_cost WHERE modality = '' AND h['k'] = 'nope'
SETTINGS allow_reorder_prewhere_conditions = 0;

DROP TABLE t_prewhere_stats_cost;

-- The cost of a condition is the decoded size of its columns plus the bytes its functions produce.
SET move_all_conditions_to_prewhere = 1;

DROP TABLE IF EXISTS t_prewhere_cost_decoded;
CREATE TABLE t_prewhere_cost_decoded (a UInt32 CODEC(NONE), s String CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_prewhere_cost_decoded
SELECT toUInt32(cityHash64(number)), concat('k', toString(intDiv(number, 5000)), '-', repeat('ab-cd-', 5)) FROM numbers(20000);
OPTIMIZE TABLE t_prewhere_cost_decoded FINAL;

SELECT '-- a well-compressed wide string is not cheaper than a selective fixed-size column';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'endsWith(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_decoded WHERE a < 4294967 AND endsWith(s, 'zz')
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT '-- the same without statistics';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'endsWith(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_decoded WHERE a < 4294967 AND endsWith(s, 'zz')
    SETTINGS min_marks_per_part_to_load_statistics = 0, use_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_decoded WHERE a < 4294967 AND endsWith(s, 'zz');
SELECT count() FROM t_prewhere_cost_decoded WHERE a < 4294967 AND endsWith(s, 'zz') SETTINGS allow_reorder_prewhere_conditions = 0;

DROP TABLE t_prewhere_cost_decoded;

DROP TABLE IF EXISTS t_prewhere_cost_json;
CREATE TABLE t_prewhere_cost_json (lc LowCardinality(String) CODEC(NONE), j JSON CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_prewhere_cost_json (lc) SELECT concat('v', toString(cityHash64(number, 3) % 30)) FROM numbers(19800);
INSERT INTO t_prewhere_cost_json
SELECT concat('v', toString(cityHash64(number, 3) % 30)), format('{{"k0":{}}}', toString(cityHash64(number, 4) % 5000000))::JSON
FROM numbers(200);
OPTIMIZE TABLE t_prewhere_cost_json FINAL;

SELECT '-- a sparse JSON path behind a cast runs after a selective LowCardinality filter';
SELECT position(explain, 'in(') > 0 AND position(explain, 'in(') < position(explain, 'toUInt64OrZero(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_json WHERE toUInt64OrZero(toString(j.k0)) = 1234567 AND lc IN ('v0', 'v1')
    SETTINGS min_marks_per_part_to_load_statistics = 0, allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_json WHERE toUInt64OrZero(toString(j.k0)) = 1234567 AND lc IN ('v0', 'v1');
SELECT count() FROM t_prewhere_cost_json WHERE toUInt64OrZero(toString(j.k0)) = 1234567 AND lc IN ('v0', 'v1')
SETTINGS allow_reorder_prewhere_conditions = 0;

DROP TABLE t_prewhere_cost_json;

DROP TABLE IF EXISTS t_prewhere_cost_lc;
CREATE TABLE t_prewhere_cost_lc (lc LowCardinality(String) CODEC(NONE), u UInt64 CODEC(NONE))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_prewhere_cost_lc SELECT concat('v', toString(cityHash64(number, 5) % 10)), cityHash64(number, 6) % 1000000 FROM numbers(20000);
OPTIMIZE TABLE t_prewhere_cost_lc FINAL;

SELECT '-- a function over LowCardinality runs on the dictionary, so it stays cheap';
SELECT position(explain, 'lower(') > 0 AND position(explain, 'lower(') < position(explain, 'u, 500000')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_lc WHERE lower(lc) = 'v1' AND u = 500000
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_lc WHERE lower(lc) = 'v1' AND u = 500000;
SELECT count() FROM t_prewhere_cost_lc WHERE lower(lc) = 'v1' AND u = 500000 SETTINGS allow_reorder_prewhere_conditions = 0;

DROP TABLE t_prewhere_cost_lc;

DROP TABLE IF EXISTS t_prewhere_cost_functions;
DROP TABLE IF EXISTS t_prewhere_cost_join_attr;
CREATE TABLE t_prewhere_cost_join_attr (k LowCardinality(String), v LowCardinality(String)) ENGINE = Join(ANY, LEFT, k) SETTINGS join_use_nulls = 0;
INSERT INTO t_prewhere_cost_join_attr SELECT concat('v', toString(number)), concat('w', toString(number)) FROM numbers(30);
CREATE TABLE t_prewhere_cost_functions
(
    n UInt8 CODEC(NONE), s String CODEC(NONE), lc LowCardinality(String) CODEC(NONE), a Array(UInt8) CODEC(NONE), w UInt32 CODEC(NONE)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2', string_serialization_version = 'single_stream';
INSERT INTO t_prewhere_cost_functions
SELECT toUInt8(cityHash64(number, 1)), concat('k', toString(cityHash64(number, 7) % 10)), concat('v', toString(cityHash64(number, 9) % 30)),
    [toUInt8(cityHash64(number, 11) % 256)], toUInt32(cityHash64(number, 2))
FROM numbers(20000);
OPTIMIZE TABLE t_prewhere_cost_functions FINAL;

SELECT '-- a conversion chain over a narrow column is charged for the strings it produces';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'toUInt64OrZero(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_functions WHERE toUInt64OrZero(toString(n)) = 1000 AND w < 50000000
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_functions WHERE toUInt64OrZero(toString(n)) = 1000 AND w < 50000000;
SELECT count() FROM t_prewhere_cost_functions WHERE toUInt64OrZero(toString(n)) = 1000 AND w < 50000000
SETTINGS allow_reorder_prewhere_conditions = 0;

SELECT '-- a conversion of a full column to LowCardinality is charged for the values it hashes';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'toLowCardinality(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_functions WHERE toLowCardinality(s) = 'k1' AND w < 3000000000
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_functions WHERE toLowCardinality(s) = 'k1' AND w < 3000000000;
SELECT count() FROM t_prewhere_cost_functions WHERE toLowCardinality(s) = 'k1' AND w < 3000000000 SETTINGS allow_reorder_prewhere_conditions = 0;

SELECT '-- a function that does not run on the dictionary is charged for its values';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'joinGet(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_functions WHERE joinGet('t_prewhere_cost_join_attr', 'v', lc) = 'w1' AND w < 3000000000
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_functions WHERE joinGet('t_prewhere_cost_join_attr', 'v', lc) = 'w1' AND w < 3000000000;
SELECT count() FROM t_prewhere_cost_functions WHERE joinGet('t_prewhere_cost_join_attr', 'v', lc) = 'w1' AND w < 3000000000 SETTINGS allow_reorder_prewhere_conditions = 0;

SELECT '-- a function whose only non-constant argument is not LowCardinality is charged for its values';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'transform(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_functions WHERE transform(n, [1], ['x'], toLowCardinality('y')) = 'x' AND w < 3000000000
    SETTINGS min_marks_per_part_to_load_statistics = 0, optimize_if_transform_const_strings_to_lowcardinality = 1
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_functions WHERE transform(n, [1], ['x'], toLowCardinality('y')) = 'x' AND w < 3000000000;
SELECT count() FROM t_prewhere_cost_functions WHERE transform(n, [1], ['x'], toLowCardinality('y')) = 'x' AND w < 3000000000 SETTINGS allow_reorder_prewhere_conditions = 0;

SELECT '-- a lambda that captures no column is charged for running its body';
SELECT position(explain, 'less(') > 0 AND position(explain, 'less(') < position(explain, 'arrayExists(')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_functions WHERE arrayExists(x -> toUInt64OrZero(toString(x)) = 7, a) AND w < 3500000000
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT count() FROM t_prewhere_cost_functions WHERE arrayExists(x -> toUInt64OrZero(toString(x)) = 7, a) AND w < 3500000000;
SELECT count() FROM t_prewhere_cost_functions WHERE arrayExists(x -> toUInt64OrZero(toString(x)) = 7, a) AND w < 3500000000 SETTINGS allow_reorder_prewhere_conditions = 0;

DROP TABLE t_prewhere_cost_functions;
DROP TABLE t_prewhere_cost_join_attr;

-- `Compact` parts report no column sizes, so the sizes of the wide part are per its own rows.
SET max_insert_threads = 1, max_block_size = 65536, materialize_statistics_on_insert = 1;
DROP TABLE IF EXISTS t_prewhere_cost_mixed_parts;
CREATE TABLE t_prewhere_cost_mixed_parts (s String CODEC(NONE), u UInt64 CODEC(NONE))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 10000, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2', string_serialization_version = 'single_stream';
SYSTEM STOP MERGES t_prewhere_cost_mixed_parts;
INSERT INTO t_prewhere_cost_mixed_parts SELECT concat('k', toString(cityHash64(number, 13) % 100), repeat('x', 96)), cityHash64(number, 14) FROM numbers(10000);
INSERT INTO t_prewhere_cost_mixed_parts SELECT concat('k', toString(cityHash64(number, 15) % 100), repeat('x', 96)), cityHash64(number, 16) FROM numbers(9999);
SELECT part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_prewhere_cost_mixed_parts' AND active ORDER BY rows DESC;

SELECT '-- one wide and one compact part order the conditions as one wide part';
SELECT position(explain, 'hex(') > 0 AND position(explain, 'hex(') < position(explain, 'equals(__table1.s,')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_mixed_parts WHERE s = concat('k7', repeat('x', 96)) AND hex(u) = '7'
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SYSTEM START MERGES t_prewhere_cost_mixed_parts;
OPTIMIZE TABLE t_prewhere_cost_mixed_parts FINAL;
SELECT position(explain, 'hex(') > 0 AND position(explain, 'hex(') < position(explain, 'equals(__table1.s,')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_mixed_parts WHERE s = concat('k7', repeat('x', 96)) AND hex(u) = '7'
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_prewhere_cost_mixed_parts;

-- A patch part updates rows of other parts, so it does not add to the rows the sizes are per.
DROP TABLE IF EXISTS t_prewhere_cost_patch_part;
CREATE TABLE t_prewhere_cost_patch_part (s String CODEC(NONE), u UInt64 CODEC(NONE), w UInt64 CODEC(NONE))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, auto_statistics_types = 'basic, uniq_v2', string_serialization_version = 'single_stream', enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES t_prewhere_cost_patch_part;
INSERT INTO t_prewhere_cost_patch_part SELECT concat('k', toString(cityHash64(number, 13) % 100), repeat('x', 96)), cityHash64(number, 14), number FROM numbers(20000);
SET enable_lightweight_update = 1;
UPDATE t_prewhere_cost_patch_part SET w = w + 1 WHERE 1;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_prewhere_cost_patch_part' AND active;

SELECT '-- a patch part of another column keeps the order';
SELECT position(explain, 'hex(') > 0 AND position(explain, 'hex(') < position(explain, 'equals(__table1.s,')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_patch_part WHERE s = concat('k7', repeat('x', 96)) AND hex(u) = '7'
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_prewhere_cost_patch_part;

-- Without `move_all_conditions_to_prewhere`, the share of the queried columns moved to PREWHERE is in compressed bytes,
-- and so is the order of the conditions.
DROP TABLE IF EXISTS t_prewhere_cost_moved_share;
CREATE TABLE t_prewhere_cost_moved_share (a UInt8, b UInt64 CODEC(NONE), s String, payload FixedString(32) CODEC(NONE))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t_prewhere_cost_moved_share
SELECT 1, number, repeat('a', 128), concat(sipHash128(number, 1), sipHash128(number, 2))::FixedString(32) FROM numbers(20000);

SELECT '-- a well-compressed wide string is moved to PREWHERE with the cheap condition';
SELECT position(explain, 'equals(__table1.s,') > 0
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_moved_share WHERE a != 2 AND s = 'b'
    SETTINGS move_all_conditions_to_prewhere = 0, use_statistics = 0, apply_string_filters_during_scan = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_moved_share WHERE a != 2 AND s = 'b'
SETTINGS move_all_conditions_to_prewhere = 0, use_statistics = 0, apply_string_filters_during_scan = 0;

SELECT '-- the well-compressed wide string is moved before a condition whose column exceeds the share';
SELECT position(explain, 'notEquals(__table1.s,') > 0
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_moved_share WHERE b != 2 AND s != repeat('a', 128)
    SETTINGS move_all_conditions_to_prewhere = 0, use_statistics = 0, apply_string_filters_during_scan = 0
) WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_prewhere_cost_moved_share;

-- The cached size of a column includes its patch parts, and so does the size of its subcolumn.
DROP TABLE IF EXISTS t_prewhere_cost_patched_subcolumn;
CREATE TABLE t_prewhere_cost_patched_subcolumn (a UInt64 CODEC(NONE), v Tuple(s String), payload FixedString(32) CODEC(NONE))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, min_compress_block_size = 65536, max_compress_block_size = 1048576, enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES t_prewhere_cost_patched_subcolumn;
INSERT INTO t_prewhere_cost_patched_subcolumn
SELECT cityHash64(number) * 2, tuple(repeat('a', 32)), concat(sipHash128(number, 1), sipHash128(number, 2))::FixedString(32) FROM numbers(20000);
UPDATE t_prewhere_cost_patched_subcolumn SET v = tuple(hex(sipHash128(a))) WHERE 1;

SELECT '-- a subcolumn rewritten by a patch part is not moved before a cheaper condition';
SELECT position(explain, 'bitTest(') > 0 AND position(explain, 'v.s') = 0
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_patched_subcolumn WHERE v.s != 'b' AND bitTest(a, 0)
    SETTINGS move_all_conditions_to_prewhere = 0, use_statistics = 0, apply_string_filters_during_scan = 0, allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1
) WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_prewhere_cost_patched_subcolumn;

-- A column that no part stores is computed from its default expression, here from `payload`.
DROP TABLE IF EXISTS t_prewhere_cost_missing_default;
CREATE TABLE t_prewhere_cost_missing_default (p UInt8, a UInt64 CODEC(NONE), payload FixedString(32) CODEC(NONE), bm UInt8 MATERIALIZED 2 * (cityHash64(payload) % 2))
ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 1000, ratio_of_defaults_for_sparse_serialization = 1, min_compress_block_size = 65536, max_compress_block_size = 1048576, auto_statistics_types = 'basic';
SYSTEM STOP MERGES t_prewhere_cost_missing_default;
INSERT INTO t_prewhere_cost_missing_default
SELECT if(number < 1000, 0, 1 + intDiv(number - 1000, 999)), cityHash64(number) * 2, concat(sipHash128(number, 1), sipHash128(number, 2))::FixedString(32)
FROM numbers(1000 + 15 * 999);
ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN u UInt8 DEFAULT 1 + 2 * (cityHash64(payload) % 2);
SELECT part_type, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 't_prewhere_cost_missing_default' AND active GROUP BY part_type ORDER BY part_type;

SELECT '-- without move_all_conditions_to_prewhere, compressed sizes are per all rows of the read';
SELECT position(explain, 'bitTest(__table1.a,') > 0 AND position(explain, 'bitTest(__table1.u,') = 0
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(u, 0) AND bitTest(a, 0)
    SETTINGS move_all_conditions_to_prewhere = 0, min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT '-- the condition on the column that no part stores is charged for reading payload';
SELECT position(explain, 'bitTest(__table1.a,') > 0 AND position(explain, 'bitTest(__table1.a,') < position(explain, 'bitTest(__table1.u,')
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(u, 0) AND bitTest(a, 0)
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(u, 0) AND bitTest(a, 0);

ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN b UInt8 DEFAULT 1 + 2 * (cityHash64(payload) % 2);
ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN unested UInt8 DEFAULT b;
ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN ustored UInt8 DEFAULT bm;

SELECT '-- and so is a condition on a column whose default reads another column that no part stores';
SELECT position(explain, 'bitTest(__table1.a,') > 0 AND position(explain, 'bitTest(__table1.a,') < position(explain, 'bitTest(__table1.unested,')
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(unested, 0) AND bitTest(a, 0)
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT '-- but not for the default of a column that the parts store';
SELECT position(explain, 'bitTest(__table1.ustored,') > 0 AND position(explain, 'bitTest(__table1.ustored,') < position(explain, 'bitTest(__table1.a,')
FROM (
    EXPLAIN actions = 1 SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(a, 0) AND bitTest(ustored, 0)
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN ucomputed UInt16 DEFAULT length(repeat(toString(bm), 512));

SELECT '-- and for the functions of the default, which read only a cheap column here';
SELECT position(explain, 'bitTest(__table1.a,') > 0 AND position(explain, 'bitTest(__table1.a,') < position(explain, 'equals(__table1.ucomputed,')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_prewhere_cost_missing_default WHERE ucomputed = 512 AND bitTest(a, 0)
    SETTINGS min_marks_per_part_to_load_statistics = 0
) WHERE explain LIKE '%Prewhere filter column%';

SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(unested, 0) AND bitTest(a, 0);
SELECT sum(cityHash64(payload)) FROM t_prewhere_cost_missing_default WHERE bitTest(a, 0) AND bitTest(ustored, 0);
SELECT count() FROM t_prewhere_cost_missing_default WHERE ucomputed = 512 AND bitTest(a, 0);

SET allow_introspection_functions = 1;
ALTER TABLE t_prewhere_cost_missing_default ADD COLUMN udemangled String DEFAULT demangle(toString(p));
INSERT INTO t_prewhere_cost_missing_default (p, a, payload)
SELECT 16, cityHash64(number), concat(sipHash128(number, 1), sipHash128(number, 2))::FixedString(32) FROM numbers(999);
SET allow_introspection_functions = 0;

SELECT '-- the default of a column that the read Compact part stores is not built';
SELECT count() FROM t_prewhere_cost_missing_default WHERE p = 16 AND bitTest(a, 0) AND udemangled != 'absent'
SETTINGS min_marks_per_part_to_load_statistics = 0;

DROP TABLE t_prewhere_cost_missing_default;

DROP TABLE IF EXISTS t_prewhere_cost_pending_alter;
SET allow_introspection_functions = 1;
CREATE TABLE t_prewhere_cost_pending_alter (a UInt64, n String, `n.s` String DEFAULT demangle(toString(a)), u String DEFAULT demangle(toString(a)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0, auto_statistics_types = 'basic';
INSERT INTO t_prewhere_cost_pending_alter SELECT number, 'x', 'stored', 'stored' FROM numbers(2000);
SYSTEM STOP MERGES t_prewhere_cost_pending_alter;
SET mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_prewhere_cost_pending_alter DROP COLUMN n, RENAME COLUMN u TO w;
SET allow_introspection_functions = 0;

SELECT '-- nor that of a column the part stores under a pending DROP of `n` or a pending RENAME';
SELECT count() FROM t_prewhere_cost_pending_alter WHERE `n.s` != 'absent' AND a < 100 SETTINGS min_marks_per_part_to_load_statistics = 0;
SELECT count() FROM t_prewhere_cost_pending_alter WHERE w != 'absent' AND a < 100 SETTINGS min_marks_per_part_to_load_statistics = 0;

DROP TABLE t_prewhere_cost_pending_alter;
