SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 0;

SELECT '=== 9. Newly added Map inside Tuple + Array(Map) + trailing garbage key rejection ===';

DROP TABLE IF EXISTS t_tuple_add_map;
CREATE TABLE t_tuple_add_map (id UInt64, t Tuple(x Int64), am Array(Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_add_map;
INSERT INTO t_tuple_add_map VALUES (1, (10), [{'a': 1}, {'b': 2}]), (2, (20), [{}]);
ALTER TABLE t_tuple_add_map
    MODIFY COLUMN t Tuple(x Int64, m Map(String, String)),
    MODIFY COLUMN am Array(Map(String, String))
SETTINGS alter_sync = 0;

SELECT id, t.x, t.m.key_a, am.key_a, am.key_absent
FROM t_tuple_add_map ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.x, t.m.key_a, am.key_a, am.key_absent
FROM t_tuple_add_map ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_tuple_add_map;

DROP TABLE IF EXISTS t_bad_key_suffix;
CREATE TABLE t_bad_key_suffix (id UInt64, mi Map(Int64, Int64)) ENGINE = Memory;
INSERT INTO t_bad_key_suffix VALUES (1, {123: 7});
SELECT mi.key_123abc FROM t_bad_key_suffix; -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_bad_key_suffix;
SELECT '=== 11. Flattened Nested Map ALTER MODIFY (Wide & Compact, plus renamed leaf) ===';

DROP TABLE IF EXISTS t_nested_wide;
CREATE TABLE t_nested_wide (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_wide;
INSERT INTO t_nested_wide VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_wide MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m`), arrayMap(x -> x['absent'], `n.m`) FROM t_nested_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_wide;

DROP TABLE IF EXISTS t_nested_compact;
CREATE TABLE t_nested_compact (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_nested_compact;
INSERT INTO t_nested_compact VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_compact MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m`), arrayMap(x -> x['absent'], `n.m`) FROM t_nested_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_compact;

DROP TABLE IF EXISTS t_nested_rename_wide;
CREATE TABLE t_nested_rename_wide (id UInt64, n Nested(m Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_rename_wide;
INSERT INTO t_nested_rename_wide VALUES (1, [{'a': 10}, {}]);
ALTER TABLE t_nested_rename_wide RENAME COLUMN `n.m` TO `n.m2` SETTINGS alter_sync = 0;

SELECT id, n.m2.key_a, n.m2.key_absent FROM t_nested_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m2`), arrayMap(x -> x['absent'], `n.m2`) FROM t_nested_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_rename_wide;
SELECT '=== 12. Unchanged Map inside Tuple/Nested with unconvertible altered sibling ===';

DROP TABLE IF EXISTS t_tuple_sibling_mem;
CREATE TABLE t_tuple_sibling_mem (t Tuple(m Map(String, Int32), bad String)) ENGINE = Memory;
INSERT INTO t_tuple_sibling_mem VALUES (({'a': 10}, 'bad'));
ALTER TABLE t_tuple_sibling_mem MODIFY COLUMN t Tuple(m Map(String, Int32), bad UInt64);
SELECT t.m.key_a, t.m.key_absent FROM t_tuple_sibling_mem;
DROP TABLE t_tuple_sibling_mem;

DROP TABLE IF EXISTS t_tuple_sibling_mt;
CREATE TABLE t_tuple_sibling_mt (id UInt64, t Tuple(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_sibling_mt;
INSERT INTO t_tuple_sibling_mt VALUES (1, ({'a': 10}, 'bad'));
ALTER TABLE t_tuple_sibling_mt MODIFY COLUMN t Tuple(m Map(String, Int32), bad UInt64) SETTINGS alter_sync = 0;
SELECT id, t.m.key_a, t.m.key_absent FROM t_tuple_sibling_mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_sibling_mt;

DROP TABLE IF EXISTS t_nested_sibling_mt;
CREATE TABLE t_nested_sibling_mt (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_sibling_mt;
INSERT INTO t_nested_sibling_mt VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_sibling_mt MODIFY COLUMN `n.bad` Array(UInt64) SETTINGS alter_sync = 0;
SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_sibling_mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_nested_sibling_mt;
SELECT '=== 15. Simultaneous Map + unconvertible Tuple sibling change and Wide/Compact basic unparseable old key ===';

DROP TABLE IF EXISTS t_tuple_both_mem;
CREATE TABLE t_tuple_both_mem (t Tuple(m Map(String, Int32), bad String)) ENGINE = Memory;
INSERT INTO t_tuple_both_mem VALUES (({'a': 10}, 'bad'));
ALTER TABLE t_tuple_both_mem MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64);
SELECT t.m.key_a, t.m.key_absent FROM t_tuple_both_mem;
DROP TABLE t_tuple_both_mem;

DROP TABLE IF EXISTS t_tuple_both_wide;
CREATE TABLE t_tuple_both_wide (id UInt64, t Tuple(m Map(String, Int32), bad String), tn Tuple(a Tuple(m Map(String, Int32), bad1 String), bad2 String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_both_wide;
INSERT INTO t_tuple_both_wide VALUES (1, ({'a': 10, 'b': 20}, 'bad'), (({'a': 7}, 'bad1'), 'bad2')), (2, ({}, 'bad'), (({}, 'bad1'), 'bad2'));
ALTER TABLE t_tuple_both_wide
    MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64),
    MODIFY COLUMN tn Tuple(a Tuple(m Map(String, String), bad1 UInt64), bad2 UInt64)
SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent, tn.a.m.key_a, tn.a.m.key_absent FROM t_tuple_both_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.m.key_b, t.m.key_absent FROM t_tuple_both_wide PREWHERE t.m.key_a = '10' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_both_wide;

DROP TABLE IF EXISTS t_tuple_both_compact;
CREATE TABLE t_tuple_both_compact (id UInt64, t Tuple(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_tuple_both_compact;
INSERT INTO t_tuple_both_compact VALUES (1, ({'a': 10}, 'bad')), (2, ({}, 'bad'));
ALTER TABLE t_tuple_both_compact MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64) SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent FROM t_tuple_both_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_both_compact;

DROP TABLE IF EXISTS t_basic_unparseable_wide;
CREATE TABLE t_basic_unparseable_wide (id UInt64, m Map(UInt32, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic';

SYSTEM STOP MERGES t_basic_unparseable_wide;
INSERT INTO t_basic_unparseable_wide VALUES (1, {1: 8}), (2, {});
ALTER TABLE t_basic_unparseable_wide MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m.key_abc, m.key_1, m.key_01 FROM t_basic_unparseable_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['abc'], m['1'], m['01'] FROM t_basic_unparseable_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_basic_unparseable_wide;

DROP TABLE IF EXISTS t_basic_unparseable_compact;
CREATE TABLE t_basic_unparseable_compact (id UInt64, m Map(UInt32, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic';

SYSTEM STOP MERGES t_basic_unparseable_compact;
INSERT INTO t_basic_unparseable_compact VALUES (1, {1: 8}), (2, {});
ALTER TABLE t_basic_unparseable_compact MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m.key_abc, m.key_1, m.key_01 FROM t_basic_unparseable_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['abc'], m['1'], m['01'] FROM t_basic_unparseable_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_basic_unparseable_compact;
SELECT '=== 16. Convertible Map entry alongside unconvertible unrequested entry (Memory, Wide/Compact, PREWHERE, Tuple, Nested, LWU) ===';

DROP TABLE IF EXISTS t_unconv_mem;
CREATE TABLE t_unconv_mem (id UInt64, m Map(String, String), t Tuple(m Map(String, String), bad String), am Array(Map(String, String))) ENGINE = Memory;
INSERT INTO t_unconv_mem VALUES (1, {'a': '10', 'b': 'bad'}, ({'a': '11', 'b': 'bad'}, 'bad2'), [{'a': '12', 'b': 'bad'}, {}]), (2, {'b': 'bad'}, ({'b': 'bad'}, 'bad2'), [{}]);
ALTER TABLE t_unconv_mem
    MODIFY COLUMN m Map(String, UInt64),
    MODIFY COLUMN t Tuple(m Map(String, UInt64), bad UInt64),
    MODIFY COLUMN am Array(Map(String, UInt64));

SELECT id, m.key_a, m.key_absent, t.m.key_a, t.m.key_absent, am.key_a, am.key_absent FROM t_unconv_mem ORDER BY id;
SELECT m FROM t_unconv_mem; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_unconv_mem;

DROP TABLE IF EXISTS t_unconv_wide_lwu;
CREATE TABLE t_unconv_wide_lwu (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_unconv_wide_lwu;
INSERT INTO t_unconv_wide_lwu VALUES
    (1, {'a': 'bad', 'b': 'bad', 'c': '20'}),
    (2, {'a': '20', 'b': 'bad', 'c': 'bad'}),
    (3, {'a': '30', 'b': 'bad', 'c': '30'});
-- Pre-ALTER LWU fixes row 1's 'a' while keeping 'b' unconvertible:
UPDATE t_unconv_wide_lwu SET m = map('a', '10', 'b', 'still_bad', 'c', '20') WHERE id = 1;
ALTER TABLE t_unconv_wide_lwu MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
-- Post-ALTER LWU updates row 3:
UPDATE t_unconv_wide_lwu SET m = map('a', 300, 'c', 300) WHERE id = 3;

SELECT id, m.key_a, m.key_absent FROM t_unconv_wide_lwu ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
-- Multi-step PREWHERE: row 2 has unconvertible 'c': 'bad' and is filtered out by PREWHERE m.key_a != 20.
SELECT id, m.key_c, m.key_absent FROM t_unconv_wide_lwu PREWHERE m.key_a != 20 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
-- Explicitly selecting `m` still casts all entries and throws on `'b': 'bad'`.
SELECT id, m, m.key_a FROM t_unconv_wide_lwu ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_unconv_wide_lwu;

DROP TABLE IF EXISTS t_unconv_wide_containers;
CREATE TABLE t_unconv_wide_containers (
    id UInt64,
    t Tuple(m Map(String, String), bad String),
    n Nested(m Map(String, String))
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_unconv_wide_containers;
INSERT INTO t_unconv_wide_containers VALUES
    (1, ({'a': '11', 'b': 'bad'}, 'bad2'), [{'a': '12', 'b': 'bad'}, {}]),
    (2, ({'b': 'bad'}, 'bad2'), [{}]);
ALTER TABLE t_unconv_wide_containers
    MODIFY COLUMN t Tuple(m Map(String, UInt64), bad UInt64),
    MODIFY COLUMN `n.m` Array(Map(String, UInt64))
SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent, n.m.key_a, n.m.key_absent
FROM t_unconv_wide_containers ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_wide_containers;

DROP TABLE IF EXISTS t_unconv_compact;
CREATE TABLE t_unconv_compact (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_unconv_compact;
INSERT INTO t_unconv_compact VALUES (1, {'a': '10', 'b': 'bad', 'c': '20'}), (2, {'a': '20', 'b': 'bad', 'c': 'bad'});
ALTER TABLE t_unconv_compact MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent FROM t_unconv_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m.key_c FROM t_unconv_compact PREWHERE m.key_a = 10 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_compact;

DROP TABLE IF EXISTS t_unconv_basic_wide;
CREATE TABLE t_unconv_basic_wide (id UInt64, m Map(UInt32, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_unconv_basic_wide;
INSERT INTO t_unconv_basic_wide VALUES (1, {1: '10', 2: 'bad'}), (2, {2: 'bad'});
ALTER TABLE t_unconv_basic_wide MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_1, m.key_01, m.key_abc FROM t_unconv_basic_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_basic_wide;
SELECT '=== 20. Text-index fallback reader over altered Map key subcolumns ===';

DROP TABLE IF EXISTS t_map_text_fallback;
CREATE TABLE t_map_text_fallback (
    id UInt64,
    m Map(String, String),
    INDEX idx m.key_a TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    allow_experimental_text_index_phrase_search = 1,
    text_index_posting_list_codec = 'none';

SYSTEM STOP MERGES t_map_text_fallback;
INSERT INTO t_map_text_fallback VALUES (1, {'a': 'hello world'}), (2, {'a': 'goodbye world'}), (3, {});
ALTER TABLE t_map_text_fallback MODIFY COLUMN m Map(LowCardinality(String), String) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_map_text_fallback' SYNC FORMAT Null;

SELECT count() FROM t_map_text_fallback
WHERE hasPhrase(m.key_a, 'hello world')
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0;

SELECT count() FROM t_map_text_fallback
WHERE m.key_a LIKE '%hello%'
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0,
    text_index_like_min_pattern_length = 1;

DROP TABLE t_map_text_fallback;

DROP TABLE IF EXISTS t_tuple_text_fallback;
CREATE TABLE t_tuple_text_fallback (
    id UInt64,
    t Tuple(m Map(String, String), bad String),
    INDEX idx t.m.key_a TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    allow_experimental_text_index_phrase_search = 1,
    text_index_posting_list_codec = 'none';

SYSTEM STOP MERGES t_tuple_text_fallback;
INSERT INTO t_tuple_text_fallback VALUES (1, ({'a': 'hello world'}, 'bad'));
ALTER TABLE t_tuple_text_fallback MODIFY COLUMN t Tuple(m Map(LowCardinality(String), String), bad UInt64) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_tuple_text_fallback' SYNC FORMAT Null;

SELECT count() FROM t_tuple_text_fallback
WHERE hasPhrase(t.m.key_a, 'hello world')
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0;

DROP TABLE t_tuple_text_fallback;

SELECT '=== 21. Overlapping dotted Tuple names and Map.values nested Map alters ===';

DROP TABLE IF EXISTS t_dotted_overlap_mem;
CREATE TABLE t_dotted_overlap_mem (
    t Tuple(a Map(String, Int32), `a.b` Map(String, Int32), `a.key_b` Map(String, Int32), `a.key_x` Int32)
) ENGINE = Memory;
INSERT INTO t_dotted_overlap_mem VALUES (({'b.key_x': 99, 'key_b.key_x': 88, 'x': 77}, {'x': 10}, {'x': 20}, 30));
ALTER TABLE t_dotted_overlap_mem
    MODIFY COLUMN t Tuple(a Map(String, String), `a.b` Map(String, Int32), `a.key_b` Map(String, Int32), `a.key_x` Int32);
SELECT t.a.b.key_x, t.a.key_b.key_x, t.a.key_x FROM t_dotted_overlap_mem;
DROP TABLE t_dotted_overlap_mem;

DROP TABLE IF EXISTS t_dotted_overlap_wide;
CREATE TABLE t_dotted_overlap_wide (
    id UInt64,
    t Tuple(a Map(String, Int32), `a.b` Map(String, Int32), `a.key_b` Map(String, Int32), `a.key_x` Int32)
) ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_dotted_overlap_wide;
INSERT INTO t_dotted_overlap_wide VALUES (1, ({'b.key_x': 99, 'key_b.key_x': 88, 'x': 77}, {'x': 10}, {'x': 20}, 30));
ALTER TABLE t_dotted_overlap_wide
    MODIFY COLUMN t Tuple(a Map(String, String), `a.b` Map(String, Int32), `a.key_b` Map(String, Int32), `a.key_x` Int32)
SETTINGS alter_sync = 0;
SELECT id, t.a.b.key_x, t.a.key_b.key_x, t.a.key_x FROM t_dotted_overlap_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_dotted_overlap_wide;

DROP TABLE IF EXISTS t_map_values_mem;
CREATE TABLE t_map_values_mem (m Map(String, Map(String, Int32))) ENGINE = Memory;
INSERT INTO t_map_values_mem VALUES ({'outer': {'a': 10}});
ALTER TABLE t_map_values_mem MODIFY COLUMN m Map(String, Map(String, String));
SELECT m.values.key_a, m.values.key_absent, arrayMap(v -> v['absent'], mapValues(m)) FROM t_map_values_mem;
DROP TABLE t_map_values_mem;

DROP TABLE IF EXISTS t_map_values_wide;
CREATE TABLE t_map_values_wide (id UInt64, m Map(String, Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_map_values_wide;
INSERT INTO t_map_values_wide VALUES (1, {'outer': {'a': 10}}), (2, {});
ALTER TABLE t_map_values_wide MODIFY COLUMN m Map(String, Map(String, String)) SETTINGS alter_sync = 0;
SELECT id, m.values.key_a, m.values.key_absent FROM t_map_values_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_map_values_wide;

DROP TABLE IF EXISTS t_map_values_compact;
CREATE TABLE t_map_values_compact (id UInt64, m Map(String, Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;
SYSTEM STOP MERGES t_map_values_compact;
INSERT INTO t_map_values_compact VALUES (1, {'outer': {'a': 10}}), (2, {});
ALTER TABLE t_map_values_compact MODIFY COLUMN m Map(String, Map(String, String)) SETTINGS alter_sync = 0;
SELECT id, m.values.key_a, m.values.key_absent FROM t_map_values_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_map_values_compact;
