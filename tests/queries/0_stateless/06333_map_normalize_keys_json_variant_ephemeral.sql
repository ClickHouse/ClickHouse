-- Regression tests for:
-- 1. Zero-regression: `FunctionToSubcolumnsPass` keeps Map subcolumn rewrites for `Map` inside `JSON` and `Variant`
--    on default (`basic`) tables.
-- 2. `EPHEMERAL` column with incompatible `Map` type (`Map(Int64, String)`) on a `map_normalize_keys` table
--    works cleanly with `INSERT ... FORMAT JSONEachRow` (`resetSerializationHints` strips keyed map layout).
-- 3. `key_index` multi-key backward seeks (`m['ovf'], m['a']`) and mixed full+subcolumn reads (`m, m['a'], m['ovf']`).

SET send_logs_level = 'error';
SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SELECT '--- 1. JSON & Variant Map subcolumn optimization with feature disabled ---';
DROP TABLE IF EXISTS t_json_var_map;
CREATE TABLE t_json_var_map
(
    id UInt64,
    j JSON(m Map(String, Int64)),
    v Variant(Map(String, Int64), Int64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_json_var_map VALUES (1, '{"m":{"a":10,"b":20}}', map('x', toInt64(1), 'y', toInt64(2)));
INSERT INTO t_json_var_map VALUES (2, '{"m":{}}', toInt64(42));

SELECT id, length(j.m), empty(j.m), mapKeys(j.m), mapValues(j.m), mapContainsKey(j.m, 'a'),
       length(v.`Map(String, Int64)`), mapKeys(v.`Map(String, Int64)`)
FROM t_json_var_map ORDER BY id;

SELECT count() > 0 FROM (
    EXPLAIN QUERY TREE SELECT length(j.m), mapKeys(j.m) FROM t_json_var_map
) WHERE explain LIKE '%j.m.size0%';

SELECT count() > 0 FROM (
    EXPLAIN QUERY TREE SELECT length(v.`Map(String, Int64)`) FROM t_json_var_map
) WHERE explain LIKE '%size0%';

DROP TABLE t_json_var_map;

-- Shadowed Tuple inside JSON must NOT rewrite `mapKeys(j.t.m)` to sibling field `` `m.keys` ``.
DROP TABLE IF EXISTS t_json_shadow_tuple;
CREATE TABLE t_json_shadow_tuple
(
    id UInt64,
    j JSON(t Tuple(`m.keys` Array(String), m Map(String, Int64)))
)
ENGINE = Memory;

INSERT INTO t_json_shadow_tuple VALUES (1, '{"t": {"m.keys": ["WRONG"], "m": {"real_k": 7}}}');
SELECT id, mapKeys(j.t.m), j.t.`m.keys` FROM t_json_shadow_tuple ORDER BY id;
DROP TABLE t_json_shadow_tuple;

-- Overlapping JSON typed paths (`t` Tuple + `t.m` Map) must also block shadowing rewrites.
DROP TABLE IF EXISTS t_json_overlap_paths;
CREATE TABLE t_json_overlap_paths
(
    id UInt64,
    j JSON(t Tuple(`m.keys` Array(String)), t.m Map(String, Int64))
)
ENGINE = Memory;
SELECT count() > 0 FROM (
    EXPLAIN QUERY TREE SELECT mapKeys(j.t.m) FROM t_json_overlap_paths
) WHERE explain LIKE '%j.t.m.keys%';
DROP TABLE t_json_overlap_paths;

SELECT '--- 2. EPHEMERAL incompatible Map column on map_normalize_keys table ---';
DROP TABLE IF EXISTS t_ephemeral_map_ki;

CREATE TABLE t_ephemeral_map_ki
(
    id UInt64,
    e Map(Int64, String) EPHEMERAL,
    m Map(String, String) DEFAULT mapApply((k, v) -> (toString(k), v), e)
)
ENGINE = MergeTree ORDER BY id
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_ephemeral_map_ki (id, e) FORMAT JSONEachRow
{"id": 1, "e": {"10": "ten", "20": "twenty"}}
{"id": 2, "e": {"30": "thirty"}}
;


SELECT id, m['10'], m FROM t_ephemeral_map_ki ORDER BY id;

DROP TABLE t_ephemeral_map_ki;
SELECT '--- 3. key_index backward multi-key seek & mixed full+subcolumn reads ---';
DROP TABLE IF EXISTS t_ki_seek;
CREATE TABLE t_ki_seek
(
    id UInt64,
    m Map(String, String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_ki_seek
SELECT number, map('z', concat('vz_', toString(number)), 'm', 'mid', 'a', concat('va_', toString(number)), 'b', 'vb', 'ovf', concat('vo_', toString(number)))
FROM numbers(32);

-- With a cap of four, `a`, `b`, `m`, `ovf` are indexed. Read the last run before the first.
SELECT count(), sum(m.key_ovf = concat('vo_', toString(id))), sum(m.key_a = concat('va_', toString(id))) FROM t_ki_seek;
-- `z` alone overflowed; do not count it as an indexed seek.
SELECT count(), sum(m.key_z = concat('vz_', toString(id))), sum(length(m)) FROM t_ki_seek;

SELECT count(), sum(m = map('a', concat('va_', toString(id)), 'b', 'vb', 'm', 'mid', 'ovf', concat('vo_', toString(id)), 'z', concat('vz_', toString(id)))),
       sum(m['a'] = concat('va_', toString(id))), sum(m['ovf'] = concat('vo_', toString(id)))
FROM t_ki_seek;

DROP TABLE t_ki_seek;
