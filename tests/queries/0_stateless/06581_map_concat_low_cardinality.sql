-- `mapConcat` of maps with `LowCardinality` keys or values must return the same keys and values as without `LowCardinality`.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS map_concat;
DROP TABLE IF EXISTS map_concat_result;
DROP TABLE IF EXISTS map_concat_filtered;

-- The `basic` serialization keeps the order of the keys.
CREATE TABLE map_concat
(
    n UInt64,
    a Map(LowCardinality(String), String),
    b Map(LowCardinality(String), String),
    many Map(LowCardinality(String), String),
    v Map(LowCardinality(String), LowCardinality(Nullable(String))),
    w Map(LowCardinality(String), LowCardinality(String)),
    s Map(String, LowCardinality(String)),
    i8 Map(LowCardinality(UInt8), UInt64),
    i16 Map(LowCardinality(UInt16), UInt64),
    f Map(LowCardinality(FixedString(4)), Array(String)),
    nested Map(LowCardinality(String), Map(LowCardinality(String), String))
)
ENGINE = MergeTree ORDER BY n
SETTINGS map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

INSERT INTO map_concat SELECT
    number,
    mapFromArrays(arrayMap(x -> 'key ' || toString(x), range(number % 10)), arrayMap(x -> toString(x * number), range(number % 10))),
    map('key 3', 'b', '', '', 'other', toString(number)),
    map(toString(number), 'x'),
    map('v', if(number % 7 = 0, NULL, toString(number % 5)), 'w', NULL),
    map('w', toString(number % 3), '', ''),
    map('s', toString(number % 4)),
    map(number % 200, number),
    map(number % 1000, number),
    map(leftPad(toString(number % 100), 4, 'x'), [toString(number), 'y']),
    map('outer', map('inner', toString(number)))
FROM numbers(2000);

SELECT 'types';
SELECT toTypeName(mapConcat(a, b)), toTypeName(mapConcat(v, w)), toTypeName(mapConcat(v, a)), toTypeName(mapConcat(s, s)), toTypeName(mapConcat(i8, i16)) FROM map_concat LIMIT 1;
SELECT toTypeName(mapConcat(a, map())), toTypeName(mapConcat(a, map('c', 'd'))), toTypeName(mapConcat(a, [('c'::LowCardinality(String), 'd')])), toTypeName(mapConcat(nested, nested)) FROM map_concat LIMIT 1;

-- The number of rows, and of rows where the results differ from the results without `LowCardinality`.
SELECT 'two', count(), countIf(toString(mapConcat(a, b)) != toString(mapConcat(CAST(a, 'Map(String, String)'), CAST(b, 'Map(String, String)')))) FROM map_concat;
SELECT 'three', count(), countIf(toString(mapConcat(b, many, a)) != toString(mapConcat(CAST(b, 'Map(String, String)'), CAST(many, 'Map(String, String)'), CAST(a, 'Map(String, String)')))) FROM map_concat;
SELECT 'one', count(), countIf(toString(mapConcat(many)) != toString(many)) FROM map_concat;
SELECT 'same argument', count(), countIf(toString(mapConcat(a, a)) != toString(mapConcat(CAST(a, 'Map(String, String)'), CAST(a, 'Map(String, String)')))) FROM map_concat;
SELECT 'only empty maps', count(), countIf(toString(mapConcat(a, a)) != '{}') FROM map_concat WHERE n % 10 = 0;
SELECT 'nullable values', count(), countIf(toString(mapConcat(v, v)) != toString(mapConcat(CAST(v, 'Map(String, Nullable(String))'), CAST(v, 'Map(String, Nullable(String))')))) FROM map_concat;
SELECT 'nullable and not nullable values', count(), countIf(toString(mapConcat(v, w)) != toString(mapConcat(CAST(v, 'Map(String, Nullable(String))'), CAST(w, 'Map(String, Nullable(String))')))) FROM map_concat;
SELECT 'values with and without LowCardinality', count(), countIf(toString(mapConcat(v, a)) != toString(mapConcat(CAST(v, 'Map(String, Nullable(String))'), CAST(a, 'Map(String, String)')))) FROM map_concat;
SELECT 'only values', count(), countIf(toString(mapConcat(s, s)) != toString(mapConcat(CAST(s, 'Map(String, String)'), CAST(s, 'Map(String, String)')))) FROM map_concat;
SELECT 'numbers', count(), countIf(toString(mapConcat(i8, i16, i8)) != toString(mapConcat(CAST(i8, 'Map(UInt8, UInt64)'), CAST(i16, 'Map(UInt16, UInt64)'), CAST(i8, 'Map(UInt8, UInt64)')))) FROM map_concat;
SELECT 'arrays', count(), countIf(toString(mapConcat(f, f)) != toString(mapConcat(CAST(f, 'Map(FixedString(4), Array(String))'), CAST(f, 'Map(FixedString(4), Array(String))')))) FROM map_concat;
SELECT 'nested', count(), countIf(toString(mapConcat(nested, nested)) != toString(mapConcat(CAST(nested, 'Map(String, Map(String, String))'), CAST(nested, 'Map(String, Map(String, String))')))) FROM map_concat;
SELECT 'many filtered', count(), countIf(toString(mapConcat(many, a)) != toString(mapConcat(CAST(many, 'Map(String, String)'), CAST(a, 'Map(String, String)')))) FROM map_concat WHERE n % 500 = 7;

SELECT 'constant arguments';
SELECT mapConcat(b, CAST(map('c', 'd'), 'Map(LowCardinality(String), String)')), mapConcat(CAST(map('c', 'd'), 'Map(LowCardinality(String), String)'), a) FROM map_concat WHERE n IN (3, 11) ORDER BY n;
SELECT mapConcat(map(), b), mapConcat(a, map()), mapConcat(a, [('c'::LowCardinality(String), 'd')]) FROM map_concat WHERE n IN (0, 2) ORDER BY n;
SELECT mapConcat(CAST(map('c', NULL), 'Map(LowCardinality(String), LowCardinality(Nullable(String)))'), CAST(map('c', 'd'), 'Map(LowCardinality(String), LowCardinality(String))'));

SELECT 'the result is an ordinary LowCardinality column';
SELECT mapConcat(a, b)['key 3'], count() FROM map_concat WHERE n % 10 > 5 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 2;
SELECT k, count() FROM map_concat ARRAY JOIN mapKeys(mapConcat(a, b)) AS k GROUP BY k ORDER BY k LIMIT 4;
SELECT mapContainsKey(mapConcat(a, many), '1999'), count() FROM map_concat GROUP BY 1 ORDER BY 1;
CREATE TABLE map_concat_result ENGINE = MergeTree ORDER BY n
SETTINGS map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic'
AS SELECT n, mapConcat(a, many, b) AS m FROM map_concat;
SELECT count(), countIf(toString(l.m) != toString(mapConcat(CAST(r.a, 'Map(String, String)'), CAST(r.many, 'Map(String, String)'), CAST(r.b, 'Map(String, String)')))) FROM map_concat_result AS l INNER JOIN map_concat AS r USING (n);

-- Functions run on the whole dictionary of the result. It must not have a value that is only in the rows removed by the filter: `toFixedString` throws on it.
SELECT 'filtered';
SET low_cardinality_use_single_dictionary_for_part = 1;
CREATE TABLE map_concat_filtered (n UInt64, a Map(LowCardinality(String), String), b Map(LowCardinality(String), LowCardinality(String)))
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi',
    map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';
INSERT INTO map_concat_filtered
SELECT number, map(if(number = 0, repeat('long key ', 10), 'key ' || toString(number % 3)), 'x'), map('b', if(number = 0, repeat('long value ', 10), 'y')) FROM numbers(1000);
SELECT uniqExact(toFixedString(kv.1, 10)), count() FROM map_concat_filtered ARRAY JOIN mapConcat(a, b) AS kv WHERE n > 0;
SELECT uniqExact(toFixedString(kv.2, 10)), count() FROM map_concat_filtered ARRAY JOIN mapConcat(b, b) AS kv WHERE n > 0;

DROP TABLE map_concat_filtered;
DROP TABLE map_concat_result;
DROP TABLE map_concat;
