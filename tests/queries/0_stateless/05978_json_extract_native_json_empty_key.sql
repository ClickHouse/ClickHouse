-- A leading empty key must be preserved for native JSON arguments, matching the String overload.
CREATE TABLE t_json_empty_key_root (j JSON) ENGINE = Memory;
INSERT INTO t_json_empty_key_root VALUES ('{"":{"a":42}}');

SELECT
    JSONExtractRaw(j, '') = '{"a":42}',
    JSONExtractRaw(j, '', 'a') = '42',
    JSONHas(j, '', 'a'),
    JSONExtractInt(j, '', 'a') = 42,
    j['']['a'] = 42
FROM t_json_empty_key_root;

DROP TABLE t_json_empty_key_root;

-- Compare all supported functions on String and native JSON inputs with a leading empty key.
CREATE TABLE t_json_empty_key (id UInt8, s String, j JSON) ENGINE = Memory;
INSERT INTO t_json_empty_key VALUES
    (1, '{"":{"a":42},"a":99}', '{"":{"a":42},"a":99}'),
    (2, '{"":42}', '{"":42}'),
    (3, '{"":{"a":[1,2,3]}}', '{"":{"a":[1,2,3]}}'),
    (4, '{"":{"a":{"b":1,"c":2}}}', '{"":{"a":{"b":1,"c":2}}}'),
    (5, '{"a":7}', '{"a":7}');

SELECT
    id,
    JSONExtractInt(s, '', 'a') = JSONExtractInt(j, '', 'a'),
    JSONHas(s, '', 'a') = JSONHas(j, '', 'a'),
    JSONExtractRaw(s, '', 'a') = JSONExtractRaw(j, '', 'a'),
    JSONLength(s, '', 'a') = JSONLength(j, '', 'a'),
    JSONKey(s, '', 'a') = JSONKey(j, '', 'a'),
    toString(JSONType(s, '', 'a')) = toString(JSONType(j, '', 'a'))
FROM t_json_empty_key
ORDER BY id;

DROP TABLE t_json_empty_key;

-- Function-specific semantics must not be approximated by a cast of the extracted value.
SELECT
    JSONLength(CAST('{"":[1,2,3]}' AS JSON), '') = 3,
    JSONLength(CAST('{"":{"a":1,"b":2}}' AS JSON), '') = 2,
    JSONLength(CAST('{"":42}' AS JSON), '') = 0,
    JSONKey(CAST('{"":{"a":42}}' AS JSON), '', 'a') = 'a',
    arraySort(JSONExtractKeys(CAST('{"":{"a":1,"b":2}}' AS JSON), '')) = ['a', 'b'],
    JSONExtractKeysAndValues(CAST('{"":{"a":1,"b":2}}' AS JSON), '', 'Int64') = [('a', toInt64(1)), ('b', toInt64(2))],
    JSONExtractArrayRaw(CAST('{"":[1,2,3]}' AS JSON), '') = ['1', '2', '3'],
    tupleElement(JSONExtract(CAST('{"":{"a":42}}' AS JSON), '', 'Tuple(a Int64)'), 1) = 42;

-- Consecutive empty keys.
SELECT
    JSONExtractInt(CAST('{"":{"":{"a":42}}}' AS JSON), '', '', 'a') = 42,
    JSONLength(CAST('{"":{"":[1,2]}}' AS JSON), '', '') = 2,
    JSONExtractInt(CAST('{"":{"":42}}' AS JSON), '', '') = 42,
    JSONExtractArrayRaw(CAST('{"":{"":[1,2]}}' AS JSON), '', '') = ['1', '2'];

-- Case-insensitive functions must use case-insensitive key matching for native JSON as well.
SELECT
    JSONExtractIntCaseInsensitive(CAST('{"":{"A":42}}' AS JSON), '', 'a') = 42,
    JSONExtractRawCaseInsensitive(CAST('{"":{"A":42}}' AS JSON), '', 'a') = '42',
    JSONExtractIntCaseInsensitive(CAST('{"A":42}' AS JSON), 'a') = 42,
    JSONExtractIntCaseInsensitive(CAST('{"":{"":{"A":{"B":42}}}}' AS JSON), '', '', 'a', 'b') = 42,
    JSONExtractIntCaseInsensitive(CAST('{"":{"A":42}}' AS JSON), '', 'missing') = 0;

-- Paths stored in shared data.
CREATE TABLE t_json_empty_key_shared (s String, j JSON(max_dynamic_paths = 0)) ENGINE = Memory;
INSERT INTO t_json_empty_key_shared VALUES ('{"":{"a":42}}', '{"":{"a":42}}');

SELECT
    JSONExtractInt(s, '', 'a') = JSONExtractInt(j, '', 'a'),
    JSONLength(s, '') = JSONLength(j, ''),
    JSONExtractKeys(s, '') = JSONExtractKeys(j, ''),
    toString(JSONType(s, '', 'a')) = toString(JSONType(j, '', 'a'))
FROM t_json_empty_key_shared;

DROP TABLE t_json_empty_key_shared;

-- The internal JSON round-trip must not depend on output format settings.
SET output_format_json_quote_64bit_integers = 1;

SELECT
    JSONLength(CAST('{"":{"a":42}}' AS JSON), '') = 1,
    JSONExtractKeys(CAST('{"":{"a":42}}' AS JSON), '') = ['a'],
    tupleElement(JSONExtract(CAST('{"":{"a":42}}' AS JSON), '', 'Tuple(a Int64)'), 1) = 42,
    JSONExtractKeysAndValuesRaw(CAST('{"":{"a":42}}' AS JSON), '') = [('a', '42')];

SET output_format_json_quote_64bit_integers = 0;