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

-- Empty first keys keep the native path lookup. Case-insensitive key matching for native JSON
-- is a separate pre-existing limitation tracked in #136011.
SELECT
    JSONExtractIntCaseInsensitive(CAST('{"":{"a":42}}' AS JSON), '', 'a') = 42,
    JSONExtractRawCaseInsensitive(CAST('{"":{"a":42}}' AS JSON), '', 'a') = '42',
    JSONExtractIntCaseInsensitive(CAST('{"":{"":{"a":{"b":42}}}}' AS JSON), '', '', 'a', 'b') = 42,
    JSONExtractIntCaseInsensitive(CAST('{"":{"a":42}}' AS JSON), '', 'missing') = 0;

-- Native path lookup and native types must be preserved for non-empty paths.
SELECT
    JSONExtractIntCaseInsensitive(CAST('{"a":{"b":42}}' AS JSON), 'a.b') = 42
SETTINGS json_type_escape_dots_in_keys = 0;

SELECT
    JSONExtractIntCaseInsensitive(CAST('{"a":1,"a":{"b":42}}' AS JSON), 'a', 'b') = 42
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

SELECT JSONExtractInt(CAST('{"":1,"":{"a":42}}' AS JSON), '', 'a') = 42
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

SELECT toString(JSONType(CAST('{"":{"a":1.0}}' AS JSON), '', 'a')) = 'Double';

WITH '{"a":"12345678901234567890.123"}'::JSON(a Decimal(38, 3)) AS j
SELECT j.a = JSONExtractCaseInsensitive(j, 'a', 'Decimal(38, 3)');

SELECT JSONExtractIntCaseInsensitive(
    '{"a":"2026-02-03 04:05:06"}'::JSON(a DateTime('UTC')), 'a') = 1770091506
SETTINGS date_time_output_format = 'simple';

SELECT JSONExtractIntCaseInsensitive(
    '{"":{"a":"2026-02-03 04:05:06"}}'::JSON(`.a` DateTime('UTC')), '', 'a') = 1770091506
SETTINGS date_time_output_format = 'simple';

-- Native type information must be preserved for typed paths.
SELECT toString(JSONType('{"a":null}'::JSON(a Nullable(Int64)), 'a')) = 'Null'
SETTINGS type_json_skip_null_typed_paths = 0;

SELECT toString(JSONType('{"a":42}'::JSON(a Variant(String, Int64)), 'a')) = 'Int64';

WITH '{"":{"a":"12345678901234567890.123"}}'::JSON(`.a` Decimal(38, 3)) AS j
SELECT j.`.a` = JSONExtract(j, '', 'a', 'Decimal(38, 3)');

WITH '{"":{"a":{"b":7}}}'::JSON(`.a` Tuple(b UInt64)) AS j
SELECT
    tupleElement(JSONExtract(j, '', 'a', 'Tuple(b UInt64)'), 1) = 7,
    JSONExtractKeys(j, '', 'a') = ['b']
SETTINGS output_format_json_named_tuples_as_objects = 0,
         json_extract_named_tuples_as_objects = 1;

-- Duplicate literal/sub-object and flattened dotted paths must keep the stored descendant.
WITH '{"":1,"":{"a":{"b":7}}}'::JSON AS j
SELECT
    JSONExtractRaw(j, '', 'a') = '{"b":7}',
    JSONLength(j, '', 'a') = 1,
    JSONExtractKeys(j, '', 'a') = ['b']
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

WITH '{"":{"a":{"b":42}}}'::JSON AS j
SELECT
    JSONExtractInt(j, '', 'a.b') = 42,
    JSONExtractIntCaseInsensitive(j, '', 'a.b') = 42
SETTINGS json_type_escape_dots_in_keys = 0;


-- Complex result types must not go through Nullable(cast) and must keep their selected value.
SELECT JSONExtract('{"": [1,2,3]}'::JSON, '', 'Array(Int64)') = [1,2,3];
SELECT JSONExtract('{"": {"a":1}}'::JSON, '', 'Map(String, Int64)') = map('a', toInt64(1));
SELECT JSONExtract('{"": [1,2,3]}'::JSON, '', 'Tuple(x Int64, y Int64, z Int64)')
    = tuple(toInt64(1), toInt64(2), toInt64(3));

-- A null row in the same block must not force a text round-trip for valid Decimal rows.
CREATE TABLE review_empty_key_decimal (j JSON(`.a` Nullable(Decimal(38, 3)))) ENGINE = Memory;
INSERT INTO review_empty_key_decimal VALUES
    ('{"":{"a":"12345678901234567890.123"}}'),
    ('{}');
SELECT JSONExtract(j, '', 'a', 'Decimal(38, 3)') = toDecimal128('12345678901234567890.123', 3)
FROM review_empty_key_decimal
WHERE j.`.a` IS NOT NULL;
DROP TABLE review_empty_key_decimal;

-- Nullable low-cardinality values must report their nested type.
WITH '{"":{"a":"foo"}}'::JSON(`.a` LowCardinality(Nullable(String))) AS j
SELECT toString(JSONType(j, '', 'a')) = 'String'
SETTINGS type_json_skip_null_typed_paths = 0;


-- Map and named-tuple serialization must not depend on output settings.
WITH '{"":{"a":{"b":7}}}'::JSON(`.a` Map(String, UInt64)) AS j
SELECT
    JSONExtractKeys(j, '', 'a') = ['b'],
    JSONExtractKeysAndValuesRaw(j, '', 'a') = [('b', '7')]
SETTINGS output_format_json_map_as_array_of_tuples = 0;

WITH '{"":{"a":{"b":7}}}'::JSON(`.a` Map(String, UInt64)) AS j
SELECT
    JSONExtractKeys(j, '', 'a') = ['b'],
    JSONExtractKeysAndValuesRaw(j, '', 'a') = [('b', '7')]
SETTINGS output_format_json_map_as_array_of_tuples = 1;

WITH '{"":{"a":{"b":null,"c":7}}}'::JSON(`.a` Tuple(b Nullable(Int64), c Int64)) AS j
SELECT
    JSONExtractKeys(j, '', 'a') = ['b', 'c'],
    JSONLength(j, '', 'a') = 2
SETTINGS output_format_json_skip_null_value_in_named_tuples = 0;

WITH '{"":{"a":{"b":null,"c":7}}}'::JSON(`.a` Tuple(b Nullable(Int64), c Int64)) AS j
SELECT
    JSONExtractKeys(j, '', 'a') = ['b', 'c'],
    JSONLength(j, '', 'a') = 2
SETTINGS output_format_json_skip_null_value_in_named_tuples = 1;

WITH '{"":{"a":{"b":7}}}'::JSON(`.a` Tuple(b UInt64)) AS j
SELECT toString(JSONType(j, '', 'a')) = 'Object';

-- A non-null row that fails its cast must not force a text round-trip for other rows.
CREATE TABLE review_empty_key_decimal_overflow (j JSON(`.a` Decimal(38, 3))) ENGINE = Memory;
INSERT INTO review_empty_key_decimal_overflow VALUES
    ('{"":{"a":"123456789012345.123"}}'),
    ('{"":{"a":"99999999999999999999999999999999999.123"}}');
SELECT JSONExtract(j, '', 'a', 'Decimal(18, 3)') = toDecimal128('123456789012345.123', 3)
FROM review_empty_key_decimal_overflow
WHERE j.`.a` < toDecimal128('999999999999999', 3);
DROP TABLE review_empty_key_decimal_overflow;

SELECT JSONExtract(
    '{"":{"a":["12345678901234567890.123"]}}'::JSON(`.a` Array(Decimal(38, 3))),
    '', 'a', 'Array(Decimal(38, 3))')
    = [toDecimal128('12345678901234567890.123', 3)];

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