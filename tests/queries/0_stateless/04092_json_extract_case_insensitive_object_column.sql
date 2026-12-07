SET allow_experimental_json_type = 1;

-- Case-insensitive extraction should find keys regardless of case
SELECT 'string lower', JSONExtractStringCaseInsensitive('{"Key": "value", "other": "x"}'::JSON, 'key');
SELECT 'string upper', JSONExtractStringCaseInsensitive('{"Key": "value", "other": "x"}'::JSON, 'KEY');
SELECT 'int nested', JSONExtractIntCaseInsensitive('{"Nested": {"InnerKey": 42}, "z": 0}'::JSON, 'nested', 'innerkey');
SELECT 'raw', JSONExtractRawCaseInsensitive('{"Key": "value", "other": "x"}'::JSON, 'key');

-- Case-sensitive extraction with exact case should still work
SELECT 'exact match', JSONExtractString('{"Key": "value"}'::JSON, 'Key');

-- Case-sensitive extraction with wrong case should return empty
SELECT 'wrong case', JSONExtractString('{"Key": "value"}'::JSON, 'key');

-- Multiple keys differing only in case: the result is non-deterministic,
-- but must be one of the matching values, not an unrelated key.
SELECT 'multi-key match',
    JSONExtractStringCaseInsensitive('{"Name": "alice", "NAME": "bob", "name": "charlie", "age": "30"}'::JSON, 'name')
    IN ('alice', 'bob', 'charlie');
SELECT 'multi-key int match',
    JSONExtractIntCaseInsensitive('{"Val": 1, "VAL": 2, "other": 99}'::JSON, 'val')
    IN (1, 2);

-- Mixed casing across rows: each row stores the key with a different case.
-- Case-insensitive extraction must resolve per row so no row gets a default value.
DROP TABLE IF EXISTS t_04092_mixed_case;
CREATE TABLE t_04092_mixed_case (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_mixed_case VALUES
    (1, '{"Name": "alice"}'),
    (2, '{"NAME": "bob"}'),
    (3, '{"name": "charlie"}'),
    (4, '{"other": "x"}');
SELECT 'mixed rows string', id, JSONExtractStringCaseInsensitive(j, 'name') FROM t_04092_mixed_case ORDER BY id;
SELECT 'mixed rows raw',    id, JSONExtractRawCaseInsensitive(j, 'name')    FROM t_04092_mixed_case ORDER BY id;

DROP TABLE IF EXISTS t_04092_mixed_case_int;
CREATE TABLE t_04092_mixed_case_int (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_mixed_case_int VALUES
    (1, '{"Val": 11}'),
    (2, '{"VAL": 22}'),
    (3, '{"val": 33}'),
    (4, '{"other": 99}');
SELECT 'mixed rows int', id, JSONExtractIntCaseInsensitive(j, 'val') FROM t_04092_mixed_case_int ORDER BY id;

DROP TABLE t_04092_mixed_case;
DROP TABLE t_04092_mixed_case_int;

-- Extracting a whole sub-object by a differently-cased key. The leaf is stored as a dotted
-- path (e.g. `Nested.InnerKey`), so the resolver must match the requested key against the
-- path prefix, mirroring case-sensitive sub-object extraction.
SELECT 'nested object raw',  JSONExtractRawCaseInsensitive('{"Nested": {"InnerKey": 42}}'::JSON, 'nested');
SELECT 'nested object raw exact', JSONExtractRaw('{"Nested": {"InnerKey": 42}}'::JSON, 'Nested');
SELECT 'nested object deep raw', JSONExtractRawCaseInsensitive('{"Nested": {"Inner": {"Deep": 7}}}'::JSON, 'nested', 'inner');

-- A typed path must not shadow a differently-cased key that carries a real value at a given row.
-- With a typed `Name` and max_dynamic_paths=0, a row's lowercase `name` lands in shared data;
-- case-insensitive lookup of `NAME` must return the real shared value (row 1), prefer the typed
-- value when it is actually set (row 2), and fall back to the typed default only when no casing
-- carries a value at that row (row 3).
DROP TABLE IF EXISTS t_04092_typed_shadow;
CREATE TABLE t_04092_typed_shadow (id UInt32, j JSON(Name String, max_dynamic_paths=0)) ENGINE = Memory;
INSERT INTO t_04092_typed_shadow VALUES
    (1, '{"name": "alice"}'),
    (2, '{"Name": "bob"}'),
    (3, '{"other": "x"}');
SELECT 'typed shadow string', id, JSONExtractStringCaseInsensitive(j, 'NAME') FROM t_04092_typed_shadow ORDER BY id;
SELECT 'typed shadow raw',    id, JSONExtractRawCaseInsensitive(j, 'NAME')    FROM t_04092_typed_shadow ORDER BY id;
-- The same must hold with `type_json_skip_null_typed_paths`: a non-nullable typed path is never NULL,
-- so the "real value" test for it must still be "not the type default", not "not NULL".
SELECT 'typed shadow string skip null', id, JSONExtractStringCaseInsensitive(j, 'NAME') FROM t_04092_typed_shadow ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
SELECT 'typed shadow raw skip null',    id, JSONExtractRawCaseInsensitive(j, 'NAME')    FROM t_04092_typed_shadow ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
DROP TABLE t_04092_typed_shadow;

-- With a `Nullable` typed path and `type_json_skip_null_typed_paths`, a NULL typed value is absent, so
-- a row with neither casing returns the default and a row with the lowercase key returns its value.
DROP TABLE IF EXISTS t_04092_typed_shadow_nullable;
CREATE TABLE t_04092_typed_shadow_nullable (id UInt32, j JSON(Name Nullable(String), max_dynamic_paths=0)) ENGINE = Memory;
INSERT INTO t_04092_typed_shadow_nullable VALUES
    (1, '{"name": "alice"}'),
    (2, '{"Name": "bob"}'),
    (3, '{"other": "x"}');
SELECT 'typed shadow nullable skip null', id, JSONExtractStringCaseInsensitive(j, 'NAME'), JSONExtractRawCaseInsensitive(j, 'NAME') FROM t_04092_typed_shadow_nullable ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
DROP TABLE t_04092_typed_shadow_nullable;

-- Same shadowing for a typed numeric path: the real lowercase value must win over the typed default.
SELECT 'typed shadow int', JSONExtractIntCaseInsensitive('{"count": 5}'::JSON(Count Int64, max_dynamic_paths=0), 'COUNT');

-- The JSON type does not store `null` values: a path holding JSON `null` is dropped at parse time
-- and is indistinguishable from an absent key (the subcolumn returns NULL for both). So extracting
-- such a key returns the default, identically for the case-sensitive and case-insensitive variants.
SELECT 'json drops null', '{"Key": null}'::JSON;
SELECT 'null raw cs', JSONExtractRaw('{"Key": null}'::JSON, 'Key');
SELECT 'null raw ci', JSONExtractRawCaseInsensitive('{"Key": null}'::JSON, 'key');
-- On String input the raw text is preserved, so `null` is returned as-is.
SELECT 'null raw string input', JSONExtractRaw('{"Key": null}', 'Key');

-- Same per row: a stored value, a JSON `null`, and a missing key. The `null` and missing rows
-- must both return the default, matching the case-sensitive variant on the same data.
DROP TABLE IF EXISTS t_04092_null;
CREATE TABLE t_04092_null (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_null VALUES
    (1, '{"Key": "value"}'),
    (2, '{"Key": null}'),
    (3, '{}');
SELECT 'null rows cs', id, JSONExtractRaw(j, 'Key'), JSONExtractString(j, 'Key') FROM t_04092_null ORDER BY id;
SELECT 'null rows ci', id, JSONExtractRawCaseInsensitive(j, 'key'), JSONExtractStringCaseInsensitive(j, 'key') FROM t_04092_null ORDER BY id;
DROP TABLE t_04092_null;

-- Multiple casings across rows where one row holds a JSON `null`: the per-row resolver must
-- treat the `null` row as absent and return the default, not pick up another row's value.
DROP TABLE IF EXISTS t_04092_null_mixed;
CREATE TABLE t_04092_null_mixed (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_null_mixed VALUES
    (1, '{"Name": "alice"}'),
    (2, '{"name": null}'),
    (3, '{"NAME": "bob"}');
SELECT 'null mixed rows', id, JSONExtractRawCaseInsensitive(j, 'name'), JSONExtractStringCaseInsensitive(j, 'name') FROM t_04092_null_mixed ORDER BY id;
DROP TABLE t_04092_null_mixed;

-- The root form without any path argument must extract the whole JSON value instead of
-- silently returning the default, matching what the same call returns on the JSON string.
SELECT 'root raw', JSONExtractRaw('{"a": 1}'::JSON), JSONExtractRawCaseInsensitive('{"a": 1}'::JSON);
SELECT 'root extract', JSONExtract('{"a":"hello","b":[1]}'::JSON, 'Tuple(String, Array(UInt8))');
SELECT 'root scalars', JSONLength('{"a":1,"B":2}'::JSON), JSONType('{"a":1}'::JSON), isValidJSON('{"a":1}'::JSON), JSONHas('{"a":1}'::JSON);

-- Same for a materialized column, per row, including an empty object.
DROP TABLE IF EXISTS t_04092_root;
CREATE TABLE t_04092_root (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_root VALUES
    (1, '{"Key": "value"}'),
    (2, '{}'),
    (3, '{"n": {"x": 1}}');
SELECT 'root rows', id, JSONExtractRaw(j), JSONExtractRawCaseInsensitive(j), JSONLength(j) FROM t_04092_root ORDER BY id;
DROP TABLE t_04092_root;

-- An empty string is a legal JSON key. Extracting it from a `JSON` column must read the stored
-- empty key instead of being mistaken for the root form, matching the same call on a JSON string.
SELECT 'empty key cs', JSONExtractString('{"": "empty key"}'::JSON, ''), JSONExtractString('{"": "empty key"}', '');
SELECT 'empty key ci', JSONExtractStringCaseInsensitive('{"": "empty key"}'::JSON, ''), JSONExtractStringCaseInsensitive('{"": "empty key"}', '');
SELECT 'empty key raw', JSONExtractRaw('{"": "empty key", "a": 1}'::JSON, ''), JSONHas('{"": "empty key"}'::JSON, '');
-- An empty key is also legal in the middle of a path, on either side of a non-empty one.
SELECT 'empty key nested', JSONExtractInt('{"": {"b": 1}}'::JSON, '', 'b'), JSONExtractInt('{"": {"b": 1}}', '', 'b');
SELECT 'empty key nested ci', JSONExtractIntCaseInsensitive('{"": {"B": 1}}'::JSON, '', 'b'), JSONExtractIntCaseInsensitive('{"": {"B": 1}}', '', 'b');
SELECT 'empty key trailing', JSONExtractInt('{"a": {"": 1}}'::JSON, 'a', ''), JSONExtractInt('{"a": {"": 1}}', 'a', '');
-- A missing empty key still returns the default.
SELECT 'empty key missing', JSONExtractString('{"a": 1}'::JSON, ''), JSONHas('{"a": 1}'::JSON, '');

-- Same per row, so the empty key goes through the shared-data and per-row resolution paths too.
DROP TABLE IF EXISTS t_04092_empty_key;
CREATE TABLE t_04092_empty_key (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t_04092_empty_key VALUES
    (1, '{"": "empty"}'),
    (2, '{"a": 1}'),
    (3, '{"": "other"}');
SELECT 'empty key rows', id, JSONExtractString(j, ''), JSONExtractStringCaseInsensitive(j, '') FROM t_04092_empty_key ORDER BY id;
DROP TABLE t_04092_empty_key;

-- The root form must serialize the row with the caller's JSON format settings. With
-- `json_type_escape_dots_in_keys` a dot inside a key is escaped in the stored path, and only a
-- serialization that sees the setting unescapes it back, so the extracted text must round-trip.
SET json_type_escape_dots_in_keys = 1;
SELECT 'escaped dots root', JSONExtractRaw('{"a.b": 42}'::JSON), JSONExtractRawCaseInsensitive('{"a.b": 42}'::JSON);
SELECT 'escaped dots root keys', JSONExtractKeys('{"a.b": 42}'::JSON), JSONLength('{"a.b": 42}'::JSON);
SET json_type_escape_dots_in_keys = 0;

-- The following navigation call shapes on a `JSON` column return what the same call returns on the
-- equivalent JSON string. The functions that navigate the document instead of reading one value out of it
-- (`JSONLength` and `JSONType` at a path, and the structural extractors) used to return a silent
-- default or to fail with `ILLEGAL_TYPE_OF_ARGUMENT` on a `JSON` column.
SELECT 'nav length', JSONLength('{"a": {"b": 1, "d": [1, 2]}}'::JSON, 'a'), JSONLength('{"a": {"b": 1, "d": [1, 2]}}', 'a');
SELECT 'nav type object', JSONType('{"a": {"b": 1}}'::JSON, 'a'), JSONType('{"a": {"b": 1}}', 'a');
SELECT 'nav type nested', JSONType('{"a": {"d": [1, 2]}}'::JSON, 'a', 'd'), JSONType('{"a": {"d": [1, 2]}}', 'a', 'd');
SELECT 'nav keys', JSONExtractKeys('{"a": {"b": 1, "d": 2}}'::JSON, 'a'), JSONExtractKeys('{"a": {"b": 1, "d": 2}}', 'a');
SELECT 'nav keys and values', JSONExtractKeysAndValues('{"a": {"b": 1, "d": 2}}'::JSON, 'a', 'Int64'), JSONExtractKeysAndValues('{"a": {"b": 1, "d": 2}}', 'a', 'Int64');
SELECT 'nav keys and values raw', JSONExtractKeysAndValuesRaw('{"a": {"b": 1}}'::JSON, 'a'), JSONExtractKeysAndValuesRaw('{"a": {"b": 1}}', 'a');
SELECT 'nav array raw', JSONExtractArrayRaw('{"a": [1, 2]}'::JSON, 'a'), JSONExtractArrayRaw('{"a": [1, 2]}', 'a');
-- The case-insensitive structural variants match their keys on a `JSON` column too.
SELECT 'nav keys ci', JSONExtractKeysCaseInsensitive('{"Nested": {"b": 1}}'::JSON, 'NESTED'), JSONExtractKeysCaseInsensitive('{"Nested": {"b": 1}}', 'NESTED');
SELECT 'nav array raw ci', JSONExtractArrayRawCaseInsensitive('{"Arr": [1, 2]}'::JSON, 'ARR'), JSONExtractArrayRawCaseInsensitive('{"Arr": [1, 2]}', 'ARR');
SELECT 'nav keys and values raw ci', JSONExtractKeysAndValuesRawCaseInsensitive('{"Nested": {"b": 1}}'::JSON, 'NESTED'), JSONExtractKeysAndValuesRawCaseInsensitive('{"Nested": {"b": 1}}', 'NESTED');
SELECT 'nav keys and values ci', JSONExtractKeysAndValuesCaseInsensitive('{"Nested": {"b": 1}}'::JSON, 'NESTED', 'Int64'), JSONExtractKeysAndValuesCaseInsensitive('{"Nested": {"b": 1}}', 'NESTED', 'Int64');

-- An integer index addresses a member of an array or an object; a subcolumn name cannot express it,
-- so these call shapes read the JSON text of the row.
SELECT 'index array', JSONExtractInt('{"a": [10, 20]}'::JSON, 'a', 2), JSONExtractInt('{"a": [10, 20]}', 'a', 2);
SELECT 'index raw', JSONExtractRaw('{"a": [10, 20]}'::JSON, 'a', 1), JSONExtractRaw('{"a": [10, 20]}', 'a', 1);
SELECT 'index key', JSONKey('{"a": 1}'::JSON, 1), JSONKey('{"a": 1}', 1);

-- Path keys that are not constant are resolved per row, and are matched case-insensitively by the
-- case-insensitive variants.
DROP TABLE IF EXISTS t_04092_nonconst;
CREATE TABLE t_04092_nonconst (id UInt32, j JSON, s String, k String) ENGINE = Memory;
INSERT INTO t_04092_nonconst VALUES
    (1, '{"Name": "alice", "age": 30}', '{"Name": "alice", "age": 30}', 'Name'),
    (2, '{"name": "bob", "age": 40}', '{"name": "bob", "age": 40}', 'age'),
    (3, '{"other": 1}', '{"other": 1}', 'missing');
SELECT 'nonconst key', id,
    JSONExtractRaw(j, k) = JSONExtractRaw(s, k),
    JSONHas(j, k) = JSONHas(s, k),
    JSONExtractRawCaseInsensitive(j, upper(k)) = JSONExtractRawCaseInsensitive(s, upper(k))
FROM t_04092_nonconst ORDER BY id;
DROP TABLE t_04092_nonconst;

-- A non-constant key gives the same answer as the same constant key, including the coercions of the
-- `JSON` fast path: a `Bool` value read as a number, and the string "true" read as a `Bool`.
DROP TABLE IF EXISTS t_04092_nonconst_coercion;
CREATE TABLE t_04092_nonconst_coercion (id UInt32, j JSON, k String) ENGINE = Memory;
INSERT INTO t_04092_nonconst_coercion VALUES
    (1, '{"flag": true, "sold": "true"}', 'flag'),
    (2, '{"flag": true, "sold": "true"}', 'sold'),
    (3, '{"Flag": true, "Sold": "true"}', 'FLAG'),
    (4, '{"flag": false, "sold": "false"}', 'sold');
SELECT 'nonconst key coercion', id,
    JSONExtractInt(j, k), JSONExtractUInt(j, k), JSONExtractFloat(j, k), JSONExtractBool(j, k),
    JSONExtractIntCaseInsensitive(j, k), JSONExtractBoolCaseInsensitive(j, k), JSONExtractString(j, k)
FROM t_04092_nonconst_coercion ORDER BY id;
SELECT 'const key coercion',
    JSONExtractInt(j, 'flag'), JSONExtractUInt(j, 'flag'), JSONExtractFloat(j, 'flag'), JSONExtractBool(j, 'sold'),
    JSONExtractBoolCaseInsensitive(j, 'SOLD')
FROM t_04092_nonconst_coercion WHERE id = 1;
DROP TABLE t_04092_nonconst_coercion;

-- The call shapes that go through the serialize-and-reparse fallback must not be affected by the
-- settings that change how values are presented in JSON output: the serialized text is internal and
-- has to be parse-equivalent to the stored value.
SET output_format_json_quote_64bit_integers = 1, output_format_json_quote_64bit_floats = 1, output_format_json_quote_decimals = 1;
SELECT 'quoted 64bit type',
    JSONType('{"n": 18446744073709551615}'::JSON, 'n'), JSONType('{"n": 18446744073709551615}', 'n'),
    JSONType('{"f": 1.5}'::JSON, 'f'), JSONType('{"f": 1.5}', 'f'),
    JSONType('{"i": -9223372036854775808}'::JSON, 'i'), JSONType('{"i": -9223372036854775808}', 'i');
SELECT 'quoted 64bit raw', JSONExtractRaw('{"n": 18446744073709551615, "f": 1.5}'::JSON), JSONExtractRaw('{"n": 18446744073709551615, "f": 1.5}');
SELECT 'quoted 64bit index', JSONExtractRaw('{"n": 18446744073709551615}'::JSON, 1), JSONExtractRaw('{"n": 18446744073709551615}', 1);
SELECT 'quoted 64bit typed path', JSONType('{"d": 1.5}'::JSON(d Decimal(10, 2)), 'd'), JSONExtractRaw('{"d": 1.5}'::JSON(d Decimal(10, 2)));
-- The keyed subcolumn fast path of `JSONExtractRaw` must not quote numbers either.
SELECT 'quoted 64bit keyed raw',
    JSONExtractRaw('{"n": 18446744073709551615}'::JSON, 'n'), JSONExtractRaw('{"n": 18446744073709551615}', 'n'),
    JSONExtractRawCaseInsensitive('{"n": 18446744073709551615}'::JSON, 'N'), JSONExtractRawCaseInsensitive('{"n": 18446744073709551615}', 'N'),
    JSONExtractRaw('{"f": 1.5}'::JSON(f Float64), 'f'), JSONExtractRaw('{"f": 1.5}', 'f'),
    JSONExtractRaw('{"d": 1.5}'::JSON(d Decimal(10, 2)), 'd'), JSONExtractRaw('{"d": 1.5}', 'd');
SELECT 'quoted 64bit keyed raw ci multi', JSONExtractRawCaseInsensitive(j, 'N'), JSONExtractRawCaseInsensitive(s, 'N')
FROM (SELECT s::JSON AS j, s FROM values('s String', '{"n": 18446744073709551615}', '{"N": -9223372036854775808}')) ORDER BY s;
SET output_format_json_quote_64bit_integers = 0, output_format_json_quote_64bit_floats = 0, output_format_json_quote_decimals = 0;

-- With `json_type_escape_dots_in_keys` a literal dot in a key is stored escaped, so the subcolumn
-- fast path must escape the requested key too: `'a.b'` is the literal key, `'a', 'b'` is the nested one.
SET json_type_escape_dots_in_keys = 1;
SELECT 'escaped dots literal key',
    JSONExtractString('{"a.b": "x", "a": {"b": "y"}}'::JSON, 'a.b'), JSONExtractString('{"a.b": "x", "a": {"b": "y"}}', 'a.b'),
    JSONExtractString('{"a.b": "x", "a": {"b": "y"}}'::JSON, 'a', 'b'), JSONExtractString('{"a.b": "x", "a": {"b": "y"}}', 'a', 'b');
SELECT 'escaped dots literal key has',
    JSONHas('{"a.b": "x"}'::JSON, 'a.b'), JSONHas('{"a.b": "x"}', 'a.b'),
    JSONHas('{"a.b": "x"}'::JSON, 'a', 'b'), JSONHas('{"a.b": "x"}', 'a', 'b');
SELECT 'escaped dots literal key raw',
    JSONExtractRaw('{"a.b": {"c": 1}, "a": {"b": 2}}'::JSON, 'a.b'), JSONExtractRaw('{"a.b": {"c": 1}, "a": {"b": 2}}', 'a.b'),
    JSONExtractRaw('{"a.b": {"c": 1}, "a": {"b": 2}}'::JSON, 'a', 'b'), JSONExtractRaw('{"a.b": {"c": 1}, "a": {"b": 2}}', 'a', 'b');
SELECT 'escaped dots literal key ci',
    JSONExtractStringCaseInsensitive('{"A.b": "x", "a": {"b": "y"}}'::JSON, 'a.B'), JSONExtractStringCaseInsensitive('{"A.b": "x", "a": {"b": "y"}}', 'a.B'),
    JSONExtractStringCaseInsensitive('{"A.b": "x", "a": {"b": "y"}}'::JSON, 'A', 'B'), JSONExtractStringCaseInsensitive('{"A.b": "x", "a": {"b": "y"}}', 'A', 'B');
DROP TABLE IF EXISTS t_04092_escaped_dots;
CREATE TABLE t_04092_escaped_dots (id UInt32, j JSON, s String) ENGINE = Memory;
INSERT INTO t_04092_escaped_dots VALUES
    (1, '{"A.b": "x", "a": {"b": "y"}}', '{"A.b": "x", "a": {"b": "y"}}'),
    (2, '{"a.B": "z", "a": {"b": "w"}}', '{"a.B": "z", "a": {"b": "w"}}'),
    (3, '{"a": {"b": "v"}}', '{"a": {"b": "v"}}');
SELECT 'escaped dots literal key ci rows', id,
    JSONExtractStringCaseInsensitive(j, 'A.B'), JSONExtractStringCaseInsensitive(s, 'A.B'),
    JSONExtractStringCaseInsensitive(j, 'A', 'B'), JSONExtractStringCaseInsensitive(s, 'A', 'B'),
    JSONExtractString(j, 'a.b'), JSONExtractString(s, 'a.b')
FROM t_04092_escaped_dots ORDER BY id;
DROP TABLE t_04092_escaped_dots;
SET json_type_escape_dots_in_keys = 0;

-- A constant `JSON` object with non-constant keys stays constant and gives the same answer per row.
SELECT 'const object non-const keys', number,
    JSONExtractIntCaseInsensitive('{"A": 1, "b": 2}'::JSON, ['a', 'B', 'c'][number + 1]),
    JSONExtractIntCaseInsensitive('{"A": 1, "b": 2}', ['a', 'B', 'c'][number + 1])
FROM numbers(3);

-- `output_format_float_precision` only changes how a value is presented in output; it must not round
-- the values the JSON functions read.
SET output_format_float_precision = 2;
SELECT 'float precision',
    JSONExtractFloat('{"a": [1.234]}'::JSON, 'a', 1) = 1.234, JSONExtractFloat('{"a": [1.234]}', 'a', 1) = 1.234,
    JSONExtractRaw('{"a": 1.234}'::JSON, 'a'), JSONExtractRaw('{"a": 1.234}', 'a'),
    JSONExtractRaw('{"a": 1.234}'::JSON), JSONExtractRaw('{"a": 1.234}');
SET output_format_float_precision = 0;

-- An integral floating-point value stays a floating-point number, and negative zero keeps its sign.
SELECT 'float type markers',
    dynamicType(('{"f": 1.0}'::JSON).f), JSONType('{"f": 1.0}'::JSON, 'f'), JSONType('{"f": 1.0}', 'f'),
    JSONType('{"a": [1.0]}'::JSON, 'a', 1), JSONType('{"a": [1.0]}', 'a', 1),
    JSONExtractRaw('{"f": 1.0}'::JSON), JSONExtractRaw('{"f": 1.0}'),
    JSONExtractRaw('{"f": 1.0}'::JSON, 'f'), JSONExtractRaw('{"f": 1.0}', 'f');
SELECT 'negative zero',
    1 / JSONExtractFloat('{"a": [-0.0]}'::JSON, 'a', 1), 1 / JSONExtractFloat('{"a": [-0.0]}', 'a', 1),
    JSONExtractRaw('{"a": [-0.0, 0.0]}'::JSON), JSONExtractRaw('{"a": [-0.0, 0.0]}');

-- With `json_type_escape_dots_in_keys` the requested key `.` is stored as `%2E`; it must not match a literal
-- key `%2e` case-insensitively, because that is a different logical key, not a case variant.
SET json_type_escape_dots_in_keys = 1;
SELECT 'escaped dot vs literal %2e',
    JSONExtractStringCaseInsensitive('{"%2e": "value"}'::JSON, '.'), JSONExtractStringCaseInsensitive('{"%2e": "value"}', '.'),
    JSONExtractStringCaseInsensitive('{"%2e": "value"}'::JSON(max_dynamic_paths = 0), '.'),
    JSONExtractRawCaseInsensitive('{"%2e": {"x": 1}}'::JSON, '.'), JSONExtractRawCaseInsensitive('{"%2e": {"x": 1}}', '.'),
    JSONExtractStringCaseInsensitive('{"A.b": "value"}'::JSON, 'a.B'), JSONExtractStringCaseInsensitive('{"A.b": "value"}', 'a.B');
SET json_type_escape_dots_in_keys = 0;

-- A `Float32` value read through the JSON text (an index path) is the stored value promoted to `Float64`,
-- the same as when it is read as a subcolumn, not the shortest decimal that round-trips to `Float32`.
SELECT 'float32 promotion',
    JSONExtractFloat('{"f": 1234567808}'::JSON(f Float32), 'f') = JSONExtractFloat('{"f": 1234567808}'::JSON(f Float32), 1),
    JSONExtractFloat('{"f": 1234567808}'::JSON(f Float32), 1) = toFloat64(toFloat32(1234567808)),
    JSONExtractFloat('{"a": [1.2]}'::JSON(a Array(Float32)), 'a', 1) = toFloat64(toFloat32(1.2));

-- Result types that cannot be inside `Nullable` are produced by the parser.
SELECT 'complex result types',
    JSONExtract('{"a": [1, 2]}'::JSON, 'a', 'Array(Int64)'), JSONExtract('{"a": [1, 2]}', 'a', 'Array(Int64)'),
    JSONExtractCaseInsensitive('{"A": [1, 2]}'::JSON, 'a', 'Array(Int64)'), JSONExtractCaseInsensitive('{"A": [1, 2]}', 'a', 'Array(Int64)'),
    JSONExtract('{"a": {"b": 1}}'::JSON, 'a', 'Map(String, Int64)'), JSONExtractCaseInsensitive('{"A": {"b": 1}}'::JSON, 'a', 'Map(String, Int64)'),
    JSONExtract('{"a": {"b": [1]}}'::JSON, 'a', 'Tuple(b Array(Int64))');
SELECT 'complex result types, non-constant key', k, JSONExtract(j, k, 'Array(Int64)'), JSONExtractCaseInsensitive(j, k, 'Map(String, Int64)')
FROM (SELECT '{"a": [1, 2], "M": {"x": 1}}'::JSON AS j, arrayJoin(['a', 'm']) AS k) ORDER BY k;

-- A key inside a typed path that holds a whole object is found, with and without case sensitivity.
SELECT 'typed JSON object',
    JSONExtractRawCaseInsensitive(j, 'obj'), JSONExtractIntCaseInsensitive(j, 'obj', 'key'), JSONExtractIntCaseInsensitive(j, 1, 'key'),
    JSONExtractInt(j, 'Obj', 'Key'), JSONHas(j, 'Obj', 'Key')
FROM (SELECT '{"Obj": {"Key": 42}}'::JSON(Obj JSON) AS j);
SELECT 'typed Tuple object',
    JSONExtractIntCaseInsensitive(j, 'obj', 'key'), JSONExtractInt(j, 'Obj', 'Key'), JSONHas(j, 'Obj', 'Key')
FROM (SELECT '{"Obj": {"Key": 42}}'::JSON(Obj Tuple(Key Int64)) AS j);

-- Any other typed path that holds a whole object is handled the same way, whatever its type is.
SELECT 'typed Map object',
    JSONExtractIntCaseInsensitive(j, 'obj', 'key'), JSONExtractInt(j, 'Obj', 'Key'), JSONExtractInt(toString(j), 'Obj', 'Key'), JSONHas(j, 'Obj', 'Key')
FROM (SELECT '{"Obj": {"Key": 42}}'::JSON(Obj Map(String, Int64)) AS j);
SELECT 'typed Dynamic object',
    JSONExtractIntCaseInsensitive(j, 'obj', 'key'), JSONExtractInt(j, 'Obj', 'Key'), JSONExtractInt(toString(j), 'Obj', 'Key'), JSONHas(j, 'Obj', 'Key')
FROM (SELECT '{"Obj": {"Key": 42}}'::JSON(Obj Dynamic) AS j);

-- A `Tuple` result is produced by the parser also when all its elements are scalars.
SELECT 'scalar tuple result',
    JSONExtract(j, 't', 'Tuple(n UInt8, m UInt8)'), JSONExtract(toString(j), 't', 'Tuple(n UInt8, m UInt8)'),
    JSONExtractCaseInsensitive(j, 'T', 'Tuple(n UInt8, m UInt8)'),
    JSONExtract(j, 't', 'Nullable(Tuple(n UInt8, m UInt8))')
FROM (SELECT '{"t": {"n": 5, "m": 6}}'::JSON AS j);

-- With non-constant keys, a group of rows whose keys descend into a typed path goes through the parser,
-- and it does not change the result of the other rows: every row gives the same answer as with a constant key.
SELECT 'mixed groups', k, JSONExtractInt(j, k, 'flag'),
    if(k = 'a', JSONExtractInt(j, 'a', 'flag'), JSONExtractInt(j, 'Obj', 'flag'))
FROM (SELECT '{"a": {"flag": true}, "Obj": {"flag": true}}'::JSON(Obj JSON) AS j, arrayJoin(['a', 'Obj']) AS k) ORDER BY k;
SELECT 'mixed groups, table', k, JSONExtractInt(j, k, 'flag'),
    if(k = 'a', JSONExtractInt(j, 'a', 'flag'), JSONExtractInt(j, 'Obj', 'flag'))
FROM (SELECT materialize('{"a": {"flag": true}, "Obj": {"flag": true}}')::JSON(Obj JSON) AS j, arrayJoin(['a', 'Obj']) AS k) ORDER BY k;

-- A constant `JSON` object is not expanded to one copy per row, also when all the rows have the same non-constant key.
SELECT 'large const object', sum(JSONExtractInt(CAST(concat('{"blob": "', repeat('x', 1000000), '", "a": 1}'), 'JSON'), materialize('a')))
FROM numbers(256) SETTINGS max_memory_usage = 134217728;

-- A `LowCardinality` result is produced from its dictionary type, and an `Enum` result gets the default of the `Enum`
-- (not a zero, which may be not one of its values) where the key is absent or the value is not one of its names.
SELECT 'LowCardinality result',
    JSONExtract(j, 's', 'LowCardinality(String)'), JSONExtract(toString(j), 's', 'LowCardinality(String)'),
    JSONExtract(j, 's', 'LowCardinality(Nullable(String))'), JSONExtract(j, 'absent', 'LowCardinality(Nullable(String))'),
    JSONExtract(j, 'absent', 'LowCardinality(String)'), JSONExtractCaseInsensitive(j, 'S', 'LowCardinality(String)'),
    toTypeName(JSONExtract(j, 's', 'LowCardinality(String)'))
FROM (SELECT materialize('{"s": "x"}')::JSON AS j);
SELECT 'Enum result',
    JSONExtract(j, 'e', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(toString(j), 'e', 'Enum8(''a'' = 1, ''b'' = 2)'),
    JSONExtract(j, 'absent', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(toString(j), 'absent', 'Enum8(''a'' = 1, ''b'' = 2)'),
    JSONExtract(j, 'x', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(toString(j), 'x', 'Enum8(''a'' = 1, ''b'' = 2)'),
    JSONExtractCaseInsensitive(j, 'E', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtractCaseInsensitive(j, 'ABSENT', 'Enum8(''a'' = 1, ''b'' = 2)'),
    JSONExtract(j, 'absent', 'Nullable(Enum8(''a'' = 1, ''b'' = 2))')
FROM (SELECT materialize('{"e": "b", "x": "zzz"}')::JSON AS j);
SELECT 'Enum result, rows', id, JSONExtract(j, 'e', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(j, k, 'Enum8(''a'' = 1, ''b'' = 2)')
FROM (SELECT number AS id, if(number % 2 = 0, '{"e": "b"}', '{"f": 1}')::JSON AS j, materialize('e') AS k FROM numbers(4)) ORDER BY id;

-- A number stored for an `Enum` or a `FixedString` result gives what the parser gives for it: the default of the `Enum` for
-- a number which is not one of its values (not the number itself, nor the number wrapped around), and the text of the number.
SELECT 'Enum and FixedString from a number',
    JSONExtract(j, 's', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(toString(j), 's', 'Enum8(''a'' = 1, ''b'' = 2)'),
    JSONExtract(j, 'big', 'Enum8(''a'' = 1, ''b'' = 2, ''c'' = 44)'), JSONExtract(toString(j), 'big', 'Enum8(''a'' = 1, ''b'' = 2, ''c'' = 44)'),
    JSONExtract(j, 'one', 'Enum8(''a'' = 1, ''b'' = 2)'), JSONExtract(toString(j), 'one', 'Enum8(''a'' = 1, ''b'' = 2)'),
    hex(JSONExtract(j, 's', 'FixedString(2)')), hex(JSONExtract(toString(j), 's', 'FixedString(2)')),
    hex(JSONExtract(j, 's', 'LowCardinality(FixedString(2))')), hex(JSONExtract(j, 's', 'Nullable(FixedString(2))')),
    JSONExtractCaseInsensitive(j, 'S', 'Enum8(''a'' = 1, ''b'' = 2)'), hex(JSONExtractCaseInsensitive(j, 'S', 'FixedString(2)'))
FROM (SELECT materialize('{"s": 5, "big": 300, "one": 1}')::JSON AS j);
SELECT 'Enum and FixedString from a number, rows', id, JSONExtract(j, k, 'Enum8(''a'' = 1, ''b'' = 2)'), hex(JSONExtract(j, k, 'FixedString(2)'))
FROM (SELECT number AS id, if(number % 2 = 0, '{"s": 5}', '{"s": 2}')::JSON AS j, materialize('s') AS k FROM numbers(2)) ORDER BY id;
