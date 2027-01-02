-- The `JSONExtract*` family, `JSONHas`, `JSONLength`, `JSONKey`, `JSONType` and `isValidJSON` take a `Dynamic` or `Variant`
-- first argument through the default adaptors: each row runs on its stored type, so a `String` value is parsed as JSON.

SELECT JSONExtractInt('{"a":1}'::Dynamic, 'a'), isValidJSON('{"a":1}'::Dynamic), isValidJSON('not json'::Dynamic);
SELECT JSONExtractInt('{"a":1}'::Variant(String, UInt64), 'a'), isValidJSON('{"a":1}'::Variant(String, UInt64));

SELECT
    toTypeName(JSONExtractInt(d, 'a')),
    toTypeName(isValidJSON(d)),
    toTypeName(JSONExtractKeys(d)),
    toTypeName(JSONExtract(d, 'a', 'Int64')),
    toTypeName(JSONExtractLeafValues(d))
FROM (SELECT '{"a":1}'::Dynamic AS d);
SELECT toTypeName(JSONExtract(v, 'a', 'Int64')) FROM (SELECT '{"a":1}'::Variant(String, UInt64) AS v);

DROP TABLE IF EXISTS t_json_dynamic_variant;
CREATE TABLE t_json_dynamic_variant (id UInt64, s Nullable(String), d Dynamic, v Variant(String, UInt64)) ENGINE = Memory;
INSERT INTO t_json_dynamic_variant SELECT id, s, s, s FROM values('id UInt64, s Nullable(String)',
    (1, '{"a":1,"b":"x","c":[1,2],"d":{"e":true}}'), (2, '{"A":2,"b":[{"x":1}]}'), (3, '[1,2,3]'), (4, 'not json'), (5, ''), (6, NULL));

SELECT arraySort(groupUniqArray(dynamicType(d))), arraySort(groupUniqArray(variantType(v))) FROM t_json_dynamic_variant;

-- Each function gives the same rows for `d` and `v` as for the `String` column `s`.
SELECT 'JSONHas', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONHas(s, 'a')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONHas(d, 'a')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONHas(v, 'a')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'isValidJSON', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(isValidJSON(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(isValidJSON(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(isValidJSON(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONLength', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONLength(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONLength(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONLength(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONKey', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONKey(s, 1)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONKey(d, 1)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONKey(v, 1)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONType', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONType(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONType(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONType(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractInt', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractInt(s, 'a')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(d, 'a')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(v, 'a')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractInt non-constant key', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractInt(s, materialize('a'))))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(d, materialize('a'))))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(v, materialize('a'))))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractInt index', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractInt(s, 1)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(d, 1)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractInt(v, 1)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractUInt', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractUInt(s, 'a')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractUInt(d, 'a')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractUInt(v, 'a')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractFloat', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractFloat(s, 'a')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractFloat(d, 'a')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractFloat(v, 'a')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractBool', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractBool(s, 'd', 'e')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractBool(d, 'd', 'e')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractBool(v, 'd', 'e')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractString', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractString(s, 'b')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractString(d, 'b')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractString(v, 'b')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractRaw', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractRaw(s, 'c')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractRaw(d, 'c')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractRaw(v, 'c')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractArrayRaw', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractArrayRaw(s, 'c')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractArrayRaw(d, 'c')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractArrayRaw(v, 'c')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractKeysAndValuesRaw', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractKeysAndValuesRaw(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractKeysAndValuesRaw(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractKeysAndValuesRaw(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractKeys', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractKeys(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractKeys(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractKeys(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
-- `JSONExtractKeysAndValues` and `JSONExtract` return `Dynamic` for a `Dynamic` document, so its NULL row is compared separately.
SELECT 'JSONExtractKeysAndValues', d_side = s_side_not_null, d_null, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractKeysAndValues(s, 'Int64')))))) AS s_side,
        toString(arraySort(groupArrayIf((id, toString(JSONExtractKeysAndValues(s, 'Int64'))), s IS NOT NULL))) AS s_side_not_null,
        toString(arraySort(groupArrayIf((id, toString(JSONExtractKeysAndValues(d, 'Int64'))), s IS NOT NULL))) AS d_side,
        anyIf(isNull(JSONExtractKeysAndValues(d, 'Int64')), s IS NULL) AS d_null,
        toString(arraySort(groupArray((id, toString(JSONExtractKeysAndValues(v, 'Int64')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtract', d_side = s_side_not_null, d_null, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtract(s, 'a', 'Int64')))))) AS s_side,
        toString(arraySort(groupArrayIf((id, toString(JSONExtract(s, 'a', 'Int64'))), s IS NOT NULL))) AS s_side_not_null,
        toString(arraySort(groupArrayIf((id, toString(JSONExtract(d, 'a', 'Int64'))), s IS NOT NULL))) AS d_side,
        anyIf(isNull(JSONExtract(d, 'a', 'Int64')), s IS NULL) AS d_null,
        toString(arraySort(groupArray((id, toString(JSONExtract(v, 'a', 'Int64')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractIntCaseInsensitive', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractIntCaseInsensitive(s, 'a')))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractIntCaseInsensitive(d, 'a')))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractIntCaseInsensitive(v, 'a')))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractLeafValues', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractLeafValues(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractLeafValues(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractLeafValues(v)))))) AS v_side
    FROM t_json_dynamic_variant
);
SELECT 'JSONExtractLeafPathsAndValues', d_side = s_side, v_side = s_side, s_side FROM
(
    SELECT
        toString(arraySort(groupArray((id, toString(JSONExtractLeafPathsAndValues(s)))))) AS s_side,
        toString(arraySort(groupArray((id, toString(JSONExtractLeafPathsAndValues(d)))))) AS d_side,
        toString(arraySort(groupArray((id, toString(JSONExtractLeafPathsAndValues(v)))))) AS v_side
    FROM t_json_dynamic_variant
);

-- Values in the shared variant of `Dynamic`.
SELECT countIf(isDynamicElementInSharedData(d0)) FROM (SELECT CAST(s, 'Dynamic(max_types=0)') AS d0 FROM t_json_dynamic_variant);
SELECT
    toString(arraySort(groupArray((id, toString(JSONExtractInt(d0, 'a')))))) = toString(arraySort(groupArray((id, toString(JSONExtractInt(s, 'a')))))),
    toString(arraySort(groupArray((id, toString(isValidJSON(d0)))))) = toString(arraySort(groupArray((id, toString(isValidJSON(s)))))),
    toString(arraySort(groupArray((id, toString(JSONExtractKeys(d0)))))) = toString(arraySort(groupArray((id, toString(JSONExtractKeys(s)))))),
    toString(arraySort(groupArray((id, toString(JSONExtractString(d0, 'b')))))) = toString(arraySort(groupArray((id, toString(JSONExtractString(s, 'b'))))))
FROM (SELECT id, s, CAST(s, 'Dynamic(max_types=0)') AS d0 FROM t_json_dynamic_variant);

DROP TABLE t_json_dynamic_variant;

-- A `JSON` value in `Dynamic` takes the `JSON` route.
SELECT dynamicType(d), JSONExtractInt(d, 'a'), JSONHas(d, 'a'), JSONExtractString(d, 'b') FROM (SELECT '{"a":1,"b":"x"}'::JSON::Dynamic AS d);
SELECT dynamicType(d), JSONExtractInt(d, 'a') FROM (SELECT arrayJoin([CAST('{"a":1}', 'Dynamic'), CAST(CAST('{"a":2}', 'JSON'), 'Dynamic')]) AS d);
SELECT dynamicType(d), JSONExtractInt(d, 'a'), JSONExtractString(d, 'b'), JSONExtract(d, 'a', 'Int64')
FROM (SELECT CAST(CAST('{"a":1,"b":"x"}', 'LowCardinality(String)'), 'Dynamic') AS d);

-- A path of a `JSON` column is `Dynamic`; here it stores JSON text.
DROP TABLE IF EXISTS t_json_dynamic_subcolumn;
CREATE TABLE t_json_dynamic_subcolumn (j JSON) ENGINE = Memory;
INSERT INTO t_json_dynamic_subcolumn VALUES ('{"a":"{\\"b\\":5}"}');
SELECT toTypeName(j.a), dynamicType(j.a), JSONExtractInt(j.a, 'b') FROM t_json_dynamic_subcolumn;
DROP TABLE t_json_dynamic_subcolumn;

-- A value that is not a document.
SELECT dynamicType(CAST(42, 'Dynamic')), variantType(CAST(toUInt64(42), 'Variant(String, UInt64)'));
SELECT JSONExtractInt(CAST(42, 'Dynamic'), 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT JSONExtractInt(CAST(toUInt64(42), 'Variant(String, UInt64)'), 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The type-name argument is checked when the function is built, also when no row holds a value.
SELECT JSONExtract(CAST(NULL, 'Dynamic'), 'a', 'NoSuchType'); -- { serverError UNKNOWN_TYPE }
SELECT JSONExtractKeysAndValues(CAST(NULL, 'Dynamic'), 'NoSuchType'); -- { serverError UNKNOWN_TYPE }
SELECT JSONExtract(d, 'a', 'NoSuchType') FROM (SELECT CAST('{"a":1}', 'Dynamic') AS d WHERE 0); -- { serverError UNKNOWN_TYPE }
SELECT JSONExtract(CAST(NULL, 'Variant(String, UInt64)'), 'a', 'NoSuchType'); -- { serverError UNKNOWN_TYPE }

-- A `LowCardinality(String)` type-name argument is accepted, as for a `String` document.
SELECT
    JSONExtract('{"a":1}'::Dynamic, 'a', 'Int64'::LowCardinality(String)) AS d, toTypeName(d),
    JSONExtract('{"a":1}'::Variant(String, UInt64), 'a', 'Int64'::LowCardinality(String)) AS v, toTypeName(v),
    JSONExtractCaseInsensitive('{"A":1}'::Dynamic, 'a', 'Int64'::LowCardinality(String)),
    JSONExtractKeysAndValues('{"a":1}'::Dynamic, 'Int64'::LowCardinality(String)),
    JSONExtractKeysAndValues('{"a":1}'::Variant(String, UInt64), 'Int64'::LowCardinality(String));
SELECT JSONExtract(CAST(NULL, 'Dynamic'), 'a', 'NoSuchType'::LowCardinality(String)); -- { serverError UNKNOWN_TYPE }

-- So are `LowCardinality(Nullable(String))` options of the leaf functions.
SELECT
    JSONExtractLeafValues('{"a":1,"b":2}'::Dynamic, 'b'::LowCardinality(Nullable(String))) AS d, toTypeName(d),
    JSONExtractLeafValues('{"a":1,"b":2}'::Variant(String, UInt64), 'b'::LowCardinality(Nullable(String))),
    JSONExtractLeafPathsAndValues('{"a":[1,2]}'::Dynamic, ''::LowCardinality(Nullable(String)), 'string'::LowCardinality(Nullable(String))),
    JSONExtractLeafPathsAndValues('{"a":[1,2]}', ''::LowCardinality(Nullable(String)), 'string'::LowCardinality(Nullable(String)));

-- Only the document goes through the adaptors: a `Dynamic` key is rejected as before.
SELECT JSONExtractInt('{"a":1}'::Variant(String, UInt64), 'a'::Dynamic); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
