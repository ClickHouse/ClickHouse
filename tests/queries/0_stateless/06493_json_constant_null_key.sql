-- A typed NULL key must give the same result with or without constant folding.
SELECT materialize(CAST('{"a":1}', 'JSON(a UInt32)'))[CAST(NULL AS Nullable(String))] AS v, toTypeName(v);
SELECT CAST('{"a":1}', 'JSON(a UInt32)')[NULL] AS v, toTypeName(v);
SELECT CAST('{"a":1}', 'JSON(a UInt32)')[CAST(NULL AS Nullable(String))] AS v, toTypeName(v);
SELECT CAST('{"a":1}', 'JSON')[CAST(NULL AS Nullable(String))] AS v, toTypeName(v);
SELECT CAST(NULL AS Nullable(JSON))[CAST(NULL AS Nullable(String))] AS v, toTypeName(v);

-- A nullable key that names a path must still return its value and promoted type.
SELECT CAST('{"a":"x"}', 'JSON(a LowCardinality(String))')[CAST('a' AS Nullable(String))] AS v, toTypeName(v);
SELECT CAST('{"a":"x"}', 'JSON(a LowCardinality(String))')[CAST(NULL AS LowCardinality(Nullable(String)))] AS v, toTypeName(v)
FROM numbers(2) SETTINGS optimize_functions_to_subcolumns = 0;
