-- `UNION ALL` keeps a column constant only when the constants of all branches are the same values.
-- `Field` equality is true for `0.` and `-0.`, and for the values of other types in `Dynamic`.

SELECT x, 1 / x FROM (SELECT -0. AS x UNION ALL SELECT 0. AS x) ORDER BY 1 / x;
SELECT dynamicType(x), x FROM (SELECT CAST(toUInt8(1), 'Dynamic') AS x UNION ALL SELECT CAST(toUInt64(1), 'Dynamic') AS x) ORDER BY dynamicType(x);
SELECT dynamicType(x[1]), x FROM (SELECT CAST([toUInt8(1)], 'Array(Dynamic)') AS x UNION ALL SELECT CAST([toUInt64(1)], 'Array(Dynamic)') AS x) ORDER BY dynamicType(x[1]);

-- The same constants.
SELECT x FROM (SELECT 0. AS x UNION ALL SELECT 0. AS x);
SELECT x FROM (SELECT 1 AS x UNION ALL SELECT toUInt8(1) AS x);

-- Equal constants of other types keep the constant if their conversions to the common type are the same values.
SELECT 'UInt8 and UInt16', countIf(explain LIKE '%Header: x UInt16: x UInt16 Const%') > 0
FROM (EXPLAIN PIPELINE header = 1 SELECT x FROM (SELECT toUInt8(3) AS x UNION ALL SELECT toUInt16(3) AS x));
SELECT 'UInt8 and Int32', countIf(explain LIKE '%Header: x Int32: x Int32 Const%') > 0
FROM (EXPLAIN PIPELINE header = 1 SELECT x FROM (SELECT toUInt8(3) AS x UNION ALL SELECT toInt32(3) AS x));
SELECT 'Float32 and Float64', countIf(explain LIKE '%Header: x Float64: x Float64 Const%') > 0
FROM (EXPLAIN PIPELINE header = 1 SELECT x FROM (SELECT toFloat32(0.5) AS x UNION ALL SELECT toFloat64(0.5) AS x));
SELECT 'Float32 -0. and Float64 0.', countIf(explain LIKE '%Header: x Float64: x Float64 Const%') > 0
FROM (EXPLAIN PIPELINE header = 1 SELECT x FROM (SELECT toFloat32(-0.) AS x UNION ALL SELECT toFloat64(0.) AS x));
SELECT DISTINCT x FROM (SELECT toUInt8(3) AS x FROM numbers(10) UNION ALL SELECT toUInt16(3) AS x FROM numbers(10));
SELECT DISTINCT x FROM (SELECT toUInt8(3) AS x FROM numbers(10) UNION ALL SELECT toInt32(3) AS x FROM numbers(10));
SELECT 1 / x AS y FROM (SELECT toFloat32(-0.) AS x UNION ALL SELECT toFloat64(0.) AS x) ORDER BY y;
-- In `Variant`, the conversions of `toUInt8(1)`, `toInt32(1)` and `toUInt64(1)` are other values.
SELECT x, toTypeName(x), variantType(x) FROM (SELECT toUInt8(1) AS x UNION ALL SELECT toInt32(1) UNION ALL SELECT toUInt64(1)) ORDER BY 3 SETTINGS enable_analyzer = 1;
SELECT x, toTypeName(x), variantType(x) FROM (SELECT toUInt8(1) AS x UNION ALL SELECT toInt32(1) UNION ALL SELECT toUInt64(1)) ORDER BY 3 SETTINGS enable_analyzer = 0;

-- The conversions into `Dynamic` and `Variant` can depend on the settings, so constants of other types are not kept constant:
-- with the inference, `'1'` is `Int64(1)` in `Dynamic` and `UInt64(1)` in `Variant(String, UInt64)`.
SELECT dynamicType(x), x FROM (SELECT '1' AS x UNION ALL SELECT CAST('"1"', 'Dynamic')) ORDER BY 1 SETTINGS cast_string_to_dynamic_use_inference = 1;
SELECT dynamicType(x), x FROM (SELECT CAST('"1"', 'Dynamic') AS x UNION ALL SELECT '1') ORDER BY 1 SETTINGS cast_string_to_dynamic_use_inference = 1;
SELECT variantType(x), x FROM (SELECT '1' AS x UNION ALL SELECT CAST('"1"', 'Variant(String, UInt64)')) ORDER BY 1 SETTINGS cast_string_to_variant_use_inference = 1;
SELECT variantType(x), x FROM (SELECT CAST('"1"', 'Variant(String, UInt64)') AS x UNION ALL SELECT '1') ORDER BY 1 SETTINGS cast_string_to_variant_use_inference = 1;
SELECT dynamicType(x), x FROM (SELECT '1' AS x UNION ALL SELECT CAST('1', 'Dynamic')) ORDER BY 1 SETTINGS cast_string_to_dynamic_use_inference = 0;
