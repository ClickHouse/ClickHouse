-- https://github.com/ClickHouse/ClickHouse/issues/146871
-- A value of a `Variant` or a `Dynamic` is one CSV field, also when it is a `Tuple`.

SET engine_file_truncate_on_insert = 1;
SET schema_inference_use_cache_for_file = 0;

-- `tuple(...)` is used for `Dynamic`, because `('a', 1)::Dynamic` is a cast of the text of the literal.
SELECT '-- written text';
SELECT ('a', 1)::Variant(Tuple(String, UInt8)), 'x' FORMAT CSV;
SELECT tuple('a', 1)::Dynamic, 'x' FORMAT CSV;
SELECT tuple('a', 1)::Dynamic(max_types = 0), 'x' FORMAT CSV;
SELECT (1.5, 2.5)::Point::Geometry, 'x' FORMAT CSV;
SELECT tuple()::Dynamic, 'x' FORMAT CSV;

SELECT '-- a bare Tuple column still uses separate columns';
SELECT ('a', 1), 'x' FORMAT CSV;
SELECT (tuple('a', 1)::Dynamic, 'y'), 'x' FORMAT CSV;
SELECT * FROM format(CSV, 't Tuple(String, UInt8), x String', '"a",1,"x"');

SELECT '-- Variant, round trip';
DROP TABLE IF EXISTS variants;
CREATE TABLE variants (id UInt32, v Variant(Tuple(String, UInt8), Tuple(n Tuple(a String, b Array(UInt8)), m Map(String, UInt8)), Tuple(UInt8), UInt8), x String) ENGINE = Memory;
INSERT INTO variants SELECT 1, ('a', 1)::Tuple(String, UInt8), 'tail';
INSERT INTO variants SELECT 2, ('double " single '' comma , newline \n end', 2)::Tuple(String, UInt8), 'tail';
INSERT INTO variants SELECT 3, (('s', [1, 2]), map('k', 3))::Tuple(n Tuple(a String, b Array(UInt8)), m Map(String, UInt8)), 'tail';
INSERT INTO variants SELECT 4, tuple(7)::Tuple(UInt8), 'tail';
INSERT INTO variants SELECT 5, 7::UInt8, 'tail';
INSERT INTO variants SELECT 6, NULL, 'tail';

INSERT INTO FUNCTION file(currentDatabase() || '_variants.csv', CSV) SELECT * FROM variants ORDER BY id;
SELECT id, v, variantType(v), x
FROM file(currentDatabase() || '_variants.csv', CSV, 'id UInt32, v Variant(Tuple(String, UInt8), Tuple(n Tuple(a String, b Array(UInt8)), m Map(String, UInt8)), Tuple(UInt8), UInt8), x String') ORDER BY id;

INSERT INTO FUNCTION file(currentDatabase() || '_variants_types.csv', CSVWithNamesAndTypes) SELECT * FROM variants ORDER BY id;
SELECT count(), countIf(toString(r.v) = toString(l.v) AND variantType(r.v) = variantType(l.v) AND r.x = l.x)
FROM variants AS l
INNER JOIN file(currentDatabase() || '_variants_types.csv', CSVWithNamesAndTypes) AS r ON l.id = r.id;
DROP TABLE variants;

SELECT '-- Dynamic, round trip';
INSERT INTO FUNCTION file(currentDatabase() || '_dynamic.csv', CSV) SELECT 1 AS id, tuple('a', 1)::Dynamic AS d, 'tail' AS x;
INSERT INTO FUNCTION file(currentDatabase() || '_dynamic_types.csv', CSVWithNamesAndTypes) SELECT 1 AS id, tuple('a', 1)::Dynamic AS d, 'tail' AS x;
-- By default a quoted tuple is inferred as a `String`.
SELECT id, d, dynamicType(d), x FROM file(currentDatabase() || '_dynamic.csv', CSV, 'id UInt32, d Dynamic, x String') SETTINGS input_format_csv_try_infer_strings_from_quoted_tuples = 1;
SELECT id, d, dynamicType(d), x FROM file(currentDatabase() || '_dynamic_types.csv', CSVWithNamesAndTypes) SETTINGS input_format_csv_try_infer_strings_from_quoted_tuples = 1;
SELECT id, d, dynamicType(d), x FROM file(currentDatabase() || '_dynamic.csv', CSV, 'id UInt32, d Dynamic, x String') SETTINGS input_format_csv_try_infer_strings_from_quoted_tuples = 0;
SELECT id, d, dynamicType(d), isDynamicElementInSharedData(d), x FROM file(currentDatabase() || '_dynamic.csv', CSV, 'id UInt32, d Dynamic(max_types = 0), x String') SETTINGS input_format_csv_try_infer_strings_from_quoted_tuples = 0;
-- The type of the second value is not complete, so the value is read into an existing type.
SELECT d, dynamicType(d) FROM format(CSV, 'd Dynamic', '"([1],2)"\n"([],3)"') SETTINGS input_format_csv_try_infer_strings_from_quoted_tuples = 0;

SELECT '-- Geometry';
INSERT INTO FUNCTION file(currentDatabase() || '_geometry.csv', CSV) SELECT 1 AS id, (1.5, 2.5)::Point::Geometry AS g, 'tail' AS x;
SELECT id, g, variantType(g), x FROM file(currentDatabase() || '_geometry.csv', CSV, 'id UInt32, g Geometry, x String');
SELECT g, variantType(g) FROM format(CSV, 'g Geometry', '"(1,2)"\n"(1,2),(3,4)"\n"[(1,2)]"');

SELECT '-- the number of seconds is out of range of `Time`, so the types are tried again in the second order';
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Array(Tuple(Time, UInt8)), Tuple(Time, UInt8))', '"(10000000,1)"') SETTINGS enable_time_time64_type = 1;

SELECT '-- a number is not a tuple of one element';
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Tuple(UInt8), UInt8)', '"(7)"\n7');

SELECT '-- CustomSeparated';
SELECT ('a', 1)::Variant(Tuple(String, UInt8)) AS v, 'x' AS x FORMAT CustomSeparated SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '|';
SELECT ('a', 1)::Variant(Tuple(String, UInt8)) AS v, 'x' AS x FORMAT CustomSeparated SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';
SELECT v, variantType(v), x FROM format(CustomSeparated, 'v Variant(Tuple(String, UInt8)), x String', '"(''a'',1)"|"x"\n') SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '|';
SELECT v, variantType(v), x FROM format(CustomSeparated, 'v Variant(Tuple(String, UInt8)), x String', '"(''a'',1)"||"x"\n') SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';
