-- A finite number that overflows Float32 or BFloat16 must not be stored as infinity in a Variant.
SET enable_variant_type = 1;
SET allow_suspicious_variant_types = 1;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_variant_float_overflow;
CREATE TABLE t_variant_float_overflow (id UInt8, v Variant(Float32, Float64)) ENGINE = Memory;
INSERT INTO t_variant_float_overflow VALUES (1, 1e100), (2, -1e100), (3, 3.5e38), (4, 1e30), (5, inf), (6, -inf), (7, 1e-100), (8, 1e400);
SELECT id, variantType(v), toString(v) FROM t_variant_float_overflow ORDER BY id;
DROP TABLE t_variant_float_overflow;

CREATE TABLE t_variant_float_overflow (v Variant(Float32, String)) ENGINE = Memory;
INSERT INTO t_variant_float_overflow VALUES (1e100);
SELECT v, variantType(v) FROM t_variant_float_overflow;
DROP TABLE t_variant_float_overflow;

SELECT v, variantType(v) FROM format(CSV, 'v Variant(Float32, String)', '1e100\n-1e100\n1e30\ninf');
SELECT v, variantType(v) FROM format(TSV, 'v Variant(BFloat16, String)', '1e100\n1e30\n-inf');
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(LowCardinality(Float32), Float64)', '{"v":1e100}\n{"v":1e30}');
SELECT v, arrayMap(x -> variantType(x), v) FROM format(JSONEachRow, 'v Array(Variant(Float32, String))', '{"v":[1e100,1e30]}');
SELECT '1e100'::Variant(Float32, String) AS v, variantType(v);
SELECT '1e30'::Variant(Float32, String) AS v, variantType(v);

SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(Array(Float32), Array(Float64))', '{"v":[1e100]}');
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(Array(BFloat16), Array(Float64))', '{"v":[1e100]}');
SELECT '[1e100]'::Variant(Array(Float32), Array(Float64)) AS v, variantType(v);
SELECT j.v, variantType(j.v) FROM format(JSONEachRow, 'j JSON(v Variant(Float32, Float64))', '{"j":{"v":1e100}}');
SELECT JSONExtract('{"v":1e100}', 'v', 'Variant(Float32, Float64)') AS v, variantType(v);
SELECT JSONExtract('{"v":"1e100"}', 'v', 'Variant(Float32, String)') AS v, variantType(v);
SELECT JSONExtract('{"v":1e30}', 'v', 'Variant(Float32, Float64)') AS v, variantType(v);
SELECT j.v, variantType(j.v) FROM format(JSONEachRow, 'j JSON(v Variant(Array(Float32), Array(Float64)))', '{"j":{"v":[1e100]}}');
SELECT JSONExtract('{"v":[1e100]}', 'v', 'Variant(Tuple(Float32), Tuple(Float64))') AS v, variantType(v);
SELECT JSONExtract('{"v":[1e100,"info"]}', 'v', 'Variant(Tuple(Float32,String),Tuple(Float64,String))') AS v, variantType(v);
SELECT '(nan,1)'::Variant(Tuple(Float32, UInt8), Tuple(Float64, UInt8)) AS v, variantType(v), toString(v);
SELECT JSONExtract('{"v":["nan",1]}', 'v', 'Variant(Tuple(Float32, UInt8), Tuple(Float64, UInt8))') AS v, variantType(v), toString(v);

SELECT '(1e100,inf)'::Variant(Tuple(Float32, Float32), Tuple(Float64, Float32)) AS v, variantType(v), toString(v);
SELECT '(inf,1)'::Variant(Tuple(Float32, UInt8), Tuple(Float64, UInt8)) AS v, variantType(v), toString(v);
SELECT JSONExtract('{"v":[1e100,"inf"]}', 'v', 'Variant(Tuple(Float32, String), Tuple(Float64, String))') AS v, variantType(v), toString(v);
SELECT JSONExtract('{"v":1e100}', 'v', 'Variant(LowCardinality(Float32), Float64)') AS v, variantType(v), toString(v);
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(JSON(x Float32), JSON(x Float64))', '{"v":{"x":1e100}}\n{"v":{"x":1e30}}');
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(Array(JSON(x Float32)), Array(JSON(x Float64)))', '{"v":[{"x":1e100}]}');
SELECT JSONExtract('[1e100,1.5]', 'Variant(Tuple(Variant(Float32), UInt8), Tuple(Float64, UInt8))') AS v, variantType(v);
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(JSON(a UInt8, x Variant(Float32)), JSON(x Float64))', '{"v":{"x":1e100}}') SETTINGS type_json_skip_invalid_typed_paths = 1;

SELECT '1e100'::Variant(Float32); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Float32)', '1e100'); -- { serverError INCORRECT_DATA }
SELECT v FROM format(TSV, 'v Variant(Float32)', '1e100'); -- { serverError INCORRECT_DATA }
SELECT JSONExtract('{"v":1e100}', 'v', 'Variant(Float32)') AS v, variantType(v);
SELECT j.v FROM format(JSONEachRow, 'j JSON(v Variant(Float32))', '{"j":{"v":1e100}}'); -- { serverError INCORRECT_DATA }

SELECT v, variantType(v) FROM values('v Variant(Float32, Float64)', '1e100');
SELECT v, variantType(v) FROM values('v Variant(BFloat16, Float64)', '1e100');
SELECT v, variantType(v) FROM values('v Variant(Array(Float32), Array(Float64))', '[1e100]');
SELECT v FROM values('v Variant(Float32)', '1e100'); -- { serverError INCORRECT_DATA }
CREATE TABLE t_variant_float_overflow (v Variant(Float32, Float64)) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_variant_float_overflow VALUES (concat('1e', '100'));
SELECT v, variantType(v) FROM t_variant_float_overflow;
DROP TABLE t_variant_float_overflow;

-- The Values input is parsed on the server here, the same as an INSERT with server-side parsing.
SELECT v FROM format(Values, 'v Variant(Array(Nullable(Float32)))', '([1e100])'); -- { serverError TYPE_MISMATCH }
SELECT v, variantType(v) FROM values('v Variant(Array(Nullable(Float32)))', [NULL, 1.5]);
SELECT v, variantType(v) FROM values('v Variant(Tuple(Nullable(Float32), UInt64), Tuple(Nullable(Float64), Float32))', (1e100, 16777217));
SELECT v, variantType(v) FROM values('v Variant(Tuple(Nullable(Float32), UInt64), Tuple(Nullable(Float64), Float32))', (NULL, 16777217));
SELECT v, variantType(v) FROM values('v Variant(Array(LowCardinality(Nullable(Float32))))', [1e100]); -- { serverError TYPE_MISMATCH }
SELECT v, variantType(v) FROM values('v Variant(Array(LowCardinality(Nullable(Float32))))', [NULL, 1.5]);
SELECT v, variantType(v) FROM values('v Variant(Tuple(LowCardinality(Nullable(Float32)), UInt64), Tuple(Nullable(Float64), Float32))', (1e100, 16777217));
SELECT v, variantType(v) FROM values('v Variant(Tuple(LowCardinality(Nullable(Float32)), UInt64), Tuple(Nullable(Float64), Float32))', (NULL, 16777217));
SELECT v FROM format(Values, 'v Variant(Array(Nullable(Tuple(Float32, UInt64))))', '([(1e100,42)])'); -- { serverError TYPE_MISMATCH }
SELECT v, variantType(v) FROM format(Values, 'v Variant(Array(Nullable(Tuple(Float32, UInt64))))', '([NULL,(1.5,42)])');
SELECT v, variantType(v) FROM format(Values, 'v Variant(Array(Nullable(Tuple(BFloat16, UInt64))), Array(Nullable(Tuple(Float64, UInt64))))', '([(1e100,42)])');
SELECT v FROM values('v Variant(Array(Nullable(Tuple(Map(Float32, UInt64), UInt64))))', [(map(1e100, 42), 43)]); -- { serverError TYPE_MISMATCH }
SELECT v, variantType(v) FROM values('v Variant(Array(Nullable(Tuple(Map(Float32, UInt64), UInt64))), Array(Nullable(Tuple(Map(Float64, UInt64), UInt64))))', [(map(1e100, 42), 43)]);

-- After an overflow, a shorter tuple member must not drop the second number.
SELECT JSONExtract('[1e100,42]', 'Variant(Tuple(Float32, UInt64), Tuple(Float64), Tuple(String, String))') AS v, variantType(v);
SELECT JSONExtract('{"a":1e100,"b":42}', 'Variant(Tuple(Float32, UInt64), Tuple(Float64), Tuple(String, String))') AS v, variantType(v);
SELECT JSONExtract('{"a":1e100,"b":42}', 'Variant(Tuple(a Float32, b UInt64), Tuple(a Float64), Tuple(a String, b String))') AS v, variantType(v);
SELECT JSONExtract('[1e100,-42,1]', 'Variant(Tuple(Float32, Int64, UInt8), Tuple(Float64, UInt8, UInt8), Tuple(Float64, Int64, Bool))') AS v, variantType(v);

-- `1e400` overflows Float64 as well. Text input still sees that the number is not spelled as infinity and rejects it
-- without a wider alternative; `JSONExtract` checks the value as Float64, where it is already infinity, and keeps it.
SELECT '1e400'::Variant(Float32); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Float32)', '1e400'); -- { serverError INCORRECT_DATA }
SELECT JSONExtract('"1e400"', 'Variant(Float32)');
SELECT j.v, variantType(j.v) FROM format(JSONEachRow, 'j JSON(v Variant(JSON(a Float32, b Int64, c UInt8), JSON(a Float64, b Int16, c UInt8), JSON(a Float64, b Int64, c Bool)))', '{"j":{"v":{"a":1e100,"b":-40000,"c":1}}}') SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(JSON(a Float32, b Int64), JSON(a Float64, b Int16), JSON(a Float64, b Int64))', '{"v":{"a":1e100,"b":-40000}}') SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(Tuple(Float32, JSON(b Int64)), Tuple(Float64, JSON(b Int16)), Tuple(Float64, JSON(b Int64)))', '{"v":[1e100,{"b":-40000}]}') SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(Tuple(Variant(Float32), JSON(b Int64)), Tuple(Float64, JSON(b Int16)), Tuple(Float64, JSON(b Int64)))', '{"v":[1e100,{"b":-40000}]}') SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT v, variantType(v) FROM values('v Variant(JSON(a Float32, b Int64), JSON(a Float64, b Int16), JSON(a Float64, b Int64))', '{"a":1e100,"b":-40000}') SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT v, variantType(v) FROM format(JSONEachRow, 'v Variant(JSON(a Tuple(Float32, UInt64)), JSON(a Tuple(Float64)), JSON(a Tuple(String, String)))', '{"v":{"a":[1e100,42]}}');
