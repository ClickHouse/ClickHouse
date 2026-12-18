-- CAST to JSON writes the values as JSON text and parses them back: output format settings must not change the result.

SELECT 'output_format_json_quote_64bit_floats';
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON(b UInt32)'))['a'] FROM (SELECT '{"a":0.5,"b":1}'::JSON AS c) SETTINGS output_format_json_quote_64bit_floats = 1, json_use_optimized_type_conversion = 0;
SELECT dynamicType(CAST(c, 'JSON(f Dynamic)').f) FROM (SELECT CAST('{"f":0.5}', 'JSON(f Float64)') AS c) SETTINGS output_format_json_quote_64bit_floats = 1, json_use_optimized_type_conversion = 0;
SELECT dynamicType(CAST(c, 'JSON(f Dynamic)').f) FROM (SELECT CAST('{"f":0.5}', 'JSON(f Float64)') AS c) SETTINGS output_format_json_quote_64bit_floats = 1, json_use_optimized_type_conversion = 1;
SELECT JSONAllPathsWithTypes(CAST(tuple(0.5)::Tuple(a Float64), 'JSON')) SETTINGS output_format_json_quote_64bit_floats = 1;

SELECT 'output_format_trim_fixed_string';
SELECT hex(CAST(c, 'JSON').s::String) FROM (SELECT CAST('{"s":"x"}', 'JSON(s FixedString(2))') AS c) SETTINGS output_format_trim_fixed_string = 1, json_use_optimized_type_conversion = 0;
SELECT hex(CAST(c, 'JSON').s::String) FROM (SELECT CAST('{"s":"x"}', 'JSON(s FixedString(2))') AS c) SETTINGS output_format_trim_fixed_string = 1, json_use_optimized_type_conversion = 1;
SELECT hex(CAST(map('s', 'x'::FixedString(2)), 'JSON').s::String) SETTINGS output_format_trim_fixed_string = 1;

SELECT 'output_format_json_named_tuples_as_objects';
SELECT CAST(c, 'JSON(t Tuple(b String, a String))').t FROM (SELECT CAST('{"t":{"a":"A","b":"B"}}', 'JSON(t Tuple(a String, b String))') AS c) SETTINGS output_format_json_named_tuples_as_objects = 0, json_use_optimized_type_conversion = 0;
SELECT CAST(c, 'JSON(t Tuple(b String, a String))').t FROM (SELECT CAST('{"t":{"a":"A","b":"B"}}', 'JSON(t Tuple(a String, b String))') AS c) SETTINGS output_format_json_named_tuples_as_objects = 0, json_use_optimized_type_conversion = 1;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"t":{"a":1,"b":"x"}}', 'JSON(t Tuple(a UInt8, b String))') AS c) SETTINGS output_format_json_named_tuples_as_objects = 0, json_use_optimized_type_conversion = 0;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"t":{"a":1,"b":"x"}}', 'JSON(t Tuple(a UInt8, b String))') AS c) SETTINGS output_format_json_named_tuples_as_objects = 0, json_use_optimized_type_conversion = 1;
SELECT CAST(tuple(1)::Tuple(a UInt8), 'JSON') SETTINGS output_format_json_named_tuples_as_objects = 0;
SELECT accurateCastOrNull(c, 'JSON(t Tuple(b String, a String))').t FROM (SELECT CAST('{"t":{"a":"A","b":"B"}}', 'JSON(t Tuple(a String, b String))') AS c) SETTINGS output_format_json_named_tuples_as_objects = 0;

SELECT 'output_format_json_skip_null_value_in_named_tuples';
SELECT CAST(c, 'JSON(t String)').t FROM (SELECT CAST('{"t":{"a":null,"b":"x"}}', 'JSON(t Tuple(a Nullable(UInt8), b String))') AS c) SETTINGS output_format_json_skip_null_value_in_named_tuples = 1, json_use_optimized_type_conversion = 0;
SELECT CAST(c, 'JSON(t String)').t FROM (SELECT CAST('{"t":{"a":null,"b":"x"}}', 'JSON(t Tuple(a Nullable(UInt8), b String))') AS c) SETTINGS output_format_json_skip_null_value_in_named_tuples = 1, json_use_optimized_type_conversion = 1;

SELECT 'output_format_json_map_as_array_of_tuples';
SELECT CAST(c, 'JSON(m Map(String, UInt16))').m FROM (SELECT CAST('{"m":{"x":1}}', 'JSON(m Map(String, UInt8))') AS c) SETTINGS output_format_json_map_as_array_of_tuples = 1, json_use_optimized_type_conversion = 0;
SELECT CAST(c, 'JSON(m Map(String, UInt16))').m FROM (SELECT CAST('{"m":{"x":1}}', 'JSON(m Map(String, UInt8))') AS c) SETTINGS output_format_json_map_as_array_of_tuples = 1, json_use_optimized_type_conversion = 1;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"m":{"x":1}}', 'JSON(m Map(String, UInt8))') AS c) SETTINGS output_format_json_map_as_array_of_tuples = 1, json_use_optimized_type_conversion = 0;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"m":{"x":1}}', 'JSON(m Map(String, UInt8))') AS c) SETTINGS output_format_json_map_as_array_of_tuples = 1, json_use_optimized_type_conversion = 1;
SELECT CAST(map('x', 1), 'JSON') SETTINGS output_format_json_map_as_array_of_tuples = 1;
SELECT accurateCastOrNull(c, 'JSON(m Map(String, UInt16))').m FROM (SELECT CAST('{"m":{"x":1}}', 'JSON(m Map(String, UInt8))') AS c) SETTINGS output_format_json_map_as_array_of_tuples = 1;

SELECT 'output_format_decimal_trailing_zeros';
SELECT CAST(c, 'JSON(d String)').d FROM (SELECT CAST('{"d":1.5}', 'JSON(d Decimal(10, 2))') AS c) SETTINGS output_format_decimal_trailing_zeros = 1, output_format_json_quote_decimals = 1, json_use_optimized_type_conversion = 0;
SELECT CAST(c, 'JSON(d String)').d FROM (SELECT CAST('{"d":1.5}', 'JSON(d Decimal(10, 2))') AS c) SETTINGS output_format_decimal_trailing_zeros = 1, output_format_json_quote_decimals = 1, json_use_optimized_type_conversion = 1;

SELECT 'output_format_always_write_decimal_point_in_float_and_decimal';
SELECT JSONAllPaths(CAST(map(1::Float64, 1), 'JSON')) SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1;

SELECT 'interval_output_format';
SELECT JSONAllPathsWithTypes(CAST(tuple(toIntervalDay(3))::Tuple(i IntervalDay), 'JSON')) SETTINGS interval_output_format = 'kusto';
SELECT CAST(map('i', toIntervalMonth(1)), 'JSON') SETTINGS interval_output_format = 'kusto';

-- A quoted decimal is read back exactly, an unquoted one through Float64, so the round trip keeps the user's quoting.
SELECT 'output_format_json_quote_decimals';
SELECT CAST(c, 'JSON(d Decimal(30, 2), x UInt8)').d, CAST(c, 'JSON(d Decimal(38, 4))').d FROM (SELECT CAST('{"d":"9007199254740993.01"}', 'JSON(d Decimal(30, 2))') AS c) SETTINGS output_format_json_quote_decimals = 1, json_use_optimized_type_conversion = 0;
SELECT CAST(c, 'JSON(d Decimal(30, 2), x UInt8)').d, CAST(c, 'JSON(d Decimal(38, 4))').d FROM (SELECT CAST('{"d":"9007199254740993.01"}', 'JSON(d Decimal(30, 2))') AS c) SETTINGS output_format_json_quote_decimals = 1, json_use_optimized_type_conversion = 1;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"d":1.5}', 'JSON(d Decimal(10, 2))') AS c) SETTINGS output_format_json_quote_decimals = 0, json_use_optimized_type_conversion = 0;
SELECT JSONAllPathsWithTypes(CAST(c, 'JSON')) FROM (SELECT CAST('{"d":1.5}', 'JSON(d Decimal(10, 2))') AS c) SETTINGS output_format_json_quote_decimals = 0, json_use_optimized_type_conversion = 1;
