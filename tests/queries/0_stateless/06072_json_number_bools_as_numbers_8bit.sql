-- Deserialization of a number from JSON input: the UInt8 and Int8 exception to
-- input_format_json_read_bools_as_numbers, numbers with and without quotes, an input that ends
-- inside a value, and a quoted number inside a Variant.
-- Expected behaviour:
--   docs/reference/settings/formats/input-format.mdx, input_format_json_read_bools_as_numbers
--     ("Allow parsing bools as numbers in JSON input formats", enabled by default);
--   docs/reference/data-types/variant.mdx, "Reading Variant type from the data"
--     ("During data parsing ClickHouse tries to insert value into most appropriate variant type").
-- input_format_parallel_parsing is pinned because the test randomizer sets it and the incomplete
-- input below must be reported the same way in every run.

SET input_format_parallel_parsing = 0;

SELECT 'bools as numbers disabled';

-- A bool is a one-byte integer, so UInt8 and Int8 keep reading true and false as 1 and 0,
-- in quotes as well.
SELECT a FROM format(JSONEachRow, 'a UInt8', '{"a":true}\n{"a":false}\n{"a":"true"}')
SETTINGS input_format_json_read_bools_as_numbers = 0;

SELECT a FROM format(JSONEachRow, 'a Int8', '{"a":true}\n{"a":false}')
SETTINGS input_format_json_read_bools_as_numbers = 0;

-- A wider integer does not read a bool while the setting is off.
SELECT a FROM format(JSONEachRow, 'a UInt16', '{"a":true}')
SETTINGS input_format_json_read_bools_as_numbers = 0; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

SELECT 'bools as numbers enabled';

SELECT a FROM format(JSONEachRow, 'a UInt16', '{"a":true}')
SETTINGS input_format_json_read_bools_as_numbers = 1;

SELECT 'numbers with and without quotes';

SELECT a FROM format(JSONEachRow, 'a UInt8', '{"a":0}\n{"a":"7"}\n{"a":255}')
SETTINGS input_format_json_read_bools_as_numbers = 0;

SELECT a FROM format(JSONEachRow, 'a Int8', '{"a":-128}\n{"a":"-2"}\n{"a":127}')
SETTINGS input_format_json_read_bools_as_numbers = 0;

-- The input ends inside the value: the end of the stream is reported, nothing is inserted.
SELECT a FROM format(JSONEachRow, 'a UInt8', '{"a":')
SETTINGS input_format_json_read_bools_as_numbers = 0; -- { serverError ATTEMPT_TO_READ_AFTER_EOF }

SELECT 'quoted numbers in a Variant';

-- A quoted number goes into the UInt32 variant, as the quoted date of the documented example
-- goes into its DateTime variant. A word, and a number with a trailing character before the
-- closing quote, go into the String variant instead.
SELECT a, variantType(a) FROM format(JSONEachRow, 'a Variant(UInt32, String)', '{"a":"123"}\n{"a":"abc"}\n{"a":456}\n{"a":"7x"}');
