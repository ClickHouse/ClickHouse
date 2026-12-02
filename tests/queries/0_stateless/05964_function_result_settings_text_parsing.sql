-- Text compared with a `Bool` is parsed with the spellings of `Bool`, and text cast to `JSON` is parsed with the settings of
-- duplicated keys. A key or skip index on such an expression must not be used by a session that changes them. The full scan runs
-- first: the query condition cache would otherwise give it the granules the query with the index selected.

DROP TABLE IF EXISTS t_bool_equals;
DROP TABLE IF EXISTS t_text_equals;
DROP TABLE IF EXISTS t_json_duplicated_key;
DROP TABLE IF EXISTS t_float_equals;
DROP TABLE IF EXISTS t_case_bool;
DROP TABLE IF EXISTS t_json_depth;
DROP TABLE IF EXISTS t_json_raw_depth;
DROP TABLE IF EXISTS t_json_incomplete;
DROP TABLE IF EXISTS t_hive_text;
DROP TABLE IF EXISTS t_null_if;
DROP TABLE IF EXISTS t_json_array_inference;
DROP TABLE IF EXISTS t_time64_text;
DROP TABLE IF EXISTS t_valid_json;

CREATE TABLE t_bool_equals (b Bool, INDEX idx equals(b, 'true') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 1;
INSERT INTO t_bool_equals SELECT toBool(number > 3) FROM numbers(8);
CREATE TABLE t_text_equals (s String) ENGINE = MergeTree ORDER BY equals(s, 'true') SETTINGS index_granularity = 1;
INSERT INTO t_text_equals SELECT if(number % 2, 'true', 'false') FROM numbers(8);
CREATE TABLE t_json_duplicated_key (s String) ENGINE = MergeTree ORDER BY length(toString(CAST(s AS JSON))) SETTINGS index_granularity = 1;
INSERT INTO t_json_duplicated_key SELECT concat('{"a":', toString(number + 10), ',"a":{"b":42}}') FROM numbers(20);
-- Text compared with a number is parsed with `precise_float_parsing`, and `CASE` compares its expression with each `WHEN` value.
CREATE TABLE t_float_equals (v Float64) ENGINE = MergeTree ORDER BY (17 + equals(v, '1.6725')) SETTINGS index_granularity = 1;
INSERT INTO t_float_equals SELECT reinterpretAsFloat64(toUInt64(4610211089549424067)) FROM numbers(4);
CREATE TABLE t_case_bool (b Bool, n UInt8, INDEX idx caseWithExpression(b, 'true', n, 0) TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_case_bool SELECT toBool(number > 3), toUInt8(if(number > 3, 10, 20)) FROM numbers(8);
-- A `JSON` value nested deeper than `input_format_json_max_depth` is not parsed.
CREATE TABLE t_json_depth (s String) ENGINE = MergeTree ORDER BY (17 + toUInt64(isNull(accurateCastOrNull(s, 'JSON'))))
    SETTINGS index_granularity = 1;
INSERT INTO t_json_depth SELECT concat(repeat('{"x":', 50), '0', repeat('}', 50)) FROM numbers(10);
CREATE TABLE t_json_raw_depth (s String, INDEX idx JSONExtractRaw(s) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 1;
INSERT INTO t_json_raw_depth VALUES ('[[[1]]]'), ('[2]');
-- An array of `NULL` is inferred as an array of text or of nothing.
CREATE TABLE t_json_incomplete (s String, INDEX idx dynamicType(JSONExtract(s, 'a', 'Dynamic')) TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_json_incomplete VALUES ('{"a":[null]}'), ('{"a":1}');
CREATE TABLE t_json_array_inference (s String, INDEX idx dynamicType(JSONExtract(s, 'Dynamic')) TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_json_array_inference VALUES ('[1,"x"]');
-- A `Time64` is written with `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands`, and the parsers of
-- `allow_simdjson` accept another nesting depth.
CREATE TABLE t_time64_text (x Time64(6), INDEX idx toString(x) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_time64_text SELECT toTime64('100:02:03.123000', 6);
CREATE TABLE t_valid_json (s String, INDEX idx isValidJSON(s) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_valid_json SELECT concat(repeat('[', 2000), '1', repeat(']', 2000));
-- `HiveText` writes with the delimiters of the `input_format_hive_text_*` settings.
CREATE TABLE t_hive_text (a UInt8, b UInt8, INDEX idx formatRowNoNewline('HiveText', a, b) TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_hive_text VALUES (1, 2), (3, 4);
-- `nullIf` compares its arguments with `equals`.
CREATE TABLE t_null_if (v Float64) ENGINE = MergeTree ORDER BY (17 + toUInt64(isNull(nullIf(v, '1.6725')))) SETTINGS index_granularity = 1;
INSERT INTO t_null_if SELECT reinterpretAsFloat64(toUInt64(4610211089549424067)) FROM numbers(4);

SET bool_true_representation = 'false', bool_false_representation = 'true';
SELECT 'bool equals expected', count() FROM t_bool_equals WHERE equals(b, 'true') SETTINGS use_skip_indexes = 0;
SELECT 'bool equals', count() FROM t_bool_equals WHERE equals(b, 'true');
-- Text compared with text is not parsed.
SELECT 'case bool expected', count() FROM t_case_bool WHERE caseWithExpression(b, 'true', n, 0) = 20 SETTINGS use_skip_indexes = 0;
SELECT 'case bool', count() FROM t_case_bool WHERE caseWithExpression(b, 'true', n, 0) = 20;
SELECT 'text equals uses the index', count() FROM t_text_equals WHERE equals(s, 'true') = 1 SETTINGS force_primary_key = 1;
SET bool_true_representation = 'true', bool_false_representation = 'false';

SET type_json_skip_duplicated_paths = 1, type_json_allow_duplicated_key_with_literal_and_nested_object = 0;
SELECT 'json duplicated key expected', count() FROM t_json_duplicated_key WHERE length(toString(CAST(s AS JSON))) <= 10
SETTINGS use_primary_key = 0;
SELECT 'json duplicated key', count() FROM t_json_duplicated_key WHERE length(toString(CAST(s AS JSON))) <= 10;

SET type_json_skip_duplicated_paths = 0, type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

SET precise_float_parsing = 0;
SELECT 'float equals expected', count() FROM t_float_equals WHERE (17 + equals(v, '1.6725')) = 17 SETTINGS use_primary_key = 0;
SELECT 'float equals', count() FROM t_float_equals WHERE (17 + equals(v, '1.6725')) = 17;
SELECT 'null if expected', count() FROM t_null_if WHERE (17 + toUInt64(isNull(nullIf(v, '1.6725')))) = 17 SETTINGS use_primary_key = 0;
SELECT 'null if', count() FROM t_null_if WHERE (17 + toUInt64(isNull(nullIf(v, '1.6725')))) = 17;
SET precise_float_parsing = 1;

SET input_format_json_max_depth = 20;
SELECT 'json depth expected', count() FROM t_json_depth WHERE (17 + toUInt64(isNull(accurateCastOrNull(s, 'JSON')))) = 18
SETTINGS use_primary_key = 0;
SELECT 'json depth', count() FROM t_json_depth WHERE (17 + toUInt64(isNull(accurateCastOrNull(s, 'JSON')))) = 18;
SET input_format_json_max_depth = 1;
SELECT 'json raw depth expected', count() FROM t_json_raw_depth WHERE JSONExtractRaw(s) = '' SETTINGS use_skip_indexes = 0;
SELECT 'json raw depth', count() FROM t_json_raw_depth WHERE JSONExtractRaw(s) = '';
SET input_format_json_max_depth = 1000;

SET input_format_json_infer_incomplete_types_as_strings = 0;
SELECT 'json incomplete expected', count() FROM t_json_incomplete WHERE dynamicType(JSONExtract(s, 'a', 'Dynamic')) = 'None'
SETTINGS use_skip_indexes = 0;
SELECT 'json incomplete', count() FROM t_json_incomplete WHERE dynamicType(JSONExtract(s, 'a', 'Dynamic')) = 'None';
SET input_format_json_infer_incomplete_types_as_strings = 1;

SET input_format_json_infer_array_of_dynamic_from_array_of_different_types = 0;
SELECT 'json array inference expected', count() FROM t_json_array_inference WHERE dynamicType(JSONExtract(s, 'Dynamic')) != 'Array(Dynamic)'
SETTINGS use_skip_indexes = 0;
SELECT 'json array inference', count() FROM t_json_array_inference WHERE dynamicType(JSONExtract(s, 'Dynamic')) != 'Array(Dynamic)';
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types = 1;

SET date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;
SELECT 'time64 text expected', count() FROM t_time64_text WHERE toString(x) = '100:02:03.123' SETTINGS use_skip_indexes = 0;
SELECT 'time64 text', count() FROM t_time64_text WHERE toString(x) = '100:02:03.123';
SET date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 0;

SET allow_simdjson = 0;
SELECT 'valid json expected', count() FROM t_valid_json WHERE isValidJSON(s) = 1 SETTINGS use_skip_indexes = 0;
SELECT 'valid json', count() FROM t_valid_json WHERE isValidJSON(s) = 1;
SET allow_simdjson = 1;

SET input_format_hive_text_fields_delimiter = '|';
SELECT 'hive text expected', count() FROM t_hive_text WHERE formatRowNoNewline('HiveText', a, b) = '1|2' SETTINGS use_skip_indexes = 0;
SELECT 'hive text', count() FROM t_hive_text WHERE formatRowNoNewline('HiveText', a, b) = '1|2';

DROP TABLE t_bool_equals;
DROP TABLE t_text_equals;
DROP TABLE t_json_duplicated_key;
DROP TABLE t_float_equals;
DROP TABLE t_case_bool;
DROP TABLE t_json_depth;
DROP TABLE t_json_raw_depth;
DROP TABLE t_json_incomplete;
DROP TABLE t_hive_text;
DROP TABLE t_null_if;
DROP TABLE t_json_array_inference;
DROP TABLE t_time64_text;
DROP TABLE t_valid_json;
