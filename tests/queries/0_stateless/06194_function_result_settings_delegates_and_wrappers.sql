-- A key or index on a function whose result depends on a setting the query changes is not used, so the query finds the same rows
-- as a full scan. A key on a function that a changed setting does not affect stays usable.

SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_concat_one_argument;
DROP TABLE IF EXISTS t_tuple_to_json_parser;
DROP TABLE IF EXISTS t_tuple_to_json_time;
DROP TABLE IF EXISTS t_aggregate_bool;
DROP TABLE IF EXISTS t_map_tuple_key;
DROP TABLE IF EXISTS t_week_of_text;
DROP TABLE IF EXISTS t_conditional_with_invalid_branch;
DROP TABLE IF EXISTS t_folded_float_array;
DROP TABLE IF EXISTS t_parse_explicit_zone;
DROP TABLE IF EXISTS t_date_diff_explicit_zone;
DROP TABLE IF EXISTS t_tuple_of_expression;
DROP TABLE IF EXISTS t_unix_timestamp_explicit_zone;
DROP TABLE IF EXISTS t_point_in_polygon;
DROP TABLE IF EXISTS t_json_comparison;
DROP TABLE IF EXISTS t_json_bool;
DROP TABLE IF EXISTS t_json_int;
DROP TABLE IF EXISTS t_map_as_tuples;
DROP TABLE IF EXISTS t_folded_conditional_key;
DROP TABLE IF EXISTS t_json_comparison_parser;
DROP TABLE IF EXISTS t_json_comparison_duplicates;
DROP TABLE IF EXISTS t_sample_folded_conditional;
DROP TABLE IF EXISTS t_fixed_string_to_string;
DROP TABLE IF EXISTS t_float_to_string;
DROP TABLE IF EXISTS t_map_as_object;
DROP TABLE IF EXISTS t_format_query_from_json;
DROP TABLE IF EXISTS t_json_int_date_time_mode;
DROP TABLE IF EXISTS t_split_by_regexp_zero_limit;
DROP TABLE IF EXISTS t_divide_exact;
DROP TABLE IF EXISTS t_parse_without_zone;
DROP TABLE IF EXISTS t_json_extract_bool_type;
DROP TABLE IF EXISTS t_starts_with_dates;
DROP TABLE IF EXISTS t_date_diff_days;
DROP TABLE IF EXISTS t_relative_second_explicit_zone;
DROP TABLE IF EXISTS t_sample_nested_concat;
DROP TABLE IF EXISTS t_comparison_variant_bool;
DROP TABLE IF EXISTS t_comparison_json_null;
DROP TABLE IF EXISTS t_float_to_json;

SET session_timezone = 'UTC', date_time_output_format = 'simple', allow_simdjson = 1, output_format_values_escape_quote_with_quote = 0;

CREATE TABLE t_concat_one_argument (dt DateTime('UTC'), INDEX idx concat([dt]) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_concat_one_argument SELECT toDateTime(1704067200 + number * 3600, 'UTC') FROM numbers(48);

CREATE TABLE t_tuple_to_json_parser (v Tuple(a UInt128)) ENGINE = MergeTree ORDER BY toString(CAST(v AS JSON).a)
SETTINGS index_granularity = 1;
INSERT INTO t_tuple_to_json_parser VALUES (tuple(18446744073709551616));

CREATE TABLE t_tuple_to_json_time (v Tuple(e DateTime)) ENGINE = MergeTree ORDER BY toString(getSubcolumn(CAST(v AS JSON), 'e'))
SETTINGS index_granularity = 1;
INSERT INTO t_tuple_to_json_time SELECT tuple(toDateTime(1704067200));

CREATE TABLE t_aggregate_bool (b SimpleAggregateFunction(any, Bool)) ENGINE = MergeTree ORDER BY toString(b) SETTINGS index_granularity = 1;
INSERT INTO t_aggregate_bool VALUES (true);

CREATE TABLE t_map_tuple_key (m Map(Tuple(String), UInt8)) ENGINE = MergeTree ORDER BY toJSONString(m) SETTINGS index_granularity = 1;
INSERT INTO t_map_tuple_key SELECT map(tuple('a\'b'), toUInt8(1));

CREATE TABLE t_week_of_text (s String) ENGINE = MergeTree ORDER BY (17 + toWeek(s, 1)) SETTINGS index_granularity = 1;
INSERT INTO t_week_of_text VALUES ('2024-01-08T01:00:00Z');

CREATE TABLE t_conditional_with_invalid_branch (s String) ENGINE = MergeTree ORDER BY concat(s, if(1, 'ok', toDateTime()));
INSERT INTO t_conditional_with_invalid_branch VALUES ('a');

CREATE TABLE t_folded_float_array (s String) ENGINE = MergeTree ORDER BY concat(s, toString([1, 2.5])) SETTINGS index_granularity = 1;
INSERT INTO t_folded_float_array VALUES ('7');

CREATE TABLE t_parse_explicit_zone (s String) ENGINE = MergeTree ORDER BY parseDateTime(s, '%F', 'UTC');
INSERT INTO t_parse_explicit_zone VALUES ('2024-01-01');

CREATE TABLE t_date_diff_explicit_zone (d Date, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY dateDiff('hour', d, dt, 'UTC');
INSERT INTO t_date_diff_explicit_zone VALUES ('2024-01-01', '2024-01-02 00:00:00');

CREATE TABLE t_tuple_of_expression (x UInt8) ENGINE = MergeTree ORDER BY tupleElement(tuple(x + 1), 1);
INSERT INTO t_tuple_of_expression VALUES (1);

SELECT 'concat of one argument expected', count() FROM t_concat_one_argument WHERE concat([dt]) = '[\'1704067200\']'
SETTINGS date_time_output_format = 'unix_timestamp', use_skip_indexes = 0;
SELECT 'concat of one argument', count() FROM t_concat_one_argument WHERE concat([dt]) = '[\'1704067200\']'
SETTINGS date_time_output_format = 'unix_timestamp';
SELECT 'tuple to json parser expected', count() FROM t_tuple_to_json_parser WHERE toString(CAST(v AS JSON).a) = '18446744073709552000'
SETTINGS allow_simdjson = 0, use_primary_key = 0;
SELECT 'tuple to json parser', count() FROM t_tuple_to_json_parser WHERE toString(CAST(v AS JSON).a) = '18446744073709552000'
SETTINGS allow_simdjson = 0;
SELECT 'tuple to json time expected', count() FROM t_tuple_to_json_time
WHERE toString(getSubcolumn(CAST(v AS JSON), 'e')) = '2024-01-01 01:00:00' SETTINGS session_timezone = 'Europe/Berlin', use_primary_key = 0;
SELECT 'tuple to json time', count() FROM t_tuple_to_json_time
WHERE toString(getSubcolumn(CAST(v AS JSON), 'e')) = '2024-01-01 01:00:00' SETTINGS session_timezone = 'Europe/Berlin';
SELECT 'aggregate bool expected', count() FROM t_aggregate_bool WHERE toString(b) = 'yes'
SETTINGS bool_true_representation = 'yes', use_primary_key = 0;
SELECT 'aggregate bool', count() FROM t_aggregate_bool WHERE toString(b) = 'yes' SETTINGS bool_true_representation = 'yes';
SELECT 'map tuple key expected', count() FROM t_map_tuple_key WHERE toJSONString(m) = toJSONString(map(tuple('a\'b'), toUInt8(1)))
SETTINGS output_format_values_escape_quote_with_quote = 1, use_primary_key = 0;
SELECT 'map tuple key', count() FROM t_map_tuple_key WHERE toJSONString(m) = toJSONString(map(tuple('a\'b'), toUInt8(1)))
SETTINGS output_format_values_escape_quote_with_quote = 1;
SELECT 'week of text expected', count() FROM t_week_of_text WHERE 17 + toWeek(s, 1) = 18
SETTINGS session_timezone = 'America/New_York', use_primary_key = 0;
SELECT 'week of text', count() FROM t_week_of_text WHERE 17 + toWeek(s, 1) = 18 SETTINGS session_timezone = 'America/New_York';

SELECT 'conditional with an invalid branch', count() FROM t_conditional_with_invalid_branch;
SELECT 'null time zone', toUTCTimestamp(toDateTime(0), NULL), fromUTCTimestamp(toDateTime(0), NULL);
SELECT 'null limit', splitByChar(',', 'a,b', NULL);

SELECT 'folded float array', count() FROM t_folded_float_array WHERE s = '7'
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'parse with an explicit zone', count() FROM t_parse_explicit_zone
WHERE parseDateTime(s, '%F', 'UTC') = toDateTime('2024-01-01', 'UTC') SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
SELECT 'date diff with an explicit zone', count() FROM t_date_diff_explicit_zone WHERE dateDiff('hour', d, dt, 'UTC') = 24
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
SELECT 'tuple of an expression', count() FROM t_tuple_of_expression WHERE tupleElement(tuple(x + 1), 1) = 2
SETTINGS force_primary_key = 1, enable_named_columns_in_function_tuple = 0;
SELECT 'tuple of an expression named', count() FROM t_tuple_of_expression WHERE tupleElement(tuple(x + 1), 1) = 2
SETTINGS force_primary_key = 1, enable_named_columns_in_function_tuple = 1;

SET session_timezone = 'UTC', json_type_escape_dots_in_keys = 0, output_format_json_map_as_array_of_tuples = 1;

CREATE TABLE t_unix_timestamp_explicit_zone (s String) ENGINE = MergeTree ORDER BY toUnixTimestamp(s, 'UTC');
INSERT INTO t_unix_timestamp_explicit_zone VALUES ('2024-01-01 00:00:00');
CREATE TABLE t_point_in_polygon (x Int64, y Int64) ENGINE = MergeTree ORDER BY pointInPolygon((x, y), [(0, 0), (0, 10), (10, 0)])
SETTINGS index_granularity = 1;
INSERT INTO t_point_in_polygon VALUES (1, 1);
CREATE TABLE t_json_comparison (j JSON, INDEX idx 17 + equals(j, '{"a.b":1.5}') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_comparison VALUES ('{"a":{"b":1.5}}');
CREATE TABLE t_json_bool (s String) ENGINE = MergeTree ORDER BY JSONExtractBool(s, 'a');
INSERT INTO t_json_bool VALUES ('{"a":true}');
CREATE TABLE t_json_int (s String) ENGINE = MergeTree ORDER BY JSONExtract(s, 'a', 'Int64');
INSERT INTO t_json_int VALUES ('{"a":1}');
CREATE TABLE t_map_as_tuples (m Map(UInt8, Nullable(UInt8))) ENGINE = MergeTree ORDER BY toJSONString(m) SETTINGS index_granularity = 1;
INSERT INTO t_map_as_tuples SELECT map(toUInt8(1), CAST(NULL AS Nullable(UInt8)));

SELECT 'json comparison expected', count() FROM t_json_comparison WHERE 17 + equals(j, '{"a.b":1.5}') = 17
SETTINGS json_type_escape_dots_in_keys = 1, use_skip_indexes = 0;
SELECT 'json comparison', count() FROM t_json_comparison WHERE 17 + equals(j, '{"a.b":1.5}') = 17 SETTINGS json_type_escape_dots_in_keys = 1;
SELECT 'map as tuples expected', count() FROM t_map_as_tuples WHERE toJSONString(m) = '[[1,null]]'
SETTINGS output_format_json_named_tuples_as_objects = 0, use_primary_key = 0;
SELECT 'map as tuples', count() FROM t_map_as_tuples WHERE toJSONString(m) = '[[1,null]]' SETTINGS output_format_json_named_tuples_as_objects = 0;

SELECT 'unix timestamp with an explicit zone', count() FROM t_unix_timestamp_explicit_zone WHERE toUnixTimestamp(s, 'UTC') = 1704067200
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
SELECT 'point in polygon', count() FROM t_point_in_polygon WHERE pointInPolygon((x, y), [(0, 0), (0, 10), (10, 0)]) = 1
SETTINGS force_primary_key = 1, validate_polygons = 0;
SELECT 'json bool', count() FROM t_json_bool WHERE JSONExtractBool(s, 'a') = 1 SETTINGS force_primary_key = 1, precise_float_parsing = 1;
SELECT 'json int', count() FROM t_json_int WHERE JSONExtract(s, 'a', 'Int64') = 1
SETTINGS force_primary_key = 1, json_extract_named_tuples_as_objects = 0;
SELECT 'null before a constant of another type', splitByChar(NULL, 'abc', 'oops'), toUTCTimestamp(NULL, 42);

SET session_timezone = 'UTC', allow_simdjson = 1, type_json_allow_duplicated_key_with_literal_and_nested_object = 1,
    output_format_json_map_as_array_of_tuples = 0;

CREATE TABLE t_folded_conditional_key (dt DateTime)
ENGINE = MergeTree ORDER BY concat('k', if(1, toString([toTimezone(dt, concat('', ''))]), toDateTime())) SETTINGS index_granularity = 1;
INSERT INTO t_folded_conditional_key SELECT toDateTime(1704067200 + number * 3600, 'UTC') FROM numbers(48);
CREATE TABLE t_json_comparison_parser (j JSON, INDEX idx 17 + equals(j, '{"a":18446744073709551616}') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_comparison_parser VALUES ('{"a":1.8446744073709552e19}');
CREATE TABLE t_json_comparison_duplicates (j JSON, INDEX idx 17 + equals(j, '{"a":1.5,"a":{"b":2.5}}') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_comparison_duplicates VALUES ('{"a":1.5}');
CREATE TABLE t_sample_folded_conditional (s String) ENGINE = MergeTree
ORDER BY cityHash64(s, if(locate('x', 'abcx') = 4, 'a', 'b')) SAMPLE BY cityHash64(s, if(locate('x', 'abcx') = 4, 'a', 'b'))
SETTINGS index_granularity = 1;
INSERT INTO t_sample_folded_conditional SELECT toString(number) FROM numbers(100);
CREATE TABLE t_fixed_string_to_string (s FixedString(4)) ENGINE = MergeTree ORDER BY toString(s);
INSERT INTO t_fixed_string_to_string VALUES ('a'), ('b');
CREATE TABLE t_float_to_string (f Float64) ENGINE = MergeTree ORDER BY toString(f);
INSERT INTO t_float_to_string VALUES (1.23456789012345);
CREATE TABLE t_map_as_object (m Map(UInt8, UInt8)) ENGINE = MergeTree ORDER BY toJSONString(m);
INSERT INTO t_map_as_object VALUES (map(1, 2));
CREATE TABLE t_format_query_from_json (s String) ENGINE = MergeTree ORDER BY formatQueryFromJSON(s);
INSERT INTO t_format_query_from_json SELECT parseQueryToJSON('SELECT 1');
CREATE TABLE t_json_int_date_time_mode (s String) ENGINE = MergeTree ORDER BY JSONExtract(s, 'a', 'Int64');
INSERT INTO t_json_int_date_time_mode VALUES ('{"a":1}');
CREATE TABLE t_split_by_regexp_zero_limit (s String) ENGINE = MergeTree ORDER BY splitByRegexp('[,;]', s, 0);
INSERT INTO t_split_by_regexp_zero_limit VALUES ('a,b;c');
CREATE TABLE t_divide_exact (n UInt64) ENGINE = MergeTree ORDER BY divideExact(n, 2);
INSERT INTO t_divide_exact VALUES (4), (8);

SELECT 'folded conditional expected', count() FROM t_folded_conditional_key WHERE dt = toDateTime(1704067200, 'UTC')
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0;
SELECT 'folded conditional', count() FROM t_folded_conditional_key WHERE dt = toDateTime(1704067200, 'UTC')
SETTINGS session_timezone = 'Pacific/Kiritimati';
SELECT 'json comparison parser expected', count() FROM t_json_comparison_parser WHERE 17 + equals(j, '{"a":18446744073709551616}') = 18
SETTINGS allow_simdjson = 0, use_skip_indexes = 0;
SELECT 'json comparison parser', count() FROM t_json_comparison_parser WHERE 17 + equals(j, '{"a":18446744073709551616}') = 18
SETTINGS allow_simdjson = 0;
SELECT 'json comparison duplicates expected', count() FROM t_json_comparison_duplicates
WHERE 17 + equals(j, '{"a":1.5,"a":{"b":2.5}}') = 18
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0, type_json_skip_duplicated_paths = 1, use_skip_indexes = 0;
SELECT 'json comparison duplicates', count() FROM t_json_comparison_duplicates WHERE 17 + equals(j, '{"a":1.5,"a":{"b":2.5}}') = 18
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0, type_json_skip_duplicated_paths = 1;
SELECT 'sample of a folded conditional expected', count() FROM t_sample_folded_conditional
WHERE cityHash64(s, if(locate('x', 'abcx') = 4, 'a', 'b')) < 9223372036854775808
SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_primary_key = 0;
SELECT 'sample of a folded conditional', count() FROM t_sample_folded_conditional SAMPLE 0.5
SETTINGS function_locate_has_mysql_compatible_argument_order = 0;

SELECT 'fixed string to string', count() FROM t_fixed_string_to_string WHERE toString(s) = 'a'
SETTINGS force_primary_key = 1, output_format_trim_fixed_string = 1;
SELECT 'float to string', count() FROM t_float_to_string WHERE toString(f) = '1.23456789012345'
SETTINGS force_primary_key = 1, output_format_float_precision = 3;
SELECT 'map as object', count() FROM t_map_as_object WHERE toJSONString(m) = '{"1":2}'
SETTINGS force_primary_key = 1, output_format_json_named_tuples_as_objects = 0;
SELECT 'format query from json', count() FROM t_format_query_from_json WHERE formatQueryFromJSON(s) = 'SELECT 1'
SETTINGS force_primary_key = 1, max_parser_depth = 200;
SELECT 'json int with a date time mode', count() FROM t_json_int_date_time_mode WHERE JSONExtract(s, 'a', 'Int64') = 1
SETTINGS force_primary_key = 1, json_extract_use_cast_string_to_date_time_mode = 0;
SELECT 'split by regexp with a zero limit', count() FROM t_split_by_regexp_zero_limit WHERE splitByRegexp('[,;]', s, 0) = ['a', 'b', 'c']
SETTINGS force_primary_key = 1, splitby_max_substrings_includes_remaining_string = 1;
SELECT 'divide exact', count() FROM t_divide_exact WHERE divideExact(n, 2) = 2 SETTINGS force_primary_key = 1, decimal_check_overflow = 0;

SET session_timezone = 'UTC', precise_float_parsing = 1, date_time_output_format = 'simple', allow_special_bool_values_inside_variant = 0,
    input_format_null_as_default = 1, output_format_always_write_decimal_point_in_float_and_decimal = 0,
    output_format_json_quote_64bit_floats = 0;

CREATE TABLE t_parse_without_zone (s String, INDEX idx toUInt32(parseDateTime(s, '%F')) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_parse_without_zone VALUES ('2024-01-02');
CREATE TABLE t_json_extract_bool_type (s String, INDEX idx toUInt8(JSONExtract(s, 'Bool')) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_extract_bool_type VALUES ('"0.0000025499999999999999930e8"');
CREATE TABLE t_starts_with_dates (d Date32, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY (17 + startsWith([d], [ts]))
SETTINGS index_granularity = 1;
INSERT INTO t_starts_with_dates VALUES ('2024-01-01', '2023-12-31 10:00:00');
CREATE TABLE t_date_diff_days (d Date, e Date) ENGINE = MergeTree ORDER BY dateDiff('day', d, e);
INSERT INTO t_date_diff_days VALUES ('2024-01-01', '2024-01-02');
CREATE TABLE t_relative_second_explicit_zone (d Date) ENGINE = MergeTree ORDER BY toRelativeSecondNum(d, 'UTC');
INSERT INTO t_relative_second_explicit_zone VALUES ('2024-01-01');
CREATE TABLE t_sample_nested_concat (dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY cityHash64(concat([dt])) SAMPLE BY cityHash64(concat([dt])) SETTINGS index_granularity = 1;
INSERT INTO t_sample_nested_concat SELECT toDateTime(1704067200 + number * 3600, 'UTC') FROM numbers(48);
CREATE TABLE t_comparison_variant_bool (a Array(Variant(Bool, Int64)), INDEX idx (17 + equals(a, '[1]')) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_comparison_variant_bool SELECT CAST('[true]', 'Array(Variant(Bool, Int64))');
CREATE TABLE t_comparison_json_null (j JSON(a Variant(Array(UInt8), String)), INDEX idx (17 + equals(j, '{"a":[null]}')) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_comparison_json_null VALUES ('{"a":"[null]"}');
CREATE TABLE t_float_to_json (f Float64) ENGINE = MergeTree ORDER BY toJSONString(f);
INSERT INTO t_float_to_json VALUES (1);

SELECT 'parse without a zone expected', count() FROM t_parse_without_zone
WHERE toUInt32(parseDateTime(s, '%F')) = toUInt32(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati'))
SETTINGS session_timezone = 'Pacific/Kiritimati', use_skip_indexes = 0, optimize_time_filter_with_preimage = 0;
SELECT 'parse without a zone', count() FROM t_parse_without_zone
WHERE toUInt32(parseDateTime(s, '%F')) = toUInt32(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati'))
SETTINGS session_timezone = 'Pacific/Kiritimati', optimize_time_filter_with_preimage = 0;
SELECT 'json extract bool type expected', count() FROM t_json_extract_bool_type WHERE toUInt8(JSONExtract(s, 'Bool')) = 0
SETTINGS precise_float_parsing = 0, use_skip_indexes = 0;
SELECT 'json extract bool type', count() FROM t_json_extract_bool_type WHERE toUInt8(JSONExtract(s, 'Bool')) = 0
SETTINGS precise_float_parsing = 0;
SELECT 'starts with dates expected', count() FROM t_starts_with_dates WHERE 17 + startsWith([d], [ts]) = 18
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0;
SELECT 'starts with dates', count() FROM t_starts_with_dates WHERE 17 + startsWith([d], [ts]) = 18
SETTINGS session_timezone = 'Pacific/Kiritimati';
SELECT 'sample of a nested concat expected', count() FROM t_sample_nested_concat WHERE cityHash64(concat([dt])) < 9223372036854775808
SETTINGS date_time_output_format = 'unix_timestamp', use_primary_key = 0;
SELECT 'sample of a nested concat', count() FROM t_sample_nested_concat SAMPLE 0.5 SETTINGS date_time_output_format = 'unix_timestamp';
SELECT 'comparison variant bool expected', count() FROM t_comparison_variant_bool WHERE 17 + equals(a, '[1]') = 18
SETTINGS allow_special_bool_values_inside_variant = 1, use_skip_indexes = 0;
SELECT 'comparison variant bool', count() FROM t_comparison_variant_bool WHERE 17 + equals(a, '[1]') = 18
SETTINGS allow_special_bool_values_inside_variant = 1;
SELECT 'comparison json null expected', count() FROM t_comparison_json_null WHERE 17 + equals(j, '{"a":[null]}') = 18
SETTINGS input_format_null_as_default = 0, use_skip_indexes = 0;
SELECT 'comparison json null', count() FROM t_comparison_json_null WHERE 17 + equals(j, '{"a":[null]}') = 18
SETTINGS input_format_null_as_default = 0;

SELECT 'date diff in days', count() FROM t_date_diff_days WHERE dateDiff('day', d, e) = 1
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'relative second with an explicit zone', count() FROM t_relative_second_explicit_zone
WHERE toRelativeSecondNum(d, 'UTC') = toRelativeSecondNum(toDate('2024-01-01'), 'UTC')
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'float to json', count() FROM t_float_to_json WHERE toJSONString(f) = '1'
SETTINGS force_primary_key = 1, output_format_always_write_decimal_point_in_float_and_decimal = 1;

CREATE TABLE t_parse_empty_zone (s String) ENGINE = MergeTree ORDER BY toUInt32(parseDateTime(s, '%F %T', ''))
SETTINGS index_granularity = 1;
INSERT INTO t_parse_empty_zone VALUES ('2024-01-02 00:00:00');
CREATE TABLE t_age_days (d Date, e Date) ENGINE = MergeTree ORDER BY age('day', d, e) SETTINGS index_granularity = 1;
INSERT INTO t_age_days VALUES ('2024-09-08', '2024-09-09');
CREATE TABLE t_sample_conditional_concat (s String) ENGINE = MergeTree
ORDER BY cityHash64(s, if(1, concat(true), 'x')) SAMPLE BY cityHash64(s, if(1, concat(true), 'x')) SETTINGS index_granularity = 1;
INSERT INTO t_sample_conditional_concat SELECT toString(number) FROM numbers(100);
CREATE TABLE t_map_float_key_to_json (f Float64) ENGINE = MergeTree ORDER BY toJSONString(map(f, 0)) SETTINGS index_granularity = 1;
INSERT INTO t_map_float_key_to_json VALUES (1);
CREATE TABLE t_json_extract_bool_key (s String) ENGINE = MergeTree ORDER BY JSONExtractBool(s, 'a');
INSERT INTO t_json_extract_bool_key VALUES ('{"a":true}');
CREATE TABLE t_dynamic_bloom (d Dynamic, INDEX ix (d = 'x') TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1;
INSERT INTO t_dynamic_bloom VALUES ('x'), ('z');
CREATE TABLE t_variant_bloom (d Variant(String, UInt64), INDEX ix (d = 'x') TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree
ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_variant_bloom VALUES ('x'), ('z');
CREATE TABLE t_nullable_to_timezone (dt Nullable(DateTime('UTC'))) ENGINE = MergeTree ORDER BY toTimezone(dt, 'UTC')
SETTINGS allow_nullable_key = 1, index_granularity = 1;
INSERT INTO t_nullable_to_timezone VALUES (1), (2), (NULL);

SELECT 'parse with an empty zone expected', count() FROM t_parse_empty_zone
WHERE toUInt32(parseDateTime(s, '%F %T', '')) = toUInt32(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati'))
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0, optimize_time_filter_with_preimage = 0;
SELECT 'parse with an empty zone', count() FROM t_parse_empty_zone
WHERE toUInt32(parseDateTime(s, '%F %T', '')) = toUInt32(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati'))
SETTINGS session_timezone = 'Pacific/Kiritimati', optimize_time_filter_with_preimage = 0;
SELECT 'age in days expected', count() FROM t_age_days WHERE age('day', d, e) = 0
SETTINGS session_timezone = 'America/Santiago', use_primary_key = 0;
SELECT 'age in days', count() FROM t_age_days WHERE age('day', d, e) = 0 SETTINGS session_timezone = 'America/Santiago';
SELECT 'sample of a conditional concat expected', count() FROM t_sample_conditional_concat
WHERE cityHash64(s, if(1, concat(true), 'x')) < 9223372036854775808 SETTINGS bool_true_representation = 'y', use_primary_key = 0;
SELECT 'sample of a conditional concat', count() FROM t_sample_conditional_concat SAMPLE 0.5 SETTINGS bool_true_representation = 'y';
SELECT 'map float key to json expected', count() FROM t_map_float_key_to_json WHERE toJSONString(map(f, 0)) = '{"1.":0}'
SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1, output_format_json_map_as_array_of_tuples = 0,
    use_primary_key = 0;
SELECT 'map float key to json', count() FROM t_map_float_key_to_json WHERE toJSONString(map(f, 0)) = '{"1.":0}'
SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1, output_format_json_map_as_array_of_tuples = 0;

SELECT 'json extract bool key', count() FROM t_json_extract_bool_key WHERE JSONExtractBool(s, 'a') = 1
SETTINGS force_primary_key = 1, precise_float_parsing = 1;
SELECT 'dynamic bloom filter', count() FROM t_dynamic_bloom WHERE d = 'x'
SETTINGS force_data_skipping_indices = 'ix', session_timezone = 'Pacific/Kiritimati';
SELECT 'variant bloom filter', count() FROM t_variant_bloom WHERE d = 'x'
SETTINGS force_data_skipping_indices = 'ix', session_timezone = 'Pacific/Kiritimati';
SELECT 'nullable to timezone', count() FROM t_nullable_to_timezone WHERE toTimezone(dt, 'UTC') = toDateTime(1, 'UTC')
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';

CREATE TABLE t_tuple_cast_to_json (f Float64) ENGINE = MergeTree ORDER BY JSONHas(CAST(CAST(tuple(f), 'Tuple(a Float64)') AS JSON), 'a');
INSERT INTO t_tuple_cast_to_json VALUES (1);
CREATE TABLE t_split_negative_limit (s String) ENGINE = MergeTree ORDER BY splitByChar(',', s, -1) SETTINGS index_granularity = 1;
INSERT INTO t_split_negative_limit VALUES ('a,b'), ('x,z');
CREATE TABLE t_function_by_name (n UInt64, b Bool) ENGINE = MergeTree
ORDER BY cityHash64(n, arrayMap(toString, [b])[1]) SAMPLE BY cityHash64(n, arrayMap(toString, [b])[1]) SETTINGS index_granularity = 1;
INSERT INTO t_function_by_name SELECT number, true FROM numbers(100);
CREATE TABLE t_date_equals_utc (d Date, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY toUInt64(d = dt) SETTINGS index_granularity = 1;
INSERT INTO t_date_equals_utc VALUES ('2024-01-01', '2024-01-01 00:00:00'), ('2024-01-01', '2024-01-01 01:00:00');
CREATE TABLE t_date32_equals_utc (d Date32, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY toUInt64(d = dt) SETTINGS index_granularity = 1;
INSERT INTO t_date32_equals_utc VALUES ('2024-01-01', '2024-01-01 00:00:00'), ('2024-01-01', '2023-12-31 10:00:00');
CREATE TABLE t_enums_equal (a Enum8('x' = 1, 'y' = 2), b Enum8('x' = 1, 'y' = 2)) ENGINE = MergeTree ORDER BY toUInt8(a = b);
INSERT INTO t_enums_equal VALUES ('x', 'x');

SELECT 'tuple cast to json', count() FROM t_tuple_cast_to_json WHERE JSONHas(CAST(CAST(tuple(f), 'Tuple(a Float64)') AS JSON), 'a') = 1
SETTINGS force_primary_key = 1, output_format_float_precision = 4;
SELECT 'split with a negative limit', count() FROM t_split_negative_limit WHERE splitByChar(',', s, -1) = ['a', 'b']
SETTINGS force_primary_key = 1, splitby_max_substrings_includes_remaining_string = 1;
SELECT 'function by name expected', count() FROM t_function_by_name WHERE cityHash64(n, arrayMap(toString, [b])[1]) < 9223372036854775808
SETTINGS bool_true_representation = 'yes', use_primary_key = 0;
SELECT 'function by name', count() FROM t_function_by_name SAMPLE 0.5 SETTINGS bool_true_representation = 'yes';
SELECT 'date equals utc', count() FROM t_date_equals_utc WHERE toUInt64(d = dt) = 1
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'date32 equals utc expected', count() FROM t_date32_equals_utc WHERE toUInt64(d = dt) = 1
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0;
SELECT 'date32 equals utc', count() FROM t_date32_equals_utc WHERE toUInt64(d = dt) = 1 SETTINGS session_timezone = 'Pacific/Kiritimati';
SELECT 'enums equal', count() FROM t_enums_equal WHERE toUInt8(a = b) = 1
SETTINGS force_primary_key = 1, validate_enum_literals_in_operators = 1;

SET input_format_json_infer_array_of_dynamic_from_array_of_different_types = 1;
CREATE TABLE t_json_mixed_array (j JSON, INDEX i (17 + equals(j, '{"x":[1.5,"y"]}')) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_mixed_array VALUES ('{"x":[1.5,"y"]}');
CREATE TABLE t_case_date32_when (dt DateTime64(0, 'UTC')) ENGINE = MergeTree
ORDER BY caseWithExpression(dt, toDate32('2024-01-01'), 0, toDateTime(1706745600, 'UTC'), 1, 128)
SAMPLE BY caseWithExpression(dt, toDate32('2024-01-01'), 0, toDateTime(1706745600, 'UTC'), 1, 128) SETTINGS index_granularity = 1;
INSERT INTO t_case_date32_when SELECT toDateTime64(1704016800, 0, 'UTC');
CREATE TABLE t_times_equal (a DateTime('UTC'), b DateTime('UTC')) ENGINE = MergeTree ORDER BY (17 + equals(a, b));
INSERT INTO t_times_equal VALUES (100, 100), (100, 200);
CREATE TABLE t_date_diff_low_cardinality (d LowCardinality(Date), e Date) ENGINE = MergeTree ORDER BY dateDiff('day', d, e)
SETTINGS allow_suspicious_low_cardinality_types = 1;
INSERT INTO t_date_diff_low_cardinality VALUES ('2024-01-01', '2024-01-02');
CREATE TABLE t_unnamed_tuple_to_json (x Tuple(UInt8, UInt8)) ENGINE = MergeTree ORDER BY toJSONString(x);
INSERT INTO t_unnamed_tuple_to_json VALUES ((1, 2));
CREATE TABLE t_tuple_cast_json_and_string (x Tuple(a UInt8), a Array(Float64)) ENGINE = MergeTree
ORDER BY tupleElement(CAST(tuple(x, a), 'Tuple(JSON, String)'), 2);
INSERT INTO t_tuple_cast_json_and_string SELECT CAST(tuple(1), 'Tuple(a UInt8)'), [1.234567] SETTINGS output_format_float_precision = 0;
CREATE TABLE t_scaled_times (a DateTime64(0, 'UTC'), b DateTime64(9, 'UTC'), INDEX i toUInt64(a < b) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_scaled_times VALUES ('2280-01-01 00:00:00', '2000-01-01 00:00:00');
CREATE TABLE t_unix_timestamp_of_date (d Date) ENGINE = MergeTree ORDER BY toUnixTimestamp(d);
INSERT INTO t_unix_timestamp_of_date VALUES ('2024-01-01');
CREATE TABLE t_string_to_json (s String) ENGINE = MergeTree ORDER BY toJSONString(s);
INSERT INTO t_string_to_json VALUES ('a');
CREATE TABLE t_midpoint_decimals (d Decimal32(2), e Decimal32(2)) ENGINE = MergeTree ORDER BY midpoint(d, e);
INSERT INTO t_midpoint_decimals VALUES (1, 1), (2, 2);

SELECT 'json mixed array expected', count() FROM t_json_mixed_array WHERE 17 + equals(j, '{"x":[1.5,"y"]}') = 17
SETTINGS input_format_json_infer_array_of_dynamic_from_array_of_different_types = 0, use_skip_indexes = 0;
SELECT 'json mixed array', count() FROM t_json_mixed_array WHERE 17 + equals(j, '{"x":[1.5,"y"]}') = 17
SETTINGS input_format_json_infer_array_of_dynamic_from_array_of_different_types = 0;
SELECT 'case date32 when expected', count() FROM t_case_date32_when
WHERE caseWithExpression(dt, toDate32('2024-01-01'), 0, toDateTime(1706745600, 'UTC'), 1, 128) < 128
SETTINGS session_timezone = 'Pacific/Kiritimati', use_primary_key = 0;
SELECT 'case date32 when', count() FROM t_case_date32_when SAMPLE 1/2 SETTINGS session_timezone = 'Pacific/Kiritimati';
SELECT 'tuple cast json and string expected', count() FROM t_tuple_cast_json_and_string
WHERE tupleElement(CAST(tuple(x, a), 'Tuple(JSON, String)'), 2) = '[1.2346]' SETTINGS output_format_float_precision = 4, use_primary_key = 0;
SELECT 'tuple cast json and string', count() FROM t_tuple_cast_json_and_string
WHERE tupleElement(CAST(tuple(x, a), 'Tuple(JSON, String)'), 2) = '[1.2346]' SETTINGS output_format_float_precision = 4;
SELECT 'scaled times expected', count() FROM t_scaled_times WHERE toUInt64(a < b) = 1 SETTINGS decimal_check_overflow = 0, use_skip_indexes = 0;
SELECT 'scaled times', count() FROM t_scaled_times WHERE toUInt64(a < b) = 1 SETTINGS decimal_check_overflow = 0;

SELECT 'times equal', count() FROM t_times_equal WHERE 17 + equals(a, b) = 18
SETTINGS date_time_overflow_behavior = 'saturate', force_primary_key = 1;
SELECT 'date diff low cardinality', count() FROM t_date_diff_low_cardinality WHERE dateDiff('day', d, e) = 1
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'unnamed tuple to json', count() FROM t_unnamed_tuple_to_json WHERE toJSONString(x) = '[1,2]'
SETTINGS output_format_json_named_tuples_as_objects = 0, force_primary_key = 1;
SELECT 'unix timestamp of date', count() FROM t_unix_timestamp_of_date WHERE toUnixTimestamp(d) = 1704067200
SETTINGS session_timezone = 'Pacific/Kiritimati', force_primary_key = 1;
SELECT 'string to json', count() FROM t_string_to_json WHERE toJSONString(s) = '"a"' SETTINGS force_primary_key = 1, output_format_json_validate_utf8 = 1;
SELECT 'midpoint decimals', count() FROM t_midpoint_decimals WHERE midpoint(d, e) = 1 SETTINGS decimal_check_overflow = 0, force_primary_key = 1;

CREATE TABLE t_array_remove_dates (a Array(Date32), dt DateTime('UTC'), INDEX ix length(arrayRemove(a, dt)) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_array_remove_dates VALUES (['2024-01-01'], '2023-12-31 10:00:00');
CREATE TABLE t_json_string_path (s String) ENGINE = MergeTree ORDER BY hex(getSubcolumn(CAST(s, 'JSON(a String)'), 'a'))
SETTINGS index_granularity = 1;
INSERT INTO t_json_string_path VALUES ('{"a":{"v":"/"}}');
CREATE TABLE t_to_date_of_uint16 (n UInt16) ENGINE = MergeTree ORDER BY toDate(n);
INSERT INTO t_to_date_of_uint16 VALUES (1), (2);
CREATE TABLE t_lambda_arithmetic (s UInt64) ENGINE = MergeTree ORDER BY arraySum(arrayMap(x -> (x + 3467) * (x + 6859) + (x + 3277), [s]));
INSERT INTO t_lambda_arithmetic VALUES (1), (2);
CREATE TABLE t_map_uint64_key_to_json (m Map(UInt64, UInt8)) ENGINE = MergeTree ORDER BY toJSONString(m) SETTINGS index_granularity = 1;
INSERT INTO t_map_uint64_key_to_json VALUES ({5:1});
CREATE TABLE t_cast_to_enum (s String) ENGINE = MergeTree ORDER BY CAST(s, 'Enum8(\'a\' = 1, \'b\' = 2)');
INSERT INTO t_cast_to_enum VALUES ('a');
CREATE TABLE t_date_trunc_of_time (d DateTime('UTC')) ENGINE = MergeTree ORDER BY dateTrunc('hour', d);
INSERT INTO t_date_trunc_of_time VALUES ('2024-01-01 01:30:00');

SELECT 'array remove dates expected', count() FROM t_array_remove_dates WHERE length(arrayRemove(a, dt)) = 0
SETTINGS session_timezone = 'Pacific/Kiritimati', use_skip_indexes = 0;
SELECT 'array remove dates', count() FROM t_array_remove_dates WHERE length(arrayRemove(a, dt)) = 0 SETTINGS session_timezone = 'Pacific/Kiritimati';
SELECT 'json string path expected', count() FROM t_json_string_path
WHERE hex(getSubcolumn(CAST(s, 'JSON(a String)'), 'a')) = '7B2276223A222F227D' SETTINGS output_format_json_escape_forward_slashes = 0, use_primary_key = 0;
SELECT 'json string path', count() FROM t_json_string_path
WHERE hex(getSubcolumn(CAST(s, 'JSON(a String)'), 'a')) = '7B2276223A222F227D' SETTINGS output_format_json_escape_forward_slashes = 0;

SELECT 'to date of uint16', count() FROM t_to_date_of_uint16 WHERE toDate(n) = toDate('1970-01-02')
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
-- A compiled lambda in the query does not match the key, with or without a changed setting.
SELECT 'lambda arithmetic', count() FROM t_lambda_arithmetic WHERE arraySum(arrayMap(x -> (x + 3467) * (x + 6859) + (x + 3277), [s])) = 23793758
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati', compile_expressions = 0;
SELECT 'map uint64 key to json', count() FROM t_map_uint64_key_to_json WHERE toJSONString(m) = '{"5":1}'
SETTINGS force_primary_key = 1, output_format_json_quote_64bit_integers = 1;
SELECT 'cast to enum', count() FROM t_cast_to_enum WHERE CAST(s, 'Enum8(\'a\' = 1, \'b\' = 2)') = 'a'
SETTINGS force_primary_key = 1, input_format_tsv_enum_as_number = 1;
SELECT 'date trunc of time', count() FROM t_date_trunc_of_time WHERE dateTrunc('hour', d) = toDateTime('2024-01-01 01:00:00', 'UTC')
SETTINGS force_primary_key = 1, function_date_trunc_return_type_behavior = 1;

DROP TABLE t_concat_one_argument;
DROP TABLE t_tuple_to_json_parser;
DROP TABLE t_tuple_to_json_time;
DROP TABLE t_aggregate_bool;
DROP TABLE t_map_tuple_key;
DROP TABLE t_week_of_text;
DROP TABLE t_conditional_with_invalid_branch;
DROP TABLE t_folded_float_array;
DROP TABLE t_parse_explicit_zone;
DROP TABLE t_date_diff_explicit_zone;
DROP TABLE t_tuple_of_expression;
DROP TABLE t_unix_timestamp_explicit_zone;
DROP TABLE t_point_in_polygon;
DROP TABLE t_json_comparison;
DROP TABLE t_json_bool;
DROP TABLE t_json_int;
DROP TABLE t_map_as_tuples;
DROP TABLE t_folded_conditional_key;
DROP TABLE t_json_comparison_parser;
DROP TABLE t_json_comparison_duplicates;
DROP TABLE t_sample_folded_conditional;
DROP TABLE t_fixed_string_to_string;
DROP TABLE t_float_to_string;
DROP TABLE t_map_as_object;
DROP TABLE t_format_query_from_json;
DROP TABLE t_json_int_date_time_mode;
DROP TABLE t_split_by_regexp_zero_limit;
DROP TABLE t_divide_exact;
DROP TABLE t_parse_without_zone;
DROP TABLE t_json_extract_bool_type;
DROP TABLE t_starts_with_dates;
DROP TABLE t_date_diff_days;
DROP TABLE t_relative_second_explicit_zone;
DROP TABLE t_sample_nested_concat;
DROP TABLE t_comparison_variant_bool;
DROP TABLE t_comparison_json_null;
DROP TABLE t_float_to_json;
DROP TABLE t_parse_empty_zone;
DROP TABLE t_age_days;
DROP TABLE t_sample_conditional_concat;
DROP TABLE t_map_float_key_to_json;
DROP TABLE t_json_extract_bool_key;
DROP TABLE t_dynamic_bloom;
DROP TABLE t_variant_bloom;
DROP TABLE t_nullable_to_timezone;
DROP TABLE t_tuple_cast_to_json;
DROP TABLE t_split_negative_limit;
DROP TABLE t_function_by_name;
DROP TABLE t_date_equals_utc;
DROP TABLE t_date32_equals_utc;
DROP TABLE t_enums_equal;
DROP TABLE t_json_mixed_array;
DROP TABLE t_case_date32_when;
DROP TABLE t_times_equal;
DROP TABLE t_date_diff_low_cardinality;
DROP TABLE t_unnamed_tuple_to_json;
DROP TABLE t_tuple_cast_json_and_string;
DROP TABLE t_scaled_times;
DROP TABLE t_unix_timestamp_of_date;
DROP TABLE t_string_to_json;
DROP TABLE t_midpoint_decimals;
DROP TABLE t_array_remove_dates;
DROP TABLE t_json_string_path;
DROP TABLE t_to_date_of_uint16;
DROP TABLE t_lambda_arithmetic;
DROP TABLE t_map_uint64_key_to_json;
DROP TABLE t_cast_to_enum;
DROP TABLE t_date_trunc_of_time;
