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
