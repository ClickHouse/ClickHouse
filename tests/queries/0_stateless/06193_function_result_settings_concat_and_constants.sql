-- A key or index on a function whose result depends on a setting the query changes is not used, so the query finds the same rows
-- as a full scan. A key on a function that a changed setting does not affect stays usable.

SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_json_int;
DROP TABLE IF EXISTS t_array_concat;
DROP TABLE IF EXISTS t_array_push;
DROP TABLE IF EXISTS t_map_concat;
DROP TABLE IF EXISTS t_to_timezone_empty;
DROP TABLE IF EXISTS t_concat_time;
DROP TABLE IF EXISTS t_concat_separator_time;
DROP TABLE IF EXISTS t_format_time;
DROP TABLE IF EXISTS t_utc_timestamp_fixed_zone;
DROP TABLE IF EXISTS t_split_zero_limit;
DROP TABLE IF EXISTS t_json_raw;
DROP TABLE IF EXISTS t_cast_text_number;
DROP TABLE IF EXISTS t_json_string_array;

SET session_timezone = 'UTC', precise_float_parsing = 1;

CREATE TABLE t_json_int (s String, INDEX idx JSONExtractInt(s) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_json_int VALUES ('"0.125014e6"'), ('"0.125015e6"');

CREATE TABLE t_array_concat (d Date32, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY toUnixTimestamp(arrayConcat([d], [ts])[1])
SETTINGS index_granularity = 1;
INSERT INTO t_array_concat SELECT toDate32('2024-01-01') + number, toDateTime('2024-03-01', 'UTC') FROM numbers(48);

CREATE TABLE t_array_push (d Date32, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY toUnixTimestamp(arrayPushBack([d], ts)[1])
SETTINGS index_granularity = 1;
INSERT INTO t_array_push SELECT toDate32('2024-01-01') + number, toDateTime('2024-03-01', 'UTC') FROM numbers(48);

CREATE TABLE t_map_concat (d Date32, ts DateTime('UTC'))
ENGINE = MergeTree ORDER BY toUnixTimestamp(mapConcat(map(1, d), map(2, ts))[1]) SETTINGS index_granularity = 1;
INSERT INTO t_map_concat SELECT toDate32('2024-01-01') + number, toDateTime('2024-03-01', 'UTC') FROM numbers(48);

CREATE TABLE t_to_timezone_empty (dt DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(toTimezone(dt, ''))
SETTINGS index_granularity = 1;
INSERT INTO t_to_timezone_empty VALUES (1704070800), (1704157200);

CREATE TABLE t_concat_time (dt DateTime) ENGINE = MergeTree ORDER BY concat('T=', dt) SETTINGS index_granularity = 1;
INSERT INTO t_concat_time VALUES (1704070800), (1704157200);

CREATE TABLE t_concat_separator_time (dt DateTime) ENGINE = MergeTree ORDER BY concatWithSeparator('=', 'T', dt)
SETTINGS index_granularity = 1;
INSERT INTO t_concat_separator_time VALUES (1704070800), (1704157200);

CREATE TABLE t_format_time (dt DateTime) ENGINE = MergeTree ORDER BY format('T={}', dt) SETTINGS index_granularity = 1;
INSERT INTO t_format_time VALUES (1704070800), (1704157200);

SET session_timezone = '';

CREATE TABLE t_utc_timestamp_fixed_zone (dt DateTime) ENGINE = MergeTree ORDER BY toUnixTimestamp(toUTCTimestamp(dt, 'Asia/Tokyo'));
INSERT INTO t_utc_timestamp_fixed_zone SELECT toDateTime(1704099600);

CREATE TABLE t_split_zero_limit (s String) ENGINE = MergeTree ORDER BY splitByChar(',', s, 0);
INSERT INTO t_split_zero_limit VALUES ('a,b'), ('c,d');

CREATE TABLE t_json_raw (j JSON(a String)) ENGINE = MergeTree ORDER BY JSONExtractRaw(j, 'a') SETTINGS index_granularity = 1;
INSERT INTO t_json_raw VALUES ('{"a":"a/b"}');

CREATE TABLE t_cast_text_number (s String) ENGINE = MergeTree ORDER BY CAST(s AS UInt64) SETTINGS index_granularity = 1;
INSERT INTO t_cast_text_number VALUES ('1'), ('2');

CREATE TABLE t_json_string_array (x UInt8) ENGINE = MergeTree ORDER BY toJSONString([x]) SETTINGS index_granularity = 1;
INSERT INTO t_json_string_array VALUES (1), (2);

SELECT 'json int expected', count() FROM t_json_int WHERE JSONExtractInt(s) = 125013 SETTINGS precise_float_parsing = 0, use_skip_indexes = 0;
SELECT 'json int', count() FROM t_json_int WHERE JSONExtractInt(s) = 125013 SETTINGS precise_float_parsing = 0;

SET session_timezone = 'Pacific/Kiritimati';
SELECT 'array concat expected', count() FROM t_array_concat WHERE toUnixTimestamp(arrayConcat([d], [ts])[1]) = 1704016800
SETTINGS use_primary_key = 0;
SELECT 'array concat', count() FROM t_array_concat WHERE toUnixTimestamp(arrayConcat([d], [ts])[1]) = 1704016800;
SELECT 'array push expected', count() FROM t_array_push WHERE toUnixTimestamp(arrayPushBack([d], ts)[1]) = 1704016800
SETTINGS use_primary_key = 0;
SELECT 'array push', count() FROM t_array_push WHERE toUnixTimestamp(arrayPushBack([d], ts)[1]) = 1704016800;
SELECT 'map concat expected', count() FROM t_map_concat WHERE toUnixTimestamp(mapConcat(map(1, d), map(2, ts))[1]) = 1704016800
SETTINGS use_primary_key = 0;
SELECT 'map concat', count() FROM t_map_concat WHERE toUnixTimestamp(mapConcat(map(1, d), map(2, ts))[1]) = 1704016800;

SET session_timezone = 'America/Los_Angeles';
SELECT 'to timezone empty expected', count() FROM t_to_timezone_empty WHERE toDate(toTimezone(dt, '')) = toDate('2023-12-31')
SETTINGS use_primary_key = 0;
SELECT 'to timezone empty', count() FROM t_to_timezone_empty WHERE toDate(toTimezone(dt, '')) = toDate('2023-12-31');
SELECT 'concat time expected', count() FROM t_concat_time WHERE concat('T=', dt) = 'T=2023-12-31 17:00:00' SETTINGS use_primary_key = 0;
SELECT 'concat time', count() FROM t_concat_time WHERE concat('T=', dt) = 'T=2023-12-31 17:00:00';
SELECT 'concat with separator expected', count() FROM t_concat_separator_time
WHERE concatWithSeparator('=', 'T', dt) = 'T=2023-12-31 17:00:00' SETTINGS use_primary_key = 0;
SELECT 'concat with separator', count() FROM t_concat_separator_time WHERE concatWithSeparator('=', 'T', dt) = 'T=2023-12-31 17:00:00';
SELECT 'format expected', count() FROM t_format_time WHERE format('T={}', dt) = 'T=2023-12-31 17:00:00' SETTINGS use_primary_key = 0;
SELECT 'format', count() FROM t_format_time WHERE format('T={}', dt) = 'T=2023-12-31 17:00:00';

SELECT 'utc timestamp of a fixed zone', count() FROM t_utc_timestamp_fixed_zone
WHERE toUnixTimestamp(toUTCTimestamp(dt, 'Asia/Tokyo')) = 1704067200 SETTINGS force_primary_key = 1;
SET session_timezone = '';
SELECT 'split with a zero limit', count() FROM t_split_zero_limit WHERE splitByChar(',', s, 0) = ['a', 'b']
SETTINGS force_primary_key = 1, splitby_max_substrings_includes_remaining_string = 1;
SELECT 'json raw', count() FROM t_json_raw WHERE JSONExtractRaw(j, 'a') = '"a/b"'
SETTINGS force_primary_key = 1, output_format_json_escape_forward_slashes = 0;
SELECT 'cast text to number', count() FROM t_cast_text_number WHERE CAST(s AS UInt64) = 1
SETTINGS force_primary_key = 1, input_format_null_as_default = 0;
SELECT 'json string of an array', count() FROM t_json_string_array WHERE toJSONString([x]) = '[1]'
SETTINGS force_primary_key = 1, output_format_json_pretty_print = 1;

DROP TABLE t_json_int;
DROP TABLE t_array_concat;
DROP TABLE t_array_push;
DROP TABLE t_map_concat;
DROP TABLE t_to_timezone_empty;
DROP TABLE t_concat_time;
DROP TABLE t_concat_separator_time;
DROP TABLE t_format_time;
DROP TABLE t_utc_timestamp_fixed_zone;
DROP TABLE t_split_zero_limit;
DROP TABLE t_json_raw;
DROP TABLE t_cast_text_number;
DROP TABLE t_json_string_array;

-- Adding an element to an array and writing the arguments as text produce different index values.
CREATE TABLE t_concat_element (n UInt64, INDEX idx toString(concat([n], 2)) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_concat_element VALUES (1), (2);
SELECT 'concat with an element', count() FROM t_concat_element WHERE toString(concat([n], 2)) = '[1]2'
SETTINGS function_concat_appends_elements_to_arrays_and_tuples = 0, analyze_index_match_key_by_structure = 0;
DROP TABLE t_concat_element;

-- A single array is always written by `toString`, and the outer `concat` always joins strings.
CREATE TABLE t_concat_string (n UInt64) ENGINE = MergeTree ORDER BY concat('x', concat([n]));
INSERT INTO t_concat_string VALUES (1), (2);
SELECT 'concat without an element', count() FROM t_concat_string WHERE concat('x', concat([n])) = 'x[1]'
SETTINGS function_concat_appends_elements_to_arrays_and_tuples = 0, force_primary_key = 1;
DROP TABLE t_concat_string;
