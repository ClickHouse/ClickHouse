-- The values stored with a table (sorting key, skip index) were computed with the time zone of the table, so a session that
-- changes `session_timezone` must not use those that depend on it. Each case compares a full scan with the query that may use
-- the key; the full scan runs first, so the query condition cache cannot give it the granules the key selected.

DROP TABLE IF EXISTS t_time_zone;
DROP TABLE IF EXISTS t_array_time_zone;
DROP TABLE IF EXISTS t_date_to_time;
DROP TABLE IF EXISTS t_dynamic_time;
DROP TABLE IF EXISTS t_time_as_text;
DROP TABLE IF EXISTS t_time_as_text_index;
DROP TABLE IF EXISTS t_json_inferred_time;
DROP TABLE IF EXISTS t_time_array_text;
DROP TABLE IF EXISTS t_split_ranges;
DROP TABLE IF EXISTS t_json_string_time;
DROP TABLE IF EXISTS t_format_row_time;
DROP TABLE IF EXISTS t_two_lambdas;
DROP TABLE IF EXISTS t_json_all_values;
DROP TABLE IF EXISTS t_from_unix;
DROP TABLE IF EXISTS t_from_unix_joda;
DROP TABLE IF EXISTS t_date_trunc;
DROP TABLE IF EXISTS t_start_of_day;
DROP TABLE IF EXISTS t_date_plus_time;
DROP TABLE IF EXISTS t_number_to_date;
DROP TABLE IF EXISTS t_time_of_day;
DROP TABLE IF EXISTS t_add_hours;
DROP TABLE IF EXISTS t_joda_date;
DROP TABLE IF EXISTS t_change_hour;
DROP TABLE IF EXISTS t_make_date_time;
DROP TABLE IF EXISTS t_relative_seconds;
DROP TABLE IF EXISTS t_date_diff;
DROP TABLE IF EXISTS t_date_equals_time;
DROP TABLE IF EXISTS t_has_date;
DROP TABLE IF EXISTS t_not_distinct_date;
DROP TABLE IF EXISTS t_date_of_time;
DROP TABLE IF EXISTS t_explicit_time_zone;

CREATE TABLE t_time_zone (s String) ENGINE = MergeTree ORDER BY toDateTime(s) SETTINGS index_granularity = 1;
INSERT INTO t_time_zone SELECT toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600) FROM numbers(48);
CREATE TABLE t_array_time_zone (a Array(String)) ENGINE = MergeTree ORDER BY CAST(a AS Array(DateTime)) SETTINGS index_granularity = 1;
INSERT INTO t_array_time_zone SELECT [toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600)] FROM numbers(48);
-- A `Date` has no time zone of its own: as a `DateTime` it is midnight in the time zone of the result.
CREATE TABLE t_date_to_time (d Date) ENGINE = MergeTree ORDER BY toDateTime(d) SETTINGS index_granularity = 1;
INSERT INTO t_date_to_time SELECT toDate('2024-01-01') + number FROM numbers(10);
-- A `Dynamic` value holds text at runtime.
CREATE TABLE t_dynamic_time (d Dynamic) ENGINE = MergeTree ORDER BY toDateTime(d) SETTINGS index_granularity = 1;
INSERT INTO t_dynamic_time SELECT CAST(toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600) AS Dynamic) FROM numbers(48);
-- A `DateTime` without a time zone is written as text in the time zone of the session.
CREATE TABLE t_time_array_text (dt DateTime) ENGINE = MergeTree ORDER BY toString([dt]) SETTINGS index_granularity = 1;
INSERT INTO t_time_array_text SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
CREATE TABLE t_split_ranges (dt DateTime) ENGINE = MergeTree ORDER BY toString([dt]) SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_split_ranges;
INSERT INTO t_split_ranges SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24) SETTINGS session_timezone = 'UTC';
INSERT INTO t_split_ranges SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24) SETTINGS session_timezone = 'UTC';
CREATE TABLE t_json_string_time (dt DateTime) ENGINE = MergeTree ORDER BY toJSONString(dt) SETTINGS index_granularity = 1;
INSERT INTO t_json_string_time SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
CREATE TABLE t_format_row_time (dt DateTime) ENGINE = MergeTree ORDER BY formatRowNoNewline('TSV', dt) SETTINGS index_granularity = 1;
INSERT INTO t_format_row_time SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
-- The two lambdas have the same text, but only the second one writes a time as text.
CREATE TABLE t_two_lambdas (n UInt32, dt DateTime) ENGINE = MergeTree
    ORDER BY (arrayMap(x -> toString(x), [n])[1], arrayMap(x -> toString(x), [[dt]])[1]) SETTINGS index_granularity = 1;
INSERT INTO t_two_lambdas SELECT 0, toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24) SETTINGS session_timezone = 'UTC';
CREATE TABLE t_json_all_values (j JSON(a DateTime)) ENGINE = MergeTree ORDER BY JSONAllValues(j) SETTINGS index_granularity = 1;
INSERT INTO t_json_all_values SELECT CAST(concat('{"a":"', toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600, 'UTC'), '"}') AS JSON(a DateTime))
FROM numbers(24) SETTINGS session_timezone = 'UTC';
CREATE TABLE t_from_unix (n UInt32) ENGINE = MergeTree ORDER BY fromUnixTimestamp(n, '%F %T') SETTINGS index_granularity = 1;
INSERT INTO t_from_unix SELECT 1704067200 + number * 3600 FROM numbers(24) SETTINGS session_timezone = 'UTC';
CREATE TABLE t_from_unix_joda (n UInt32) ENGINE = MergeTree ORDER BY fromUnixTimestampInJodaSyntax(n, 'yyyy-MM-dd HH:mm:ss') SETTINGS index_granularity = 1;
INSERT INTO t_from_unix_joda SELECT 1704067200 + number * 3600 FROM numbers(24) SETTINGS session_timezone = 'UTC';
-- A `Date` rounded to a time, or plus a `Time`, is a time in the time zone of the session.
CREATE TABLE t_date_trunc (d Date) ENGINE = MergeTree ORDER BY dateTrunc('day', d) SETTINGS index_granularity = 1;
INSERT INTO t_date_trunc SELECT toDate('2024-01-01') + number FROM numbers(10) SETTINGS session_timezone = 'UTC';
CREATE TABLE t_start_of_day (d Date) ENGINE = MergeTree ORDER BY toStartOfDay(d) SETTINGS index_granularity = 1;
INSERT INTO t_start_of_day SELECT toDate('2024-01-01') + number FROM numbers(10);
CREATE TABLE t_date_plus_time (d Date, tm Time) ENGINE = MergeTree ORDER BY plus(d, tm) SETTINGS index_granularity = 1;
INSERT INTO t_date_plus_time SELECT toDate('2024-01-01') + number, CAST('00:00:00', 'Time') FROM numbers(10);
-- A number becomes a `Date` as a Unix timestamp, and a time becomes a `Time`, in the time zone of the session.
CREATE TABLE t_number_to_date (n UInt32) ENGINE = MergeTree ORDER BY toDate(n) SETTINGS index_granularity = 1;
INSERT INTO t_number_to_date SELECT 1704067200 + number * 3600 FROM numbers(48);
CREATE TABLE t_time_of_day (dt DateTime) ENGINE = MergeTree ORDER BY toTime(dt) SETTINGS index_granularity = 1;
INSERT INTO t_time_of_day SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
CREATE TABLE t_add_hours (d Date) ENGINE = MergeTree ORDER BY addHours(d, 1) SETTINGS index_granularity = 1;
INSERT INTO t_add_hours SELECT toDate('2024-01-01') + number FROM numbers(10);
-- A `Date` is formatted in the time zone of the session, also with a time zone argument.
CREATE TABLE t_joda_date (d Date) ENGINE = MergeTree ORDER BY formatDateTimeInJodaSyntax(d, 'zzzz', 'UTC') SETTINGS index_granularity = 1;
INSERT INTO t_joda_date SELECT toDate('2024-01-01') + number FROM numbers(4);
CREATE TABLE t_change_hour (d Date) ENGINE = MergeTree ORDER BY changeHour(d, 5) SETTINGS index_granularity = 1;
INSERT INTO t_change_hour SELECT toDate('2024-01-01') + number FROM numbers(10);
CREATE TABLE t_make_date_time (y UInt16, mo UInt8, d UInt8, h UInt8, mi UInt8, s UInt8) ENGINE = MergeTree
    ORDER BY makeDateTime(y, mo, d, h, mi, s) SETTINGS index_granularity = 1;
INSERT INTO t_make_date_time SELECT 2024, 1, 1, number, 0, 0 FROM numbers(24);
-- A `Date` is the midnight of the session, also compared with a time with another time zone.
CREATE TABLE t_relative_seconds (d Date, INDEX idx toRelativeSecondNum(d) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_relative_seconds VALUES ('2024-01-02');
CREATE TABLE t_date_diff (d Date, dt DateTime('UTC'), INDEX idx dateDiff('hour', d, dt) TYPE minmax GRANULARITY 1) ENGINE = MergeTree
    ORDER BY tuple();
INSERT INTO t_date_diff VALUES ('2024-01-02', '2024-01-03 00:00:00');
CREATE TABLE t_date_equals_time (d Date32, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY (17 + equals(d, dt)) SETTINGS index_granularity = 1;
INSERT INTO t_date_equals_time SELECT toDate32('2024-01-01'), toDateTime('2023-12-31 10:00:00', 'UTC') FROM numbers(10);
CREATE TABLE t_has_date (a Array(Date32), dt DateTime('UTC')) ENGINE = MergeTree ORDER BY (17 + has(a, dt)) SETTINGS index_granularity = 1;
INSERT INTO t_has_date SELECT [toDate32('2024-01-01')], toDateTime('2023-12-31 10:00:00', 'UTC') FROM numbers(10);
CREATE TABLE t_not_distinct_date (d Date32, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY (17 + isNotDistinctFrom(d, dt))
    SETTINGS index_granularity = 1;
INSERT INTO t_not_distinct_date SELECT toDate32('2024-01-01'), toDateTime('2023-12-31 10:00:00', 'UTC') FROM numbers(10);
-- The time zone of a `DateTime64` column is part of its type, and an explicit time zone does not depend on the session.
CREATE TABLE t_date_of_time (ts DateTime64(3)) ENGINE = MergeTree ORDER BY toDate(ts) SETTINGS index_granularity = 1;
INSERT INTO t_date_of_time SELECT toDateTime64('2024-01-01 00:00:00', 3) + number * 86400 FROM numbers(10);
CREATE TABLE t_explicit_time_zone (s String) ENGINE = MergeTree ORDER BY toDateTime(s, 'UTC') SETTINGS index_granularity = 1;
INSERT INTO t_explicit_time_zone SELECT toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600) FROM numbers(48);

-- `DateLUT` reads the time zone of the query even when `MergeTree` builds the expression with the global context.
SET session_timezone = 'Asia/Kolkata';
CREATE TABLE t_time_as_text (n UInt32) ENGINE = MergeTree ORDER BY toString(toDateTime(n)) SETTINGS index_granularity = 1;
INSERT INTO t_time_as_text SELECT toUnixTimestamp(toDateTime('2024-01-01 00:00:00', 'UTC')) + number * 3600 FROM numbers(48);
CREATE TABLE t_time_as_text_index (n UInt32, INDEX idx toString(toDateTime(n)) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY n
    SETTINGS index_granularity = 1;
INSERT INTO t_time_as_text_index SELECT * FROM t_time_as_text;
SELECT 'same time zone key', count() FROM t_time_as_text WHERE toString(toDateTime(n)) = '2024-01-01 05:30:00' SETTINGS force_primary_key = 1;
SELECT 'same time zone index', count() FROM t_time_as_text_index WHERE toString(toDateTime(n)) = '2024-01-01 05:30:00'
SETTINGS force_data_skipping_indices = 'idx';
-- `CAST(s AS JSON)` infers timestamps in the time zone of the captured format settings.
SET session_timezone = 'Pacific/Kiritimati';
CREATE TABLE t_json_inferred_time (s String) ENGINE = MergeTree
    ORDER BY assumeNotNull(toUInt32(dynamicElement(getSubcolumn(CAST(s AS JSON), 'a'), 'DateTime'))) SETTINGS index_granularity = 1;
INSERT INTO t_json_inferred_time SELECT concat('{"a":"2024-01-01 ', leftPad(toString(number), 2, '0'), ':00:00"}') FROM numbers(24);
-- Resetting the setting to the server default must not cause either index to skip the first row.
SET session_timezone = '';
SELECT 'server time zone key', count() FROM t_time_as_text WHERE toString(toDateTime(n)) = toString(toDateTime(1704067200));
SELECT 'server time zone index', count() FROM t_time_as_text_index WHERE toString(toDateTime(n)) = toString(toDateTime(1704067200));
SELECT 'server time zone JSON', count() FROM t_json_inferred_time
WHERE assumeNotNull(toUInt32(dynamicElement(getSubcolumn(CAST(s AS JSON), 'a'), 'DateTime'))) = toUnixTimestamp(toDateTime('2024-01-01 00:00:00'))
SETTINGS force_primary_key = 1;

SET session_timezone = 'Pacific/Kiritimati';
SELECT 'time zone expected', count() FROM t_time_zone WHERE toDateTime(s) = toDateTime('2024-01-01 05:00:00', 'UTC') SETTINGS use_primary_key = 0;
SELECT 'time zone', count() FROM t_time_zone WHERE toDateTime(s) = toDateTime('2024-01-01 05:00:00', 'UTC');
SELECT 'array time zone expected', count() FROM t_array_time_zone WHERE CAST(a AS Array(DateTime)) = [toDateTime('2024-01-01 05:00:00', 'UTC')]
SETTINGS use_primary_key = 0;
SELECT 'array time zone', count() FROM t_array_time_zone WHERE CAST(a AS Array(DateTime)) = [toDateTime('2024-01-01 05:00:00', 'UTC')];
SELECT 'date to time expected', count() FROM t_date_to_time WHERE toDateTime(d) = toDateTime('2024-01-05 00:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'date to time', count() FROM t_date_to_time WHERE toDateTime(d) = toDateTime('2024-01-05 00:00:00', 'Pacific/Kiritimati');
SELECT 'dynamic time expected', count() FROM t_dynamic_time WHERE toDateTime(d) = toDateTime('2024-01-01 05:00:00', 'UTC')
SETTINGS use_primary_key = 0;
SELECT 'dynamic time', count() FROM t_dynamic_time WHERE toDateTime(d) = toDateTime('2024-01-01 05:00:00', 'UTC');
SELECT 'time as text expected', count() FROM t_time_as_text WHERE toString(toDateTime(n)) = '2024-01-01 19:00:00' SETTINGS use_primary_key = 0;
SELECT 'time as text', count() FROM t_time_as_text WHERE toString(toDateTime(n)) = '2024-01-01 19:00:00';
SELECT 'time as text index expected', count() FROM t_time_as_text_index WHERE toString(toDateTime(n)) = '2024-01-01 19:00:00'
SETTINGS use_skip_indexes = 0;
SELECT 'time as text index', count() FROM t_time_as_text_index WHERE toString(toDateTime(n)) = '2024-01-01 19:00:00';
SELECT 'json inferred time expected', count() FROM t_json_inferred_time
WHERE assumeNotNull(toUInt32(dynamicElement(getSubcolumn(CAST(s AS JSON), 'a'), 'DateTime'))) = 1704067200 SETTINGS use_primary_key = 0;
SELECT 'json inferred time', count() FROM t_json_inferred_time
WHERE assumeNotNull(toUInt32(dynamicElement(getSubcolumn(CAST(s AS JSON), 'a'), 'DateTime'))) = 1704067200;
SELECT 'time array text expected', count() FROM t_time_array_text WHERE toString([dt]) = '[''2024-01-01 19:00:00'']' SETTINGS use_primary_key = 0;
SELECT 'time array text', count() FROM t_time_array_text WHERE toString([dt]) = '[''2024-01-01 19:00:00'']';
SELECT 'time array column expected', count() FROM t_time_array_text WHERE dt = toDateTime(1704067200) SETTINGS use_primary_key = 0;
SELECT 'time array column', count() FROM t_time_array_text WHERE dt = toDateTime(1704067200);
SELECT 'time array column in', count() FROM t_time_array_text WHERE dt IN (toDateTime(1704067200), toDateTime(1704070800));
-- Splitting the ranges of the parts by the sorting key filters them by the key computed with the time zone of the session.
SELECT 'split ranges', count() FROM t_split_ranges WHERE dt = toDateTime(1704067200)
SETTINGS use_primary_key = 0, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 1,
    use_query_condition_cache = 0, max_threads = 4;
SELECT 'json string time expected', count() FROM t_json_string_time WHERE toJSONString(dt) = '"2024-01-01 19:00:00"' SETTINGS use_primary_key = 0;
SELECT 'json string time', count() FROM t_json_string_time WHERE toJSONString(dt) = '"2024-01-01 19:00:00"';
SELECT 'format row time expected', count() FROM t_format_row_time WHERE formatRowNoNewline('TSV', dt) = '2024-01-01 19:00:00'
SETTINGS use_primary_key = 0;
SELECT 'format row time', count() FROM t_format_row_time WHERE formatRowNoNewline('TSV', dt) = '2024-01-01 19:00:00';
SELECT 'two lambdas expected', count() FROM t_two_lambdas
WHERE arrayMap(x -> toString(x), [n])[1] = '0' AND arrayMap(x -> toString(x), [[dt]])[1] = '[''2024-01-01 19:00:00'']' SETTINGS use_primary_key = 0;
SELECT 'two lambdas', count() FROM t_two_lambdas
WHERE arrayMap(x -> toString(x), [n])[1] = '0' AND arrayMap(x -> toString(x), [[dt]])[1] = '[''2024-01-01 19:00:00'']';
SELECT 'json all values expected', count() FROM t_json_all_values WHERE JSONAllValues(j) = ['2024-01-01 14:00:00'] SETTINGS use_primary_key = 0;
SELECT 'json all values', count() FROM t_json_all_values WHERE JSONAllValues(j) = ['2024-01-01 14:00:00'];
SELECT 'from unix expected', count() FROM t_from_unix WHERE fromUnixTimestamp(n, '%F %T') = '2024-01-01 14:00:00' SETTINGS use_primary_key = 0;
SELECT 'from unix', count() FROM t_from_unix WHERE fromUnixTimestamp(n, '%F %T') = '2024-01-01 14:00:00';
SELECT 'from unix joda expected', count() FROM t_from_unix_joda WHERE fromUnixTimestampInJodaSyntax(n, 'yyyy-MM-dd HH:mm:ss') = '2024-01-01 14:00:00'
SETTINGS use_primary_key = 0;
SELECT 'from unix joda', count() FROM t_from_unix_joda WHERE fromUnixTimestampInJodaSyntax(n, 'yyyy-MM-dd HH:mm:ss') = '2024-01-01 14:00:00';

SET optimize_time_filter_with_preimage = 0;
SELECT 'date trunc expected', count() FROM t_date_trunc WHERE dateTrunc('day', d) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'date trunc', count() FROM t_date_trunc WHERE dateTrunc('day', d) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati');
SELECT 'start of day expected', count() FROM t_start_of_day WHERE toStartOfDay(d) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'start of day', count() FROM t_start_of_day WHERE toStartOfDay(d) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati');
SELECT 'date plus time expected', count() FROM t_date_plus_time WHERE plus(d, tm) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'date plus time', count() FROM t_date_plus_time WHERE plus(d, tm) = toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati');
SELECT 'add hours expected', count() FROM t_add_hours WHERE addHours(d, 1) = toDateTime('2024-01-02 01:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'add hours', count() FROM t_add_hours WHERE addHours(d, 1) = toDateTime('2024-01-02 01:00:00', 'Pacific/Kiritimati');
SELECT 'number to date expected', count() FROM t_number_to_date WHERE toDate(n) = toDate('2024-01-02') SETTINGS use_primary_key = 0;
SELECT 'number to date', count() FROM t_number_to_date WHERE toDate(n) = toDate('2024-01-02');
SELECT 'time of day expected', count() FROM t_time_of_day WHERE toTime(dt) = toTime('19:00:00') SETTINGS use_primary_key = 0;
SELECT 'time of day', count() FROM t_time_of_day WHERE toTime(dt) = toTime('19:00:00');
SELECT 'joda date expected', count() FROM t_joda_date WHERE formatDateTimeInJodaSyntax(d, 'zzzz', 'UTC') = 'Pacific/Kiritimati'
SETTINGS use_primary_key = 0;
SELECT 'joda date', count() FROM t_joda_date WHERE formatDateTimeInJodaSyntax(d, 'zzzz', 'UTC') = 'Pacific/Kiritimati';
SELECT 'change hour expected', count() FROM t_change_hour WHERE changeHour(d, 5) = toDateTime('2024-01-02 05:00:00', 'Pacific/Kiritimati')
SETTINGS use_primary_key = 0;
SELECT 'change hour', count() FROM t_change_hour WHERE changeHour(d, 5) = toDateTime('2024-01-02 05:00:00', 'Pacific/Kiritimati');
SELECT 'make date time expected', count() FROM t_make_date_time
WHERE makeDateTime(y, mo, d, h, mi, s) = toDateTime('2024-01-01 05:00:00', 'Pacific/Kiritimati') SETTINGS use_primary_key = 0;
SELECT 'make date time', count() FROM t_make_date_time WHERE makeDateTime(y, mo, d, h, mi, s) = toDateTime('2024-01-01 05:00:00', 'Pacific/Kiritimati');
SELECT 'relative seconds expected', count() FROM t_relative_seconds
WHERE toRelativeSecondNum(d) = toUnixTimestamp(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati')) SETTINGS use_skip_indexes = 0;
SELECT 'relative seconds', count() FROM t_relative_seconds
WHERE toRelativeSecondNum(d) = toUnixTimestamp(toDateTime('2024-01-02 00:00:00', 'Pacific/Kiritimati'));
SELECT 'date diff expected', count() FROM t_date_diff WHERE dateDiff('hour', d, dt) = 28 SETTINGS use_skip_indexes = 0;
SELECT 'date diff', count() FROM t_date_diff WHERE dateDiff('hour', d, dt) = 28;
SELECT 'date equals time expected', count() FROM t_date_equals_time WHERE (17 + equals(d, dt)) = 18 SETTINGS use_primary_key = 0;
SELECT 'date equals time', count() FROM t_date_equals_time WHERE (17 + equals(d, dt)) = 18;
SELECT 'has date expected', count() FROM t_has_date WHERE (17 + has(a, dt)) = 18 SETTINGS use_primary_key = 0;
SELECT 'has date', count() FROM t_has_date WHERE (17 + has(a, dt)) = 18;
SELECT 'not distinct date expected', count() FROM t_not_distinct_date WHERE (17 + isNotDistinctFrom(d, dt)) = 18 SETTINGS use_primary_key = 0;
SELECT 'not distinct date', count() FROM t_not_distinct_date WHERE (17 + isNotDistinctFrom(d, dt)) = 18;
SET optimize_time_filter_with_preimage = 1;

SELECT 'date of time uses the index', count() FROM t_date_of_time WHERE toDate(ts) = toDate('2024-01-05') SETTINGS force_primary_key = 1;
SELECT 'explicit time zone uses the index', count() FROM t_explicit_time_zone WHERE toDateTime(s, 'UTC') = toDateTime('2024-01-01 05:00:00', 'UTC')
SETTINGS force_primary_key = 1;

DROP TABLE t_time_zone;
DROP TABLE t_array_time_zone;
DROP TABLE t_date_to_time;
DROP TABLE t_dynamic_time;
DROP TABLE t_time_as_text;
DROP TABLE t_time_as_text_index;
DROP TABLE t_json_inferred_time;
DROP TABLE t_time_array_text;
DROP TABLE t_split_ranges;
DROP TABLE t_json_string_time;
DROP TABLE t_format_row_time;
DROP TABLE t_two_lambdas;
DROP TABLE t_json_all_values;
DROP TABLE t_from_unix;
DROP TABLE t_from_unix_joda;
DROP TABLE t_date_trunc;
DROP TABLE t_start_of_day;
DROP TABLE t_date_plus_time;
DROP TABLE t_number_to_date;
DROP TABLE t_time_of_day;
DROP TABLE t_add_hours;
DROP TABLE t_joda_date;
DROP TABLE t_change_hour;
DROP TABLE t_make_date_time;
DROP TABLE t_relative_seconds;
DROP TABLE t_date_diff;
DROP TABLE t_date_equals_time;
DROP TABLE t_has_date;
DROP TABLE t_not_distinct_date;
DROP TABLE t_date_of_time;
DROP TABLE t_explicit_time_zone;
