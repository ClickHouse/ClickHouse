-- A key or skip index stays usable when a session changes a setting that does not change its expression for the argument types,
-- and is not used when the setting does change it. Each wrong-result case runs the full scan first, so the query condition cache
-- cannot give it the granules the key selected.

SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_cast_number;
DROP TABLE IF EXISTS t_to_string_number;
DROP TABLE IF EXISTS t_start_of_month;
DROP TABLE IF EXISTS t_json_string_number;
DROP TABLE IF EXISTS t_lambda_with_constant;
DROP TABLE IF EXISTS t_equals_raw_datetime;
DROP TABLE IF EXISTS t_json_extract_inference;
DROP TABLE IF EXISTS t_least_date_time;
DROP TABLE IF EXISTS t_tuple_plus;
DROP TABLE IF EXISTS t_folded_constant;
DROP TABLE IF EXISTS t_nullable_number;
DROP TABLE IF EXISTS t_to_string_time_zone;
DROP TABLE IF EXISTS t_json_string_bool;
DROP TABLE IF EXISTS t_split_no_limit;
DROP TABLE IF EXISTS t_dynamic_wide;
DROP TABLE IF EXISTS t_dynamic_uuid;
DROP TABLE IF EXISTS t_tuple_to_json;
DROP TABLE IF EXISTS t_dynamic_bool;

-- Keys that do not change: the queries use them.
CREATE TABLE t_cast_number (s String) ENGINE = MergeTree ORDER BY CAST(s AS UInt64) SETTINGS index_granularity = 1;
INSERT INTO t_cast_number VALUES ('1'), ('2');
CREATE TABLE t_to_string_number (x UInt64) ENGINE = MergeTree ORDER BY toString(x) SETTINGS index_granularity = 1;
INSERT INTO t_to_string_number VALUES (1), (2);
CREATE TABLE t_start_of_month (d Date) ENGINE = MergeTree ORDER BY toStartOfMonth(d) SETTINGS index_granularity = 1;
INSERT INTO t_start_of_month VALUES ('2024-01-03'), ('2024-02-03');
CREATE TABLE t_json_string_number (n UInt64) ENGINE = MergeTree ORDER BY toJSONString(n) SETTINGS index_granularity = 1;
INSERT INTO t_json_string_number SELECT number FROM numbers(20);
CREATE TABLE t_lambda_with_constant
(
    m Map(String, String),
    fm Map(String, String) ALIAS mapFilter((k, v) -> k != '', m),
    INDEX idx mapKeys(fm) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_lambda_with_constant VALUES ({'abc':'1'}), ({'def':'1'});
CREATE TABLE t_folded_constant (s String) ENGINE = MergeTree ORDER BY concat(s, toString(1)) SETTINGS index_granularity = 1;
INSERT INTO t_folded_constant SELECT toString(number) FROM numbers(100);
CREATE TABLE t_nullable_number (n Nullable(UInt32)) ENGINE = MergeTree ORDER BY toUInt64(n)
SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_nullable_number VALUES (1), (2), (NULL);
CREATE TABLE t_to_string_time_zone (dt DateTime) ENGINE = MergeTree ORDER BY toString(dt, 'UTC') SETTINGS index_granularity = 1;
INSERT INTO t_to_string_time_zone VALUES (1704067200);
CREATE TABLE t_json_string_bool (b Bool) ENGINE = MergeTree ORDER BY toJSONString(b) SETTINGS index_granularity = 1;
INSERT INTO t_json_string_bool VALUES (true);
CREATE TABLE t_split_no_limit (s String) ENGINE = MergeTree ORDER BY splitByChar(',', s) SETTINGS index_granularity = 1;
INSERT INTO t_split_no_limit VALUES ('a,b');

SELECT 'cast to a number', s FROM t_cast_number WHERE CAST(s AS UInt64) = 1
SETTINGS force_primary_key = 1, precise_float_parsing = 0, bool_true_representation = 'yes', input_format_tsv_enum_as_number = 1;
SELECT 'number to string', x FROM t_to_string_number WHERE toString(x) = '1' SETTINGS force_primary_key = 1, bool_true_representation = 'yes';
SELECT 'start of month of a date', d FROM t_start_of_month WHERE toStartOfMonth(d) = toDate('2024-01-01')
SETTINGS force_primary_key = 1, enable_extended_results_for_datetime_functions = 1;
SELECT 'json string of a number', count() FROM t_json_string_number WHERE toJSONString(n) = '5'
SETTINGS force_primary_key = 1, session_timezone = 'America/New_York';
SELECT 'lambda with a constant', count() FROM t_lambda_with_constant WHERE mapContainsKey(fm, 'abc')
SETTINGS force_data_skipping_indices = 'idx', session_timezone = 'America/Hermosillo';
SELECT 'folded constant', count() FROM t_folded_constant WHERE s = '7' SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
SELECT 'nullable number', count() FROM t_nullable_number WHERE toUInt64(n) = 1 SETTINGS force_primary_key = 1, cast_keep_nullable = 1;
SELECT 'time written in a time zone', count() FROM t_to_string_time_zone WHERE toString(dt, 'UTC') = '2024-01-01 00:00:00'
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
SELECT 'json string of a bool', count() FROM t_json_string_bool WHERE toJSONString(b) = 'true'
SETTINGS force_primary_key = 1, bool_true_representation = 'yes';
SELECT 'json string of a number with a time format', count() FROM t_json_string_number WHERE toJSONString(n) = '5'
SETTINGS force_primary_key = 1, date_time_output_format = 'iso';
SELECT 'split without a limit', count() FROM t_split_no_limit WHERE splitByChar(',', s) = ['a', 'b']
SETTINGS force_primary_key = 1, splitby_max_substrings_includes_remaining_string = 1;

-- Keys that change: the queries do not use them.
SET session_timezone = 'UTC';
CREATE TABLE t_equals_raw_datetime (a Array(DateTime64(3, 'UTC'))) ENGINE = MergeTree ORDER BY (17 + equals(a, '[1000]'))
SETTINGS index_granularity = 1;
INSERT INTO t_equals_raw_datetime SELECT [toDateTime64(1, 3, 'UTC')] SETTINGS input_format_read_datetime_number_as_raw_value = 0;
CREATE TABLE t_json_extract_inference (s String, INDEX idx dynamicType(JSONExtract(s, 'Dynamic')) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_extract_inference VALUES ('[1,1.5]');
CREATE TABLE t_least_date_time (d Date32, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY toUnixTimestamp(least(d, ts, ts))
SETTINGS index_granularity = 1;
INSERT INTO t_least_date_time SELECT toDate32('2024-01-01') + number, toDateTime('2024-03-01', 'UTC') FROM numbers(48);
CREATE TABLE t_tuple_plus (d Date, tm Time) ENGINE = MergeTree ORDER BY toUnixTimestamp(tupleElement(tuplePlus(tuple(d), tuple(tm)), 1))
SETTINGS index_granularity = 1;
INSERT INTO t_tuple_plus SELECT toDate('2024-01-01') + number, CAST('00:00:00', 'Time') FROM numbers(48);
CREATE TABLE t_dynamic_wide (d Dynamic) ENGINE = MergeTree ORDER BY toUInt512(d) SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_dynamic_wide VALUES (1), (NULL);
CREATE TABLE t_dynamic_uuid (d Dynamic) ENGINE = MergeTree ORDER BY toUUID(d) SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_dynamic_uuid SELECT CAST(toUUID('00000000-0000-0000-0000-000000000001') AS Dynamic);
INSERT INTO t_dynamic_uuid SELECT CAST(NULL AS Dynamic);
CREATE TABLE t_tuple_to_json (d Decimal(9, 2))
ENGINE = MergeTree ORDER BY dynamicType(getSubcolumn(CAST(CAST(tuple(d) AS Tuple(a Decimal(9, 2))) AS JSON), 'a'))
SETTINGS index_granularity = 1;
INSERT INTO t_tuple_to_json VALUES ('1.25');
CREATE TABLE t_dynamic_bool (d Dynamic) ENGINE = MergeTree ORDER BY isNull(nullIf(d, 'Y')) SETTINGS index_granularity = 1;
INSERT INTO t_dynamic_bool SETTINGS bool_true_representation = 'Y', bool_false_representation = 'N' SELECT CAST(CAST(0 AS Bool) AS Dynamic);

SET input_format_read_datetime_number_as_raw_value = 1;
SELECT 'equals of raw time expected', count() FROM t_equals_raw_datetime WHERE 17 + equals(a, '[1000]') = 18 SETTINGS use_primary_key = 0;
SELECT 'equals of raw time', count() FROM t_equals_raw_datetime WHERE 17 + equals(a, '[1000]') = 18;
SET input_format_read_datetime_number_as_raw_value = 0;

SET input_format_try_infer_integers = 0;
SELECT 'json extract inference expected', count() FROM t_json_extract_inference
WHERE dynamicType(JSONExtract(s, 'Dynamic')) = 'Array(Dynamic)' SETTINGS use_skip_indexes = 0;
SELECT 'json extract inference', count() FROM t_json_extract_inference WHERE dynamicType(JSONExtract(s, 'Dynamic')) = 'Array(Dynamic)';
SET input_format_try_infer_integers = 1;

SET cast_keep_nullable = 1;
SELECT 'wide number of a dynamic expected', count() FROM t_dynamic_wide WHERE isNull(toUInt512(d)) SETTINGS use_primary_key = 0;
SELECT 'wide number of a dynamic', count() FROM t_dynamic_wide WHERE isNull(toUInt512(d));
SELECT 'uuid of a dynamic expected', count() FROM t_dynamic_uuid WHERE isNull(toUUID(d)) SETTINGS use_primary_key = 0;
SELECT 'uuid of a dynamic', count() FROM t_dynamic_uuid WHERE isNull(toUUID(d));
SET cast_keep_nullable = 0;

SET output_format_json_quote_decimals = 1;
SELECT 'tuple to json expected', count() FROM t_tuple_to_json
WHERE dynamicType(getSubcolumn(CAST(CAST(tuple(d) AS Tuple(a Decimal(9, 2))) AS JSON), 'a')) = 'String' SETTINGS use_primary_key = 0;
SELECT 'tuple to json', count() FROM t_tuple_to_json
WHERE dynamicType(getSubcolumn(CAST(CAST(tuple(d) AS Tuple(a Decimal(9, 2))) AS JSON), 'a')) = 'String';
SET output_format_json_quote_decimals = 0;

SET bool_true_representation = 'N', bool_false_representation = 'Y';
SELECT 'bool in a dynamic expected', count() FROM t_dynamic_bool WHERE isNull(nullIf(d, 'Y')) = 1 SETTINGS use_primary_key = 0;
SELECT 'bool in a dynamic', count() FROM t_dynamic_bool WHERE isNull(nullIf(d, 'Y')) = 1;
SET bool_true_representation = 'true', bool_false_representation = 'false';

SET session_timezone = 'Pacific/Kiritimati';
SELECT 'least of date and time expected', count() FROM t_least_date_time WHERE toUnixTimestamp(least(d, ts, ts)) = 1704016800
SETTINGS use_primary_key = 0;
SELECT 'least of date and time', count() FROM t_least_date_time WHERE toUnixTimestamp(least(d, ts, ts)) = 1704016800;
SELECT 'tuple plus expected', count() FROM t_tuple_plus WHERE toUnixTimestamp(tupleElement(tuplePlus(tuple(d), tuple(tm)), 1)) = 1704016800
SETTINGS use_primary_key = 0;
SELECT 'tuple plus', count() FROM t_tuple_plus WHERE toUnixTimestamp(tupleElement(tuplePlus(tuple(d), tuple(tm)), 1)) = 1704016800;

DROP TABLE t_cast_number;
DROP TABLE t_to_string_number;
DROP TABLE t_start_of_month;
DROP TABLE t_json_string_number;
DROP TABLE t_lambda_with_constant;
DROP TABLE t_equals_raw_datetime;
DROP TABLE t_json_extract_inference;
DROP TABLE t_least_date_time;
DROP TABLE t_tuple_plus;
DROP TABLE t_folded_constant;
DROP TABLE t_nullable_number;
DROP TABLE t_to_string_time_zone;
DROP TABLE t_json_string_bool;
DROP TABLE t_split_no_limit;
DROP TABLE t_dynamic_wide;
DROP TABLE t_dynamic_uuid;
DROP TABLE t_tuple_to_json;
DROP TABLE t_dynamic_bool;
