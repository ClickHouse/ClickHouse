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

SELECT 'cast to a number', s FROM t_cast_number WHERE CAST(s AS UInt64) = 1
SETTINGS force_primary_key = 1, precise_float_parsing = 0, bool_true_representation = 'yes', input_format_tsv_enum_as_number = 1;
SELECT 'number to string', x FROM t_to_string_number WHERE toString(x) = '1' SETTINGS force_primary_key = 1, bool_true_representation = 'yes';
SELECT 'start of month of a date', d FROM t_start_of_month WHERE toStartOfMonth(d) = toDate('2024-01-01')
SETTINGS force_primary_key = 1, enable_extended_results_for_datetime_functions = 1;
SELECT 'json string of a number', count() FROM t_json_string_number WHERE toJSONString(n) = '5'
SETTINGS force_primary_key = 1, session_timezone = 'America/New_York';
SELECT 'lambda with a constant', count() FROM t_lambda_with_constant WHERE mapContainsKey(fm, 'abc')
SETTINGS force_data_skipping_indices = 'idx', session_timezone = 'America/Hermosillo';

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

SET input_format_read_datetime_number_as_raw_value = 1;
SELECT 'equals of raw time expected', count() FROM t_equals_raw_datetime WHERE 17 + equals(a, '[1000]') = 18 SETTINGS use_primary_key = 0;
SELECT 'equals of raw time', count() FROM t_equals_raw_datetime WHERE 17 + equals(a, '[1000]') = 18;
SET input_format_read_datetime_number_as_raw_value = 0;

SET input_format_try_infer_integers = 0;
SELECT 'json extract inference expected', count() FROM t_json_extract_inference
WHERE dynamicType(JSONExtract(s, 'Dynamic')) = 'Array(Dynamic)' SETTINGS use_skip_indexes = 0;
SELECT 'json extract inference', count() FROM t_json_extract_inference WHERE dynamicType(JSONExtract(s, 'Dynamic')) = 'Array(Dynamic)';
SET input_format_try_infer_integers = 1;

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
