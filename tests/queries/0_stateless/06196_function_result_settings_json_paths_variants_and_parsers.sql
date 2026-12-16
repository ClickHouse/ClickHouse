SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0, session_timezone = 'UTC';

-- The number of dynamic paths of a `JSON` value depends on `max_dynamic_subcolumns_in_json_type_parsing`.
DROP TABLE IF EXISTS t_json_paths;
CREATE TABLE t_json_paths
(
    s String,
    INDEX ix_cast length(JSONDynamicPaths(CAST(s AS JSON))) TYPE minmax GRANULARITY 1,
    INDEX ix_extract length(JSONDynamicPaths(JSONExtract(s, 'JSON'))) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_paths SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 'auto' VALUES ('{"a":1}');
SELECT 'json cast', count() FROM t_json_paths WHERE length(JSONDynamicPaths(CAST(s AS JSON))) = 0
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0;
SELECT 'json extract', count() FROM t_json_paths WHERE length(JSONDynamicPaths(JSONExtract(s, 'JSON'))) = 0
SETTINGS max_dynamic_subcolumns_in_json_type_parsing = 0;
DROP TABLE t_json_paths;

-- A function of a `Variant` reads `session_timezone` for its `String` alternative.
DROP TABLE IF EXISTS t_variant_parse;
CREATE TABLE t_variant_parse (v Variant(String, UInt64))
ENGINE = MergeTree ORDER BY assumeNotNull(toUnixTimestamp(parseDateTime(v, '%F %T'))) SETTINGS index_granularity = 1;
INSERT INTO t_variant_parse SELECT toString(toDateTime(1704085200 + number * 3600, 'UTC')) FROM numbers(24);
SELECT 'variant', count() FROM t_variant_parse WHERE assumeNotNull(toUnixTimestamp(parseDateTime(v, '%F %T'))) = 1704103200
SETTINGS session_timezone = 'America/New_York';
DROP TABLE t_variant_parse;

-- `use_legacy_to_time` makes `toTime` another function.
DROP TABLE IF EXISTS t_to_time_sample;
CREATE TABLE t_to_time_sample (n UInt64, dt DateTime('UTC'))
ENGINE = MergeTree ORDER BY cityHash64(n, toTypeName(toTime(dt))) SAMPLE BY cityHash64(n, toTypeName(toTime(dt)))
SETTINGS index_granularity = 1;
INSERT INTO t_to_time_sample SELECT number, toDateTime(1704085200, 'UTC') FROM numbers(128);
SELECT 'to time expected', count() FROM t_to_time_sample WHERE cityHash64(n, toTypeName(toTime(dt))) < 9223372036854775808
SETTINGS use_legacy_to_time = 1, use_primary_key = 0;
SELECT 'to time', count() FROM t_to_time_sample SAMPLE 0.5 SETTINGS use_legacy_to_time = 1;
DROP TABLE t_to_time_sample;

-- The key stays usable when settings that do not change its values differ.
DROP TABLE IF EXISTS t_trunc_millisecond;
CREATE TABLE t_trunc_millisecond (d DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY dateTrunc('millisecond', d);
INSERT INTO t_trunc_millisecond VALUES ('2024-01-01 01:02:03.456');
SELECT 'date trunc', count() FROM t_trunc_millisecond
WHERE dateTrunc('millisecond', d) = toDateTime64('2024-01-01 01:02:03.456', 3, 'UTC')
SETTINGS force_primary_key = 1, optimize_time_filter_with_preimage = 0, function_date_trunc_return_type_behavior = 1,
    enable_extended_results_for_datetime_functions = 1;
DROP TABLE t_trunc_millisecond;

DROP TABLE IF EXISTS t_or_zero;
CREATE TABLE t_or_zero (s String) ENGINE = MergeTree ORDER BY toDateTimeOrZero(s, 'UTC');
INSERT INTO t_or_zero VALUES ('2024-01-01 01:00:00');
SELECT 'or zero', count() FROM t_or_zero WHERE toDateTimeOrZero(s, 'UTC') = '2024-01-01 01:00:00'
SETTINGS force_primary_key = 1, cast_string_to_date_time_mode = 'best_effort', date_time_input_format = 'best_effort';
DROP TABLE t_or_zero;

-- A folded `if` has the common type of its branches.
DROP TABLE IF EXISTS t_folded_if_sample;
CREATE TABLE t_folded_if_sample (n UInt64) ENGINE = MergeTree
ORDER BY cityHash64(n, toTypeName(if(1, toInt64(1), toFloat64(1.5)))) SAMPLE BY cityHash64(n, toTypeName(if(1, toInt64(1), toFloat64(1.5))))
SETTINGS index_granularity = 1;
INSERT INTO t_folded_if_sample SELECT number FROM numbers(100);
SELECT 'folded if expected', count() FROM t_folded_if_sample
WHERE cityHash64(n, toTypeName(if(1, toInt64(1), toFloat64(1.5)))) < 9223372036854775808
SETTINGS allow_lossy_numeric_supertype = 1, use_primary_key = 0;
SELECT 'folded if', count() FROM t_folded_if_sample SAMPLE 0.5 SETTINGS allow_lossy_numeric_supertype = 1;
DROP TABLE t_folded_if_sample;

-- A row policy on a key that the query computes differently is applied after `FINAL`.
DROP TABLE IF EXISTS t_policy_final;
CREATE TABLE t_policy_final (b Bool, v UInt8) ENGINE = ReplacingMergeTree(v) ORDER BY roundToExp2(length(toString(b)))
SETTINGS index_granularity = 1;
INSERT INTO t_policy_final SETTINGS optimize_on_insert = 0 VALUES (true, 1), (false, 2);
DROP ROW POLICY IF EXISTS policy_final_06196 ON t_policy_final;
CREATE ROW POLICY policy_final_06196 ON t_policy_final FOR SELECT USING roundToExp2(length(toString(b))) = 2 TO ALL;
SELECT 'row policy final', groupArray(v) FROM t_policy_final FINAL
SETTINGS bool_true_representation = 'yes', apply_row_policy_after_final = 1;
DROP ROW POLICY policy_final_06196 ON t_policy_final;
DROP TABLE t_policy_final;

-- `kqlBin` of a `Date` reads `session_timezone`.
DROP TABLE IF EXISTS t_kql_bin_sample;
CREATE TABLE t_kql_bin_sample (d Date) ENGINE = MergeTree
ORDER BY toUInt8(intDiv(toUnixTimestamp64Second(assumeNotNull(kqlBin(d, toIntervalHour(1)))), 3600))
SAMPLE BY toUInt8(intDiv(toUnixTimestamp64Second(assumeNotNull(kqlBin(d, toIntervalHour(1)))), 3600))
SETTINGS index_granularity = 1;
INSERT INTO t_kql_bin_sample VALUES ('2024-01-06');
SELECT 'kql bin', count() FROM t_kql_bin_sample SAMPLE 0.5 SETTINGS session_timezone = 'Asia/Kolkata';
DROP TABLE t_kql_bin_sample;

-- Keys whose values these settings do not change stay usable.
DROP TABLE IF EXISTS t_trunc_month;
CREATE TABLE t_trunc_month (d DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY dateTrunc('month', d);
INSERT INTO t_trunc_month VALUES ('1969-12-25 01:02:03.456');
SELECT 'date trunc month', count() FROM t_trunc_month WHERE dateTrunc('month', d) = toDate32('1969-12-01')
SETTINGS force_primary_key = 1, optimize_time_filter_with_preimage = 0, enable_extended_results_for_datetime_functions = 1;
DROP TABLE t_trunc_month;

DROP TABLE IF EXISTS t_variant_explicit_zone;
CREATE TABLE t_variant_explicit_zone (v Variant(Date, DateTime('UTC'))) ENGINE = MergeTree
ORDER BY assumeNotNull(formatDateTime(v, '%F', 'UTC')) SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO t_variant_explicit_zone SELECT toDate('2024-01-01');
SELECT 'variant explicit zone', count() FROM t_variant_explicit_zone WHERE assumeNotNull(formatDateTime(v, '%F', 'UTC')) = '2024-01-01'
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_variant_explicit_zone;

DROP TABLE IF EXISTS t_or_zero_64;
CREATE TABLE t_or_zero_64 (s String) ENGINE = MergeTree ORDER BY toDateTime64OrZero(s, 3, 'UTC');
INSERT INTO t_or_zero_64 VALUES ('2024-01-01 01:00:00');
SELECT 'or zero 64', count() FROM t_or_zero_64 WHERE toDateTime64OrZero(s, 3, 'UTC') = toDateTime64('2024-01-01 01:00:00', 3, 'UTC')
SETTINGS force_primary_key = 1, date_time_overflow_behavior = 'throw';
DROP TABLE t_or_zero_64;

-- Also inside a branch that runs, and with the time zone of a common type that promotes a `Date`.
DROP TABLE IF EXISTS t_nested_folded_if_sample;
CREATE TABLE t_nested_folded_if_sample (n UInt64) ENGINE = MergeTree
ORDER BY cityHash64(n, if(n > 0, toTypeName(if(1, toInt64(1), toFloat64(1.5))), ''))
SAMPLE BY cityHash64(n, if(n > 0, toTypeName(if(1, toInt64(1), toFloat64(1.5))), '')) SETTINGS index_granularity = 1;
INSERT INTO t_nested_folded_if_sample SELECT number FROM numbers(100);
SELECT 'nested folded if expected', count() FROM t_nested_folded_if_sample
WHERE cityHash64(n, if(n > 0, toTypeName(if(1, toInt64(1), toFloat64(1.5))), '')) < 9223372036854775808
SETTINGS allow_lossy_numeric_supertype = 1, use_primary_key = 0;
SELECT 'nested folded if', count() FROM t_nested_folded_if_sample SAMPLE 0.5 SETTINGS allow_lossy_numeric_supertype = 1;
DROP TABLE t_nested_folded_if_sample;

DROP TABLE IF EXISTS t_folded_if_time_zone_sample;
CREATE TABLE t_folded_if_time_zone_sample (n UInt8) ENGINE = MergeTree
ORDER BY cityHash64(n, if(1, defaultValueOfTypeName('Date'), defaultValueOfTypeName('DateTime')))
SAMPLE BY cityHash64(n, if(1, defaultValueOfTypeName('Date'), defaultValueOfTypeName('DateTime'))) SETTINGS index_granularity = 1;
INSERT INTO t_folded_if_time_zone_sample SELECT number FROM numbers(256);
SELECT 'folded if time zone expected', count() FROM t_folded_if_time_zone_sample
WHERE cityHash64(n, if(1, defaultValueOfTypeName('Date'), defaultValueOfTypeName('DateTime'))) < 9223372036854775808
SETTINGS session_timezone = 'America/New_York', use_primary_key = 0;
SELECT 'folded if time zone', count() FROM t_folded_if_time_zone_sample SAMPLE 0.5 SETTINGS session_timezone = 'America/New_York';
DROP TABLE t_folded_if_time_zone_sample;

-- A folded `if` with a result without a time does not depend on the time zone.
DROP TABLE IF EXISTS t_folded_if_string;
CREATE TABLE t_folded_if_string (s String) ENGINE = MergeTree ORDER BY if(1 = 1, s, '');
INSERT INTO t_folded_if_string VALUES ('a');
SELECT 'folded if string', count() FROM t_folded_if_string WHERE if(1 = 1, s, '') = 'a'
SETTINGS force_primary_key = 1, session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_folded_if_string;

-- A `multiIf` rewritten to `if` matches the `if` of the key only with the same settings.
DROP TABLE IF EXISTS t_multi_if_read_in_order;
CREATE TABLE t_multi_if_read_in_order (b UInt8, d Date32, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY if(b, d, dt)
SETTINGS index_granularity = 1;
INSERT INTO t_multi_if_read_in_order SETTINGS session_timezone = '' VALUES (0, '2024-01-01', '2023-12-31 16:00:00'), (1, '2024-01-01', '2023-12-31 16:00:00');
SELECT 'multi if read in order', b FROM t_multi_if_read_in_order ORDER BY multiIf(b, d, dt) LIMIT 1
SETTINGS session_timezone = 'Pacific/Kiritimati', optimize_multiif_to_if = 1;
DROP TABLE t_multi_if_read_in_order;

DROP TABLE IF EXISTS t_to_date_of_date;
CREATE TABLE t_to_date_of_date (d Date) ENGINE = MergeTree ORDER BY toDate(d);
INSERT INTO t_to_date_of_date VALUES ('2024-01-01');
SELECT 'to date of date', count() FROM t_to_date_of_date WHERE toDate(d) = toDate('2024-01-01')
SETTINGS force_primary_key = 1, date_time_overflow_behavior = 'throw';
DROP TABLE t_to_date_of_date;

DROP TABLE IF EXISTS t_fixed_string_quote;
CREATE TABLE t_fixed_string_quote (s FixedString(2)) ENGINE = MergeTree ORDER BY toString(s);
INSERT INTO t_fixed_string_quote VALUES ('a\''), ('b');
SELECT 'fixed string quote', count() FROM t_fixed_string_quote WHERE toString(s) = 'a\''
SETTINGS force_primary_key = 1, output_format_values_escape_quote_with_quote = 1;
DROP TABLE t_fixed_string_quote;
