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
