-- `use_variant_as_common_type` and `allow_lossy_numeric_supertype` change the common type of `array`, `if`, `map` and similar
-- functions when their arguments have no lossless common type, and with it the values stored with a key. A session that changes
-- them must not use the key then, but a setting that does not change the result for the argument types keeps the key usable.

SET use_variant_as_common_type = 1, allow_lossy_numeric_supertype = 0;

DROP TABLE IF EXISTS t_array_lossy;
DROP TABLE IF EXISTS t_if_lossy;
DROP TABLE IF EXISTS t_map_lossy;
DROP TABLE IF EXISTS t_if_common_type;
DROP TABLE IF EXISTS t_to_number;
DROP TABLE IF EXISTS t_empty_string;
DROP TABLE IF EXISTS t_least_integers;
DROP TABLE IF EXISTS t_least_two;
DROP TABLE IF EXISTS t_number_text;
DROP TABLE IF EXISTS t_time_text;

CREATE TABLE t_array_lossy (a Int64, b Float64) ENGINE = MergeTree ORDER BY toString([a, b]) SETTINGS index_granularity = 1;
INSERT INTO t_array_lossy SELECT 9007199254740993 + number * 2, 1.5 FROM numbers(10);
CREATE TABLE t_if_lossy (a Int64, b Float64) ENGINE = MergeTree ORDER BY toString(if(b > 0, a, b)) SETTINGS index_granularity = 1;
INSERT INTO t_if_lossy SELECT 9007199254740993 + number * 2, 1.5 FROM numbers(10);
CREATE TABLE t_map_lossy (a Int64, b Float64) ENGINE = MergeTree ORDER BY toString(map('a', a, 'b', b)) SETTINGS index_granularity = 1;
INSERT INTO t_map_lossy SELECT 9007199254740993 + number * 2, 1.5 FROM numbers(10);
CREATE TABLE t_if_common_type (x UInt64) ENGINE = MergeTree ORDER BY if(x > 5, x, 0) SETTINGS index_granularity = 1;
INSERT INTO t_if_common_type SELECT number FROM numbers(20);
CREATE TABLE t_to_number (s String) ENGINE = MergeTree ORDER BY toUInt64(s) SETTINGS index_granularity = 1;
INSERT INTO t_to_number SELECT toString(number) FROM numbers(20);
CREATE TABLE t_empty_string (s String) ENGINE = MergeTree ORDER BY empty(s) SETTINGS index_granularity = 1;
INSERT INTO t_empty_string SELECT if(number % 2, '', toString(number)) FROM numbers(20);
CREATE TABLE t_least_integers (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY least(a, b, c) SETTINGS index_granularity = 1;
INSERT INTO t_least_integers SELECT number, number + 1, number + 2 FROM numbers(20);
CREATE TABLE t_least_two (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY least(a, b) SETTINGS index_granularity = 1;
INSERT INTO t_least_two SELECT number, number + 1 FROM numbers(20);
CREATE TABLE t_number_text (n UInt64) ENGINE = MergeTree ORDER BY toString(n) SETTINGS index_granularity = 1;
INSERT INTO t_number_text SELECT number FROM numbers(20);
CREATE TABLE t_time_text (dt DateTime('UTC')) ENGINE = MergeTree ORDER BY toString(dt) SETTINGS index_granularity = 1;
INSERT INTO t_time_text SELECT toDateTime('2024-01-02 03:04:05', 'UTC') + number FROM numbers(10);

SELECT 'declared', name, result_settings FROM system.functions WHERE name IN ('array', 'if', 'map') ORDER BY name;

-- The full scan runs first: the query condition cache would otherwise give it the granules the query with the index selected.
SET allow_lossy_numeric_supertype = 1;
SELECT 'array lossy expected', count() FROM t_array_lossy WHERE toString([a, b]) = toString([toInt64(9007199254740993), toFloat64(1.5)])
SETTINGS use_primary_key = 0;
SELECT 'array lossy', count() FROM t_array_lossy WHERE toString([a, b]) = toString([toInt64(9007199254740993), toFloat64(1.5)]);
SELECT 'if lossy expected', count() FROM t_if_lossy WHERE toString(if(b > 0, a, b)) = '9007199254740992' SETTINGS use_primary_key = 0;
SELECT 'if lossy', count() FROM t_if_lossy WHERE toString(if(b > 0, a, b)) = '9007199254740992';
SELECT 'map lossy expected', count() FROM t_map_lossy WHERE toString(map('a', a, 'b', b)) = '{''a'':9007199254740992,''b'':1.5}'
SETTINGS use_primary_key = 0;
SELECT 'map lossy', count() FROM t_map_lossy WHERE toString(map('a', a, 'b', b)) = '{''a'':9007199254740992,''b'':1.5}';
SET use_variant_as_common_type = 0;
SELECT 'common type uses the index', count() FROM t_if_common_type WHERE if(x > 5, x, 0) = 7 SETTINGS force_primary_key = 1;
SET use_variant_as_common_type = 1, allow_lossy_numeric_supertype = 0;

-- Settings that do not change the result for these argument types.
SELECT 'number uses the index', count() FROM t_to_number WHERE toUInt64(s) = 5
SETTINGS date_time_overflow_behavior = 'throw', force_primary_key = 1;
SELECT 'empty uses the index', count() FROM t_empty_string WHERE empty(s) = 1
SETTINGS type_json_skip_null_typed_paths = 1, force_primary_key = 1;
SELECT 'least of three uses the index', count() FROM t_least_integers WHERE least(a, b, c) = 5
SETTINGS decimal_check_overflow = 0, least_greatest_legacy_null_behavior = 1, force_primary_key = 1;
SELECT 'number as text uses the index', count() FROM t_number_text WHERE toString(n) = '5'
SETTINGS date_time_output_format = 'iso', output_format_decimal_trailing_zeros = 1, force_primary_key = 1;
-- A time is written in the simple format as text, and in `date_time_output_format` only inside a composite type.
SELECT 'time as text uses the index', count() FROM t_time_text WHERE toString(dt) = '2024-01-02 03:04:05'
SETTINGS date_time_output_format = 'iso', force_primary_key = 1;
SELECT 'integer comparison uses the index', count() FROM t_if_common_type WHERE if(x > 5, x, 0) = 7
SETTINGS decimal_check_overflow = 0, validate_enum_literals_in_operators = 0, force_primary_key = 1;
-- The other arguments are not used when the first one cannot be `NULL`, so they need no common type.
SELECT 'coalesce of intervals', coalesce(toIntervalMonth(number), toIntervalDay(1)), ifNull(toIntervalMonth(number), toIntervalDay(1))
FROM numbers(1);
SELECT 'least of two uses the index', count() FROM t_least_two WHERE least(a, b) = 5
SETTINGS least_greatest_legacy_null_behavior = 1, force_primary_key = 1;
-- `formatRow` only writes, so the settings of reading formats do not change its result, except the delimiters of `HiveText`.
SELECT 'format row input settings', countIf(arrayExists(s -> (s LIKE 'input_format_%' AND s NOT LIKE 'input_format_hive_text_%') OR s = 'date_time_input_format', result_settings))
FROM system.functions WHERE name IN ('formatRow', 'formatRowNoNewline');
SELECT 'format row output settings', countIf(has(result_settings, 'format_csv_delimiter') AND has(result_settings, 'session_timezone'))
FROM system.functions WHERE name IN ('formatRow', 'formatRowNoNewline');

DROP TABLE t_array_lossy;
DROP TABLE t_if_lossy;
DROP TABLE t_map_lossy;
DROP TABLE t_if_common_type;
DROP TABLE t_to_number;
DROP TABLE t_empty_string;
DROP TABLE t_least_integers;
DROP TABLE t_least_two;
DROP TABLE t_number_text;
DROP TABLE t_time_text;
