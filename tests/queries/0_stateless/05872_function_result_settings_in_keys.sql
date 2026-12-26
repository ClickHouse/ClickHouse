-- A function such as `formatDateTime` or `locate` returns other values when the session changes one of its result settings.
-- The values stored with a table (sorting key, partition key, skip index) were computed with the settings of the table, so a
-- session that changes the setting must not use them.

SET formatdatetime_parsedatetime_m_is_month_name = 1, function_locate_has_mysql_compatible_argument_order = 1;

DROP TABLE IF EXISTS t_sort;
DROP TABLE IF EXISTS t_locate;
DROP TABLE IF EXISTS t_locate_index;
DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_nested_sample;
DROP TABLE IF EXISTS t_lambda;
DROP TABLE IF EXISTS t_part;
DROP TABLE IF EXISTS t_format_row;
DROP TABLE IF EXISTS t_json_string;
DROP TABLE IF EXISTS t_json_to_string;
DROP TABLE IF EXISTS t_if_numbers;
DROP TABLE IF EXISTS t_cast_number;
DROP TABLE IF EXISTS t_json_inference;
DROP TABLE IF EXISTS t_json_has;
DROP TABLE IF EXISTS t_json_float;
DROP TABLE IF EXISTS t_json_overflow;
DROP TABLE IF EXISTS t_bool_cast;
DROP TABLE IF EXISTS t_unrelated_setting;
DROP TABLE IF EXISTS t_shared_prefix;
DROP TABLE IF EXISTS t_lambda_text;
DROP TABLE IF EXISTS t_plus_int;
DROP TABLE IF EXISTS t_keep_nullable;
DROP TABLE IF EXISTS t_json_raw_time_format;
DROP TABLE IF EXISTS t_array_element;
DROP TABLE IF EXISTS t_json_raw_quote;
DROP TABLE IF EXISTS t_json_text_quote;

CREATE TABLE t_sort (dt DateTime('UTC'), b UInt32) ENGINE = MergeTree ORDER BY (formatDateTime(dt, '%M'), b) SETTINGS index_granularity = 100;
INSERT INTO t_sort SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + (number % 12) * 32 * 86400 + intDiv(number, 12) % 60 * 60, number FROM numbers(10000);
INSERT INTO t_sort SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + (number % 12) * 32 * 86400 + intDiv(number, 12) % 60 * 60, number FROM numbers(10000);

CREATE TABLE t_locate (s String) ENGINE = MergeTree ORDER BY locate(s, 'b') SETTINGS index_granularity = 1;
INSERT INTO t_locate VALUES ('abc'), ('b'), ('xxxxb'), ('zz');

CREATE TABLE t_locate_index (s String, INDEX idx locate(s, 'b') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_locate_index SELECT concat(repeat('x', number), 'b') FROM numbers(3);

-- The `formatDateTime` call is folded into a constant together with `upper` when the key is built.
CREATE TABLE t_nested (s String) ENGINE = MergeTree ORDER BY concat(s, upper(formatDateTime(toDateTime('2024-05-01 00:05:00', 'UTC'), '%M'))) SETTINGS index_granularity = 1;
INSERT INTO t_nested SELECT toString(number) FROM numbers(100);
CREATE TABLE t_nested_sample (s String) ENGINE = MergeTree ORDER BY cityHash64(s, upper(formatDateTime(toDateTime('2024-05-01 00:05:00', 'UTC'), '%M')))
    SAMPLE BY cityHash64(s, upper(formatDateTime(toDateTime('2024-05-01 00:05:00', 'UTC'), '%M'))) SETTINGS index_granularity = 1;
INSERT INTO t_nested_sample SELECT * FROM t_nested;

CREATE TABLE t_lambda (dt DateTime('UTC')) ENGINE = MergeTree ORDER BY arrayMap(x -> formatDateTime(x, '%M'), [dt]) SETTINGS index_granularity = 1;
INSERT INTO t_lambda SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 32 * 86400 + number * 60 FROM numbers(12);

CREATE TABLE t_part (dt DateTime('UTC'), b UInt32) ENGINE = MergeTree PARTITION BY formatDateTime(dt, '%M') ORDER BY b;
INSERT INTO t_part SELECT * FROM t_sort;

-- `formatRow` depends on every format setting, and `toJSONString` on the settings of `JSON`.
CREATE TABLE t_format_row (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY formatRowNoNewline('CSV', x, y) SETTINGS index_granularity = 1;
INSERT INTO t_format_row SELECT 0, number FROM numbers(100);
CREATE TABLE t_json_string (j JSON(a Nullable(Int64))) ENGINE = MergeTree ORDER BY toJSONString(j) SETTINGS index_granularity = 1;
INSERT INTO t_json_string SELECT '{"a":' || toString(number) || '}' FROM numbers(100);
INSERT INTO t_json_string VALUES ('{"a":null}');
CREATE TABLE t_json_to_string (j JSON(a Nullable(Int64))) ENGINE = MergeTree ORDER BY toString(j) SETTINGS index_granularity = 1;
INSERT INTO t_json_to_string SELECT * FROM t_json_string;
-- These settings change only a result of text, or a `Dynamic` or `Variant` value.
CREATE TABLE t_if_numbers (x Int64) ENGINE = MergeTree ORDER BY if(x >= 0, -x, x) SETTINGS index_granularity = 1;
INSERT INTO t_if_numbers SELECT number - 10 FROM numbers(20);
CREATE TABLE t_cast_number (s String) ENGINE = MergeTree ORDER BY CAST(s AS UInt64) SETTINGS index_granularity = 1;
INSERT INTO t_cast_number SELECT toString(number) FROM numbers(20);
-- `JSON` infers the types of its paths from text.
CREATE TABLE t_json_inference (s String) ENGINE = MergeTree ORDER BY dynamicType(getSubcolumn(CAST(s AS JSON), 'a'))
    SETTINGS index_granularity = 1;
INSERT INTO t_json_inference SELECT concat('{"a":"2024-01-', leftPad(toString(number + 1), 2, '0'), '"}') FROM numbers(20);
INSERT INTO t_json_inference VALUES ('{"a":"xx"}');
-- `JSONHas` reads a `JSON` value.
CREATE TABLE t_json_has (j JSON(a Nullable(Int64))) ENGINE = MergeTree ORDER BY JSONHas(j, 'a') SETTINGS index_granularity = 1;
INSERT INTO t_json_has VALUES ('{"a":null}'), ('{"a":1}');
-- A number in quotes is parsed with `precise_float_parsing`: `1.6725` or `1.6724999999999999`.
CREATE TABLE t_json_float (j String) ENGINE = MergeTree ORDER BY JSONExtractFloat(j, 'x') SETTINGS index_granularity = 1;
INSERT INTO t_json_float SELECT '{"x":"1.6725"}' FROM numbers(3);
INSERT INTO t_json_float SELECT concat('{"x":"', toString(number), '.5"}') FROM numbers(50);
-- `JSONExtract` saturates a `DateTime` that overflows, or returns the epoch with `date_time_overflow_behavior = 'throw'`.
CREATE TABLE t_json_overflow (s String) ENGINE = MergeTree ORDER BY JSONExtract(s, 'DateTime') SETTINGS index_granularity = 1;
INSERT INTO t_json_overflow VALUES ('4294967296');
INSERT INTO t_json_overflow SELECT toString(1000000 + number) FROM numbers(50);
-- The spellings of `Bool` are used to parse it from text.
CREATE TABLE t_bool_cast (s String) ENGINE = MergeTree ORDER BY CAST(s AS Bool) SETTINGS index_granularity = 1;
INSERT INTO t_bool_cast SELECT if(number % 2, 'true', 'false') FROM numbers(50);
-- Only the subexpressions computed from `formatDateTime` are unusable: the key column `lower(s)` is not.
CREATE TABLE t_shared_prefix (s String) ENGINE = MergeTree
    ORDER BY (lower(s), concat(lower(s), formatDateTime(toDateTime('2024-05-01', 'UTC'), '%M'))) SETTINGS index_granularity = 1;
INSERT INTO t_shared_prefix SELECT toString(number) FROM numbers(100);
CREATE TABLE t_lambda_text
(
    m Map(String, String),
    fm Map(String, String) ALIAS mapFilter((k, v) -> k != '', m),
    INDEX idx mapKeys(fm) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_lambda_text VALUES ({'abc':'1'}), ({'def':'1'});
CREATE TABLE t_plus_int (x UInt64) ENGINE = MergeTree ORDER BY x + 1 SETTINGS index_granularity = 1;
INSERT INTO t_plus_int SELECT number FROM numbers(100);
CREATE TABLE t_keep_nullable (d Dynamic) ENGINE = MergeTree ORDER BY toUInt64(d) SETTINGS index_granularity = 1;
INSERT INTO t_keep_nullable SELECT CAST(number AS Dynamic) FROM numbers(10);
INSERT INTO t_keep_nullable SELECT CAST(NULL AS Dynamic);
CREATE TABLE t_json_raw_time_format (j JSON(a DateTime('UTC'))) ENGINE = MergeTree ORDER BY JSONExtractRaw(j, 'a') SETTINGS index_granularity = 1;
INSERT INTO t_json_raw_time_format SELECT CAST(concat('{"a":"', toString(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600), '"}') AS JSON(a DateTime('UTC')))
FROM numbers(24);
CREATE TABLE t_array_element (x Array(UInt64)) ENGINE = MergeTree ORDER BY x[1] SETTINGS index_granularity = 1;
INSERT INTO t_array_element VALUES ([1]), ([2]), ([3]);
CREATE TABLE t_json_raw_quote (j JSON(a UInt64)) ENGINE = MergeTree ORDER BY JSONExtractRaw(j, 'a') SETTINGS index_granularity = 1;
INSERT INTO t_json_raw_quote SELECT concat('{"a":', toString(number), '}') FROM numbers(20);
CREATE TABLE t_json_text_quote (j JSON(a UInt64)) ENGINE = MergeTree ORDER BY toString(j) SETTINGS index_granularity = 1;
INSERT INTO t_json_text_quote SELECT concat('{"a":', toString(number), '}') FROM numbers(20);

-- A setting that the function does not declare keeps the key usable, e.g. a format setting for `toUInt64`.
CREATE TABLE t_unrelated_setting (s String) ENGINE = MergeTree ORDER BY toUInt64(s);
INSERT INTO t_unrelated_setting SELECT toString(number) FROM numbers(1000);
SELECT 'unrelated setting reads in order', countIf(explain LIKE '%Read type: InOrder%' OR explain LIKE '%Read type: InReverseOrder%')
FROM (EXPLAIN PLAN actions = 1 SELECT s FROM t_unrelated_setting ORDER BY toUInt64(s) LIMIT 10
      SETTINGS optimize_read_in_order = 1, output_format_csv_crlf_end_of_line = 1);

SELECT 'declared', name, result_settings FROM system.functions WHERE name IN ('locate', 'DATE_FORMAT') ORDER BY name;

SELECT 'same session';
SELECT 'primary key', count() FROM t_sort WHERE formatDateTime(dt, '%M') = 'May' SETTINGS force_primary_key = 1;
SELECT 'locate primary key', count() FROM t_locate WHERE locate(s, 'b') = 1 SETTINGS force_primary_key = 1;
SELECT 'skip index', count() FROM t_locate_index WHERE locate(s, 'b') = 0 SETTINGS force_data_skipping_indices = 'idx';

SET formatdatetime_parsedatetime_m_is_month_name = 0, function_locate_has_mysql_compatible_argument_order = 0;
SELECT 'changed session';
SELECT 'primary key', count() FROM t_sort WHERE formatDateTime(dt, '%M') = '05';
SELECT 'primary key expected', count() FROM t_sort WHERE formatDateTime(dt, '%M') = '05' SETTINGS use_primary_key = 0;
-- The filter pushed into the subquery uses the outer setting for `%M`.
SELECT 'pushed filter', count() FROM (SELECT * FROM t_sort SETTINGS formatdatetime_parsedatetime_m_is_month_name = 1)
WHERE formatDateTime(dt, '%M') = '05' SETTINGS analyze_index_match_key_by_structure = 1, use_query_condition_cache = 0;
SELECT 'primary key forced', count() FROM t_sort WHERE formatDateTime(dt, '%M') = '05' SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'shared prefix uses the index', count() FROM t_shared_prefix WHERE lower(s) = '5' SETTINGS force_primary_key = 1;
SELECT 'distinct in order', count() FROM (SELECT DISTINCT b, formatDateTime(dt, '%M') FROM t_sort) SETTINGS optimize_distinct_in_order = 1, optimize_read_in_order = 1;
SELECT 'read in order', groupArray(k) = arraySort(groupArray(k)) FROM (SELECT formatDateTime(dt, '%M') AS k FROM t_sort ORDER BY k SETTINGS optimize_read_in_order = 1, max_threads = 1);
SELECT 'locate primary key', count() FROM t_locate WHERE locate(s, 'b') = 0;
SELECT 'locate primary key expected', count() FROM t_locate WHERE locate(s, 'b') = 0 SETTINGS use_primary_key = 0;
SELECT 'skip index', count() FROM t_locate_index WHERE locate(s, 'b') = 2;
SELECT 'skip index expected', count() FROM t_locate_index WHERE locate(s, 'b') = 2 SETTINGS use_skip_indexes = 0;
SELECT 'nested sample', count() FROM t_nested_sample SAMPLE 0.5;
SELECT 'nested sample without primary key', count() FROM t_nested_sample SAMPLE 0.5 SETTINGS use_primary_key = 0;
SELECT 'nested sample expected', count() FROM t_nested_sample WHERE cityHash64(s, upper(formatDateTime(toDateTime('2024-05-01 00:05:00', 'UTC'), '%M'))) < 9223372036854775808;
SELECT 'lambda primary key', count() FROM t_lambda WHERE arrayMap(x -> formatDateTime(x, '%M'), [dt]) = ['05'];
SELECT 'lambda primary key expected', count() FROM t_lambda WHERE arrayMap(x -> formatDateTime(x, '%M'), [dt]) = ['05'] SETTINGS use_primary_key = 0;
SELECT 'partition filter', count() FROM t_part WHERE formatDateTime(dt, '%M') = '05' SETTINGS optimize_use_implicit_projections = 0;
SELECT 'partition filter expected', count() FROM t_part WHERE formatDateTime(dt, '%M') = '05'
SETTINGS use_partition_pruning = 0, use_primary_key = 0, optimize_use_implicit_projections = 0;
SELECT 'groups per partition', count() FROM (SELECT formatDateTime(dt, '%M') AS k FROM t_part GROUP BY k)
SETTINGS allow_aggregate_partitions_independently = 1, force_aggregate_partitions_independently = 1, optimize_use_implicit_projections = 0;
SELECT 'groups expected', count() FROM (SELECT formatDateTime(dt, '%M') AS k FROM t_part GROUP BY k)
SETTINGS allow_aggregate_partitions_independently = 0, optimize_use_implicit_projections = 0;

-- The full scan runs first: the query condition cache would otherwise give it the granules the query with the index selected.
SET precise_float_parsing = 0;
SELECT 'json float expected', count() FROM t_json_float WHERE JSONExtractFloat(j, 'x') = 1.6724999999999999 SETTINGS use_primary_key = 0;
SELECT 'json float', count() FROM t_json_float WHERE JSONExtractFloat(j, 'x') = 1.6724999999999999;
SET precise_float_parsing = 1;
SET date_time_overflow_behavior = 'throw';
SELECT 'json overflow expected', count() FROM t_json_overflow WHERE JSONExtract(s, 'DateTime') = toDateTime(0) SETTINGS use_primary_key = 0;
SELECT 'json overflow', count() FROM t_json_overflow WHERE JSONExtract(s, 'DateTime') = toDateTime(0);
SET date_time_overflow_behavior = 'ignore';
SET bool_true_representation = 'false', bool_false_representation = 'true';
SELECT 'bool cast expected', count() FROM t_bool_cast WHERE CAST(s AS Bool) = true SETTINGS use_primary_key = 0;
SELECT 'bool cast', count() FROM t_bool_cast WHERE CAST(s AS Bool) = true;
SET bool_true_representation = 'true', bool_false_representation = 'false';
SET input_format_try_infer_dates = 0;
SELECT 'json inference expected', count() FROM t_json_inference WHERE dynamicType(getSubcolumn(CAST(s AS JSON), 'a')) = 'DateTime'
SETTINGS use_primary_key = 0;
SELECT 'json inference', count() FROM t_json_inference WHERE dynamicType(getSubcolumn(CAST(s AS JSON), 'a')) = 'DateTime';
SET format_csv_delimiter = ';', type_json_skip_null_typed_paths = 1;
SELECT 'format row expected', count() FROM t_format_row WHERE formatRowNoNewline('CSV', x, y) = '0;50' SETTINGS use_primary_key = 0;
SELECT 'format row', count() FROM t_format_row WHERE formatRowNoNewline('CSV', x, y) = '0;50';
SELECT 'json string expected', count() FROM t_json_string WHERE toJSONString(j) = '{}' SETTINGS use_primary_key = 0;
SELECT 'json string', count() FROM t_json_string WHERE toJSONString(j) = '{}';
SELECT 'json to string expected', count() FROM t_json_to_string WHERE toString(j) = '{}' SETTINGS use_primary_key = 0;
SELECT 'json to string', count() FROM t_json_to_string WHERE toString(j) = '{}';
SELECT 'json raw quote expected', count() FROM t_json_raw_quote WHERE JSONExtractRaw(j, 'a') = '"1"'
SETTINGS output_format_json_quote_64bit_integers = 1, use_primary_key = 0;
SELECT 'json raw quote', count() FROM t_json_raw_quote WHERE JSONExtractRaw(j, 'a') = '"1"'
SETTINGS output_format_json_quote_64bit_integers = 1, type_json_skip_null_typed_paths = 0;
SELECT 'json text quote expected', count() FROM t_json_text_quote WHERE toString(j) = '{"a":"1"}'
SETTINGS output_format_json_quote_64bit_integers = 1, use_primary_key = 0;
SELECT 'json text quote', count() FROM t_json_text_quote WHERE toString(j) = '{"a":"1"}'
SETTINGS output_format_json_quote_64bit_integers = 1, type_json_skip_null_typed_paths = 0;
SELECT 'keep nullable expected', count() FROM t_keep_nullable WHERE isNull(toUInt64(d)) SETTINGS cast_keep_nullable = 1, use_primary_key = 0;
SELECT 'keep nullable', count() FROM t_keep_nullable WHERE isNull(toUInt64(d)) SETTINGS cast_keep_nullable = 1;
SELECT 'json raw time format expected', count() FROM t_json_raw_time_format WHERE JSONExtractRaw(j, 'a') = '"1704067200"'
SETTINGS date_time_output_format = 'unix_timestamp', type_json_skip_null_typed_paths = 0, use_primary_key = 0;
SELECT 'json raw time format', count() FROM t_json_raw_time_format WHERE JSONExtractRaw(j, 'a') = '"1704067200"'
SETTINGS date_time_output_format = 'unix_timestamp', type_json_skip_null_typed_paths = 0;
SELECT 'json setting keeps array key', x FROM t_array_element WHERE x[1] = 2 SETTINGS json_type_escape_dots_in_keys = 1, force_primary_key = 1;
SELECT 'json has expected', count() FROM t_json_has WHERE JSONHas(j, 'a') = 0 SETTINGS use_primary_key = 0;
SELECT 'json has', count() FROM t_json_has WHERE JSONHas(j, 'a') = 0;
SET optimize_if_transform_strings_to_enum = 1, optimize_if_transform_const_strings_to_lowcardinality = 1,
    input_format_try_infer_datetimes_only_datetime64 = 1;
SELECT 'if of numbers uses the index', count() FROM t_if_numbers WHERE if(x >= 0, -x, x) = -5 SETTINGS force_primary_key = 1;
SELECT 'cast to a number uses the index', count() FROM t_cast_number WHERE CAST(s AS UInt64) = 5 SETTINGS force_primary_key = 1;
SELECT 'integer addition uses the index', count() FROM t_plus_int WHERE x + 1 = 5
SETTINGS decimal_check_overflow = 0, date_time_overflow_behavior = 'saturate', force_primary_key = 1;
SELECT 'text comparison in a lambda uses the index', count() FROM t_lambda_text WHERE mapContainsKey(fm, 'abc')
SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE t_format_row;
DROP TABLE t_json_string;
DROP TABLE t_json_to_string;
DROP TABLE t_if_numbers;
DROP TABLE t_cast_number;
DROP TABLE t_json_inference;
DROP TABLE t_json_has;
DROP TABLE t_json_float;
DROP TABLE t_json_overflow;
DROP TABLE t_bool_cast;
DROP TABLE t_unrelated_setting;
DROP TABLE t_shared_prefix;
DROP TABLE t_lambda_text;
DROP TABLE t_plus_int;
DROP TABLE t_keep_nullable;
DROP TABLE t_json_raw_time_format;
DROP TABLE t_array_element;
DROP TABLE t_json_raw_quote;
DROP TABLE t_json_text_quote;
DROP TABLE t_sort;
DROP TABLE t_locate;
DROP TABLE t_locate_index;
DROP TABLE t_nested;
DROP TABLE t_nested_sample;
DROP TABLE t_lambda;
DROP TABLE t_part;
