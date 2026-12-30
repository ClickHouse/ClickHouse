SET use_query_condition_cache = 0;

CREATE TABLE t_float_decimal_key_condition (x Float32) ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_float_decimal_key_condition;

INSERT INTO t_float_decimal_key_condition VALUES (0.1);
INSERT INTO t_float_decimal_key_condition VALUES (0.5);
INSERT INTO t_float_decimal_key_condition VALUES (5);

-- Float32 0.1 is slightly greater than Decimal 0.1 when both are converted to Float64.
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE x != CAST('0.1' AS Decimal(10, 1)) ORDER BY x);
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE NOT (x = CAST('0.1' AS Decimal(10, 1))) ORDER BY x);
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE CAST('0.1' AS Decimal(10, 1)) < x ORDER BY x);
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE x = CAST('0.5' AS Nullable(Decimal(10, 1))) ORDER BY x);

-- `DateTime64` and `Time64` are compared with floats as `Float64` too.
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE x != toDateTime64('1970-01-01 00:00:00.1', 1, 'UTC') ORDER BY x);
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE x != toTime64('00:00:00.1', 1) ORDER BY x);
SELECT groupArray(x) FROM (SELECT x FROM t_float_decimal_key_condition WHERE x = toDateTime64('1970-01-01 00:00:00.5', 1, 'UTC') ORDER BY x);

INSERT INTO FUNCTION file(currentDatabase() || '_float_decimal_key_condition.parquet', Parquet)
SELECT x FROM t_float_decimal_key_condition ORDER BY x
SETTINGS output_format_parquet_row_group_size = 1, engine_file_truncate_on_insert = 1;

SELECT groupArray(x) FROM
(
    SELECT x FROM file(currentDatabase() || '_float_decimal_key_condition.parquet', Parquet, 'x Float32')
    WHERE x != CAST('0.1' AS Decimal(10, 1)) ORDER BY x
    SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1
);

DROP TABLE t_float_decimal_key_condition;
