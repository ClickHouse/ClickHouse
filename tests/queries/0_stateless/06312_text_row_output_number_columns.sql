-- `CSV` and `TSV` write number columns with the default serialization directly, and the other columns through their serialization.

DROP VIEW IF EXISTS v_text_numbers;
CREATE VIEW v_text_numbers AS SELECT
    toUInt8(number * 100) AS u8, toUInt16(number * 30000) AS u16, toUInt32(number * 2000000000) AS u32, toUInt64(number) * 9000000000000000000 AS u64,
    bitShiftLeft(toUInt128(number), 100) + 1 AS u128, toInt8(number * 60 - 120) AS i8, toInt16(number * -16000) AS i16, toInt32(number * -1000000000) AS i32,
    toInt64(number) * -4000000000000000000 AS i64, toFloat32(number / 3) AS f32, [nan, inf, -inf, -0.][number + 1] AS f64, toFloat64(number) AS f64_whole,
    toBool(number % 2) AS b, toDate('2020-01-01') + number AS d, CAST(if(number % 2 = 0, 'a', 'b'), 'Enum8(\'a\' = 1, \'b\' = 2)') AS e,
    if(number % 3 = 0, NULL, toInt32(number)) AS n, concat('s\t', toString(number), '"') AS s, toLowCardinality(toString(number % 2)) AS lc, toDecimal32(number, 2) AS dec
FROM numbers(4);

SELECT * FROM v_text_numbers FORMAT CSV;
SELECT * FROM v_text_numbers FORMAT CSVWithNamesAndTypes SETTINGS output_format_csv_crlf_end_of_line = 1;
SELECT * FROM v_text_numbers FORMAT TSV;
SELECT * FROM v_text_numbers FORMAT TSVRaw;
SELECT * FROM v_text_numbers FORMAT TSV SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1, max_block_size = 1;
SELECT f32, f64, f64_whole FROM v_text_numbers FORMAT CSV SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1;

-- Only number columns, and only other columns.
SELECT u64, i8, f64 FROM v_text_numbers FORMAT CSV;
SELECT s, d, n FROM v_text_numbers FORMAT TSV;

-- Totals and extremes are written row by row.
SELECT number % 2 AS k, sum(number) AS s, avg(number) AS a FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k FORMAT CSV SETTINGS extremes = 1;
SELECT number % 2 AS k, sum(number) AS s, avg(number) AS a FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k FORMAT TSV SETTINGS extremes = 1;

SELECT formatRow('CSV', u64, f32, s), formatRow('TSV', i64, f64, b) FROM v_text_numbers;

-- A sparse column is written through its serialization.
DROP TABLE IF EXISTS t_text_numbers_sparse;
CREATE TABLE t_text_numbers_sparse (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO t_text_numbers_sparse SELECT number, if(number % 3 = 0, number, 0) FROM numbers(7);
SELECT k, v FROM t_text_numbers_sparse ORDER BY k FORMAT CSV SETTINGS allow_special_serialization_kinds_in_output_formats = 1;
SELECT k, v FROM t_text_numbers_sparse ORDER BY k FORMAT TSV SETTINGS allow_special_serialization_kinds_in_output_formats = 1;
DROP TABLE t_text_numbers_sparse;

DROP VIEW v_text_numbers;

-- Wide integers, `BFloat16` and decimals.
DROP VIEW IF EXISTS v_text_wide_numbers;
CREATE VIEW v_text_wide_numbers AS SELECT
    toUInt128(number) * toUInt128('100000000000000000000') AS u128, toUInt256(number) * toUInt256('1000000000000000000000000000000') AS u256,
    toInt128(number) * toInt128('-100000000000000000000') AS i128, toInt256(number) * toInt256('-1000000000000000000000000000000') AS i256,
    toBFloat16(number / 4) AS bf16, [nan, inf, -inf, -0.][number + 1]::BFloat16 AS bf16_special,
    toDecimal32(number * 1.5, 2) AS d32, toDecimal32(-number, 0) AS d32_whole, toDecimal64(number / 3, 9) AS d64,
    toDecimal128(number - 1.25, 20) AS d128, toDecimal256(number * -7.125, 40) AS d256,
    toDecimal64(number * 10, 3) AS d64_trailing, toUInt512(number) * toUInt512('1000000000000000000000000000000000000000000000000000000000000000000000000000000000') AS u512,
    toInt512(-number) AS i512, toDecimal512(number - 0.5, 60) AS d512, toString(number) AS s
FROM numbers(4);

SELECT * FROM v_text_wide_numbers FORMAT CSV;
SELECT * FROM v_text_wide_numbers FORMAT TSV;
SELECT * FROM v_text_wide_numbers FORMAT TSVRaw;
SELECT * FROM v_text_wide_numbers FORMAT CSV SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT * FROM v_text_wide_numbers FORMAT TSV SETTINGS output_format_always_write_decimal_point_in_float_and_decimal = 1;
SELECT * FROM v_text_wide_numbers FORMAT TSV SETTINGS output_format_decimal_trailing_zeros = 1, output_format_always_write_decimal_point_in_float_and_decimal = 1;
SELECT toNullable(d64), toLowCardinality(toString(u256)), [d32], (i128, d128) FROM v_text_wide_numbers FORMAT CSV;
SELECT formatRow('CSV', u256, d128, bf16), formatRow('TSV', i128, d64_trailing) FROM v_text_wide_numbers SETTINGS output_format_decimal_trailing_zeros = 1;

DROP VIEW v_text_wide_numbers;
