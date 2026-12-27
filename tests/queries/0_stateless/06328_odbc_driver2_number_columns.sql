SELECT * FROM (SELECT number::UInt8 AS u8, (number - 2)::Int16 AS i16, number * 1000000007 AS u64, -number::Int64 AS i64, number / 3 AS f64, toFloat32(number / 7) AS f32, toDecimal64(number / 7, 4) AS d64, toDecimal32(-number, 2) AS d32, toUInt256(number) * toUInt256('1000000000000000000000') AS u256, toInt128(-number) AS i128, toBFloat16(number) AS bf16, if(number % 2, NULL, number) AS n, toLowCardinality(number) AS lc, toString(number) AS s, number::Nullable(Float64) AS nf FROM numbers(4)) FORMAT ODBCDriver2;
SELECT 1 AS a, 2.5 AS b, toDecimal128(-3.25, 3) AS c FORMAT ODBCDriver2;
SELECT number % 3 AS k, count() AS c FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k FORMAT ODBCDriver2;
SELECT inf AS a, -inf AS b, nan AS c, -0. AS d, 1e300 AS e FORMAT ODBCDriver2 SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT toDecimal64(1.5, 4) AS d FORMAT ODBCDriver2 SETTINGS output_format_decimal_trailing_zeros = 1;
