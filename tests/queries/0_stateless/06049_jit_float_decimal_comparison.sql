-- Tags: no-fasttest, no-msan
-- no-fasttest: the Fast test build has no embedded compiler, so nothing is JIT-compiled and the check of the compilation
--              cannot hold.
-- no-msan: the MSan build disables the embedded compiler too.

-- The JIT compiles the comparisons of a float with a `Decimal32` or `Decimal64`, as `FunctionComparison` makes them: both
-- converted to `Float64`. A `Decimal128` is compared without the JIT. The results are the same with and without the JIT.

DROP TABLE IF EXISTS t_float_decimal;
CREATE TABLE t_float_decimal (f Float64, f32 Float32, d32 Decimal32(2), d64 Decimal64(4), d128 Decimal128(2)) ENGINE = Memory;
INSERT INTO t_float_decimal VALUES
    (0.05, 0.05, 0.05, 0.05, 0.05), (0.07, 0.07, 0.06, 0.07, 0.07), (0.29, 0.29, 0.29, 0.29, 0.29), (0.1 + 0.2, 0.3, 0.3, 0.3, 0.3),
    (-0.01, -0.01, -0.01, -0.0001, -0.01), (0, -0., 0, 0, 0), (nan, nan, 0, 0, 0), (inf, inf, 999.99, 99999.9999, 1),
    (-inf, -inf, -999.99, -1, -1);

SET compile_expressions = 1, min_count_to_compile_expression = 0;

SELECT 'columns';
SELECT f, f32, d32, d64,
    (f = d32) + 2 * (f != d32) + 4 * (f < d32) + 8 * (f > d32) + 16 * (f <= d32) + 32 * (f >= d32),
    (d64 = f) + 2 * (d64 != f) + 4 * (d64 < f) + 8 * (d64 > f) + 16 * (d64 <= f) + 32 * (d64 >= f),
    (f32 = d32) + 2 * (f32 != d32) + 4 * (f32 < d32) + 8 * (f32 > d32) + 16 * (f32 <= d32) + 32 * (f32 >= d32),
    (f32 = d64) + 2 * (f32 != d64) + 4 * (f32 < d64) + 8 * (f32 > d64) + 16 * (f32 <= d64) + 32 * (f32 >= d64)
FROM t_float_decimal ORDER BY f, f32 SETTINGS log_comment = '06049_columns';

SELECT 'constants';
SELECT f, f32,
    (f = toDecimal32('0.05', 2)) + 2 * (f != toDecimal32('0.05', 2)) + 4 * (f < toDecimal32('0.07', 2)) + 8 * (f > toDecimal64('0.3', 4))
        + 16 * (toDecimal64('0.29', 2) <= f) + 32 * (toDecimal64('-0.01', 6) >= f),
    (f32 = toDecimal32('0.05', 2)) + 2 * (f32 != toDecimal32('0.3', 1)) + 4 * (f32 < toDecimal32('0.07', 2)) + 8 * (f32 > toDecimal64('0.29', 4))
        + 16 * (toDecimal64('0.29', 2) <= f32) + 32 * (toDecimal64('-0.01', 6) >= f32)
FROM t_float_decimal ORDER BY f, f32 SETTINGS log_comment = '06049_constants';

SELECT 'filter';
SELECT count(), sum(f) FROM t_float_decimal
WHERE f >= toDecimal64('0.06', 2) - toDecimal64('0.01', 2) AND f <= toDecimal64('0.06', 2) + toDecimal64('0.01', 2)
SETTINGS log_comment = '06049_filter';

SELECT 'decimal128';
SELECT f, d128, (f = d128) + 2 * (f != d128) + 4 * (f < d128) + 8 * (f > d128) + 16 * (f <= d128) + 32 * (f >= d128)
FROM t_float_decimal ORDER BY f, f32;

SYSTEM FLUSH LOGS query_log;
SELECT 'compiled';
SELECT log_comment, ProfileEvents['CompiledFunctionExecute'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06049_columns', '06049_constants', '06049_filter')
ORDER BY log_comment;

DROP TABLE t_float_decimal;
