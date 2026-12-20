-- `sum`, `avg` and `sumCount` of Decimal32 and Decimal64 values add a batch of rows without negative values to the
-- Decimal128 totals with one 64-bit addition per row, and increment the high half of a total on a carry. A batch with
-- a negative value takes the 128-bit addition; in compiled code a value takes it from the first negative value of the
-- batch on. Every result must equal the same aggregate of the values converted to Decimal128.

SET max_threads = 1, max_block_size = 1000;

-- 16 blocks of 1000 rows, in order, 4 keys in each block.
-- Blocks 0-3 have negative values: key 0 the smallest Decimal(18, 2), key 1 small ones, key 2 values of both signs.
-- Blocks 4-9 have none: the negative totals of keys 0 and 1 become non-negative, and the total of key 0 then
-- crosses a multiple of 2^64 every 18 or 19 rows.
-- Blocks 10 and 11 have one negative value, in their middle.
DROP VIEW IF EXISTS v_decimal_narrow_add;
CREATE VIEW v_decimal_narrow_add AS
SELECT
    number AS n,
    1000 + number % 4 AS k,
    intDiv(number, 1000) AS b,
    multiIf(
        b < 4, multiIf(k = 1000, toDecimal64('-9999999999999999.99', 2), k = 1001, toDecimal64(-1, 2),
            k = 1002, if(number % 8 < 4, toDecimal64(5, 2), toDecimal64(-7, 2)), toDecimal64(0, 2)),
        b < 10, multiIf(k = 1000, toDecimal64('9999999999999999.99', 2), k = 1001, toDecimal64(number % 3, 2),
            k = 1002, toDecimal64(3, 2), toDecimal64('0.01', 2)),
        b < 12, if(number % 1000 = 500, toDecimal64('-0.01', 2), toDecimal64('9999999999999999.99', 2)),
        toDecimal64(number % 100, 2)) AS d64,
    multiIf(
        b < 4, multiIf(k = 1000, toDecimal32('-9999999.99', 2), k = 1001, toDecimal32(-1, 2),
            k = 1002, if(number % 8 < 4, toDecimal32(5, 2), toDecimal32(-7, 2)), toDecimal32(0, 2)),
        b < 10, multiIf(k = 1000, toDecimal32('9999999.99', 2), k = 1001, toDecimal32(number % 3, 2),
            k = 1002, toDecimal32(3, 2), toDecimal32('0.01', 2)),
        b < 12, if(number % 1000 = 500, toDecimal32('-0.01', 2), toDecimal32('9999999.99', 2)),
        toDecimal32(number % 100, 2)) AS d32
FROM numbers(16000);

SELECT 'interpreted';
SELECT
    k,
    sum(d64) AS s64,
    s64 = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sumCount(d64) = sumCount(toDecimal128(d64, 2)),
    sum(d32) AS s32,
    s32 = sum(toDecimal128(d32, 2)),
    avg(d32) = avg(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0;

-- `sum` and `avg` of one column are fused into `sumCount` by default; also check them on their own.
SELECT 'interpreted, not fused';
SELECT
    k,
    sum(d64) = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sum(d32) = sum(toDecimal128(d32, 2)),
    avg(d32) = avg(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0, optimize_syntax_fuse_functions = 0;

SELECT 'If, Nullable with few and with many NULLs';
SELECT
    k,
    sumIf(d64, n % 3 != 0) = sumIf(toDecimal128(d64, 2), n % 3 != 0),
    avgIf(d32, n % 3 != 0) = avgIf(toDecimal128(d32, 2), n % 3 != 0),
    sum(if(n % 50 = 7, NULL, d64)) = sum(if(n % 50 = 7, NULL, toDecimal128(d64, 2))),
    avg(if(n % 50 = 7, NULL, d32)) = avg(if(n % 50 = 7, NULL, toDecimal128(d32, 2))),
    sum(if(n % 5 = 0, NULL, d64)) = sum(if(n % 5 = 0, NULL, toDecimal128(d64, 2)))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0, optimize_syntax_fuse_functions = 0;

-- With `group_by_overflow_mode = 'any'` the rows of the keys over the limit have no state.
SELECT 'rows without a state';
SELECT
    k,
    sum(d64) = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sum(d32) = sum(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0, optimize_syntax_fuse_functions = 0, max_rows_to_group_by = 2, group_by_overflow_mode = 'any';

-- `sumCount`, the fused form, is not compiled, so the compiled checks turn the fusion off.
SELECT 'compiled';
SELECT
    k,
    sum(d64) AS s64,
    s64 = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sum(d32) AS s32,
    s32 = sum(toDecimal128(d32, 2)),
    avg(d32) = avg(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_syntax_fuse_functions = 0;

-- A compiled function whose argument is Nullable takes the 128-bit addition; the others still take the 64-bit one.
SELECT 'compiled, Nullable';
SELECT
    k,
    sum(if(n % 50 = 7, NULL, d64)) = sum(if(n % 50 = 7, NULL, toDecimal128(d64, 2))),
    avg(if(n % 5 = 0, NULL, d32)) = avg(if(n % 5 = 0, NULL, toDecimal128(d32, 2))),
    sum(d64) = sum(toDecimal128(d64, 2)),
    count()
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_syntax_fuse_functions = 0;

SELECT 'compiled, without key';
SELECT
    sum(d64) = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sum(d32) = sum(toDecimal128(d32, 2)),
    avg(d32) = avg(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_syntax_fuse_functions = 0;

SELECT 'two-level, merged from 4 threads';
SELECT
    k,
    sum(d64) = sum(toDecimal128(d64, 2)),
    avg(d64) = avg(toDecimal128(d64, 2)),
    sum(d32) = sum(toDecimal128(d32, 2))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS max_threads = 4, max_block_size = 100, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

SELECT 'states';
SELECT k, hex(sumState(d64)), hex(avgState(d64)), hex(sumState(d32))
FROM v_decimal_narrow_add
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0;

-- `-If` on rows without a state: from block 4 on, the odd keys become new keys over the limit, so flags and null places
-- alternate; a compiled `x32` negative in rows where `d64` is not; a negative value only in the last row of each block,
-- interpreted and compiled.
SELECT 'If on rows without a state, negatives in different rows';
SELECT
    g,
    sumIf(d64, n % 3 != 0) = sumIf(toDecimal128(d64, 2), n % 3 != 0),
    avgIf(d32, n % 3 != 0) = avgIf(toDecimal128(d32, 2), n % 3 != 0),
    count()
FROM (SELECT n, if(b < 4, k, k + 10 * (n % 2)) AS g, d64, d32 FROM v_decimal_narrow_add)
GROUP BY g
ORDER BY g
SETTINGS compile_aggregate_expressions = 0, optimize_syntax_fuse_functions = 0, max_rows_to_group_by = 2, group_by_overflow_mode = 'any';

SELECT
    k,
    sum(d64) = sum(toDecimal128(d64, 2)),
    sum(x32) = sum(toDecimal128(x32, 2)),
    avg(x32) = avg(toDecimal128(x32, 2))
FROM (SELECT k, d64, if(b >= 12 AND n % 250 = 17, toDecimal32(-3, 2), d32) AS x32 FROM v_decimal_narrow_add)
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_syntax_fuse_functions = 0;

SELECT
    k,
    sum(y64) = sum(toDecimal128(y64, 2)),
    avg(y64) = avg(toDecimal128(y64, 2))
FROM (SELECT k, if(n % 1000 = 999, toDecimal64('-0.01', 2), toDecimal64('9999999999999999.99', 2)) AS y64 FROM v_decimal_narrow_add)
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 0;

SELECT
    k,
    sum(y64) = sum(toDecimal128(y64, 2)),
    avg(y64) = avg(toDecimal128(y64, 2))
FROM (SELECT k, if(n % 1000 = 999, toDecimal64('-0.01', 2), toDecimal64('9999999999999999.99', 2)) AS y64 FROM v_decimal_narrow_add)
GROUP BY k
ORDER BY k
SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_syntax_fuse_functions = 0;

DROP VIEW v_decimal_narrow_add;
