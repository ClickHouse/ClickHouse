-- A conversion between decimals that are stored in the same way (the same width and scale) changes only the type.
-- The values stay as they are, with every kind of `CAST`, in `Nullable` and in containers.

DROP TABLE IF EXISTS t_decimal_precision;

CREATE TABLE t_decimal_precision
(
    d32 Decimal(5, 2), d64 Decimal(15, 2), d128 Decimal(30, 4), d256 Decimal(45, 6), d512 Decimal(100, 8),
    n128 Nullable(Decimal(30, 4)), a128 Array(Decimal(30, 4)), t128 Tuple(Decimal(30, 4), Nullable(Decimal(15, 2)))
) ENGINE = Memory;

INSERT INTO t_decimal_precision
SELECT
    reinterpret(toInt32(cityHash64(number, 1) % 199999) - 99999, 'Decimal(5, 2)') AS d32,
    reinterpret(toInt64(cityHash64(number, 2) % 1999999999999999) - 999999999999999, 'Decimal(15, 2)') AS d64,
    reinterpret(toInt128(cityHash64(number, 3)) * toInt64(cityHash64(number, 4) % 100000000000) * if(number % 2, 1, -1), 'Decimal(30, 4)') AS d128,
    reinterpret(toInt256(cityHash64(number, 5)) * cityHash64(number, 6) * toInt64(cityHash64(number, 7) % 10000000) * if(number % 3, 1, -1), 'Decimal(45, 6)') AS d256,
    reinterpret(toInt512(cityHash64(number, 8)) * cityHash64(number, 9) * cityHash64(number, 10) * cityHash64(number, 11) * cityHash64(number, 12) * if(number % 5, 1, -1), 'Decimal(100, 8)') AS d512,
    if(number % 7 = 0, NULL, d128), [d128, -d128, d128 / 2], (d128, if(number % 4 = 0, NULL, d64))
FROM numbers(1000);

SELECT 'Types';
SELECT toTypeName(CAST(d32, 'Decimal(9, 2)')), toTypeName(CAST(d64, 'Decimal(18, 2)')), toTypeName(CAST(d128, 'Decimal(38, 4)')),
    toTypeName(CAST(d256, 'Decimal(76, 6)')), toTypeName(CAST(d512, 'Decimal(153, 8)')), toTypeName(CAST(n128, 'Nullable(Decimal(38, 4))')),
    toTypeName(CAST(a128, 'Array(Decimal(38, 4))')), toTypeName(CAST(t128, 'Tuple(Decimal(38, 4), Nullable(Decimal(18, 2)))'))
FROM t_decimal_precision LIMIT 1;

-- The text of a decimal does not depend on its precision, so equal values have equal text.
SELECT 'Rows with a changed value';
SELECT
    countIf(toString(CAST(d32, 'Decimal(9, 2)')) != toString(d32)), countIf(toString(CAST(d64, 'Decimal(18, 2)')) != toString(d64)),
    countIf(toString(CAST(d128, 'Decimal(38, 4)')) != toString(d128)), countIf(toString(CAST(d256, 'Decimal(76, 6)')) != toString(d256)),
    countIf(toString(CAST(d512, 'Decimal(153, 8)')) != toString(d512)),
    countIf(toString(CAST(n128, 'Nullable(Decimal(38, 4))')) IS DISTINCT FROM toString(n128)),
    countIf(toString(CAST(a128, 'Array(Decimal(38, 4))')) != toString(a128)),
    countIf(toString(CAST(t128, 'Tuple(Decimal(38, 4), Nullable(Decimal(18, 2)))')) != toString(t128))
FROM t_decimal_precision;

SELECT 'Kinds of conversion';
SELECT
    countIf(accurateCast(d128, 'Decimal(38, 4)') != d128), countIf(accurateCastOrNull(d128, 'Decimal(38, 4)') IS DISTINCT FROM d128),
    countIf(accurateCastOrDefault(d128, 'Decimal(38, 4)') != d128), countIf(d128::Decimal(38, 4) != d128),
    countIf(CAST(d128, 'Nullable(Decimal(38, 4))') IS DISTINCT FROM d128), countIf(CAST(n128, 'Nullable(Decimal(35, 4))') IS DISTINCT FROM n128),
    countIf(accurateCastOrNull(n128, 'Decimal(38, 4)') IS DISTINCT FROM n128), countIf(toDecimal128(d128, 4) != d128),
    toTypeName(accurateCastOrNull(d128, 'Decimal(38, 4)')), toTypeName(accurateCastOrNull(n128, 'Decimal(38, 4)'))
FROM t_decimal_precision;

SELECT 'Constants';
SELECT CAST(toDecimal128('-12345678901234567890.1234', 4), 'Decimal(38, 4)') AS x, toTypeName(x), isConstant(x),
    CAST(materialize(toDecimal64('1234567890.12', 2)), 'Decimal(18, 2)') AS y, toTypeName(y), isConstant(y),
    CAST(CAST(NULL, 'Nullable(Decimal(30, 4))'), 'Nullable(Decimal(38, 4))') AS z, toTypeName(z);

-- The conversions that do change the values, or the width of them, are next to the ones that do not.
SELECT 'Other scale or width';
SELECT CAST(d128, 'Decimal(38, 6)') AS a, toTypeName(a), CAST(d128, 'Decimal(38, 2)') AS b, toTypeName(b),
    CAST(d64, 'Decimal(38, 2)') AS c, toTypeName(c), CAST(d128, 'Decimal(76, 4)') AS d, toTypeName(d), CAST(d128, 'Decimal(30, 4)') AS e, toTypeName(e)
FROM t_decimal_precision ORDER BY d128 LIMIT 2;

-- The aggregate functions over the converted values, as `sum(if(...))` is calculated.
SELECT 'Aggregation';
SELECT sum(CAST(d128, 'Decimal(38, 4)')) = sum(d128), sumIf(CAST(d128, 'Decimal(38, 4)'), d32 > 0) = sumIf(d128, d32 > 0),
    sum(if(d32 > 0, d128, 0)) = sumIf(d128, d32 > 0), sum(if(d32 > 0, d128, 0)), toTypeName(sum(if(d32 > 0, d128, 0))),
    sum(if(d32 > 0, d64, 0)) = sumIf(d64, d32 > 0), sum(if(d32 > 0, d64, 0)), toTypeName(sum(if(d32 > 0, d64, 0))),
    max(CAST(d256, 'Decimal(76, 6)')) = max(d256), uniqExact(CAST(d512, 'Decimal(153, 8)')) = uniqExact(d512)
FROM t_decimal_precision;

-- The result of the conversion is written to a table and read back.
DROP TABLE IF EXISTS t_decimal_precision_wide;
CREATE TABLE t_decimal_precision_wide (d128 Decimal(38, 4), n128 Nullable(Decimal(38, 4))) ENGINE = MergeTree ORDER BY d128;
INSERT INTO t_decimal_precision_wide SELECT d128, n128 FROM t_decimal_precision;
SELECT 'Inserted', count(), sum(d128) = (SELECT sum(d128) FROM t_decimal_precision), sum(n128) = (SELECT sum(n128) FROM t_decimal_precision), countIf(n128 IS NULL)
FROM t_decimal_precision_wide;

DROP TABLE t_decimal_precision_wide;
DROP TABLE t_decimal_precision;
