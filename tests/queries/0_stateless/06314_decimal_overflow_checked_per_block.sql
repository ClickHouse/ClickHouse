-- `+` and `-` of Decimal32 and Decimal64 check for an overflow once per block: the results must equal the Decimal128
-- ones, and a block with one overflowing row in the middle must throw.

DROP TABLE IF EXISTS t_decimal_overflow;

CREATE TABLE t_decimal_overflow
(
    i UInt32,
    a64 Decimal64(2),
    b64 Decimal64(2),
    a32 Decimal32(2),
    b32 Decimal32(2),
    o64 Decimal64(2), -- large only in the row i = 5000
    o32 Decimal32(2),
    z64 Decimal64(2), -- small and not negative
    z32 Decimal32(2),
    t1 DateTime64(3, 'UTC'),
    t2 DateTime64(3, 'UTC')
)
ENGINE = MergeTree ORDER BY i;

INSERT INTO t_decimal_overflow
SELECT
    number,
    toDecimal64(((intHash64(number) % 2000000001) - 1000000000) / 100, 2),
    toDecimal64(((intHash64(number + 100000) % 2000000001) - 1000000000) / 100, 2),
    toDecimal32(((intHash64(number) % 20001) - 10000) / 100, 2),
    toDecimal32(((intHash64(number + 100000) % 20001) - 10000) / 100, 2),
    if(number = 5000, toDecimal64('9999999999999999.99', 2) * 9, toDecimal64(number % 100, 2)),
    if(number = 5000, toDecimal32('9999999.99', 2) * 2, toDecimal32(number % 100, 2)),
    toDecimal64(number % 100, 2),
    toDecimal32(number % 100, 2),
    toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(intHash64(number) % 1000000000000),
    toDateTime64('2020-01-01 00:00:00', 3, 'UTC') - toIntervalMillisecond(intHash64(number + 100000) % 1000000000000)
FROM numbers(10000);

-- The results equal the ones of the Decimal128 operations.
SELECT
    countIf(a64 + b64 != toDecimal128(a64, 2) + toDecimal128(b64, 2)),
    countIf(a64 - b64 != toDecimal128(a64, 2) - toDecimal128(b64, 2)),
    countIf(1 - a64 != 1 - toDecimal128(a64, 2)),
    countIf(1 + a64 != 1 + toDecimal128(a64, 2)),
    countIf(a64 - 1 != toDecimal128(a64, 2) - 1),
    countIf(a64 + 1 != toDecimal128(a64, 2) + 1),
    countIf(a64 + toDecimal64('1.25', 2) != toDecimal128(a64, 2) + toDecimal128('1.25', 2)),
    countIf(toDecimal64('-1.25', 2) - a64 != toDecimal128('-1.25', 2) - toDecimal128(a64, 2)),
    countIf(toDecimal64('2.5', 1) - a64 != toDecimal128('2.5', 1) - toDecimal128(a64, 2)),
    countIf(a64 - toDecimal64('2.5', 1) != toDecimal128(a64, 2) - toDecimal128('2.5', 1))
FROM t_decimal_overflow;

SELECT
    countIf(a32 + b32 != toDecimal128(a32, 2) + toDecimal128(b32, 2)),
    countIf(a32 - b32 != toDecimal128(a32, 2) - toDecimal128(b32, 2)),
    countIf(1 - a32 != 1 - toDecimal128(a32, 2)),
    countIf(a32 + 1 != toDecimal128(a32, 2) + 1),
    countIf(toDecimal32('2.5', 1) - a32 != toDecimal128('2.5', 1) - toDecimal128(a32, 2)),
    countIf(a32 - toDecimal32('2.5', 1) != toDecimal128(a32, 2) - toDecimal128('2.5', 1))
FROM t_decimal_overflow;

-- DateTime64 subtraction.
SELECT countIf((t1 - t2) * 1000 != toUnixTimestamp64Milli(t1) - toUnixTimestamp64Milli(t2)) FROM t_decimal_overflow;

-- One overflowing row in the middle of the table.
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o64 + o64); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal64('9999999999999999.99', 2) * 9 + o64); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o64 + toDecimal64('9999999999999999.99', 2) * 9); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o64 - -o64); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal64('-9999999999999999.99', 2) * 9 - o64); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o64 - toDecimal64('-9999999999999999.99', 2) * 9); -- { serverError DECIMAL_OVERFLOW }

SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o32 + o32); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal32('9999999.99', 2) * 2 + o32); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o32 + toDecimal32('9999999.99', 2) * 2); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o32 - -o32); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal32('-9999999.99', 2) * 2 - o32); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(o32 - toDecimal32('-9999999.99', 2) * 2); -- { serverError DECIMAL_OVERFLOW }

-- The same rows without the overflowing one.
SELECT
    countIf(o64 + o64 != toDecimal128(o64, 2) * 2),
    countIf(toDecimal64('9999999999999999.99', 2) * 9 + o64 != toDecimal128('89999999999999999.91', 2) + toDecimal128(o64, 2)),
    countIf(toDecimal64('-9999999999999999.99', 2) * 9 - o64 != toDecimal128('-89999999999999999.91', 2) - toDecimal128(o64, 2)),
    countIf(o32 + o32 != toDecimal128(o32, 2) * 2),
    countIf(toDecimal32('9999999.99', 2) * 2 + o32 != toDecimal128('19999999.98', 2) + toDecimal128(o32, 2)),
    countIf(toDecimal32('-9999999.99', 2) * 2 - o32 != toDecimal128('-19999999.98', 2) - toDecimal128(o32, 2))
FROM t_decimal_overflow WHERE i != 5000;

-- A constant whose scaling overflows (the wrapped constant would not overflow with these rows).
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal64(-92233720368547759, 0) - z64); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(z64 + toDecimal64(92233720368547759, 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(toDecimal32(-21474837, 0) - z32); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM t_decimal_overflow WHERE NOT ignore(z32 + toDecimal32(21474837, 0)); -- { serverError DECIMAL_OVERFLOW }

-- Without rows nothing overflows.
SELECT toDecimal64(92233720368547759, 0) - a64, a32 + toDecimal32(21474837, 0) FROM t_decimal_overflow WHERE i > 100000;
SELECT toDecimal64(92233720368547759, 0) - x FROM (SELECT materialize(toDecimal64(1, 2)) AS x WHERE 0);

-- DateTime64 subtraction that overflows.
SELECT materialize(toDateTime64('2262-04-11 00:00:00', 9, 'UTC')) - materialize(toDateTime64('1900-01-01 00:00:00', 9, 'UTC')); -- { serverError DECIMAL_OVERFLOW }

DROP TABLE t_decimal_overflow;
