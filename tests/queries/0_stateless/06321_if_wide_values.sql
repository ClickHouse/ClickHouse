-- The function `if` over values of 128 bits and wider (numbers, decimals, `UUID`, `IPv6`): every combination of
-- a column and a constant in the branches, branches of the same type and of different types, conditions that
-- change from row to row, that hold for long runs of rows, and that are true or false for a row in a hundred.
-- Every line has the number of rows where `if` differs from the choice by `arrayElement`, which is zero,
-- and a checksum of the values of `if`.

DROP TABLE IF EXISTS t_if_wide;

CREATE TABLE t_if_wide
(
    c UInt8, r UInt8, s UInt8,
    i64 Int64, u64 UInt64, d64 Decimal(18, 4), s64 Decimal(18, 2),
    i128 Int128, j128 Int128, u128 UInt128, v128 UInt128,
    i256 Int256, j256 Int256, u256 UInt256, v256 UInt256,
    i512 Int512, j512 Int512,
    d128 Decimal(38, 4), e128 Decimal(38, 4),
    d256 Decimal(76, 4), e256 Decimal(76, 4),
    d512 Decimal(153, 4), e512 Decimal(153, 4),
    uuid1 UUID, uuid2 UUID,
    ip1 IPv6, ip2 IPv6
) ENGINE = Memory;

-- The condition `c` has zeros, ones and other non-zero values in random order.
-- The condition `r` goes over the kinds of the groups of 1024 rows that are processed at once: zeros, non-zero values,
-- one row of the other kind (the first or the last one of the group), 16 and 17 rows of the other kind, random values.
-- The condition `s` is true once in 97 rows. All the bytes of the values are random.
INSERT INTO t_if_wide
WITH
    sipHash128(number, 1) AS h1, sipHash128(number, 2) AS h2, sipHash128(number, 3) AS h3, sipHash128(number, 4) AS h4,
    sipHash128(number, 5) AS h5, sipHash128(number, 6) AS h6, sipHash128(number, 7) AS h7, sipHash128(number, 8) AS h8,
    [1, 2, 255, 128][cityHash64(number, 97) % 4 + 1] AS nonzero,
    (0, 1, 63, 64, 65, 127, 200, 300, 400, 500, 600, 700, 800, 900, 1022, 1023) AS few
SELECT
    [0, 1, 0, 2, 255, 0, 1, 128][cityHash64(number) % 8 + 1],
    multiIf(
        intDiv(number, 1024) = 0, 0,
        intDiv(number, 1024) = 1, nonzero,
        intDiv(number, 1024) = 2, if(number % 1024 = 0, nonzero, 0),
        intDiv(number, 1024) = 3, if(number % 1024 = 1023, nonzero, 0),
        intDiv(number, 1024) = 4, if(number % 1024 IN few, nonzero, 0),
        intDiv(number, 1024) = 5, if(number % 1024 IN few OR number % 1024 = 512, nonzero, 0),
        intDiv(number, 1024) = 6, if(number % 1024 = 0, 0, nonzero),
        intDiv(number, 1024) = 7, if(number % 1024 = 1023, 0, nonzero),
        intDiv(number, 1024) = 8, if(number % 1024 IN few, 0, nonzero),
        intDiv(number, 1024) = 9, if(number % 1024 IN few OR number % 1024 = 512, 0, nonzero),
        intDiv(number, 1024) = 10, cityHash64(number, 99) % 3,
        cityHash64(number, 98) % 2),
    number % 97 = 13,
    reinterpret(substring(h1, 1, 8), 'Int64'), reinterpret(substring(h2, 1, 8), 'UInt64'),
    reinterpret(substring(h3, 1, 8), 'Decimal(18, 4)'), reinterpret(substring(h4, 1, 8), 'Decimal(18, 2)'),
    reinterpret(h1, 'Int128'), reinterpret(h2, 'Int128'), reinterpret(h3, 'UInt128'), reinterpret(h4, 'UInt128'),
    reinterpret(h1 || h2, 'Int256'), reinterpret(h3 || h4, 'Int256'), reinterpret(h5 || h6, 'UInt256'), reinterpret(h7 || h8, 'UInt256'),
    reinterpret(h1 || h2 || h3 || h4, 'Int512'), reinterpret(h5 || h6 || h7 || h8, 'Int512'),
    reinterpret(h5, 'Decimal(38, 4)'), reinterpret(h6, 'Decimal(38, 4)'),
    reinterpret(h5 || h7, 'Decimal(76, 4)'), reinterpret(h6 || h8, 'Decimal(76, 4)'),
    reinterpret(h8 || h7 || h6 || h5, 'Decimal(153, 4)'), reinterpret(h4 || h3 || h2 || h1, 'Decimal(153, 4)'),
    reinterpret(h7, 'UUID'), reinterpret(h8, 'UUID'),
    CAST(h3 AS IPv6), CAST(h4 AS IPv6)
FROM numbers(13000);

SELECT 'Rows by condition', arraySort(groupArray((c, n))) FROM (SELECT c, count() AS n FROM t_if_wide GROUP BY c);
SELECT 'Rows by runs', arraySort(groupArray((r, n))) FROM (SELECT r, count() AS n FROM t_if_wide GROUP BY r);
SELECT 'Rows by the rare condition', arraySort(groupArray((s, n))) FROM (SELECT s, count() AS n FROM t_if_wide GROUP BY s);

SELECT 'Int128',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, i128 AS a, j128 AS b FROM t_if_wide)
WHERE NOT ignore(toInt128('-98765432109876543210987654321098765432') AS ka, toInt128('123456789012345678901234567890123456789') AS kb);

SELECT 'UInt128',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, u128 AS a, v128 AS b FROM t_if_wide)
WHERE NOT ignore(toUInt128('298765432109876543210987654321098765432') AS ka, toUInt128('123456789012345678901234567890123456789') AS kb);

SELECT 'Int256',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, i256 AS a, j256 AS b FROM t_if_wide)
WHERE NOT ignore(toInt256('-9876543210987654321098765432109876543210987654321098765432109876543210987654') AS ka, toInt256('12345678901234567890123456789012345678901234567890123456789012345678901234567') AS kb);

SELECT 'UInt256',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, u256 AS a, v256 AS b FROM t_if_wide)
WHERE NOT ignore(toUInt256('99876543210987654321098765432109876543210987654321098765432109876543210987654') AS ka, toUInt256('12345678901234567890123456789012345678901234567890123456789012345678901234567') AS kb);

SELECT 'Int512',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, i512 AS a, j512 AS b FROM t_if_wide)
WHERE NOT ignore(
    reinterpret(unhex('0123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F00123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F0'), 'Int512') AS ka,
    reinterpret(unhex('F0E1D2C3B4A5968778695A4B3C2D1E0F1032547698BADCFEEFCDAB8967452301F0E1D2C3B4A5968778695A4B3C2D1E0F1032547698BADCFEEFCDAB8967452381'), 'Int512') AS kb);

SELECT 'Decimal128',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, d128 AS a, e128 AS b FROM t_if_wide)
WHERE NOT ignore(toDecimal128('-9876543210987654321098765432109876.5432', 4) AS ka, toDecimal128('1234567890123456789012345678901234.5678', 4) AS kb);

SELECT 'Decimal256',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, d256 AS a, e256 AS b FROM t_if_wide)
WHERE NOT ignore(
    toDecimal256('-987654321098765432109876543210987654321098765432109876543210987654321098.7654', 4) AS ka,
    toDecimal256('123456789012345678901234567890123456789012345678901234567890123456789012.3456', 4) AS kb);

SELECT 'Decimal512',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, d512 AS a, e512 AS b FROM t_if_wide)
WHERE NOT ignore(
    reinterpret(unhex('0123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F00123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F0'), 'Decimal(153, 4)') AS ka,
    reinterpret(unhex('F0E1D2C3B4A5968778695A4B3C2D1E0F1032547698BADCFEEFCDAB8967452301F0E1D2C3B4A5968778695A4B3C2D1E0F1032547698BADCFEEFCDAB8967452381'), 'Decimal(153, 4)') AS kb);

SELECT 'UUID',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, uuid1 AS a, uuid2 AS b FROM t_if_wide)
WHERE NOT ignore(toUUID('01234567-89ab-cdef-fedc-ba9876543210') AS ka, toUUID('f0e1d2c3-b4a5-9687-7869-5a4b3c2d1e0f') AS kb);

SELECT 'IPv6',
    [countIf(if(c, a, b) != [b, a][(c != 0) + 1]), countIf(if(c, a, kb) != [kb, a][(c != 0) + 1]),
     countIf(if(c, ka, b) != [b, ka][(c != 0) + 1]), countIf(if(c, ka, kb) != [kb, ka][(c != 0) + 1])],
    [sum(cityHash64(if(c, a, b))), sum(cityHash64(if(c, a, kb))), sum(cityHash64(if(c, ka, b))), sum(cityHash64(if(c, ka, kb)))]
FROM (SELECT c, ip1 AS a, ip2 AS b FROM t_if_wide)
WHERE NOT ignore(toIPv6('123:4567:89ab:cdef:fedc:ba98:7654:3210') AS ka, toIPv6('f0e1:d2c3:b4a5:9687:7869:5a4b:3c2d:1e0f') AS kb);

-- Branches of different types: the narrower one is extended to the type of the result.
SELECT 'Int128 and Int64', toTypeName(if(c, i128, i64)),
    [countIf(if(c, i128, i64) != [i64, i128][(c != 0) + 1]), countIf(if(c, i64, i128) != [i128, i64][(c != 0) + 1]),
     countIf(if(c, i128, -5) != [-5, i128][(c != 0) + 1]), countIf(if(c, toInt64(-5), i128) != [i128, -5][(c != 0) + 1])],
    [sum(cityHash64(if(c, i128, i64))), sum(cityHash64(if(c, i64, i128))), sum(cityHash64(if(c, i128, -5))), sum(cityHash64(if(c, toInt64(-5), i128)))]
FROM t_if_wide;

SELECT 'UInt128 and Int64', toTypeName(if(c, u128, i64)),
    [countIf(if(c, u128, i64) != [i64, u128][(c != 0) + 1]), countIf(if(c, i64, u128) != [u128, i64][(c != 0) + 1]),
     countIf(if(c, u128, -5) != [-5, u128][(c != 0) + 1]), countIf(if(c, toInt64(-5), u128) != [u128, -5][(c != 0) + 1])],
    [sum(cityHash64(if(c, u128, i64))), sum(cityHash64(if(c, i64, u128))), sum(cityHash64(if(c, u128, -5))), sum(cityHash64(if(c, toInt64(-5), u128)))]
FROM t_if_wide;

SELECT 'Int256 and UInt64', toTypeName(if(c, i256, u64)),
    [countIf(if(c, i256, u64) != [u64, i256][(c != 0) + 1]), countIf(if(c, u64, i256) != [i256, u64][(c != 0) + 1]),
     countIf(if(c, i256, 5) != [5, i256][(c != 0) + 1]), countIf(if(c, 5, i256) != [i256, 5][(c != 0) + 1])],
    [sum(cityHash64(if(c, i256, u64))), sum(cityHash64(if(c, u64, i256))), sum(cityHash64(if(c, i256, 5))), sum(cityHash64(if(c, 5, i256)))]
FROM t_if_wide;

SELECT 'Int256 and Int128', toTypeName(if(c, i256, i128)),
    [countIf(if(c, i256, i128) != [i128, i256][(c != 0) + 1]), countIf(if(c, i128, i256) != [i256, i128][(c != 0) + 1])],
    [sum(cityHash64(if(c, i256, i128))), sum(cityHash64(if(c, i128, i256)))]
FROM t_if_wide;

SELECT 'Int512 and Int128', toTypeName(if(c, i512, i128)),
    [countIf(if(c, i512, i128) != [i128, i512][(c != 0) + 1]), countIf(if(c, i128, i512) != [i512, i128][(c != 0) + 1])],
    [sum(cityHash64(if(c, i512, i128))), sum(cityHash64(if(c, i128, i512)))]
FROM t_if_wide;

-- Decimals of the same scale and of different widths, of different scales, and decimals with integers.
SELECT 'Decimal128 and Decimal64', toTypeName(if(c, d128, d64)), toTypeName(if(c, d128, s64)),
    [countIf(if(c, d128, d64) != [d64, d128][(c != 0) + 1]), countIf(if(c, d64, d128) != [d128, d64][(c != 0) + 1]),
     countIf(if(c, d128, s64) != [s64, d128][(c != 0) + 1]), countIf(if(c, s64, d128) != [d128, s64][(c != 0) + 1])],
    [sum(cityHash64(if(c, d128, d64))), sum(cityHash64(if(c, d64, d128))), sum(cityHash64(if(c, d128, s64))), sum(cityHash64(if(c, s64, d128)))]
FROM t_if_wide;

SELECT 'Decimal256 and Decimal128', toTypeName(if(c, d256, d128)),
    [countIf(if(c, d256, d128) != [d128, d256][(c != 0) + 1]), countIf(if(c, d128, d256) != [d256, d128][(c != 0) + 1])],
    [sum(cityHash64(if(c, d256, d128))), sum(cityHash64(if(c, d128, d256)))]
FROM t_if_wide;

SELECT 'Decimal512 and Decimal128', toTypeName(if(c, d512, d128)),
    [countIf(if(c, d512, d128) != [d128, d512][(c != 0) + 1]), countIf(if(c, d128, d512) != [d512, d128][(c != 0) + 1])],
    [sum(cityHash64(if(c, d512, d128))), sum(cityHash64(if(c, d128, d512)))]
FROM t_if_wide;

SELECT 'Decimal128 and integers', toTypeName(if(c, d128, 0)), toTypeName(if(c, d128, i64 % 1000)),
    [countIf(if(c, d128, 0) != [0, d128][(c != 0) + 1]), countIf(if(c, 0, d128) != [d128, 0][(c != 0) + 1]),
     countIf(if(c, d128, i64 % 1000) != [i64 % 1000, d128][(c != 0) + 1]), countIf(if(c, i64 % 1000, d128) != [d128, i64 % 1000][(c != 0) + 1])],
    [sum(cityHash64(if(c, d128, 0))), sum(cityHash64(if(c, 0, d128))), sum(cityHash64(if(c, d128, i64 % 1000))), sum(cityHash64(if(c, i64 % 1000, d128)))]
FROM t_if_wide;

SELECT 'Decimal256 and integers', toTypeName(if(c, d256, 0)), toTypeName(if(c, d256, i64 % 1000)),
    [countIf(if(c, d256, 0) != [0, d256][(c != 0) + 1]), countIf(if(c, 0, d256) != [d256, 0][(c != 0) + 1]),
     countIf(if(c, d256, i64 % 1000) != [i64 % 1000, d256][(c != 0) + 1]), countIf(if(c, i64 % 1000, d256) != [d256, i64 % 1000][(c != 0) + 1])],
    [sum(cityHash64(if(c, d256, 0))), sum(cityHash64(if(c, 0, d256))), sum(cityHash64(if(c, d256, i64 % 1000))), sum(cityHash64(if(c, i64 % 1000, d256)))]
FROM t_if_wide;

-- The same loops with the other kinds of conditions: `runs of rows`.
SELECT 'Runs',
    [countIf(if(x, i128, j128) != [j128, i128][(x != 0) + 1]), countIf(if(x, d256, kd) != [kd, d256][(x != 0) + 1]),
     countIf(if(x, ki, i512) != [i512, ki][(x != 0) + 1]), countIf(if(x, d128, 0) != [0, d128][(x != 0) + 1]),
     countIf(if(x, ip1, ip2) != [ip2, ip1][(x != 0) + 1]), countIf(if(x, 0, d256) != [d256, 0][(x != 0) + 1]),
     countIf(if(x, i256, i64) != [i64, i256][(x != 0) + 1]), countIf(if(x, uuid1, ku) != [ku, uuid1][(x != 0) + 1])],
    [sum(cityHash64(if(x, i128, j128))), sum(cityHash64(if(x, d256, kd))), sum(cityHash64(if(x, ki, i512))), sum(cityHash64(if(x, d128, 0))),
     sum(cityHash64(if(x, ip1, ip2))), sum(cityHash64(if(x, 0, d256))), sum(cityHash64(if(x, i256, i64))), sum(cityHash64(if(x, uuid1, ku)))]
FROM (SELECT r AS x, * FROM t_if_wide)
WHERE NOT ignore(
    toDecimal256('-987654321098765432109876543210987654321098765432109876543210987654321098.7654', 4) AS kd,
    reinterpret(unhex('0123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F00123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F0'), 'Int512') AS ki,
    toUUID('01234567-89ab-cdef-fedc-ba9876543210') AS ku);

-- The same loops with the other kinds of conditions: `true for a row in a hundred`.
SELECT 'Rarely true',
    [countIf(if(x, i128, j128) != [j128, i128][(x != 0) + 1]), countIf(if(x, d256, kd) != [kd, d256][(x != 0) + 1]),
     countIf(if(x, ki, i512) != [i512, ki][(x != 0) + 1]), countIf(if(x, d128, 0) != [0, d128][(x != 0) + 1]),
     countIf(if(x, ip1, ip2) != [ip2, ip1][(x != 0) + 1]), countIf(if(x, 0, d256) != [d256, 0][(x != 0) + 1]),
     countIf(if(x, i256, i64) != [i64, i256][(x != 0) + 1]), countIf(if(x, uuid1, ku) != [ku, uuid1][(x != 0) + 1])],
    [sum(cityHash64(if(x, i128, j128))), sum(cityHash64(if(x, d256, kd))), sum(cityHash64(if(x, ki, i512))), sum(cityHash64(if(x, d128, 0))),
     sum(cityHash64(if(x, ip1, ip2))), sum(cityHash64(if(x, 0, d256))), sum(cityHash64(if(x, i256, i64))), sum(cityHash64(if(x, uuid1, ku)))]
FROM (SELECT s AS x, * FROM t_if_wide)
WHERE NOT ignore(
    toDecimal256('-987654321098765432109876543210987654321098765432109876543210987654321098.7654', 4) AS kd,
    reinterpret(unhex('0123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F00123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F0'), 'Int512') AS ki,
    toUUID('01234567-89ab-cdef-fedc-ba9876543210') AS ku);

-- The same loops with the other kinds of conditions: `false for a row in a hundred`.
SELECT 'Rarely false',
    [countIf(if(x, i128, j128) != [j128, i128][(x != 0) + 1]), countIf(if(x, d256, kd) != [kd, d256][(x != 0) + 1]),
     countIf(if(x, ki, i512) != [i512, ki][(x != 0) + 1]), countIf(if(x, d128, 0) != [0, d128][(x != 0) + 1]),
     countIf(if(x, ip1, ip2) != [ip2, ip1][(x != 0) + 1]), countIf(if(x, 0, d256) != [d256, 0][(x != 0) + 1]),
     countIf(if(x, i256, i64) != [i64, i256][(x != 0) + 1]), countIf(if(x, uuid1, ku) != [ku, uuid1][(x != 0) + 1])],
    [sum(cityHash64(if(x, i128, j128))), sum(cityHash64(if(x, d256, kd))), sum(cityHash64(if(x, ki, i512))), sum(cityHash64(if(x, d128, 0))),
     sum(cityHash64(if(x, ip1, ip2))), sum(cityHash64(if(x, 0, d256))), sum(cityHash64(if(x, i256, i64))), sum(cityHash64(if(x, uuid1, ku)))]
FROM (SELECT NOT s AS x, * FROM t_if_wide)
WHERE NOT ignore(
    toDecimal256('-987654321098765432109876543210987654321098765432109876543210987654321098.7654', 4) AS kd,
    reinterpret(unhex('0123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F00123456789ABCDEFFEDCBA98765432100F1E2D3C4B5A69788796A5B4C3D2E1F0'), 'Int512') AS ki,
    toUUID('01234567-89ab-cdef-fedc-ba9876543210') AS ku);

-- `Nullable` branches and a `Nullable` condition.
SELECT 'Nullable', toTypeName(if(c, toNullable(d128), e128)), toTypeName(if(c, i256, NULL)),
    [countIf(if(c, toNullable(d128), e128) != [e128, d128][(c != 0) + 1]),
     countIf(if(c, i256, NULL) IS NULL != (c = 0)), countIf(if(c, i256, NULL) != i256), countIf(if(c, NULL, u128) != u128),
     countIf(if(c % 3 = 0, NULL, c)::Nullable(UInt8) AS n, if(n, d256, e256) != [e256, d256][(c != 0 AND c % 3 != 0) + 1])],
    [sum(cityHash64(if(c, toNullable(d128), e128))), sum(cityHash64(if(c, i256, NULL))), sum(cityHash64(if(c, NULL, u128))), sum(cityHash64(if(n, d256, e256)))]
FROM t_if_wide;

-- The sum of the chosen values, as `sum(if(...))` and as `sumIf`.
SELECT 'Sums', sum(if(c, d128, 0)) = sumIf(d128, c != 0), sum(if(c, 0, d128)) = sumIf(d128, c = 0),
    sum(if(c, s64, 0)) = sumIf(s64, c != 0), toTypeName(sum(if(c, s64, 0))), sum(if(c, s64, 0)),
    sum(if(c, i128 % 1000000, 0)) = sumIf(i128 % 1000000, c != 0), sum(if(c, i128 % 1000000, 0))
FROM t_if_wide;

-- Other users of the same choice of wide values: `greatest` and `least` of a column and constants, and a `JOIN`.
SELECT 'greatest and least',
    [countIf(greatest(d128, kd128) != if(d128 > kd128, d128, kd128)), countIf(least(d256, kd256) != if(d256 < kd256, d256, kd256)),
     countIf(greatest(uuid1, ku) != if(uuid1 > ku, uuid1, ku)), countIf(least(ip1, kip) != if(ip1 < kip, ip1, kip)),
     countIf(greatest(i256, ki) != if(i256 > ki, i256, ki))],
    [sum(cityHash64(greatest(d128, kd128))), sum(cityHash64(least(d256, kd256))), sum(cityHash64(greatest(uuid1, ku))),
     sum(cityHash64(least(ip1, kip))), sum(cityHash64(greatest(i256, ki)))]
FROM t_if_wide
WHERE NOT ignore(toDecimal128('1234567890123456789012345678.9012', 4) AS kd128,
    toDecimal256('-98765432109876543210987654321098765432109876543210.9876', 4) AS kd256,
    toUUID('80000000-89ab-cdef-fedc-ba9876543210') AS ku, toIPv6('8000:4567:89ab:cdef:fedc:ba98:7654:3210') AS kip,
    toInt256('-9876543210987654321098765432109876543210987654321098765432109876543210987654') AS ki);

-- The keys of the right table are taken from the left table, with the defaults for the rows without a match.
SELECT 'JOIN', count(), countIf(r.i128 = 0), sum(cityHash64(r.i128)), countIf(r.d256 = 0), sum(cityHash64(r.d256)),
    countIf(r.uuid1 = toUUID('00000000-0000-0000-0000-000000000000')), sum(cityHash64(r.uuid1))
FROM t_if_wide AS l LEFT JOIN (SELECT i128, d256, uuid1 FROM t_if_wide WHERE c != 0) AS r ON l.i128 = r.i128 AND l.d256 = r.d256 AND l.uuid1 = r.uuid1;

DROP TABLE t_if_wide;
