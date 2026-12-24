-- `cityHash64` hashes values of `UUID`, `IPv6`, `(U)Int128` and `Decimal` of up to 16 bytes inline, and strings and longer
-- values out of line: the values must not change.

SELECT number AS len, offset, cityHash64(substring('The quick brown fox jumps over the lazy dog, again and again', 1 + offset, len))
FROM numbers(41) ARRAY JOIN [0, 1, 3, 7] AS offset
ORDER BY len, offset;

SELECT cityHash64(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')), cityHash64(toUUID('00000000-0000-0000-0000-000000000000'));
SELECT cityHash64(materialize(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'))) FROM numbers(2);
SELECT cityHash64(toFixedString('0123456789abcdef', 16)), cityHash64(toFixedString('abc', 3));
SELECT cityHash64('a', 'bc', toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), 'a string longer than sixteen bytes');
SELECT cityHash64(toNullable('hello')), cityHash64(CAST(NULL, 'Nullable(String)'));

-- Each type that is hashed inline, and a 32-byte type that is not.
SELECT cityHash64(toDecimal32(number, 2)), cityHash64(toDecimal64(number, 5)), cityHash64(toDecimal128(number, 10)),
    cityHash64(toInt128(number) - 7), cityHash64(toUInt128(number)), cityHash64(toIPv6(concat('::', toString(number)))),
    cityHash64(toInt256(number))
FROM numbers(3);

-- A constant next to a column, which combines the hash of the constant with the hash of each row.
SELECT cityHash64(number, toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')), cityHash64(toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), number),
    cityHash64(number, toDecimal64(1.5, 2)), cityHash64(toString(number), toIPv6('::1'))
FROM numbers(3);
