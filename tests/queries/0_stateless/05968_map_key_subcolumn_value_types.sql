-- Reading the `key_<key>` subcolumn of a Map (DataTypeMap.h, KEY_SUBCOLUMN_PREFIX) with
-- getSubcolumn() decodes the value that the map holds under that key. The key subcolumn is
-- the subcolumn form of arrayElement, so `getSubcolumn(m, 'key_k')` has to return `m['k']`
-- for every value type, and a key the map does not hold has to give the default value of
-- the value type. Expected behaviour: the FunctionDocumentation of getSubcolumn in
-- src/Functions/getSubcolumn.cpp and docs/en/sql-reference/data-types/map.md.
-- Every value is taken at the width of its type, so a value decoded by the extractor of
-- another type would be visible in the result.

SELECT 'unsigned';
SELECT
    getSubcolumn(map('k', toUInt8(number + 250)), 'key_k'),
    getSubcolumn(map('k', toUInt16(number + 65530)), 'key_k'),
    getSubcolumn(map('k', toUInt32(number + 4294967290)), 'key_k'),
    getSubcolumn(map('k', toUInt64(18446744073709551610 + number)), 'key_k'),
    getSubcolumn(map('k', toUInt128(number + 1) * toUInt128('100000000000000000000')), 'key_k'),
    getSubcolumn(map('k', toUInt256(number + 1) * toUInt256('1000000000000000000000000000000000000000')), 'key_k')
FROM numbers(3);

SELECT 'signed';
SELECT
    getSubcolumn(map('k', toInt8(number - 128)), 'key_k'),
    getSubcolumn(map('k', toInt16(number - 32768)), 'key_k'),
    getSubcolumn(map('k', toInt32(number - 2147483648)), 'key_k'),
    getSubcolumn(map('k', toInt64(number) - 9223372036854775808), 'key_k'),
    getSubcolumn(map('k', toInt128(number + 1) * toInt128('-100000000000000000000')), 'key_k'),
    getSubcolumn(map('k', toInt256(number + 1) * toInt256('-1000000000000000000000000000000000000000')), 'key_k')
FROM numbers(3);

SELECT 'float';
SELECT
    getSubcolumn(map('k', toBFloat16(number + 0.5)), 'key_k'),
    getSubcolumn(map('k', toFloat32(number + 0.25)), 'key_k'),
    getSubcolumn(map('k', toFloat64(number + 0.125)), 'key_k')
FROM numbers(3);

SELECT 'uuid and ip';
SELECT
    getSubcolumn(map('k', toUUID(concat('00000000-0000-0000-0000-00000000000', toString(number)))), 'key_k'),
    getSubcolumn(map('k', toIPv4(concat('10.0.0.', toString(number)))), 'key_k'),
    getSubcolumn(map('k', toIPv6(concat('2001:db8::', toString(number + 1)))), 'key_k')
FROM numbers(3);

SELECT 'decimal, datetime64 and time64';
SELECT
    getSubcolumn(map('k', toDecimal32(concat(toString(number + 1), '.25'), 2)), 'key_k'),
    getSubcolumn(map('k', toDecimal64(concat(toString(number + 1), '.0625'), 4)), 'key_k'),
    getSubcolumn(map('k', toDecimal128(concat(toString(number + 1), '.12345678901234567891'), 20)), 'key_k'),
    getSubcolumn(map('k', toDecimal256(concat(toString(number + 1), '.1234567890123456789012345678901234567891'), 40)), 'key_k'),
    getSubcolumn(map('k', toDateTime64(1700000000 + number, 3, 'UTC')), 'key_k'),
    getSubcolumn(map('k', toTime64(concat('0', toString(number + 1), ':02:03.456'), 3)), 'key_k')
FROM numbers(3);

SELECT 'string and fixedstring';
SELECT
    getSubcolumn(map('k', concat('s', toString(number))), 'key_k'),
    getSubcolumn(map('k', toFixedString(concat('f', toString(number)), 2)), 'key_k')
FROM numbers(3);

-- A Nullable value type is unwrapped and extracted by the extractor of the nested type,
-- the null of the second row stays a null.
SELECT 'nullable value';
SELECT getSubcolumn(map('k', if(number = 1, NULL, toInt128(number + 1) * toInt128('-100000000000000000000'))), 'key_k')
FROM numbers(3);

-- The key subcolumn and arrayElement agree, for a key the map holds and for one it does not.
SELECT 'same as arrayElement';
SELECT
    getSubcolumn(m, 'key_k') = m['k'],
    getSubcolumn(m, 'key_absent') = m['absent'],
    getSubcolumn(m, 'key_absent')
FROM (SELECT map('k', toDecimal64(concat(toString(number + 1), '.0625'), 4)) AS m FROM numbers(3));

-- A subcolumn name without the `key_` prefix is not a subcolumn of a Map.
SELECT getSubcolumn(map('k', toUInt8(1)), 'nosuch'); -- { serverError ILLEGAL_COLUMN }
