-- An array literal whose elements have no common type is an `Array(Variant(...))` with `use_variant_as_common_type`,
-- like the same array built with the `array` function. The planner used to throw `NO_COMMON_TYPE` while naming the
-- constant, also when the query is sent to remote servers.

SET use_variant_as_common_type = 1;

SELECT [1, 'ClickHouse', ['Another', 'Array']] AS array, toTypeName(array);
SELECT [1, 'ClickHouse', ['Another', 'Array']] AS array, array.UInt8, array.String, array.`Array(String)`;
SELECT [1, 'ClickHouse'] AS array, toTypeName(array) FROM remote('127.0.0.{1,2}', system.one);

-- Elements keep the alternative of their own type, also when several alternatives are numbers.
SELECT [1, 'ClickHouse', 256] AS array, toTypeName(array), array.UInt8, array.UInt16, array.String;
SELECT [-1, 'ClickHouse', 256] AS array, toTypeName(array), array.Int8, array.UInt16, array.String;
SELECT [1, 'ClickHouse', [2, 'ClickHouse', 300]] AS array, array.UInt8, array.String, array.`Array(Variant(String, UInt16, UInt8))`;

-- Rebuilt tuple constants with a typed `Variant` keep their alternative.
SELECT tuple(CAST(toDate('2026-11-30') + number, 'Variant(Date, UInt16)')) = tuple(CAST(toDate('2026-11-30'), 'Variant(Date, UInt16)')) FROM numbers(2);

-- With `allow_lossy_numeric_supertype` the elements get the numeric type that the `array` function chooses,
-- so that the numeric array functions accept a literal as they accept the result of `array`.
SET allow_lossy_numeric_supertype = 1;
SELECT [10000000000, 0.5] AS array, toTypeName(array), toTypeName(array(10000000000, 0.5));
SELECT arraySum([10000000000, 0.5]), arraySum(array(10000000000, 0.5));
SELECT toTypeName([1, 'ClickHouse', 10000000000, 0.5]) = toTypeName(array(1, 'ClickHouse', 10000000000, 0.5));
SELECT toTypeName([[10000000000, 0.5], [1]]) = toTypeName(array([10000000000, 0.5], [1]));
SELECT [10000000000, 0.5] AS array, toTypeName(array), arraySum(array) FROM remote('127.0.0.{1,2}', system.one);

-- Arrays nested in a literal are put together as the `array` function does, also when their elements are numbers of several types.
SELECT [[1, 0.5], [10000000000, 0.5]] AS array, toTypeName(array) = toTypeName(array(array(1, 0.5), array(10000000000, 0.5)));
SELECT [['', 1.5, 65535, [18446744073709551615, 1, 18446744073709551615, 1e300]], toDate('2020-01-01')] AS array, toString(array) = toString(array(array('', 1.5, 65535, array(18446744073709551615, 1, 18446744073709551615, 1e300)), toDate('2020-01-01')));
SET allow_lossy_numeric_supertype = 0;
SELECT [[1, 0.5], [10000000000, 0.5]] AS array, toTypeName(array) = toTypeName(array(array(1, 0.5), array(10000000000, 0.5)));
SELECT [[1, 'ClickHouse'], [10000000000, 0.5]] AS array, toTypeName(array) = toTypeName(array(array(1, 'ClickHouse'), array(10000000000, 0.5)));
