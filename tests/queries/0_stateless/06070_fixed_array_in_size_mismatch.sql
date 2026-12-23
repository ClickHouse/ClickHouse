-- A probe of `IN` whose array sizes do not fit the `FixedArray` key of the set is not a member.
SELECT [1] IN (SELECT [1, 2]::FixedArray(2, UInt8));
SELECT [1] NOT IN (SELECT [1, 2]::FixedArray(2, UInt8));
SELECT [1, 2] IN (SELECT [1, 2]::FixedArray(2, UInt8));
SELECT arr, arr IN (SELECT [1, 2]::FixedArray(2, UInt8)), arr NOT IN (SELECT [1, 2]::FixedArray(2, UInt8))
FROM (SELECT arrayJoin([[1], [1, 2], [1, 2, 3], [], [2, 1]]) AS arr);
SELECT [1, 2, 3]::FixedArray(3, UInt8) IN (SELECT [1, 2]::FixedArray(2, UInt8));
SELECT [[1, 2], [3]] IN (SELECT [[1, 2], [3, 4]]::FixedArray(2, 2, UInt8));
SELECT [[1, 2], [3, 4]] IN (SELECT [[1, 2], [3, 4]]::FixedArray(2, 2, UInt8));
SELECT (1, [1]) IN (SELECT (1, [1, 2]::FixedArray(2, UInt8)));
SELECT (1, [1, 2]) IN (SELECT (1, [1, 2]::FixedArray(2, UInt8)));
SELECT [[1], [1, 2]] IN (SELECT [[1, 2]::FixedArray(2, UInt8)]);
SELECT [[1, 2]] IN (SELECT [[1, 2]::FixedArray(2, UInt8)]);
SELECT map('a', [1]) IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));
SELECT map('a', [1, 2]) IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));
SELECT m, m IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'))
FROM (SELECT arrayJoin([map('a', [1]), map('a', [1, 2]), map('a', [1, 2], 'b', [3])]) AS m);

-- A key type without `FixedArray` does not pay for the check of the sizes of arrays.
DROP TABLE IF EXISTS in_ordinary_array;
CREATE TABLE in_ordinary_array (a Array(UInt8)) ENGINE = Memory;
INSERT INTO in_ordinary_array SELECT arrayResize([toUInt8(0)], 1000 + number % 2) FROM numbers(10000);
SELECT sum(a IN (SELECT [toUInt8(1)])) FROM in_ordinary_array SETTINGS max_memory_usage = 5000000;
DROP TABLE in_ordinary_array;

SET allow_experimental_fixed_array_type = 1;
DROP TABLE IF EXISTS set_fixed_array;
CREATE TABLE set_fixed_array (x FixedArray(2, UInt8)) ENGINE = Set;
INSERT INTO set_fixed_array VALUES ([1, 2]);
SELECT arr, arr IN set_fixed_array FROM (SELECT arrayJoin([[1], [1, 2], [1, 2, 3]]) AS arr);
SELECT arr, arr IN set_fixed_array FROM (SELECT arrayJoin([[1], [1, 2], [1, 2, 3]]) AS arr) SETTINGS transform_null_in = 1;
DROP TABLE set_fixed_array;

-- The number of dimensions is limited, also when they are listed together.
SELECT defaultValueOfTypeName(concat('FixedArray(', repeat('1, ', 64), 'UInt8)')) FORMAT Null;
SELECT defaultValueOfTypeName(concat('FixedArray(', repeat('1, ', 65), 'UInt8)')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT defaultValueOfTypeName(concat('FixedArray(', repeat('1, ', 20000), 'UInt8)')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT defaultValueOfTypeName(concat(repeat('FixedArray(1, ', 65), 'UInt8', repeat(')', 65))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT defaultValueOfTypeName(concat('FixedArray(1, ', repeat('FixedArray(1, ', 64), 'UInt8', repeat(')', 65))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT defaultValueOfTypeName(concat('FixedArray(1, ', repeat('FixedArray(1, ', 63), 'UInt8', repeat(')', 64))) FORMAT Null;
