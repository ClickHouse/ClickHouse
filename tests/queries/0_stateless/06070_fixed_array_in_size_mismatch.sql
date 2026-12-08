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
