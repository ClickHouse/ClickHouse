-- `FixedArray` on the left side of `IN` with a set of array literals, as for `Array`.

SELECT [1, 2]::FixedArray(2, UInt8) IN ([1, 2], [3, 4]);
SELECT [5, 2]::FixedArray(2, UInt8) IN ([1, 2], [3, 4]);
SELECT [1, 2]::FixedArray(2, UInt8) IN ([1, 2]);
SELECT [1, 2]::FixedArray(2, UInt8) IN [1, 2];
SELECT [1, 2]::FixedArray(2, UInt8) NOT IN ([1, 2], [3, 4]);

SELECT x, x IN ([1, 2], [3, 4]), x NOT IN ([1, 2], [3, 4]), x IN ([1, 2]), x IN [1, 2]
FROM (SELECT arrayJoin([[1, 2], [3, 4], [3, 5]])::FixedArray(2, UInt8) AS x);

SELECT [[1, 2], [3, 4]]::FixedArray(2, 2, UInt8) IN ([[1, 2], [3, 4]], [[0, 0], [0, 0]]);
SELECT [[1, 2], [3, 5]]::FixedArray(2, 2, UInt8) IN ([[1, 2], [3, 4]], [[0, 0], [0, 0]]);
SELECT ([1, 2]::FixedArray(2, UInt8), 1) IN (([1, 2], 1), ([3, 4], 2));
SELECT [1, 2]::FixedArray(2, Nullable(UInt8)) IN ([1, NULL], [1, 2]);
SELECT [1, NULL]::FixedArray(2, Nullable(UInt8)) IN ([1, NULL], [1, 2]) SETTINGS transform_null_in = 1;
