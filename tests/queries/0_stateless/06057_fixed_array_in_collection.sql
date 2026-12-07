-- `FixedArray` on the right side of `IN` is the set of its elements, as `Array`.

SET allow_experimental_fixed_array_type = 1;

-- A nonconstant collection.
SELECT 'a' IN materialize(['a', 'b']::FixedArray(2, String));
SELECT toString(['a', 'b']) IN materialize(['a', 'b']::FixedArray(2, String));
SELECT 'c' NOT IN materialize(['a', 'b']::FixedArray(2, String));
SELECT [1, 2]::FixedArray(2, UInt8) IN materialize([[1, 2]]::FixedArray(1, FixedArray(2, UInt8)));
SELECT [1, 3]::FixedArray(2, UInt8) IN materialize([[1, 2]]::FixedArray(1, FixedArray(2, UInt8)));

-- A constant collection.
SELECT 1 IN ([1, 2]::FixedArray(2, UInt8));
SELECT 3 IN ([1, 2]::FixedArray(2, UInt8));
SELECT [1, 2]::FixedArray(2, UInt8) IN ([[1, 2]]::FixedArray(1, FixedArray(2, UInt8)));
SELECT number, number IN [1, 2]::FixedArray(2, UInt8) FROM numbers(4);

-- A subquery: an array of the same depth as the left side is one element of the set, an array one dimension deeper is a set of elements.
SELECT [1, 2]::FixedArray(2, UInt8) IN (SELECT [1, 2]::Array(UInt8));
SELECT [1, 3]::FixedArray(2, UInt8) IN (SELECT [1, 2]::Array(UInt8));
SELECT 1 IN (SELECT [1, 2]::FixedArray(2, UInt8));
SELECT 3 IN (SELECT [1, 2]::FixedArray(2, UInt8));

-- A table with a single column.
DROP TABLE IF EXISTS t_fixed_array_in;
CREATE TABLE t_fixed_array_in (a FixedArray(2, UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fixed_array_in VALUES ([1, 2]);
SELECT 2 IN t_fixed_array_in, 3 IN t_fixed_array_in;
SELECT count() FROM numbers(5) WHERE number IN (SELECT a FROM t_fixed_array_in);
DROP TABLE t_fixed_array_in;
