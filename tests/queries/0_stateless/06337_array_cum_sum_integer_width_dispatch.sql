-- Cumulative sums of integer arrays: the element type of the result widens to arraySumResult(T),
-- that is Array(UInt64) for the native unsigned input types and Array(Int64) for the native signed
-- ones. Expected behaviour source: the authoritative signature of ArrayCumSumImpl in
-- src/Functions/array/arrayCumSum.cpp, "(Array(T : Number)) -> Array(arraySumResult(T))".
-- Every running total below leaves the range of the input element type, so the asserted values are
-- the documented running sums only if the result really widens.
-- The explicit ::Array(T) casts are required: a literal such as [toInt8(1), 2, 3] is Array(Int16)
-- through the common supertype of its elements, not Array(Int8).

SELECT arrayCumSum([65535, 65535, 65535]::Array(UInt16)) AS cum, toTypeName(cum);
SELECT arrayCumSum([4294967295, 1]::Array(UInt32)) AS cum, toTypeName(cum);
SELECT arrayCumSum([-128, -128, 127]::Array(Int8)) AS cum, toTypeName(cum);
SELECT arrayCumSum([2147483647, 1, -1]::Array(Int32)) AS cum, toTypeName(cum);
SELECT arrayCumSum([1000000000000, 2000000000000]::Array(Int64)) AS cum, toTypeName(cum);
