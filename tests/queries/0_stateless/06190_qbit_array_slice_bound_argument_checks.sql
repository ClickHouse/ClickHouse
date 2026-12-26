-- The bound arguments of `arraySlice` on a `QBit`. The dimension of a QBit is part of its type, so both bounds are
-- read and validated already during type inference. Expected behaviour from the `FunctionDocumentation` of
-- `arraySlice` in src/Functions/array/arraySlice.cpp: `offset` and `length` are `(U)Int*`, a `NULL` bound keeps the
-- Array convention (a NULL offset means offset 1, a NULL length reaches the end of the vector), and a slice that
-- selects no dimension is an error, because a QBit of dimension 0 cannot exist. Every slice that has a value is
-- compared with the same slice of the equivalent Array, which must select the same elements.

SELECT 'A bound whose type is not an integer is rejected';
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, toDate('2020-01-01')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, 1, 2.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- A Nullable integer is accepted below, a Nullable non-integer is not.
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, CAST(1.5, 'Nullable(Float64)')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The same bounds are rejected with the same error code for an Array.
SELECT arraySlice([1, 2, 3, 4, 5, 6, 7, 8], 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arraySlice([1, 2, 3, 4, 5, 6, 7, 8], 1, 2.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'A NULL bound of an integer type keeps the Array convention';
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, CAST(NULL, 'Nullable(Int64)'), 2) AS v, toTypeName(v), arraySlice(a, CAST(NULL, 'Nullable(Int64)'), 2) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, 3, CAST(NULL, 'Nullable(UInt8)')) AS v, toTypeName(v), arraySlice(a, 3, CAST(NULL, 'Nullable(UInt8)')) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, CAST(NULL, 'Nullable(Int64)'), CAST(NULL, 'Nullable(Int8)')) AS v, toTypeName(v), arraySlice(a, CAST(NULL, 'Nullable(Int64)'), CAST(NULL, 'Nullable(Int8)')) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, CAST(NULL, 'Nullable(Int64)'), -6) AS v, toTypeName(v), arraySlice(a, CAST(NULL, 'Nullable(Int64)'), -6) AS r;

SELECT 'A negative offset that reaches past the left edge loses the part before it';
-- Offset -12 on dimension 8 starts four dimensions before the left edge, so a length of 4 selects nothing and a
-- length of 5 selects the first dimension only. Where the QBit is an error, the Array is empty.
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, -12, 5) AS v, toTypeName(v), arraySlice(a, -12, 5) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, -12, 12) AS v, toTypeName(v), arraySlice(a, -12, 12) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q, [1, 2, 3, 4, 5, 6, 7, 8] AS a
SELECT arraySlice(q, -100, 95) AS v, toTypeName(v), arraySlice(a, -100, 95) AS r;
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, -12, 4); -- { serverError BAD_ARGUMENTS }
WITH CAST([1., 2., 3., 4., 5., 6., 7., 8.] AS QBit(Float32, 8)) AS q
SELECT arraySlice(q, -9, 1); -- { serverError BAD_ARGUMENTS }
SELECT length(arraySlice([1, 2, 3, 4, 5, 6, 7, 8], -12, 4)), length(arraySlice([1, 2, 3, 4, 5, 6, 7, 8], -9, 1));
