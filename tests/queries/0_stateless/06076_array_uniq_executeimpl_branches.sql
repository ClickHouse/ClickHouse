-- Expected behaviour: docs/reference/functions/regular-functions/array-functions.mdx, section
-- arrayUniq -- a single argument counts the different elements of the array, several arguments
-- count the different tuples of the elements at corresponding positions, and "All arrays passed
-- must have the same length".
-- The cases below take the condition sides of FunctionArrayUniq::executeImpl
-- (src/Functions/array/arrayUniq.cpp) that the suite never took: a constant argument that the
-- function has to convert itself, a length mismatch, and the single-array type ladder for Int8,
-- Int16, Int64, Float32 and FixedString.

-- A constant array beside a non-constant one. Not all arguments are constant, so the default
-- implementation for constants keeps the ColumnConst and arrayUniq unwraps it on its own.
-- The tuples are (1,1), (2,2) and (3,4), so three of them are different.
SELECT arrayUniq([1, 2, 3], materialize([1, 2, 4]));

-- Arrays of different length: two elements against three.
SELECT arrayUniq([1, 2], materialize([1, 2, 3])); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- One array per element type. The number of different elements is 2, 3, 4, 2 and 2.
SELECT arrayUniq(materialize(CAST([1, 1, 2], 'Array(Int8)')));
SELECT arrayUniq(materialize(CAST([1, 1, 2, 3], 'Array(Int16)')));
SELECT arrayUniq(materialize(CAST([1, 1, 2, 3, 4], 'Array(Int64)')));
SELECT arrayUniq(materialize(CAST([1.5, 1.5, 2.5], 'Array(Float32)')));
SELECT arrayUniq(materialize(CAST(['ab', 'cd', 'ab'], 'Array(FixedString(2))')));
