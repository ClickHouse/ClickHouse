-- arrayEnumerateUniq and arrayEnumerateDense over arrays whose element type is
-- a signed integer or a floating point number. The existing tests of these two
-- functions only use unsigned integer, String and FixedString element types, so
-- the signed and floating point cases of the element type dispatch were never
-- executed.
--
-- Expected behaviour, taken from the FunctionDocumentation registrations in
-- src/Functions/array/arrayEnumerateUniq.cpp and
-- src/Functions/array/arrayEnumerateDense.cpp:
--   arrayEnumerateUniq(arr)  returns, for every element, its position among the
--                            elements of arr that have the same value;
--   arrayEnumerateDense(arr) returns, for every element, the position at which
--                            its value first appears in arr.
--
-- Every array below contains a negative value, so none of them could be an
-- array of an unsigned type, and each integer array also contains a value
-- outside the range of the next narrower signed type. toTypeName(a) in the
-- output records the element type that is actually enumerated.

SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-1, 2, -1, 3, 2] AS Array(Int8))) AS a);
SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-300, 300, -300] AS Array(Int16))) AS a);
SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-70000, 70000, -70000, 0] AS Array(Int32))) AS a);
SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-5000000000, 5000000000, -5000000000] AS Array(Int64))) AS a);
SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-1.5, 2.5, -1.5, 2.5, -1.5] AS Array(Float32))) AS a);
SELECT toTypeName(a), arrayEnumerateUniq(a), arrayEnumerateDense(a) FROM (SELECT materialize(CAST([-1e300, 2.5, -1e300] AS Array(Float64))) AS a);
