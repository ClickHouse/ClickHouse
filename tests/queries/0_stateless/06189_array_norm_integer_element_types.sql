-- `L1Norm`/`L2Norm`/`L2SquaredNorm`/`LinfNorm` over an Array dispatch on the array element type
-- (`FunctionArrayNorm::executeWithResultType`, src/Functions/array/arrayNorm.cpp). Only the UInt8,
-- Int32, BFloat16, Float32 and Float64 element types were covered so far (02283_array_norm,
-- 04319_array_norm_bfloat16); the six remaining integer element types are checked here.
-- Expected behaviour: docs/reference/functions/regular-functions/distance-functions.mdx, that is
-- L1Norm = sum of the absolute elements, L2Norm = square root of the sum of the squares,
-- L2SquaredNorm = sum of the squares, LinfNorm = maximum absolute element. For an element type
-- other than BFloat16 or Float32 the documented result type is Float64.
-- All norms of [3, 4] and of [-3, 4] are exact in binary floating point: 7, 5, 25, 4.

WITH materialize([3, 4]::Array(UInt16)) AS v
SELECT 'UInt16', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

WITH materialize([3, 4]::Array(UInt32)) AS v
SELECT 'UInt32', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

WITH materialize([3, 4]::Array(UInt64)) AS v
SELECT 'UInt64', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

WITH materialize([-3, 4]::Array(Int8)) AS v
SELECT 'Int8', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

WITH materialize([-3, 4]::Array(Int16)) AS v
SELECT 'Int16', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

WITH materialize([-3, 4]::Array(Int64)) AS v
SELECT 'Int64', toTypeName(L2Norm(v)), L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);

-- Every element is widened to the result type before its absolute value is taken, so the
-- asymmetric minimum of a signed element type does not wrap around: |-128| = 128, not -128.
WITH materialize([-128, 0]::Array(Int8)) AS v
SELECT 'Int8 minimum', L1Norm(v), L2Norm(v), L2SquaredNorm(v), LinfNorm(v);
