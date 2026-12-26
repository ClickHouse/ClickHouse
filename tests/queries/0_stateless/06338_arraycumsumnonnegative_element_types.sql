-- Element-type dispatch of arrayCumSumNonNegative without a lambda: the nested type of the
-- argument decides which executeType<> probe of ArrayCumSumNonNegativeImpl::execute accepts the
-- column, and the accumulator type comes from arraySumResult(T), so a narrow input widens.
-- Expected behaviour: the FunctionDocumentation block in
-- src/Functions/array/arrayCumSumNonNegative.cpp -- "partial (running) sums of the elements in the
-- source array, replacing any negative running sum with zero", with the example
-- arrayCumSumNonNegative([1, 1, -4, 1]) = [1,2,0,1]. The authoritative signature in the same file
-- is "(Array(T : Number)) -> Array(arraySumResult(T))".

-- UInt16 and UInt32 accumulate in UInt64: the last running sum does not fit the input type.
SELECT arrayCumSumNonNegative([60000, 60000]::Array(UInt16)) AS res, toTypeName(res);
SELECT arrayCumSumNonNegative([4000000000, 4000000000]::Array(UInt32)) AS res, toTypeName(res);

-- Int8 and Int32 accumulate in Int64, and the negative running sum in the middle becomes zero:
-- 100, then 100 + (-128) = -28 -> 0, then 0 + 50 = 50.
SELECT arrayCumSumNonNegative([100, -128, 50]::Array(Int8)) AS res, toTypeName(res);
SELECT arrayCumSumNonNegative([2000000000, 2000000000, -2000000000]::Array(Int32)) AS res, toTypeName(res);

-- Float32 accumulates in Float64; every value here is exact in both.
SELECT arrayCumSumNonNegative([1.5, -4, 3.25]::Array(Float32)) AS res, toTypeName(res);

-- UInt512 keeps its own width: 2^256 does not fit any narrower unsigned type.
SELECT arrayCumSumNonNegative(['115792089237316195423570985008687907853269984665640564039457584007913129639936'::UInt512, 1]) AS res, toTypeName(res);
