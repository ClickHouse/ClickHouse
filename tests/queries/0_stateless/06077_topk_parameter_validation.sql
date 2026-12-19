-- Parameter validation of topK / topKWeighted / approx_top_k.
-- Expected behaviour: the FunctionDocumentation blocks in
-- src/AggregateFunctions/AggregateFunctionTopK.cpp -- `syntax_topK` allows at most
-- three parameters, `parameters_topK` and `parameters_approx_top_k` declare `N`,
-- `load_factor` and `reserved` as UInt64, and `arguments_topKWeighted` declares
-- `weight` as UInt64.

-- `weight` is declared UInt64, so a String weight is not accepted.
SELECT topKWeighted(2)(number, toString(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The documented syntax is topK(N), topK(N, load_factor) or topK(N, load_factor, 'counts'):
-- a fourth parameter is one too many.
SELECT topK(1, 2, 'counts', 4)(number) FROM numbers(10); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }

-- `reserved` is the number of cells approx_top_k keeps the candidates in,
-- so reserving zero cells is out of bound.
SELECT approx_top_k(3, 0)(number) FROM numbers(10); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- `load_factor` multiplies `N` into the number of cells topK keeps the candidates in,
-- so a load factor of zero is out of bound as well.
SELECT topK(3, 0)(number) FROM numbers(10); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- `N` alone is out of bound here: `reserved` is 5 and the default load factor is 3,
-- both well inside the limit. 16777216 is above the documented maximum of `N` (65536)
-- and above the internal limit (16777215), so it is rejected under either reading.
SELECT approx_top_k(16777216, 5)(number) FROM numbers(10); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- 1 is the smallest accepted `load_factor`: 4 * 1 cells hold the three distinct keys
-- exactly, so the result is the exact top 3 in descending order of frequency.
SELECT topK(4, 1)(k) FROM (SELECT arrayJoin(['a', 'a', 'a', 'b', 'b', 'c']) AS k);

-- 1 is the smallest accepted `reserved`: one cell holds the single distinct key exactly,
-- so its count is exact and the error term is zero.
SELECT approx_top_k(4, 1)(k) FROM (SELECT arrayJoin(['a', 'a', 'a']) AS k);
