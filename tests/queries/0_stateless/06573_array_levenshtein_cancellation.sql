-- arrayLevenshteinDistance, arrayLevenshteinDistanceWeighted and arraySimilarity check the query time limit while they
-- compare one pair of arrays. The arguments are constants, so the call runs while the query is analysed. With
-- timeout_overflow_mode = 'break', only the function's own check can raise the timeout there. The check runs once per 65536
-- units: a comparison of two elements costs 1 unit, and 1 per 16 bytes of the shorter element for strings and nested values.

-- 90000 comparisons: numbers, decimals with different scales, strings, and elements compared as `Field`.
SELECT arrayLevenshteinDistance(range(300), range(300))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistance(range(300)::Array(Decimal(9, 0)), range(300)::Array(Decimal(9, 1)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistance(range(300)::Array(String), range(300)::Array(String))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistance(range(300)::Array(Nullable(UInt16)), range(300)::Array(Nullable(UInt16)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 400 comparisons: only the size of the elements reaches the check.
SELECT arrayLevenshteinDistance(arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, repeat('a', 100000)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistance(arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, arrayWithConstant(10000, tuple())))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- The same with weights.
SELECT arrayLevenshteinDistanceWeighted(range(300), range(300), arrayWithConstant(300, 1), arrayWithConstant(300, 1))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistanceWeighted(arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, 1), arrayWithConstant(20, 1))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arrayLevenshteinDistanceWeighted(arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, 1), arrayWithConstant(20, 1))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT arraySimilarity(range(300), range(300), arrayWithConstant(300, 1), arrayWithConstant(300, 1))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- Without a limit the same calls return their results.
SELECT
    arrayLevenshteinDistance(range(300), range(300)),
    arrayLevenshteinDistance(range(300)::Array(Decimal(9, 0)), range(300)::Array(Decimal(9, 1))),
    arrayLevenshteinDistance(range(300)::Array(String), range(300)::Array(String)),
    arrayLevenshteinDistance(range(300)::Array(Nullable(UInt16)), range(300)::Array(Nullable(UInt16))),
    arrayLevenshteinDistance(arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, repeat('a', 100000))),
    arrayLevenshteinDistance(arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, arrayWithConstant(10000, tuple()))),
    arrayLevenshteinDistanceWeighted(range(300), range(300), arrayWithConstant(300, 1), arrayWithConstant(300, 1)),
    arrayLevenshteinDistanceWeighted(arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, repeat('a', 100000)), arrayWithConstant(20, 1), arrayWithConstant(20, 1)),
    arrayLevenshteinDistanceWeighted(arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, arrayWithConstant(10000, tuple())), arrayWithConstant(20, 1), arrayWithConstant(20, 1)),
    arraySimilarity(range(300), range(300), arrayWithConstant(300, 1), arrayWithConstant(300, 1))
SETTINGS ast_fuzzer_runs = 0;
