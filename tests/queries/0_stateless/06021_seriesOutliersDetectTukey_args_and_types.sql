-- Argument contract and element types of seriesOutliersDetectTukey.
-- Expected behaviour: the FunctionDocumentation block in
-- src/Functions/seriesOutliersDetectTukey.cpp -- min_percentile and max_percentile
-- must be in range [0.02, 0.98], K must be a non-negative number, and the series
-- may be an array of any UInt*, Int* or Float* type.

-- All element types return the same scores for the same series.
-- The series has 16 sorted points, so min_percentile 0.25 gives
-- q1 = (4 + 5) / 2 = 4.5 and max_percentile 0.75 gives q2 = (12 + 13) / 2 = 12.5.
-- IQR = 8, the upper Tukey fence is 12.5 + 1.5 * 8 = 24.5, and the only outlier,
-- 100, scores 100 - 24.5 = 75.5. Every intermediate value is exact in binary
-- floating point, so the result does not depend on the rounding of the platform.
SELECT 'UInt8', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(UInt8));
SELECT 'UInt16', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(UInt16));
SELECT 'UInt32', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(UInt32));
SELECT 'UInt64', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(UInt64));
SELECT 'Int8', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(Int8));
SELECT 'Int16', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(Int16));
SELECT 'Int32', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(Int32));
SELECT 'Int64', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(Int64));
SELECT 'Float32', seriesOutliersDetectTukey([1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,100]::Array(Float32));

-- Accepted optional arguments. Equal percentiles are allowed and give IQR = 0,
-- so with K = 1.5 the fences are both q1 = q2 = (2 + 3) / 2 = 2.5.
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.50, 0.50, 1.5);
-- K = 0 is the lower bound of the non-negative K, so the fences are q1 = 1.5 and q2 = 3.5.
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, 0.75, 0);

-- min_percentile outside [0.02, 0.98], not a number, or not finite.
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], nan, 0.75, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], inf, 0.75, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.01, 0.75, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.99, 0.75, 1.5); -- { serverError BAD_ARGUMENTS }

-- max_percentile outside [0.02, 0.98], not a number, not finite, or below min_percentile.
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, nan, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, inf, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, 0.01, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, 0.99, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.90, 0.30, 1.5); -- { serverError BAD_ARGUMENTS }

-- K not a number or not finite. A negative K is already covered by 02813.
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, 0.75, nan); -- { serverError BAD_ARGUMENTS }
SELECT seriesOutliersDetectTukey([1, 2, 3, 4], 0.25, 0.75, inf); -- { serverError BAD_ARGUMENTS }

-- NaN values are ignored for the quartiles and score NaN, whatever the order. A series of at least four elements with fewer than four other values scores NaN everywhere; a shorter series is still rejected.
SELECT seriesOutliersDetectTukey([1., 2., 3., nan, 4., 5., 100., 6., 7., 8.]);
SELECT arrayReverse(seriesOutliersDetectTukey(arrayReverse([1., 2., 3., nan, 4., 5., 100., 6., 7., 8.])));
SELECT seriesOutliersDetectTukey(arrayReverse([1., 2., 3., nan, 4., 5., 100., 6., 7., 8.]::Array(Float32)));
SELECT seriesOutliersDetectTukey([1., nan, 2., nan, 3.]);
SELECT seriesOutliersDetectTukey([nan, nan, nan, nan]);
SELECT seriesOutliersDetectTukey([nan, 1., 2.]); -- { serverError BAD_ARGUMENTS }
