-- `quantileInterpolatedWeighted` selects its implementation from the type of the first argument, and
-- the result keeps exactly that type. Below, each width is driven through the dispatch and the
-- interpolated value is checked together with `toTypeName`, so a wrong implementation is visible
-- either as a wrong value or as a widened result type.
--
-- The expected values follow the weighted percentile method that the function's documentation
-- references (the `FunctionDocumentation` block of
-- src/AggregateFunctions/AggregateFunctionQuantileInterpolatedWeighted.cpp, pointing at
-- https://en.wikipedia.org/wiki/Percentile#The_weighted_percentile_method): with S the total weight
-- and C_n the cumulative weight up to sample n, that sample sits at percentile (C_n - w_n / 2) / S,
-- and the result is interpolated linearly between the two samples that bracket the level. Every
-- level, weight and value below is a dyadic rational, so each expected value is exact in `Float64`
-- and no result depends on a rounding direction.

-- Without an argument there is no type to dispatch on.
SELECT quantileInterpolatedWeighted(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT quantilesInterpolatedWeighted(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- UInt16, three samples of weight 1: percentiles 1/6, 1/2, 5/6. Level 0.5 is the middle sample's own
-- percentile, so the median 20 is returned instead of an interpolated neighbour.
SELECT quantileInterpolatedWeighted(0.5)(x, 1) AS q, toTypeName(q)
FROM (SELECT arrayJoin([toUInt16(10), toUInt16(20), toUInt16(30)]) AS x);

-- Int16, two samples of weight 1: percentiles 0.25 and 0.75. At level 0.375 the result lies a quarter
-- of the way from -10 to 10, which is -5: the interpolation has to stay signed.
SELECT quantileInterpolatedWeighted(0.375)(x, 1) AS q, toTypeName(q)
FROM (SELECT arrayJoin([toInt16(-10), toInt16(10)]) AS x);

-- Int32, four samples of weight 1: percentiles 0.125, 0.375, 0.625, 0.875. Level 0.25 is halfway
-- between the first two (0 and 8) and level 0.75 halfway between the last two (16 and 24). Both
-- levels are interpolated separately, so they must disagree.
SELECT quantilesInterpolatedWeighted(0.25, 0.75)(x, 1) AS q, toTypeName(q)
FROM (SELECT arrayJoin([toInt32(0), toInt32(8), toInt32(16), toInt32(24)]) AS x);

-- The same weighted sample in both float widths: weights 1 and 3 give percentiles 0.125 and 0.625, so
-- level 0.5 is three quarters of the way from 1 to 3. The weight, not the sample count, decides the
-- result, and the narrower width keeps its own type.
SELECT quantileInterpolatedWeighted(0.5)(t.1, t.2) AS q, toTypeName(q)
FROM (SELECT arrayJoin([(toFloat32(1), toUInt64(1)), (toFloat32(3), toUInt64(3))]) AS t);
SELECT quantileInterpolatedWeighted(0.5)(t.1, t.2) AS q, toTypeName(q)
FROM (SELECT arrayJoin([(toFloat64(1), toUInt64(1)), (toFloat64(3), toUInt64(3))]) AS t);
