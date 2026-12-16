-- On an empty set of floating-point values, the multi-level quantile functions return nan for every level, as the single-level ones do.

SELECT quantileExact(0.5)(x), quantilesExact(0.5, 0.9)(x), quantilesExactLow(0.5, 0.9)(x), quantilesExactHigh(0.5, 0.9)(x),
    quantilesExactWeighted(0.5, 0.9)(x, 1), quantilesInterpolatedWeighted(0.5, 0.9)(x, 1)
FROM (SELECT toFloat64(number) AS x FROM numbers(0));

SELECT quantileExact(0.5)(x), quantilesExact(0.5, 0.9)(x), quantilesExactLow(0.5, 0.9)(x), quantilesExactHigh(0.5, 0.9)(x),
    quantilesExactWeighted(0.5, 0.9)(x, 1), quantilesInterpolatedWeighted(0.5, 0.9)(x, 1)
FROM (SELECT toFloat32(number) AS x FROM numbers(0));

-- NaN values are skipped, so a set of only NaN values is empty.
SELECT quantilesExact(0.5)(x), quantilesExactLow(0.5)(x), quantilesExactHigh(0.5)(x),
    quantilesExactWeighted(0.5)(x, 1), quantilesInterpolatedWeighted(0.5)(x, 1)
FROM (SELECT nan AS x FROM numbers(3));

SELECT k, quantilesExactIf(0.5)(x, x > 100), quantilesExactLowIf(0.5)(x, x > 100), quantilesExactHighIf(0.5)(x, x > 100),
    quantilesExactWeightedIf(0.5)(x, 1, x > 100), quantilesInterpolatedWeightedIf(0.5)(x, 1, x > 100)
FROM (SELECT toFloat64(number) AS x, number % 2 AS k FROM numbers(4))
GROUP BY k
ORDER BY k;

SELECT quantilesExactMerge(0.5)(s1), quantilesExactLowMerge(0.5)(s2), quantilesExactHighMerge(0.5)(s3),
    quantilesExactWeightedMerge(0.5)(s4), quantilesInterpolatedWeightedMerge(0.5)(s5)
FROM
(
    SELECT quantilesExactState(0.5)(x) AS s1, quantilesExactLowState(0.5)(x) AS s2, quantilesExactHighState(0.5)(x) AS s3,
        quantilesExactWeightedState(0.5)(x, 1) AS s4, quantilesInterpolatedWeightedState(0.5)(x, 1) AS s5
    FROM (SELECT toFloat64(number) AS x FROM numbers(0))
);

-- The frame of the first row is empty.
SELECT number, quantilesExact(0.5)(toFloat64(number)) OVER (ORDER BY number ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)
FROM numbers(3);

-- All values are NULL.
SELECT quantileExact(0.5)(x), quantilesExact(0.5)(x), quantilesExactWeighted(0.5)(x, 1)
FROM (SELECT arrayJoin(CAST([NULL, NULL, NULL], 'Array(Nullable(Float64))')) AS x);

-- Types without nan still return the default value.
SELECT quantilesExact(0.5)(number), quantilesExactLow(0.5)(toDecimal64(number, 2)), quantilesExactHigh(0.5)(toDate(number)),
    quantilesExactWeighted(0.5)(toInt256(number), 1), quantilesInterpolatedWeighted(0.5)(number, 1)
FROM numbers(0);

-- Non-empty input is not affected.
SELECT quantilesExact(0.1, 0.5, 0.9)(x), quantilesExactLow(0.1, 0.5)(x), quantilesExactHigh(0.5)(x),
    quantilesExactWeighted(0.5, 0.9)(x, 1), quantilesInterpolatedWeighted(0.5)(x, 1)
FROM (SELECT toFloat64(number) AS x FROM numbers(10));
