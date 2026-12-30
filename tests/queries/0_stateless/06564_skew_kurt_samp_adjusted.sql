-- Expected values are from `scipy.stats.skew` and `scipy.stats.kurtosis` with `bias=False`.
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT number * number AS x FROM numbers(10));
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT pow((number * 7919 % 1009) / 1009, 3) AS x FROM numbers(1000));

-- Fewer values than needed for the correction
SELECT n, round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10)
FROM (SELECT arrayJoin(range(0, 6)) AS n, arrayJoin(arraySlice([1, 2, 4, 9, 16], 1, n)) AS x)
GROUP BY n ORDER BY n;
SELECT skewSampAdjusted(number), kurtSampAdjusted(number) FROM numbers(0);

-- Equal values
SELECT skewSampAdjusted(5), kurtSampAdjusted(5) FROM numbers(10);

-- Types
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT CAST(number * number, 'UInt8') AS x FROM numbers(10));
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT CAST(number * number, 'Int64') AS x FROM numbers(10));
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT CAST(number * number, 'Decimal64(2)') AS x FROM numbers(10));
SELECT round(skewSampAdjusted(x), 10), round(kurtSampAdjusted(x), 10) FROM (SELECT CAST(number * number, 'Nullable(Float64)') AS x FROM numbers(10));
SELECT toTypeName(skewSampAdjusted(x)), round(skewSampAdjusted(x), 3), round(kurtSampAdjusted(x), 3) FROM (SELECT toFloat32(number * number) AS x FROM numbers(10));

-- Conditions and merging of states
SELECT round(skewSampAdjustedIf(x, x < 100), 10), round(kurtSampAdjustedIf(x, x < 100), 10) FROM (SELECT number * number AS x FROM numbers(50));
SELECT round(skewSampAdjustedMerge(s), 10), round(kurtSampAdjustedMerge(k), 10)
FROM (SELECT skewSampAdjustedState(number * number) AS s, kurtSampAdjustedState(number * number) AS k FROM numbers(10) GROUP BY number % 3);
SELECT skewSampAdjusted('a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT kurtSampAdjusted(2)(1); -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }
