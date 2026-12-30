-- The state of the timeSeries*ToGrid functions that keep raw samples: merging partial states still checks the
-- quantile level of `timeSeriesQuantileToGrid`, and calculating the result takes memory for the populated buckets, not for the samples.

SET enable_time_series_aggregate_functions = 1;

SELECT k, timeSeriesQuantileToGrid(20, 20, 1, 20)(ts, v, phi)
FROM
(
    SELECT number AS k, toUInt32(10) AS ts, 0. AS v, 0.25 AS phi FROM numbers(1)
    UNION ALL
    SELECT number AS k, toUInt32(20) AS ts, 100. AS v, 0.75 AS phi FROM numbers(1)
)
GROUP BY k
SETTINGS max_threads = 2, enable_parallel_single_level_merge = 0, group_by_two_level_threshold = 1; -- { serverError BAD_ARGUMENTS }

-- 200000 samples in two buckets.
SELECT timeSeriesSumToGrid(1000000000, 1000000001, 1, 1000000)(fromUnixTimestamp64Micro(1000000000000000 + toInt64(number)), toFloat64(number))
FROM numbers(200000)
SETTINGS max_threads = 1, max_memory_usage = 20000000;
