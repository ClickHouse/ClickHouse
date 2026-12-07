-- A series sent again many times into one flat timeSeries*ToGrid state: the copies are folded into the sorted samples.
-- With NaN, the stale marker and other values among the copies, the result must be the one of the largest real value.

SET enable_time_series_aggregate_functions = 1;

WITH (SELECT timeSeriesRateToGrid(1000, 5100, 1, 60)(toDateTime(1000 + number), toFloat64((number * 7) % 1000 + 5)) FROM numbers(4096)) AS expected
SELECT
    timeSeriesRateToGrid(1000, 5100, 1, 60)(t, v) = expected,
    timeSeriesRateToGridIf(1000, 5100, 1, 60)(t, v, 1) = expected
FROM
(
    SELECT
        toDateTime(1000 + number % 4096) AS t,
        multiIf(intDiv(number, 4096) % 4 = 1, nan, intDiv(number, 4096) % 4 = 2, reinterpretAsFloat64(0x7ff0000000000002),
            toFloat64((number % 4096 * 7) % 1000 + if(intDiv(number, 4096) = 7, 5, intDiv(number, 4096) % 5))) AS v
    FROM numbers(4096 * 20)
)
SETTINGS max_threads = 1;
