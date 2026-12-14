-- The aggregate function `timeSeriesClassicHistogramFraction(lower, upper)(bucket_upper_bound, cumulative_bucket_value)`: the fraction of the
-- observations of a classic Prometheus histogram between `lower` and `upper`, as the PromQL function `histogram_fraction` of
-- Prometheus 3.16.0 computes it. A fraction is computed with `+`, `-`, `*` and `/` only, so it is the same on every platform.

-- The function is in private preview and disabled by default.
SET enable_time_series_aggregate_functions = 0;
SET enable_time_series_table = 0;
SELECT timeSeriesClassicHistogramFraction(0, 1)(1., 1.); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS buckets;
CREATE TABLE buckets (name String, le Float64, value Float64) ENGINE = MergeTree ORDER BY name;

-- The rows are (name of the histogram, upper bound of the bucket, cumulative count of the bucket).
INSERT INTO buckets VALUES
    -- positive bounds: the first bucket starts at 0, nothing of the last one is below a value in it
    ('01_positive', 0.1, 50),
    ('01_positive', 0.2, 70),
    ('01_positive', 1, 110),
    ('01_positive', inf, 120),
    -- negative bounds: all of the first bucket is below a value in it
    ('02_negative_bound', -0.2, 10),
    ('02_negative_bound', -0.1, 20),
    ('02_negative_bound', 0.3, 20),
    ('02_negative_bound', inf, 30),
    -- the first bucket ends at 0, so it has no lower bound
    ('03_first_bound_zero', 0, 4),
    ('03_first_bound_zero', 1, 6),
    ('03_first_bound_zero', inf, 8),
    -- no bucket of all the observations
    ('04_no_inf_bucket', 1, 1),
    ('04_no_inf_bucket', 2, 3),
    -- one bucket, from 0 to +Inf
    ('05_only_inf_bucket', inf, 5),
    -- no observations
    ('06_no_observations', 1, 0),
    ('06_no_observations', inf, 0),
    -- cumulative counts that decrease are taken as they are
    ('07_not_monotonic', 1, 5),
    ('07_not_monotonic', 2, 3),
    ('07_not_monotonic', inf, 10),
    -- a rank above the count of the observations is the count
    ('08_rank_above_count', 1, 8),
    ('08_rank_above_count', inf, 5),
    -- the counts of equal bounds are summed
    ('09_equal_bounds', 1, 2),
    ('09_equal_bounds', 1, 3),
    ('09_equal_bounds', inf, 10),
    -- counts that are not integers
    ('10_float_counts', 0.5, 1.5),
    ('10_float_counts', 2.5, 4.25),
    ('10_float_counts', inf, 6.125);

SELECT '-- the fractions of every histogram for its bounds';
SELECT name, -inf, inf, timeSeriesClassicHistogramFraction(-inf, inf)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 0, 0.2, timeSeriesClassicHistogramFraction(0, 0.2)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 0.05, 0.15, timeSeriesClassicHistogramFraction(0.05, 0.15)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 0.2, 1, timeSeriesClassicHistogramFraction(0.2, 1)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 0.5, 2, timeSeriesClassicHistogramFraction(0.5, 2)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 1, inf, timeSeriesClassicHistogramFraction(1, inf)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, -1, 0.05, timeSeriesClassicHistogramFraction(-1, 0.05)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 2, 1, timeSeriesClassicHistogramFraction(2, 1)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 1, 1, timeSeriesClassicHistogramFraction(1, 1)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, nan, 1, timeSeriesClassicHistogramFraction(nan, 1)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, 0, nan, timeSeriesClassicHistogramFraction(0, nan)(le, value) FROM buckets WHERE name = '01_positive' GROUP BY name;
SELECT name, -inf, -0.15, timeSeriesClassicHistogramFraction(-inf, -0.15)(le, value) FROM buckets WHERE name = '02_negative_bound' GROUP BY name;
SELECT name, -1, -0.15, timeSeriesClassicHistogramFraction(-1, -0.15)(le, value) FROM buckets WHERE name = '02_negative_bound' GROUP BY name;
SELECT name, -0.3, 0.1, timeSeriesClassicHistogramFraction(-0.3, 0.1)(le, value) FROM buckets WHERE name = '02_negative_bound' GROUP BY name;
SELECT name, 0, 0.3, timeSeriesClassicHistogramFraction(0, 0.3)(le, value) FROM buckets WHERE name = '02_negative_bound' GROUP BY name;
SELECT name, 0.3, inf, timeSeriesClassicHistogramFraction(0.3, inf)(le, value) FROM buckets WHERE name = '02_negative_bound' GROUP BY name;
SELECT name, -1, 0.5, timeSeriesClassicHistogramFraction(-1, 0.5)(le, value) FROM buckets WHERE name = '03_first_bound_zero' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '03_first_bound_zero' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '04_no_inf_bucket' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '05_only_inf_bucket' GROUP BY name;
SELECT name, -inf, inf, timeSeriesClassicHistogramFraction(-inf, inf)(le, value) FROM buckets WHERE name = '05_only_inf_bucket' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '06_no_observations' GROUP BY name;
SELECT name, 1, 0, timeSeriesClassicHistogramFraction(1, 0)(le, value) FROM buckets WHERE name = '06_no_observations' GROUP BY name;
SELECT name, 0, 2, timeSeriesClassicHistogramFraction(0, 2)(le, value) FROM buckets WHERE name = '07_not_monotonic' GROUP BY name;
SELECT name, 0, 1.5, timeSeriesClassicHistogramFraction(0, 1.5)(le, value) FROM buckets WHERE name = '07_not_monotonic' GROUP BY name;
SELECT name, 1, inf, timeSeriesClassicHistogramFraction(1, inf)(le, value) FROM buckets WHERE name = '07_not_monotonic' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '08_rank_above_count' GROUP BY name;
SELECT name, 0.5, 2, timeSeriesClassicHistogramFraction(0.5, 2)(le, value) FROM buckets WHERE name = '08_rank_above_count' GROUP BY name;
SELECT name, 0, 1, timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = '09_equal_bounds' GROUP BY name;
SELECT name, 0.5, 1.5, timeSeriesClassicHistogramFraction(0.5, 1.5)(le, value) FROM buckets WHERE name = '09_equal_bounds' GROUP BY name;
SELECT name, 0.25, 1.7, timeSeriesClassicHistogramFraction(0.25, 1.7)(le, value) FROM buckets WHERE name = '10_float_counts' GROUP BY name;
SELECT name, 1, 3, timeSeriesClassicHistogramFraction(1, 3)(le, value) FROM buckets WHERE name = '10_float_counts' GROUP BY name;

SELECT '-- no buckets';
SELECT timeSeriesClassicHistogramFraction(0, 1)(le, value) FROM buckets WHERE name = 'none';

SELECT '-- other types of the arguments and of the parameters';
SELECT timeSeriesClassicHistogramFraction(0.25, 1)(le, value), timeSeriesClassicHistogramFraction(toDecimal32(0.25, 2), toUInt8(1))(toFloat32(le), toUInt64(value)),
    timeSeriesClassicHistogramFraction(-1, 1)(le, toInt8(value))
FROM VALUES('le Float64, value Float64', (0, 6), (0.5, 11), (1, 14), (inf, 19));

SELECT '-- a bound of NaN is ignored, the bounds 0 and -0 are one bound';
SELECT timeSeriesClassicHistogramFraction(-1, 0.5)(le, value)
FROM VALUES('le Float64, value Float64', (-0., 2), (0., 3), (nan, 100), (1, 7), (inf, 10));

SELECT '-- states: merged, and sent by two shards with the same buckets, which doubles every count';
SELECT timeSeriesClassicHistogramFractionMerge(0.05, 0.15)(state)
FROM (SELECT timeSeriesClassicHistogramFractionState(0.05, 0.15)(le, value) AS state FROM buckets WHERE name = '01_positive' GROUP BY le);
SELECT timeSeriesClassicHistogramFraction(0.05, 0.15)(le, value) FROM remote('127.0.0.{1,2}', currentDatabase(), buckets) WHERE name = '01_positive';

SELECT '-- NULL values are skipped, a histogram of them only is NULL';
SELECT timeSeriesClassicHistogramFraction(0.05, 0.15)(le, if(name = '01_positive', value, NULL)) AS result, toTypeName(result) FROM buckets;
SELECT timeSeriesClassicHistogramFraction(0.05, 0.15)(le, CAST(NULL, 'Nullable(Float64)')) FROM buckets;
SELECT timeSeriesClassicHistogramFractionForEach(0.05, 0.15)([le, le], [value, NULL]) AS result, toTypeName(result) FROM buckets WHERE name = '01_positive';

SELECT '-- errors';
SELECT timeSeriesClassicHistogramFraction(le, value) FROM buckets; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesClassicHistogramFraction(0)(le, value) FROM buckets; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesClassicHistogramFraction(0, 1, 2)(le, value) FROM buckets; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesClassicHistogramFraction(0, 1)(le) FROM buckets; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesClassicHistogramFraction('0', 1)(le, value) FROM buckets; -- { serverError CANNOT_CONVERT_TYPE }
SELECT timeSeriesClassicHistogramFraction(0, 1)(name, value) FROM buckets; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesClassicHistogramFraction(0, 1)(toUInt64(value), value) FROM buckets; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesClassicHistogramFraction(0, 1)(le, name) FROM buckets; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE buckets;
