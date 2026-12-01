-- `timeSeriesHistogramQuantile(phi, histograms)` over the histogram grid of the PromQL layer (the contract is at `VECTOR_GRID_WITH_HISTOGRAMS`
-- in src/Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h): per grid point the quantile `phi` of the histogram there as
-- Prometheus 3.16.0 computes it, NULL where the element is NULL. The quantiles are printed as `Float32`: `log2` and `exp2` can differ in the
-- last bit from Prometheus's and between platforms.

DROP TABLE IF EXISTS histograms;

CREATE TABLE histograms
(
    name String,
    phis Array(Float64),
    histogram Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))
)
ENGINE = MergeTree ORDER BY name;

-- The tuples are (is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float, zero_count_float,
-- positive_int, negative_int, positive_float, negative_float, custom_values); the bucket indexes of the schema 0 are 0 for (0.5, 1], 1 for (1, 2],
-- and so on.
INSERT INTO histograms VALUES
    -- positive buckets and a zero bucket, which holds positive observations only
    ('01_positive', [0.0, 0.08333333333333333, 0.1, 0.5, 0.6, 0.6320802083934297, 0.9, 0.99, 1.0, nan], (false, 'unknown', 0, 0.001, 100.0, 12, 2, 0., 0., [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [], [], [], [])),
    -- the same with negative buckets, a float histogram
    ('02_negative', [0.0, 0.1, 0.5, 0.9, 0.99, 1.0], (true, 'unknown', 0, 0.001, 100.0, 0, 0, 12.0, 2.0, [], [], [], [(0, 2.0), (1, 3.0), (2, 0.0), (3, 1.0), (4, 4.0)], [])),
    -- buckets on both sides, the zero bucket interpolated from -zero_threshold to zero_threshold
    ('03_both', [0.0, 0.01, 0.1, 0.3, 0.45, 0.5, 0.55, 0.7, 0.9, 0.99, 1.0], (false, 'unknown', 0, 0.001, 100.0, 24, 4, 0., 0., [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [], [], [])),
    -- the lowest schema
    ('04_schema_min', [0.5], (false, 'unknown', -4, 0.0, 4.0, 5, 0, 0., 0., [(0, 0), (1, 5)], [], [], [], [])),
    -- the schema -1
    ('05_schema_minus_1', [0.5], (false, 'unknown', -1, 0.0, 6.0, 5, 0, 0., 0., [(0, 0), (1, 5)], [], [], [], [])),
    -- the schema 1, a bound 2^(1/2)
    ('06_schema_1', [0.5], (false, 'unknown', 1, 0.0, 4.0, 5, 0, 0., 0., [(0, 0), (1, 5)], [], [], [], [])),
    -- the schema 1, mirrored
    ('07_schema_1_negative', [0.5], (false, 'unknown', 1, 0.0, 4.0, 5, 0, 0., 0., [], [(0, 0), (1, 0), (2, 5)], [], [], [])),
    -- the highest schema
    ('08_schema_max', [0.25, 0.5, 0.75], (false, 'unknown', 8, 0.0, 4.0, 5, 0, 0., 0., [(100, 2), (101, 3)], [], [], [], [])),
    -- custom buckets: the first bucket starts at 0, the last one gives its lower bound
    ('09_custom', [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0], (false, 'unknown', -53, 0.0, 5.0, 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [5.0, 10.0])),
    -- custom buckets with negative bounds: the first bucket gives its upper bound, which is negative
    ('10_custom_negative_bound', [0.0, 0.2, 0.5, 0.8, 1.0], (false, 'unknown', -53, 0.0, 0.0, 30, 0, 0., 0., [(0, 10), (1, 10), (2, 0), (3, 10)], [], [], [], [-0.2, -0.1, 0.3])),
    -- custom buckets without bounds: one bucket from -Inf to +Inf
    ('11_custom_only_inf', [0.25, 0.5], (false, 'unknown', -53, 0.0, 1.0, 3, 0, 0., 0., [(0, 3)], [], [], [], [])),
    -- no buckets on either side, so the zero bucket spans both
    ('12_zero_bucket_only', [0.25, 0.5, 0.75], (false, 'unknown', 0, 0.5, 0.25, 1, 1, 0., 0., [], [], [], [], [])),
    -- observations of exactly 0
    ('13_zero_threshold_zero', [0.25, 0.5], (false, 'unknown', 0, 0.0, 0.0, 2, 2, 0., 0., [], [], [], [], [])),
    -- the zero threshold within the first bucket, which then starts at the threshold
    ('14_bucket_in_zero_bucket', [0.1, 0.4, 0.5, 0.9], (false, 'unknown', 0, 0.7, 2.0, 4, 1, 0., 0., [(0, 2), (1, 1)], [], [], [], [])),
    -- the same mirrored, a float histogram
    ('15_bucket_in_zero_bucket_negative', [0.1, 0.4, 0.6, 0.9], (true, 'unknown', 0, 0.7, -2.0, 0, 0, 4.0, 1.0, [], [], [], [(0, 2.0), (1, 1.0)], [])),
    -- no observations
    ('16_no_observations', [-1.0, 0.0, 0.5, 1.0, 2.0, nan], (false, 'unknown', 0, 0.0, 0.0, 0, 0, 0., 0., [], [], [], [], [])),
    -- the rank at the end of an empty bucket gives the lower bound of the next populated one
    ('17_balanced', [0.5], (false, 'unknown', 0, 0.0, 0.0, 8, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [(0, 1), (1, 2), (2, 1)], [], [], [])),
    -- 3 NaN observations, counted but in no bucket
    ('18_nan_sum', [0.4, 0.8, 0.81, 1.0], (false, 'unknown', 0, 0.0, nan, 15, 0, 0., 0., [(0, 12)], [], [], [], [])),
    -- NaN observations only
    ('19_nan_sum_no_buckets', [0.4, 0.8, 1.0], (false, 'unknown', 0, 0.0, nan, 3, 0, 0., 0., [], [], [], [], [])),
    -- a NaN sum and the rank before the last bucket: interpolated in the bucket of the rank
    ('20_nan_sum_lower_bucket', [0.1, 0.3, 0.5, 0.6], (false, 'unknown', 0, 0.0, nan, 5, 0, 0., 0., [(0, 1), (1, 1), (2, 1)], [], [], [], [])),
    -- a count above the counts of the buckets: beyond them the upper bound of the last bucket, even an empty one
    ('21_count_above_buckets', [0.1, 0.4, 0.9], (true, 'unknown', 0, 0.0, 5.0, 0, 0, 10.0, 0.0, [], [], [(0, 1.0), (1, 2.0), (2, 0.0)], [], [])),
    -- negative counts (a `delta` of a shrinking gauge histogram): the rank isn't reached, so the last bucket walked gives its upper bound
    ('22_negative_counts', [0.25, 0.75], (true, 'gauge', 0, 0.0, -3.0, 0, 0, -10.0, 0.0, [], [], [(0, -4.0), (1, -6.0)], [], []));

SELECT '-- the quantiles of every histogram for its levels';
SELECT name, phi, toFloat32(timeSeriesHistogramQuantile(phi, [histogram])[1])
FROM histograms ARRAY JOIN phis AS phi, arrayEnumerate(phis) AS i
ORDER BY name, i;

SELECT '-- a grid: NULL where no histogram is present';
SELECT arrayMap(x -> toFloat32(x), timeSeriesHistogramQuantile(0.5, CAST(
    [(false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], []),
     NULL,
     (false, 'unknown', -53, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [5., 10.])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')) AS result), toTypeName(result);
SELECT timeSeriesHistogramQuantile(0.5, CAST([], 'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))'));

SELECT '-- a constant grid with a level per row, and levels of other number types';
SELECT number / 4 AS phi, arrayMap(x -> toFloat32(x), timeSeriesHistogramQuantile(phi, CAST([(false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')))
FROM numbers(5);
SELECT arrayMap(x -> toFloat32(x), timeSeriesHistogramQuantile(1, [histogram])),
    arrayMap(x -> toFloat32(x), timeSeriesHistogramQuantile(toDecimal32(0.5, 1), [histogram])),
    arrayMap(x -> toFloat32(x), timeSeriesHistogramQuantile(toFloat32(0.1), [histogram]))
FROM (SELECT CAST((false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], []),
    'Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))') AS histogram);

SELECT '-- errors';
SELECT timeSeriesHistogramQuantile('0.5', [histogram]) FROM histograms; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesHistogramQuantile(0.5, [1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesHistogramQuantile([histogram]) FROM histograms; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- A schema the sink rejects, written directly: its bounds are undefined.
SELECT timeSeriesHistogramQuantile(0.5, CAST([(false, 'unknown', 20, 0., 1., 1, 0, 0., 0., [(0, 1)], [], [], [], [])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')); -- { serverError INCORRECT_DATA }

DROP TABLE histograms;
