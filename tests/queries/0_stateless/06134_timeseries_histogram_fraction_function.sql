-- `timeSeriesHistogramFraction(lower, upper, histograms)` over the histogram grid of the PromQL layer (the contract is at
-- `VECTOR_GRID_WITH_HISTOGRAMS` in src/Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h): per grid point the fraction of the
-- observations of the histogram there between `lower` and `upper` as Prometheus 3.16.0 computes it, NULL where the element is NULL. The
-- fractions are printed as `Float32`: `log2` can differ in the last bit from Prometheus's and between platforms.

DROP TABLE IF EXISTS histograms;

CREATE TABLE histograms
(
    name String,
    bounds Array(Tuple(Float64, Float64)),
    histogram Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))
)
ENGINE = MergeTree ORDER BY name;

-- The tuples are (is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float, zero_count_float,
-- positive_int, negative_int, positive_float, negative_float, custom_values); the bucket indexes of the schema 0 are 0 for (0.5, 1], 1 for (1, 2],
-- and so on. `bounds` are the pairs (lower, upper) the fraction of the histogram is computed for.
INSERT INTO histograms VALUES
    -- positive buckets and a zero bucket, which holds positive observations only
    ('01_positive', [(-inf, inf), (0.0, 1.0), (1.0, 2.0), (0.0005, 1.5), (-1.0, 0.0005), (3.0, 12.0), (0.75, inf), (-inf, 1.4142135623730951), (16.0, 100.0), (100.0, 200.0), (-inf, -1.0), (2.0, 1.0), (1.0, 1.0), (nan, 1.0), (0.0, nan)], (false, 'unknown', 0, 0.001, 100.0, 12, 2, 0., 0., [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [], [], [], [])),
    -- the same with negative buckets, a float histogram
    ('02_negative', [(-inf, inf), (-2.0, -1.0), (-1.5, -0.0005), (-12.0, -3.0), (-0.0005, 1.0), (1.0, inf)], (true, 'unknown', 0, 0.001, 100.0, 0, 0, 12.0, 2.0, [], [], [], [(0, 2.0), (1, 3.0), (2, 0.0), (3, 1.0), (4, 4.0)], [])),
    -- buckets on both sides, the zero bucket split from -zero_threshold to zero_threshold
    ('03_both', [(-inf, 0.0), (0.0, inf), (-0.0005, 0.0005), (-1.0, 1.0), (-3.0, 3.0)], (false, 'unknown', 0, 0.001, 100.0, 24, 4, 0., 0., [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [], [], [])),
    -- the lowest schema
    ('04_schema_min', [(1.0, 256.0), (16.0, 4096.0)], (false, 'unknown', -4, 0.0, 4.0, 5, 0, 0., 0., [(0, 0), (1, 5)], [], [], [], [])),
    -- the schema 1, a bound 2^(1/2)
    ('05_schema_1', [(1.0, 1.189207115002721), (1.1, 1.3)], (false, 'unknown', 1, 0.0, 4.0, 5, 0, 0., 0., [(0, 0), (1, 5)], [], [], [], [])),
    -- the schema 1, mirrored
    ('06_schema_1_negative', [(-1.7, -1.5)], (false, 'unknown', 1, 0.0, 4.0, 5, 0, 0., 0., [], [(0, 0), (1, 0), (2, 5)], [], [], [])),
    -- the highest schema
    ('07_schema_max', [(1.31, 1.312)], (false, 'unknown', 8, 0.0, 4.0, 5, 0, 0., 0., [(100, 2), (101, 3)], [], [], [], [])),
    -- custom buckets: the first bucket starts at 0, nothing of the last one is below a value in it
    ('08_custom', [(-inf, 2.5), (1.0, 2.0), (2.5, 7.5), (-5.0, 5.0), (5.0, 10.0), (7.5, 12.0), (10.0, inf)], (false, 'unknown', -53, 0.0, 5.0, 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [5.0, 10.0])),
    -- custom buckets with negative bounds: all of the first bucket is below a value in it
    ('09_custom_negative_bound', [(-inf, -0.15), (-1.0, -0.15), (-0.3, 0.1), (0.0, 0.3), (0.3, inf)], (false, 'unknown', -53, 0.0, 0.0, 30, 0, 0., 0., [(0, 10), (1, 10), (2, 0), (3, 10)], [], [], [], [-0.2, -0.1, 0.3])),
    -- custom buckets without bounds: one bucket from -Inf to +Inf
    ('10_custom_only_inf', [(-inf, inf), (1.0, 2.0), (-1.0, 1.0)], (false, 'unknown', -53, 0.0, 1.0, 3, 0, 0., 0., [(0, 3)], [], [], [], [])),
    -- no buckets on either side, so the zero bucket spans both
    ('11_zero_bucket_only', [(-0.25, 0.25), (0.0, 0.5), (-1.0, 0.0)], (false, 'unknown', 0, 0.5, 0.25, 1, 1, 0., 0., [], [], [], [], [])),
    -- observations of exactly 0
    ('12_zero_threshold_zero', [(-1.0, 1.0), (0.0, 1.0), (-1.0, 0.0)], (false, 'unknown', 0, 0.0, 0.0, 2, 2, 0., 0., [], [], [], [], [])),
    -- the zero threshold within the first bucket, which then starts at the threshold
    ('13_bucket_in_zero_bucket', [(0.35, 0.85), (0.7, 1.0)], (false, 'unknown', 0, 0.7, 2.0, 4, 1, 0., 0., [(0, 2), (1, 1)], [], [], [], [])),
    -- the same mirrored, a float histogram
    ('14_bucket_in_zero_bucket_negative', [(-0.85, -0.35)], (true, 'unknown', 0, 0.7, -2.0, 0, 0, 4.0, 1.0, [], [], [], [(0, 2.0), (1, 1.0)], [])),
    -- no observations
    ('15_no_observations', [(0.0, 1.0), (1.0, 0.0), (nan, nan)], (false, 'unknown', 0, 0.0, 0.0, 0, 0, 0., 0., [], [], [], [], [])),
    -- empty zero bucket between the sides
    ('16_balanced', [(-1.0, 1.0), (-3.0, 3.0)], (false, 'unknown', 0, 0.0, 0.0, 8, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [(0, 1), (1, 2), (2, 1)], [], [], [])),
    -- 3 NaN observations, counted but in no bucket
    ('17_nan_sum', [(-inf, inf), (0.5, 1.0), (0.75, 1.0)], (false, 'unknown', 0, 0.0, nan, 15, 0, 0., 0., [(0, 12)], [], [], [], [])),
    -- NaN observations only
    ('18_nan_sum_no_buckets', [(-inf, inf)], (false, 'unknown', 0, 0.0, nan, 3, 0, 0., 0., [], [], [], [], [])),
    -- a count above the counts of the buckets: the rest of the observations are above all the buckets
    ('19_count_above_buckets', [(-inf, inf), (1.0, 2.0), (0.5, 4.0)], (true, 'unknown', 0, 0.0, 5.0, 0, 0, 10.0, 0.0, [], [], [(0, 1.0), (1, 2.0), (2, 0.0)], [], [])),
    -- negative counts (a `delta` of a shrinking gauge histogram): every rank is above the count
    ('20_negative_counts', [(1.0, 2.0)], (true, 'gauge', 0, 0.0, -3.0, 0, 0, -10.0, 0.0, [], [], [(0, -4.0), (1, -6.0)], [], []));

SELECT '-- the fractions of every histogram for its bounds';
SELECT name, bound.1, bound.2, toFloat32(timeSeriesHistogramFraction(bound.1, bound.2, [histogram])[1])
FROM histograms ARRAY JOIN bounds AS bound, arrayEnumerate(bounds) AS i
ORDER BY name, i;

SELECT '-- a grid: NULL where no histogram is present';
SELECT arrayMap(x -> toFloat32(x), timeSeriesHistogramFraction(1, 2, CAST(
    [(false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], []),
     NULL,
     (false, 'unknown', -53, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [5., 10.])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')) AS result), toTypeName(result);
SELECT timeSeriesHistogramFraction(1, 2, CAST([], 'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))'));

SELECT '-- a constant grid with bounds per row, and bounds of other number types';
SELECT number AS lower, number + 1 AS upper, arrayMap(x -> toFloat32(x), timeSeriesHistogramFraction(lower, upper, CAST([(false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')))
FROM numbers(5);
SELECT arrayMap(x -> toFloat32(x), timeSeriesHistogramFraction(1, toDecimal32(2.5, 1), [histogram])),
    arrayMap(x -> toFloat32(x), timeSeriesHistogramFraction(toFloat32(0.5), toInt8(2), [histogram])),
    arrayMap(x -> toFloat32(x), timeSeriesHistogramFraction(-1, 1, [histogram]))
FROM (SELECT CAST((false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], []),
    'Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))') AS histogram);

SELECT '-- errors';
SELECT timeSeriesHistogramFraction('1', 2, [histogram]) FROM histograms; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesHistogramFraction(1, 2, [1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesHistogramFraction(1, [histogram]) FROM histograms; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- A schema the sink rejects, written directly: its bounds are undefined.
SELECT timeSeriesHistogramFraction(1, 2, CAST([(false, 'unknown', 20, 0., 1., 1, 0, 0., 0., [(0, 1)], [], [], [], [])],
    'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')); -- { serverError INCORRECT_DATA }

DROP TABLE histograms;
