-- `varPop`, `varSamp`, `stddevPop` and `stddevSamp` of the GPU aggregation, against the results of the CPU in the reference.
-- The device sums in another order than the CPU, so the results are rounded.

SET allow_experimental_gpu_aggregation = 1;
SET max_bytes_ratio_before_external_group_by = 0;

DROP TABLE IF EXISTS gpu_variance;
CREATE TABLE gpu_variance
(
    id UInt64,
    g UInt8,
    u8 UInt8,
    i32 Int32,
    i64 Int64,
    f32 Float32,
    f64 Float64,
    n Nullable(Float64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO gpu_variance SELECT
    number,
    number % 3,
    number % 256,
    toInt32(number % 1001) - 500,
    toInt64(number % 997) * 1000000007,
    toFloat32((number % 100) / 4),
    (number % 1000) / 8 - 60,
    if(number % 7 = 0, NULL, (number % 50) / 2)
FROM numbers(100000);

SELECT 'Float64';
SELECT g, round(varPop(f64), 6), round(varSamp(f64), 6), round(stddevPop(f64), 6), round(stddevSamp(f64), 6)
FROM gpu_variance GROUP BY g ORDER BY g;

SELECT 'integers';
SELECT g, round(varPop(u8), 6), round(varSamp(i32), 6), round(stddevPop(i32), 6), round(stddevSamp(u8), 6)
FROM gpu_variance GROUP BY g ORDER BY g;

-- `x * x` would overflow an `Int64`: the argument is a `Float64` before it is squared.
SELECT 'Int64 of large values';
SELECT g, round(varPop(i64) / 1e18, 6), round(stddevSamp(i64) / 1e9, 6) FROM gpu_variance GROUP BY g ORDER BY g;

-- The CPU sums a `Float32` in `Float32`, the device in `Float64`, which is more precise.
SELECT 'Float32';
SELECT g, round(varPop(f32)), round(stddevSamp(f32), 1) FROM gpu_variance GROUP BY g ORDER BY g;

SELECT 'no keys';
SELECT round(varPop(f64), 6), round(varSamp(i32), 6), round(stddevPop(u8), 6), round(stddevSamp(f32), 1) FROM gpu_variance;

SELECT 'no keys, no rows';
SELECT varPop(f64), varSamp(f64), stddevPop(f64), stddevSamp(f64) FROM gpu_variance WHERE i32 > 1000;

SELECT 'keys, no rows';
SELECT g, varPop(f64) FROM gpu_variance WHERE i32 > 1000 GROUP BY g;

SELECT 'with WHERE';
SELECT g, round(varPop(f64), 6), round(stddevSamp(i32), 6) FROM gpu_variance WHERE i32 > 0 AND u8 < 100 GROUP BY g ORDER BY g;

SELECT 'of an expression';
SELECT g, round(varPop(f64 * 2 + i32), 6), round(stddevSamp(u8 + 1), 6) FROM gpu_variance GROUP BY g ORDER BY g;

-- `sum` and `avg` of one column become a `sumCount`, which the host finishes too.
SELECT 'with sum, avg, count, min';
SELECT g, round(sum(f64), 6), round(avg(f64), 6), count(), min(i32), round(varPop(f64), 6), round(avg(i32), 6), round(stddevSamp(i32), 6)
FROM gpu_variance GROUP BY g ORDER BY g;

SELECT 'SQL names';
SELECT g, round(VAR_POP(f64), 6), round(VAR_SAMP(f64), 6), round(STDDEV_POP(f64), 6), round(STDDEV_SAMP(f64), 6)
FROM gpu_variance GROUP BY g ORDER BY g;

-- `varSamp` of a single row is NaN, `varPop` 0.
SELECT 'groups of one row';
SELECT count(), countIf(isNaN(vs)), countIf(isNaN(ss)), sum(vp), sum(sp)
FROM (SELECT id, varSamp(f64) AS vs, stddevSamp(f64) AS ss, varPop(f64) AS vp, stddevPop(f64) AS sp FROM gpu_variance GROUP BY id);

SELECT 'Nullable';
SELECT g, round(varPop(n), 6), round(stddevSamp(n), 6) FROM gpu_variance GROUP BY g ORDER BY g;

SELECT 'Stable variants';
SELECT g, round(varPopStable(f64), 6), round(stddevSampStable(f64), 6) FROM gpu_variance GROUP BY g ORDER BY g;

DROP TABLE gpu_variance;

-- A NaN or an infinity in a group.
DROP TABLE IF EXISTS gpu_variance_special;
CREATE TABLE gpu_variance_special (g UInt8, x Float64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO gpu_variance_special SELECT number % 4, (number % 100) / 10 FROM numbers(10000);
INSERT INTO gpu_variance_special VALUES (1, nan), (2, inf), (3, inf), (3, -inf), (4, 42);

SELECT 'NaN and infinities';
SELECT g, round(varPop(x), 6), round(varSamp(x), 6), round(stddevPop(x), 6), round(stddevSamp(x), 6)
FROM gpu_variance_special GROUP BY g ORDER BY g;

DROP TABLE gpu_variance_special;
