-- `evalMLMethod` reads the feature columns by their type: each numeric type, a constant and a `Nullable` feature give
-- the same predictions as before. One thread, so that the model and the sums do not depend on the order of the rows.

SET max_threads = 1;

DROP TABLE IF EXISTS ml_features;
CREATE TABLE ml_features
(
    target Float64,
    u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64,
    i8 Int8, i16 Int16, i32 Int32, i64 Int64,
    f32 Float32, f64 Float64,
    n Nullable(Int32)
) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO ml_features
SELECT
    (number % 7) * 0.5 - (number % 3),
    number % 3, number % 5, number % 7, number % 4,
    toInt8(number % 5) - 2, toInt16(number % 9) - 4, toInt32(number % 6) - 3, toInt64(number % 8) - 4,
    toFloat32(number % 13) / 7, toFloat64(number % 17) / 11,
    if(number % 5 = 0, NULL, toInt32(number % 6) - 3)
FROM numbers(1000);

DROP TABLE IF EXISTS ml_models;
CREATE TABLE ml_models ENGINE = Memory AS SELECT
    stochasticLinearRegressionState(0.0001, 0.1, 5, 'SGD')(target, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64) AS linear,
    stochasticLogisticRegressionState(0.1, 0.0, 5, 'SGD')(target > 0, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64) AS logistic
FROM ml_features;

-- A model from a scalar subquery is a constant, and `predict` gets whole blocks: the typed reads of each numeric type,
-- for both methods, over several blocks.
WITH (SELECT linear FROM ml_models) AS linear, (SELECT logistic FROM ml_models) AS logistic
SELECT
    round(sum(evalMLMethod(linear, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64)), 6),
    round(sum(evalMLMethod(logistic, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64)), 6)
FROM ml_features
SETTINGS max_block_size = 300;

WITH (SELECT linear FROM ml_models) AS linear
SELECT round(evalMLMethod(linear, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64), 9)
FROM ml_features
ORDER BY u8, u16, u32, u64, i8, i16, i32, i64, f32, f64
LIMIT 10;

-- Constant features next to columns.
WITH (SELECT linear FROM ml_models) AS linear, (SELECT logistic FROM ml_models) AS logistic
SELECT
    round(sum(evalMLMethod(linear, 1, u16, u32, toUInt64(7), i8, i16, i32, i64, f32, toFloat64(-2.5))), 6),
    round(sum(evalMLMethod(logistic, toUInt8(1), u16, u32, u64, i8, i16, i32, toInt64(-3), f32, f64)), 6)
FROM ml_features
SETTINGS max_block_size = 300;

-- A `Nullable` feature: the rows with `NULL` give `NULL`.
WITH (SELECT linear FROM ml_models) AS linear
SELECT countIf(isNull(p)), round(sum(p), 6)
FROM (SELECT evalMLMethod(linear, u8, u16, u32, u64, i8, i16, n, i64, f32, f64) AS p FROM ml_features);

-- A model from a join is not a constant, and `predict` gets one row at a time: the same values as above.
SELECT
    round(sum(evalMLMethod(linear, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64)), 6),
    round(sum(evalMLMethod(logistic, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64)), 6)
FROM ml_features, ml_models
SETTINGS max_block_size = 300;

SELECT
    round(sum(evalMLMethod(linear, 1, u16, u32, toUInt64(7), i8, i16, i32, i64, f32, toFloat64(-2.5))), 6),
    round(sum(evalMLMethod(logistic, toUInt8(1), u16, u32, u64, i8, i16, i32, toInt64(-3), f32, f64)), 6)
FROM ml_features, ml_models
SETTINGS max_block_size = 300;

DROP TABLE ml_models;
DROP TABLE ml_features;

-- Nullable training features must not change predictions for the same training rows.
WITH
    (SELECT stochasticLinearRegressionState(0.01, 0., 1, 'SGD')(number % 2, toNullable(toFloat64(number))) FROM numbers(20)) AS nullable_model,
    (SELECT stochasticLinearRegressionState(0.01, 0., 1, 'SGD')(number % 2, toFloat64(number)) FROM numbers(20)) AS plain_model
SELECT countIf(evalMLMethod(nullable_model, number) = evalMLMethod(plain_model, number))
FROM numbers(4) SETTINGS max_threads = 1;

-- A NULL training target skips that row. Exercise per-row model states and prediction offsets.
SELECT countIf(evalMLMethod(nullable_model, g) = evalMLMethod(plain_model, g))
FROM
(
    SELECT
        number % 3 AS g,
        stochasticLogisticRegressionState(0.01, 0., 1, 'SGD')(if(number < 3, NULL, if(number % 2, 1., -1.)), toFloat64(number)) AS nullable_model,
        stochasticLogisticRegressionStateIf(0.01, 0., 1, 'SGD')(if(number % 2, 1., -1.), toFloat64(number), number >= 3) AS plain_model
    FROM numbers(20)
    GROUP BY g
)
SETTINGS max_threads = 1;
