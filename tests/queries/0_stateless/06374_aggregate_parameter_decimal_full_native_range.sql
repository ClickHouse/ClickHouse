-- A `Decimal` parameter of an aggregate function state type is printed as `'<value>'::DecimalNN(S)`.
-- Every value of the native integer must be read back, e.g. a `DateTime64(9)` after 2001-09-09,
-- and a value outside the native integer must be rejected, not wrapped.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS t_samples_06374;
DROP TABLE IF EXISTS t_states_06374;
DROP TABLE IF EXISTS t_limits_06374;
DROP TABLE IF EXISTS t_native_06374;
DROP TABLE IF EXISTS t_cut_06374;
DROP TABLE IF EXISTS t_exp_06374;

CREATE TABLE t_samples_06374 (t DateTime64(9, 'UTC'), v Float64) ENGINE = MergeTree ORDER BY t;
INSERT INTO t_samples_06374 VALUES ('2024-01-01 00:00:00', 5);

SELECT 'state of a table, after ATTACH';
CREATE TABLE t_states_06374 ENGINE = MergeTree ORDER BY () AS
SELECT timeSeriesLastToGridState(toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), 1, 60)(t, v) AS s
FROM t_samples_06374;
DETACH TABLE t_states_06374;
ATTACH TABLE t_states_06374;
SELECT toTypeName(s), finalizeAggregation(s) FROM t_states_06374;

SELECT 'query over remote';
SELECT timeSeriesLastToGrid(toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), 1, 60)(t, v)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_samples_06374);
SELECT finalizeAggregation(timeSeriesLastToGridState(toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), toDateTime64('2024-01-01 00:00:00', 9, 'UTC'), 1, 60)(t, v))
FROM remote('127.0.0.{1,2}', currentDatabase(), t_samples_06374);

SELECT 'last value before 10 integer digits and the first one with them';
CREATE TABLE t_limits_06374 ENGINE = MergeTree ORDER BY () AS
SELECT
    timeSeriesLastToGridState(toDateTime64(999999999, 9, 'UTC'), toDateTime64(999999999, 9, 'UTC'), 1, 60)(t, v) AS s_9_digits,
    timeSeriesLastToGridState(toDateTime64(1000000000, 9, 'UTC'), toDateTime64(1000000000, 9, 'UTC'), 1, 60)(t, v) AS s_10_digits
FROM t_samples_06374;
DETACH TABLE t_limits_06374;
ATTACH TABLE t_limits_06374;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_limits_06374' ORDER BY name;

SELECT 'largest and smallest Int64, largest Int128';
-- The names the server writes for the Int64 limits.
SELECT toTypeName(groupArrayInsertAtState(fromUnixTimestamp64Nano(9223372036854775807, 'UTC'), 1)(x, i))
FROM (SELECT fromUnixTimestamp64Nano(1, 'UTC') AS x, toUInt64(0) AS i);
SELECT toTypeName(groupArrayInsertAtState(fromUnixTimestamp64Nano(-9223372036854775808, 'UTC'), 1)(x, i))
FROM (SELECT fromUnixTimestamp64Nano(1, 'UTC') AS x, toUInt64(0) AS i);
CREATE TABLE t_native_06374
(
    id UInt8,
    s_max AggregateFunction(groupArrayInsertAt('9223372036.854775807'::Decimal64(9), 1), Decimal64(9), UInt64),
    s_min AggregateFunction(groupArrayInsertAt('-9223372036.854775808'::Decimal64(9), 1), Decimal64(9), UInt64),
    s_max_128 AggregateFunction(groupArrayInsertAt('170141183460469231731687303715.884105727'::Decimal128(9), 1), Decimal128(9), UInt64)
)
ENGINE = MergeTree ORDER BY id;
-- The states are empty, so each array holds only the parameter.
INSERT INTO t_native_06374 (id) VALUES (1);
DETACH TABLE t_native_06374;
ATTACH TABLE t_native_06374;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_native_06374' ORDER BY name;
SELECT finalizeAggregation(s_max), finalizeAggregation(s_min), finalizeAggregation(s_max_128) FROM t_native_06374;

SELECT 'fractional digits beyond the scale are cut';
CREATE TABLE t_cut_06374
(
    id UInt8,
    s_32 AggregateFunction(groupArrayInsertAt('1.000000001'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_neg AggregateFunction(groupArrayInsertAt('-1.000000001'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_num AggregateFunction(groupArrayInsertAt(1.234567891::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_max AggregateFunction(groupArrayInsertAt('2.147483647'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_64 AggregateFunction(groupArrayInsertAt('1.000000000000000001'::Decimal64(0), 1), Decimal64(0), UInt64),
    s_64_long AggregateFunction(groupArrayInsertAt('0.9999999999999999999'::Decimal64(9), 1), Decimal64(9), UInt64),
    s_64_long_neg AggregateFunction(groupArrayInsertAt('-0.9999999999999999999'::Decimal64(9), 1), Decimal64(9), UInt64),
    s_128 AggregateFunction(groupArrayInsertAt('1.00000000000000000000000000000000000001'::Decimal128(0), 1), Decimal128(0), UInt64)
)
ENGINE = Memory;
INSERT INTO t_cut_06374 (id) VALUES (1);
SELECT finalizeAggregation(s_32), finalizeAggregation(s_32_neg), finalizeAggregation(s_32_num), finalizeAggregation(s_32_max),
    finalizeAggregation(s_64), finalizeAggregation(s_64_long), finalizeAggregation(s_64_long_neg), finalizeAggregation(s_128)
FROM t_cut_06374;

SELECT 'the same in scientific notation';
CREATE TABLE t_exp_06374
(
    id UInt8,
    s_32 AggregateFunction(groupArrayInsertAt('1000000001e-9'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_neg AggregateFunction(groupArrayInsertAt('-1000000001e-9'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_max AggregateFunction(groupArrayInsertAt('2147483647e-9'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_32_scale AggregateFunction(groupArrayInsertAt('1234567890e-10'::Decimal32(1), 1), Decimal32(1), UInt64),
    s_32_zero AggregateFunction(groupArrayInsertAt('1000000001e-10'::Decimal32(0), 1), Decimal32(0), UInt64),
    s_64 AggregateFunction(groupArrayInsertAt('1000000000000000001e-18'::Decimal64(0), 1), Decimal64(0), UInt64),
    s_64_min AggregateFunction(groupArrayInsertAt('-9223372036854775808e-18'::Decimal64(0), 1), Decimal64(0), UInt64),
    s_128 AggregateFunction(groupArrayInsertAt('100000000000000000000000000000000000001e-38'::Decimal128(0), 1), Decimal128(0), UInt64),
    s_256 AggregateFunction(groupArrayInsertAt('10000000000000000000000000000000000000000000000000000000000000000000000000001e-76'::Decimal256(0), 1), Decimal256(0), UInt64)
)
ENGINE = Memory;
INSERT INTO t_exp_06374 (id) VALUES (1);
SELECT finalizeAggregation(s_32), finalizeAggregation(s_32_neg), finalizeAggregation(s_32_max), finalizeAggregation(s_32_scale),
    finalizeAggregation(s_32_zero), finalizeAggregation(s_64), finalizeAggregation(s_64_min), finalizeAggregation(s_128), finalizeAggregation(s_256)
FROM t_exp_06374;

SELECT 'values that do not fit the native integer';
CREATE TABLE t_bad_06374 (s AggregateFunction(groupArrayInsertAt('9223372036.854775808'::Decimal64(9), 1), Decimal64(9), UInt64)) ENGINE = Memory; -- { serverError ARGUMENT_OUT_OF_BOUND }
CREATE TABLE t_bad_06374 (s AggregateFunction(groupArrayInsertAt('-9223372036.854775809'::Decimal64(9), 1), Decimal64(9), UInt64)) ENGINE = Memory; -- { serverError ARGUMENT_OUT_OF_BOUND }
CREATE TABLE t_bad_06374 (s AggregateFunction(groupArrayInsertAt('9223372037'::Decimal64(9), 1), Decimal64(9), UInt64)) ENGINE = Memory; -- { serverError DECIMAL_OVERFLOW }
CREATE TABLE t_bad_06374 (s AggregateFunction(groupArrayInsertAt('10000000000'::Decimal64(9), 1), Decimal64(9), UInt64)) ENGINE = Memory; -- { serverError ARGUMENT_OUT_OF_BOUND }
CREATE TABLE t_bad_06374 (s AggregateFunction(groupArrayInsertAt('200000000000000000000000000000'::Decimal128(9), 1), Decimal128(9), UInt64)) ENGINE = Memory; -- { serverError DECIMAL_OVERFLOW }

DROP TABLE t_exp_06374;
DROP TABLE t_cut_06374;
DROP TABLE t_native_06374;
DROP TABLE t_limits_06374;
DROP TABLE t_states_06374;
DROP TABLE t_samples_06374;
