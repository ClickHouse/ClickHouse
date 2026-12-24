-- A `Decimal` constant is rescaled to the ticks of a `DateTime64` / `Time64` in a wide integer. A `Decimal256` or
-- `Decimal512` value far outside the `Int64` ticks must not wrap around to a tick count that matches.

SELECT 'IN';
SELECT toDateTime64(0, 9, 'UTC') IN (toDecimal256(bitShiftLeft(toInt256(1), 250), 0));
SELECT toDateTime64(0, 9, 'UTC') IN (toDecimal256(-bitShiftLeft(toInt256(1), 250), 0));
SELECT toDateTime64(0, 6, 'UTC') IN (toDecimal256(bitShiftLeft(toInt256(1), 250), 0));
SELECT toDateTime64(1, 9, 'UTC') IN (toDecimal256(bitShiftLeft(toInt256(1), 247) + 1, 0));
SELECT toTime64('00:00:00', 9) IN (toDecimal256(bitShiftLeft(toInt256(1), 250), 0));
SELECT toTime64('00:00:01', 9) IN (toDecimal256(bitShiftLeft(toInt256(1), 247) + 1, 0));
SELECT toDateTime64(0, 9, 'UTC') IN (toDecimal512(bitShiftLeft(toInt512(1), 506), 0));
SELECT toDateTime64(1, 9, 'UTC') IN (toDecimal512(bitShiftLeft(toInt512(1), 503) + 1, 0));
SELECT toTime64('00:00:00', 9) IN (toDecimal512(bitShiftLeft(toInt512(1), 506), 0));
-- An in-range constant still matches.
SELECT toDateTime64(1, 9, 'UTC') IN (toDecimal256(1, 0));
SELECT toDateTime64(1, 9, 'UTC') IN (toDecimal512(1, 0));

SELECT 'table';
DROP TABLE IF EXISTS t_dt64_in_wide_decimal;
CREATE TABLE t_dt64_in_wide_decimal (dt DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY dt;
INSERT INTO t_dt64_in_wide_decimal SELECT toDateTime64(number, 9, 'UTC') FROM numbers(2);
SELECT count() FROM t_dt64_in_wide_decimal WHERE dt IN (toDecimal256(bitShiftLeft(toInt256(1), 250), 0));
SELECT count() FROM t_dt64_in_wide_decimal WHERE dt NOT IN (toDecimal256(bitShiftLeft(toInt256(1), 250), 0));
SELECT count() FROM t_dt64_in_wide_decimal WHERE dt IN (toDecimal512(bitShiftLeft(toInt512(1), 503) + 1, 0));
DROP TABLE t_dt64_in_wide_decimal;

SELECT 'values';
-- `values` materializes the same conversion: the value follows `date_time_overflow_behavior` instead of wrapping.
SELECT x FROM values('x DateTime64(6, \'UTC\')', toDecimal256(bitShiftLeft(toInt256(1), 250), 0)) SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT x FROM values('x DateTime64(6, \'UTC\')', toDecimal256(bitShiftLeft(toInt256(1), 250), 0)) SETTINGS date_time_overflow_behavior = 'saturate';
SELECT x FROM values('x DateTime64(6, \'UTC\')', toDecimal256(-bitShiftLeft(toInt256(1), 250), 0)) SETTINGS date_time_overflow_behavior = 'saturate';
SELECT x FROM values('x DateTime64(9, \'UTC\')', toDecimal512(bitShiftLeft(toInt512(1), 506), 0)) SETTINGS date_time_overflow_behavior = 'saturate';
