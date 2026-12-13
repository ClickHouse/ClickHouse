-- The interval argument of `addDays` and the like can have any native numeric type, and it can be not constant.
-- The loop over the rows is compiled for a few types of the interval, and the other types are converted to them
-- outside of the loop, in chunks of 1024 rows. So the result must not depend on the type of the interval,
-- and the table has more rows than a chunk.
-- Every query prints the number of rows, the number of rows where the results for all types of the interval are equal,
-- and a hash of the results.

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS add_interval_types;
CREATE TABLE add_interval_types
(
    d Date, d32 Date32, dt DateTime, dt64 DateTime64(3), s String, t Time, t64 Time64(3),
    u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, i8 Int8, i16 Int16, i32 Int32, i64 Int64, f32 Float32, f64 Float64
) ENGINE = Memory;

-- The intervals are from -50 to 49 in the signed types and from 0 to 99 in the unsigned ones.
INSERT INTO add_interval_types
SELECT
    toDate('2020-01-01') + number % 1000, toDate32('1950-01-01') + number * 10, toDateTime('2020-01-01 00:00:00') + number * 12345,
    toDateTime64('2020-01-01 00:00:00.123', 3) + number * 12345, toString(toDate('2020-01-01') + number % 1000),
    toTime(toDateTime('2020-01-01 00:00:00') + number * 61), toTime64(toDateTime64('2020-01-01 00:00:00.123', 3) + number * 61, 3),
    number % 100, number % 100, number % 100, number % 100,
    toInt64(number % 100) - 50, toInt64(number % 100) - 50, toInt64(number % 100) - 50, toInt64(number % 100) - 50, toInt64(number % 100) - 50, toInt64(number % 100) - 50
FROM numbers(5000);

SELECT 'addDays, Date, unsigned', count(), countIf(arrayUniq([addDays(d, u8), addDays(d, u16), addDays(d, u32), addDays(d, u64), addDays(d, toInt64(u8)), addDays(d, toFloat64(u8))]) = 1), sum(cityHash64(addDays(d, u8))) FROM add_interval_types;
SELECT 'addDays, Date, signed', count(), countIf(arrayUniq([addDays(d, i8), addDays(d, i16), addDays(d, i32), addDays(d, i64), addDays(d, f32), addDays(d, f64)]) = 1), sum(cityHash64(addDays(d, i8))) FROM add_interval_types;
SELECT 'subtractMonths, Date32, unsigned', count(), countIf(arrayUniq([subtractMonths(d32, u8), subtractMonths(d32, u16), subtractMonths(d32, u32), subtractMonths(d32, u64), subtractMonths(d32, toInt64(u8)), subtractMonths(d32, toFloat32(u8))]) = 1), sum(cityHash64(subtractMonths(d32, u8))) FROM add_interval_types;
SELECT 'subtractMonths, Date32, signed', count(), countIf(arrayUniq([subtractMonths(d32, i8), subtractMonths(d32, i16), subtractMonths(d32, i32), subtractMonths(d32, i64), subtractMonths(d32, f32), subtractMonths(d32, f64)]) = 1), sum(cityHash64(subtractMonths(d32, i8))) FROM add_interval_types;
SELECT 'addSeconds, DateTime, unsigned', count(), countIf(arrayUniq([addSeconds(dt, u8), addSeconds(dt, u16), addSeconds(dt, u32), addSeconds(dt, u64), addSeconds(dt, toInt64(u8)), addSeconds(dt, toFloat64(u8))]) = 1), sum(cityHash64(addSeconds(dt, u8))) FROM add_interval_types;
SELECT 'addSeconds, DateTime, signed', count(), countIf(arrayUniq([addSeconds(dt, i8), addSeconds(dt, i16), addSeconds(dt, i32), addSeconds(dt, i64), addSeconds(dt, f32), addSeconds(dt, f64)]) = 1), sum(cityHash64(addSeconds(dt, i8))) FROM add_interval_types;
SELECT 'addWeeks, DateTime with a time zone, signed', count(), countIf(arrayUniq([addWeeks(dt, i8, 'Europe/Berlin'), addWeeks(dt, i16, 'Europe/Berlin'), addWeeks(dt, i32, 'Europe/Berlin'), addWeeks(dt, i64, 'Europe/Berlin'), addWeeks(dt, f32, 'Europe/Berlin'), addWeeks(dt, f64, 'Europe/Berlin')]) = 1), sum(cityHash64(addWeeks(dt, i8, 'Europe/Berlin'))) FROM add_interval_types;
SELECT 'addDays, DateTime in UTC, unsigned', count(), countIf(arrayUniq([addDays(dt, u8), addDays(dt, u16), addDays(dt, u32), addDays(dt, u64), addDays(dt, toInt64(u8)), addDays(dt, toFloat64(u8))]) = 1), sum(cityHash64(addDays(dt, u8))) FROM add_interval_types;
SELECT 'subtractWeeks, DateTime64 in UTC, signed', count(), countIf(arrayUniq([subtractWeeks(dt64, i8), subtractWeeks(dt64, i16), subtractWeeks(dt64, i32), subtractWeeks(dt64, i64), subtractWeeks(dt64, f32), subtractWeeks(dt64, f64)]) = 1), sum(cityHash64(subtractWeeks(dt64, i8))) FROM add_interval_types;
SELECT 'addDays, constant DateTime in UTC', count(), countIf(arrayUniq([addDays(toDateTime('2020-02-28 12:34:56'), i8), addDays(toDateTime('2020-02-28 12:34:56'), i16), addDays(toDateTime('2020-02-28 12:34:56'), i32), addDays(toDateTime('2020-02-28 12:34:56'), i64), addDays(toDateTime('2020-02-28 12:34:56'), f32), addDays(toDateTime('2020-02-28 12:34:56'), f64)]) = 1), sum(cityHash64(addDays(toDateTime('2020-02-28 12:34:56'), i8))) FROM add_interval_types;
SELECT 'addMilliseconds, DateTime64, unsigned', count(), countIf(arrayUniq([addMilliseconds(dt64, u8), addMilliseconds(dt64, u16), addMilliseconds(dt64, u32), addMilliseconds(dt64, u64), addMilliseconds(dt64, toInt64(u8)), addMilliseconds(dt64, toFloat64(u8))]) = 1), sum(cityHash64(addMilliseconds(dt64, u8))) FROM add_interval_types;
SELECT 'subtractYears, DateTime64, signed', count(), countIf(arrayUniq([subtractYears(dt64, i8), subtractYears(dt64, i16), subtractYears(dt64, i32), subtractYears(dt64, i64), subtractYears(dt64, f32), subtractYears(dt64, f64)]) = 1), sum(cityHash64(subtractYears(dt64, i8))) FROM add_interval_types;
SELECT 'addHours, String, unsigned', count(), countIf(arrayUniq([addHours(s, u8), addHours(s, u16), addHours(s, u32), addHours(s, u64), addHours(s, toInt64(u8)), addHours(s, toFloat64(u8))]) = 1), sum(cityHash64(addHours(s, u8))) FROM add_interval_types;
SELECT 'addQuarters, String, signed', count(), countIf(arrayUniq([addQuarters(s, i8), addQuarters(s, i16), addQuarters(s, i32), addQuarters(s, i64), addQuarters(s, f32), addQuarters(s, f64)]) = 1), sum(cityHash64(addQuarters(s, i8))) FROM add_interval_types;
SELECT 'addMinutes, Time, signed', count(), countIf(arrayUniq([addMinutes(t, i8), addMinutes(t, i16), addMinutes(t, i32), addMinutes(t, i64), addMinutes(t, f32), addMinutes(t, f64)]) = 1), sum(cityHash64(addMinutes(t, i8))) FROM add_interval_types;
SELECT 'subtractSeconds, Time64, unsigned', count(), countIf(arrayUniq([subtractSeconds(t64, u8), subtractSeconds(t64, u16), subtractSeconds(t64, u32), subtractSeconds(t64, u64), subtractSeconds(t64, toInt64(u8)), subtractSeconds(t64, toFloat32(u8))]) = 1), sum(cityHash64(subtractSeconds(t64, u8))) FROM add_interval_types;

-- A constant first argument.
SELECT 'addDays, constant Date', count(), countIf(arrayUniq([addDays(toDate('2020-02-28'), i8), addDays(toDate('2020-02-28'), i16), addDays(toDate('2020-02-28'), i32), addDays(toDate('2020-02-28'), i64), addDays(toDate('2020-02-28'), f32), addDays(toDate('2020-02-28'), f64)]) = 1), sum(cityHash64(addDays(toDate('2020-02-28'), i8))) FROM add_interval_types;
SELECT 'addMonths, constant DateTime64', count(), countIf(arrayUniq([addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), u8), addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), u16), addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), u32), addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), u64), addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), toInt64(u8)), addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), toFloat64(u8))]) = 1), sum(cityHash64(addMonths(toDateTime64('2020-01-31 12:34:56.789', 3), u8))) FROM add_interval_types;
SELECT 'subtractHours, constant Time', count(), countIf(arrayUniq([subtractHours(toTime('12:34:56'), i8), subtractHours(toTime('12:34:56'), i16), subtractHours(toTime('12:34:56'), i32), subtractHours(toTime('12:34:56'), i64), subtractHours(toTime('12:34:56'), f32), subtractHours(toTime('12:34:56'), f64)]) = 1), sum(cityHash64(subtractHours(toTime('12:34:56'), i8))) FROM add_interval_types;

-- An interval that is not constant gives the same result as a constant one.
SELECT 'constant and not constant', count(), countIf(addDays(d, materialize(toUInt16(7))) = addDays(d, 7) AND addMonths(dt, materialize(toFloat32(-3))) = addMonths(dt, -3) AND subtractSeconds(dt64, materialize(toUInt8(200))) = subtractSeconds(dt64, 200)) FROM add_interval_types;

-- A fractional interval is truncated.
SELECT 'fractional', count(), countIf(addSeconds(dt, f64 + 0.5) = addSeconds(dt, if(i64 >= 0, i64, i64 + 1)) AND addSeconds(dt, toFloat32(u8) + 0.25) = addSeconds(dt, u8)) FROM add_interval_types;

-- An interval that is NaN or does not fit into `Int64`, in some of the rows.
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, if(u8 = 99, nan, f64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, if(u8 = 99, toFloat32(nan), f32))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, f64 * 1e30)); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, if(u8 = 99, inf, f64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, u64 + 18446744073709551000)); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, if(dt = toDateTime('2020-01-01 00:00:00') + 4500 * 12345, 9223372036854775808, u64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addDays(d, if(dt = toDateTime('2020-01-01 00:00:00') + 4500 * 12345, 9223372036854775807, u64)));
SELECT count() FROM add_interval_types WHERE NOT ignore(addSeconds(toDateTime('2020-01-01 00:00:00'), u64 * 9223372036854775807)); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(subtractMonths(s, if(u8 = 50, nan, f64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addHours(toTime('12:34:56'), if(u8 = 50, -inf, f64))); -- { serverError DECIMAL_OVERFLOW }

-- The loops on `DateTime64` and `Time64` read an interval of `UInt64` as it is and check its values themselves.
SELECT count() FROM add_interval_types WHERE NOT ignore(addSeconds(dt64, u64 + 18446744073709551000)); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(subtractHours(t64, if(u8 = 99, 9223372036854775808, u64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(addMilliseconds(toDateTime64('2020-01-01 00:00:00', 3), if(u8 = 99, 18446744073709551615, u64))); -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM add_interval_types WHERE NOT ignore(subtractMilliseconds(toDateTime64('2020-01-01 00:00:00', 3), if(u8 = 99, 9223372036854775807, u64)));

DROP TABLE add_interval_types;
