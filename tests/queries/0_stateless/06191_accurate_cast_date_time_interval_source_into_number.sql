-- Accurate casts of dates, times and intervals into numbers check the value as for the number the type stores.

-- { echoOn }

SELECT accurateCast(toDate('2025-01-01'), 'UInt8'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(toDate32('1969-01-01'), 'UInt16'), accurateCastOrNull(toDateTime('2025-01-01 00:00:00', 'UTC'), 'UInt16'), accurateCastOrNull(toTime('10:00:00'), 'UInt8');

SELECT accurateCastOrNull(toDate('1970-01-01') + 255, 'UInt8'), accurateCastOrNull(toDate('1970-01-01') + 256, 'UInt8');
SELECT accurateCastOrNull(toDate32('1969-12-31'), 'UInt16'), accurateCastOrNull(toDate32('1969-12-31'), 'Int16');
SELECT accurateCastOrNull(toDateTime(65535, 'UTC'), 'UInt16'), accurateCastOrNull(toDateTime(65536, 'UTC'), 'UInt16');
SELECT accurateCastOrNull(toTime(127), 'Int8'), accurateCastOrNull(toTime(128), 'Int8'), accurateCastOrNull(toTime(-1), 'UInt8');
SELECT accurateCastOrNull(toIntervalSecond(255), 'UInt8'), accurateCastOrNull(toIntervalSecond(256), 'UInt8');
SELECT accurateCastOrNull(toIntervalSecond(-1), 'UInt8'), accurateCastOrNull(toIntervalSecond(-1), 'Int8'), accurateCastOrNull(toIntervalDay(300), 'UInt8');
SELECT accurateCastOrNull(toDate32('2299-12-31'), 'Int16'), accurateCastOrNull(toDate32('2299-12-31'), 'Int32');
SELECT accurateCastOrNull(toDateTime64('2299-12-31 23:59:59', 0, 'UTC'), 'UInt32'), accurateCastOrNull(toDateTime64('2299-12-31 23:59:59', 0, 'UTC'), 'Int64');
SELECT accurateCastOrNull(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), 'UInt32'), accurateCastOrNull(toDateTime64('2025-01-01 00:00:00.999', 3, 'UTC'), 'UInt32');
SELECT accurateCastOrNull(toTime64('10:00:00', 0), 'UInt8'), accurateCastOrNull(toTime64('10:00:00', 0), 'UInt16');

SELECT accurateCastOrNull(toDateTime('2025-01-01 00:00:01', 'UTC'), 'Float32'), accurateCastOrNull(toDateTime('2025-01-01 00:00:00', 'UTC'), 'Float32');
SELECT accurateCastOrNull(toDateTime64('2025-01-01 00:00:01', 0, 'UTC'), 'Float32'), accurateCastOrNull(toDateTime64('2025-01-01 00:00:00', 0, 'UTC'), 'Float32');
SELECT accurateCastOrNull(toTime64('999:59:59.999', 3), 'Float32'), accurateCastOrNull(toTime64('999:59:59.999', 3), 'Float64');
SELECT accurateCastOrNull(toDate('2025-01-01'), 'BFloat16'), accurateCastOrNull(toDate('2025-01-01'), 'Float64');
SELECT accurateCastOrNull(toDateTime64('2025-01-01 00:00:00.125', 9, 'UTC'), 'Float64'), accurateCastOrNull(toDateTime64('2025-01-01 00:00:00.125', 3, 'UTC'), 'Float64');
SELECT accurateCastOrNull(toDateTime64('2025-01-01 00:00:00.124999936', 9, 'UTC'), 'Float64'), accurateCastOrNull(toDateTime64('1900-01-01 00:00:00.125', 9, 'UTC'), 'Float64');
SELECT accurateCastOrNull(toTime64('999:59:59.125', 9), 'Float64'), accurateCastOrNull(toTime64('999:59:59.125', 9), 'Float32');
SELECT d, accurateCastOrNull(d, 'Float64') FROM values('d Nullable(DateTime64(9, \'UTC\'))', ('2025-01-01 00:00:00.125'), ('2025-01-01 00:00:00.124999936'), (NULL));
SELECT accurateCast(toDate('2025-01-01'), 'Bool');

SELECT accurateCast(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), 'UInt16'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(toIntervalSecond(300), 'UInt8'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(toDateTime64('2025-01-01 00:00:01', 0, 'UTC'), 'Float32'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(toDateTime64('2025-01-01 00:00:00.125', 9, 'UTC'), 'Float64');
SELECT accurateCast(toDateTime64('2025-01-01 00:00:00.124999936', 9, 'UTC'), 'Float64'); -- { serverError CANNOT_CONVERT_TYPE }

SELECT accurateCastOrDefault(toDate('2025-01-01'), 'Int8'), accurateCastOrDefault(toDate('2025-01-01'), 'Int8', toInt8(-7));
SELECT accurateCastOrDefault(toDateTime64('2025-01-01 00:00:01', 0, 'UTC'), 'Float32', toFloat32(-7)), accurateCastOrDefault(toDateTime64('2025-01-01 00:00:00', 0, 'UTC'), 'Float32', toFloat32(-7));
SELECT toUInt8OrDefault(toDate('2025-01-01')), toUInt8OrDefault(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), toUInt8(9));

SELECT d, accurateCastOrNull(d, 'UInt8') FROM values('d Nullable(Date)', ('1970-01-02'), ('2025-01-01'), (NULL));
SELECT accurateCastOrNull(toLowCardinality(toDate('2025-01-01')), 'UInt8') SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT accurateCast([toDate('1970-01-02'), toDate('2025-01-01')], 'Array(UInt8)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(materialize(toDate('2025-01-01')), 'UInt8');

SELECT toDate('2025-01-01') IN (SELECT toUInt8(121)), toDate('1970-01-02') IN (SELECT toUInt8(1));
SELECT toDateTime('2025-01-01 00:00:01', 'UTC') IN (SELECT toFloat32(1735689600));
SELECT toTime64('10:00:00.001', 3) IN (SELECT toFloat32(36000)), toTime64('10:00:00', 3) IN (SELECT toFloat32(36000));
SELECT toDateTime64('2025-01-01 00:00:00.125', 9, 'UTC') IN (SELECT toFloat64(1735689600.125)), toDateTime64('2025-01-01 00:00:00.124999936', 9, 'UTC') IN (SELECT toFloat64(1735689600.125));
SELECT toIntervalSecond(300) IN (SELECT toUInt8(44));
SELECT toUInt8(121) IN [toDate('2025-01-01')];
