-- BSON datetime (\x09) is int64 milliseconds since the Unix epoch.

SELECT 'spec document read';
-- {dt: 2024-01-01T00:00:00.123Z}, built by hand from the BSON spec.
SELECT dt, toTypeName(dt) FROM format(BSONEachRow, unhex('11000000096474007BF451C28C01000000'));
SELECT dt FROM format(BSONEachRow, 'dt DateTime64(0, \'UTC\')', unhex('11000000096474007BF451C28C01000000'));
SELECT dt FROM format(BSONEachRow, 'dt DateTime64(3, \'UTC\')', unhex('11000000096474007BF451C28C01000000'));
SELECT dt FROM format(BSONEachRow, 'dt DateTime64(6, \'UTC\')', unhex('11000000096474007BF451C28C01000000'));
SELECT dt FROM format(BSONEachRow, 'dt DateTime64(9, \'UTC\')', unhex('11000000096474007BF451C28C01000000'));

SELECT 'written milliseconds';
SELECT toTypeName(dt), hex(substring(formatRow('BSONEachRow', dt), 5, 1)), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('2024-01-01 00:00:00.123456789', 0, 'UTC') AS dt);
SELECT toTypeName(dt), hex(substring(formatRow('BSONEachRow', dt), 5, 1)), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('2024-01-01 00:00:00.123456789', 1, 'UTC') AS dt);
SELECT toTypeName(dt), hex(substring(formatRow('BSONEachRow', dt), 5, 1)), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('2024-01-01 00:00:00.123456789', 3, 'UTC') AS dt);
SELECT toTypeName(dt), hex(substring(formatRow('BSONEachRow', dt), 5, 1)), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('2024-01-01 00:00:00.123456789', 6, 'UTC') AS dt);
SELECT toTypeName(dt), hex(substring(formatRow('BSONEachRow', dt), 5, 1)), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('2024-01-01 00:00:00.123456789', 9, 'UTC') AS dt);
SELECT toTypeName(dt), reinterpretAsInt64(substring(formatRow('BSONEachRow', dt), 9, 8)), toUnixTimestamp64Milli(dt)
FROM (SELECT toDateTime64('1969-12-31 23:59:59.999500', 6, 'UTC') AS dt);
SELECT hex(formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123', 3, 'UTC') AS dt));

SELECT 'negative instant';
SELECT reinterpretAsInt64(substring(formatRow('BSONEachRow', toDateTime64('1969-12-31 23:59:59.999', 3, 'UTC') AS dt), 9, 8));
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', toDateTime64('1969-12-31 23:59:59.999', 3, 'UTC') AS dt));

SELECT 'round trip with inference';
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123456789', 0, 'UTC') AS dt));
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123456789', 3, 'UTC') AS dt));
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123456789', 6, 'UTC') AS dt));
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123456789', 9, 'UTC') AS dt));

SELECT 'round trip with the same precision';
SELECT * FROM format(BSONEachRow, 'dt DateTime64(6, \'UTC\')', formatRow('BSONEachRow', toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC') AS dt));

SELECT 'out of range for the column';
SELECT * FROM format(BSONEachRow, 'dt DateTime64(9, \'UTC\')', formatRow('BSONEachRow', toDateTime64('2299-12-31 00:00:00', 3, 'UTC') AS dt)); -- { serverError INCORRECT_DATA }
-- {dt: 2024-01-01T00:00:00.123Z}, {dt: 2299-12-31T00:00:00.000Z}, {dt: 2024-01-01T00:00:00.456Z}: the second row is skipped.
SELECT * FROM format(BSONEachRow, 'dt DateTime64(9, \'UTC\')', unhex('11000000096474007BF451C28C01000000' || '1100000009647400001C39A17809000000' || '1100000009647400C8F551C28C01000000')) SETTINGS input_format_allow_errors_num = 1;

SELECT 'nested';
SELECT * FROM format(BSONEachRow, formatRow('BSONEachRow', [toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC')] AS arr));

SELECT 'file written from DateTime64(6) by an earlier version';
-- {dt: 1704067200123456}, the raw microseconds of 2024-01-01 00:00:00.123456.
SELECT fromUnixTimestamp64Micro(toUnixTimestamp64Milli(dt), 'UTC') FROM format(BSONEachRow, 'dt DateTime64(3, \'UTC\')', unhex('110000000964740040022310D70D060000'));
