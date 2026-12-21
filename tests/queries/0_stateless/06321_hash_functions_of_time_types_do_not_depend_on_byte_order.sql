-- The hash functions hash a value of `DateTime64`, `Time`, `Time64` or of an interval as the bytes of its number.
-- These are the little-endian bytes on every platform: on big-endian platforms the bytes were taken as they are
-- in memory, so the hashes were other than on little-endian platforms.

SELECT 'DateTime64', cityHash64(toDateTime64('2020-01-01 00:00:00', 3, 'UTC')), sipHash64(toDateTime64('2020-01-01 00:00:00', 6, 'UTC')), xxHash64(toDateTime64('2020-01-01 00:00:00', 0, 'UTC'));
SELECT 'DateTime64, not constant', cityHash64(materialize(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'))), murmurHash3_64(materialize(toDateTime64('1970-01-02 00:00:00.123456789', 9, 'UTC')));
SELECT 'Time64', cityHash64(toTime64('01:02:03', 3)), farmHash64(materialize(toTime64('01:02:03.456', 3)));
SELECT 'Time', murmurHash3_64(toTime('01:02:03')), cityHash64(materialize(toTime('01:02:03')));
SELECT 'Interval', xxHash32(toIntervalDay(5)), cityHash64(materialize(toIntervalSecond(300)));
SELECT 'several arguments', cityHash64(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), 'x', toTime64('01:02:03', 3)), sipHash64(1, materialize(toIntervalHour(2)), toDateTime64('2020-01-01 00:00:00', 3, 'UTC'));
SELECT 'column', sum(cityHash64(toDateTime64(number, 3, 'UTC'))), sum(sipHash64(toIntervalMinute(number))) FROM numbers(1000);
SELECT 'in an array and a tuple', cityHash64([toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), toDateTime64('2020-01-02 00:00:00', 3, 'UTC')]), cityHash64((toTime64('01:02:03', 3), 1));
