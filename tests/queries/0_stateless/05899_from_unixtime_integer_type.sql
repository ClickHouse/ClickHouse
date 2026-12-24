-- FROM_UNIXTIME / fromUnixTimestamp with a format string must not depend on the integer type of the
-- timestamp: signed narrow types keep their sign, UInt64 values are treated as non-negative Unix times
-- (values above Int64::max saturate like Int64::max), and UInt64 values inside the Int64 range match
-- the Int64 answer including dates after 2299. See https://github.com/ClickHouse/ClickHouse/issues/135386

SET session_timezone = 'UTC';

SELECT 'negative Int32 matches Int64';
SELECT FROM_UNIXTIME(toInt32(-1), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toInt64(-1), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toInt8(-1), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toInt16(-1), '%Y-%m-%d %R:%S', 'UTC');

SELECT 'UInt64 after 2299 matches Int64';
SELECT FROM_UNIXTIME(toUInt64(10413792000), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toInt64(10413792000), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toUInt64(9223372036854775807), '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toInt64(9223372036854775807), '%Y-%m-%d %R:%S', 'UTC');

SELECT 'UInt64 above Int64::max saturates, never before 1970';
SELECT FROM_UNIXTIME(18446744073709551615, '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(18446744073709551614, '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(9223372036854775808, '%Y-%m-%d %R:%S', 'UTC');
SELECT FROM_UNIXTIME(toUInt64(18446744073709551615), '%Y-%m-%d %R:%S', 'UTC');

SELECT 'Joda syntax follows the same rules';
SELECT fromUnixTimestampInJodaSyntax(toInt32(-1), 'yyyy-MM-dd HH:mm:ss', 'UTC');
SELECT fromUnixTimestampInJodaSyntax(18446744073709551615, 'yyyy-MM-dd HH:mm:ss', 'UTC');
SELECT fromUnixTimestampInJodaSyntax(toUInt64(10413792000), 'yyyy-MM-dd HH:mm:ss', 'UTC');

SELECT 'UInt64 column mixes in-range and saturated rows';
SELECT FROM_UNIXTIME(x, '%Y-%m-%d %R:%S', 'UTC')
FROM (SELECT arrayJoin([toUInt64(0), toUInt64(18446744073709551615), toUInt64(5)]) AS x);

SELECT 'Int32 column mixes negative and non-negative rows';
SELECT FROM_UNIXTIME(x, '%Y-%m-%d %R:%S', 'UTC')
FROM (SELECT arrayJoin([toInt32(-1), toInt32(5), toInt32(-86400), toInt32(0)]) AS x);

SELECT 'Int32 mixed column with variable-width format';
SELECT FROM_UNIXTIME(x, '%W %M %e', 'UTC')
FROM (SELECT arrayJoin([toInt32(-1), toInt32(5), toInt32(-86400), toInt32(0)]) AS x);
