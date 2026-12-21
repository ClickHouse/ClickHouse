-- Zero offset and full zone ID.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-01-01 00:00:00', 'UTC'), 'Z|ZZ|ZZZ|ZZZZ', 'UTC');

-- A 45-minute offset and an IANA zone ID.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-01-01 00:00:00', 'UTC'), 'Z|ZZ|ZZZ|ZZZZ', 'Asia/Kathmandu');

-- A negative offset in winter and summer.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-01-01 00:00:00', 'UTC'), 'Z|ZZ|ZZZ', 'America/New_York');

SELECT formatDateTimeInJodaSyntax(toDateTime('2024-07-01 00:00:00', 'UTC'), 'Z|ZZ|ZZZ', 'America/New_York');

-- Across the spring DST gap and the repeated hour in autumn.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-03-10 06:59:59', 'UTC'), 'yyyy-MM-dd HH:mm:ss ZZ', 'America/New_York');

SELECT formatDateTimeInJodaSyntax(toDateTime('2024-03-10 07:00:00', 'UTC'), 'yyyy-MM-dd HH:mm:ss ZZ', 'America/New_York');

SELECT formatDateTimeInJodaSyntax(toDateTime('2024-11-03 05:30:00', 'UTC'), 'yyyy-MM-dd HH:mm:ss Z', 'America/New_York');

SELECT formatDateTimeInJodaSyntax(toDateTime('2024-11-03 06:30:00', 'UTC'), 'yyyy-MM-dd HH:mm:ss Z', 'America/New_York');

-- DateTime64 with fractional seconds and an explicit formatting time zone.
SELECT formatDateTimeInJodaSyntax(toDateTime64('2024-01-01 00:00:00.123', 3, 'UTC'), 'yyyy-MM-dd HH:mm:ss.SSS Z ZZ', 'Asia/Kathmandu');

-- The same formatting is shared with the integer timestamp overload.
SELECT fromUnixTimestampInJodaSyntax(toUInt64(1704067200), 'Z|ZZ|ZZZ', 'Asia/Kathmandu');

SELECT fromUnixTimestampInJodaSyntax(toInt32(-1), 'Z|ZZ|ZZZ', 'UTC');

-- The zone-ID form also works for dates without a time component.
SELECT formatDateTimeInJodaSyntax(toDate('2024-01-01'), 'ZZZ', 'Asia/Kathmandu');

SELECT formatDateTimeInJodaSyntax(toDate32('1969-12-29'), 'ZZZZ', 'UTC');

-- A nonconstant time zone is resolved separately for each row.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-07-01 00:00:00', 'UTC'), 'Z|ZZ|ZZZ', if(number = 0, 'UTC', 'America/New_York')) FROM numbers(2) ORDER BY number;

-- Quoted pattern letters remain literal.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-01-01 00:00:00', 'UTC'), '\'Z\' Z \'ZZ\' ZZ ZZZ \'suffix\'', 'UTC');

-- MySQL %z must continue printing offsets without a colon.
SELECT formatDateTime(toDateTime('2024-01-01 00:00:00', 'UTC'), '%z', 'Asia/Kathmandu');
SELECT formatDateTime(toDateTime('2024-07-01 00:00:00', 'UTC'), '%z', 'America/New_York');

-- Short Joda zone names remain unsupported.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-01-01 00:00:00', 'UTC'), 'zzz', 'UTC'); -- { serverError NOT_IMPLEMENTED }
