-- Exercise the many MySQL-format and Joda-format specifiers in
-- Functions/parseDateTime.cpp (mysql* / joda* methods inside the Instruction
-- struct and the parseMysqlFormat/parseJodaFormat switches in the factory).

-- CI randomizes the session timezone; pin it so zero/default DateTime values
-- render consistently.
SET session_timezone = 'UTC';

SELECT '--- mysqlDayOfWeekTextShort: %a ---';
SELECT parseDateTime('Mon', '%a');
SELECT parseDateTime('TUE', '%a');
SELECT parseDateTime('wed', '%a');

SELECT '--- mysqlDayOfWeekTextShort: unknown text ---';
SELECT parseDateTime('XyZ', '%a'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('M', '%a'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlDayOfWeekTextLong: %W ---';
SELECT parseDateTime('Monday', '%W');
SELECT parseDateTime('TUESDAY', '%W');
SELECT parseDateTime('wednesday', '%W');
SELECT parseDateTime('Sunday', '%W');

SELECT '--- mysqlDayOfWeekTextLong: unknown 3-letter prefix ---';
SELECT parseDateTime('XyZrest', '%W'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('Monxxx', '%W'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('Mon', '%W'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlMonthOfYearTextShort: %b ---';
SELECT parseDateTime('Jan', '%b');
SELECT parseDateTime('FEB', '%b');
SELECT parseDateTime('dec', '%b');

SELECT '--- mysqlMonthOfYearTextShort: unknown ---';
SELECT parseDateTime('Xyz', '%b'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlMonthOfYearTextLong: %M ---';
SELECT parseDateTime('January', '%M');
SELECT parseDateTime('FEBRUARY', '%M');
SELECT parseDateTime('september', '%M');

SELECT '--- mysqlMonthOfYearTextLong: unknown ---';
SELECT parseDateTime('Junxxx', '%M'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('Jul', '%M'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('XyzExtra', '%M'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlDayOfYear: %j ---';
SELECT parseDateTime('001', '%j');
SELECT parseDateTime('100', '%j');
SELECT parseDateTime('365', '%j');

SELECT '--- mysqlDayOfWeek: %w ---';
SELECT parseDateTime('3', '%w');
SELECT parseDateTime('7', '%w');

SELECT '--- mysqlISO8601Year4: %Y (extra edge: setYear boundaries) ---';
SELECT parseDateTime('1970', '%Y', 'UTC');
SELECT parseDateTime('2106', '%Y', 'UTC');
SELECT parseDateTime('1969', '%Y', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2107', '%Y', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlYear2: %y ---';
SELECT parseDateTime('99', '%y', 'UTC');
SELECT parseDateTime('00', '%y', 'UTC');
SELECT parseDateTime('70', '%y', 'UTC');

SELECT '--- mysqlISO8601Week: %V ---';
SELECT parseDateTime('05', '%V');

SELECT '--- Unsupported MySQL specifiers ---';
SELECT parseDateTime('2023', '%U'); -- { serverError NOT_IMPLEMENTED }
SELECT parseDateTime('2023', '%v'); -- { serverError NOT_IMPLEMENTED }
SELECT parseDateTime('2023', '%x'); -- { serverError NOT_IMPLEMENTED }
SELECT parseDateTime('2023', '%X'); -- { serverError NOT_IMPLEMENTED }
SELECT parseDateTime('2023', '%Q'); -- { serverError NOT_IMPLEMENTED }

SELECT '--- Unknown MySQL specifier ---';
SELECT parseDateTime('2023', '%Z'); -- { serverError BAD_ARGUMENTS }

SELECT '--- mysqlAmericanDate: %D (mm/dd/yy) ---';
SELECT parseDateTime('01/02/99', '%D');
SELECT parseDateTime('12/31/00', '%D');
SELECT parseDateTime('1st', '%D'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- Composite date day components require two digits ---';
SELECT parseDateTime('2024-11-06', '%F', 'UTC');
SELECT parseDateTime('2024-11-0:', '%F', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2024-11-:0', '%F', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('11/02/24', '%D', 'UTC');
SELECT parseDateTime('11/0:/24', '%D', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('11/:0/24', '%D', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime64('2024-11-06', '%F', 'UTC');
SELECT parseDateTime64('2024-11-0:', '%F', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime64('11/02/24', '%D', 'UTC');
SELECT parseDateTime64('11/0:/24', '%D', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- Fixed-width date and time fields require ASCII digits ---';
SELECT parseDateTimeOrNull('2024-10-06', '%F', 'UTC') = toDateTime('2024-10-06 00:00:00', 'UTC');
SELECT isNull(parseDateTimeOrNull('2024-0:-06', '%F', 'UTC'));
SELECT isNull(parseDateTimeOrNull('202:-11-06', '%F', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:/06/24', '%D', 'UTC'));
SELECT isNull(parseDateTimeOrNull('11/06/2:', '%D', 'UTC'));
SELECT isNull(parseDateTimeOrNull('2024-10', '%F', 'UTC'));
SELECT isNull(parseDateTimeOrNull('11/06', '%D', 'UTC'));
SELECT isNull(parseDateTime64OrNull('2024-0:-06', '%F', 'UTC'));
SELECT isNull(parseDateTime64OrNull('0:/06/24', '%D', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:', '%m', 'UTC'));
SELECT isNull(parseDateTimeOrNull('202:', '%Y', 'UTC'));
SELECT isNull(parseDateTimeOrNull('2:', '%y', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:0', '%j', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:', '%H', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:', '%i', 'UTC'));
SELECT isNull(parseDateTimeOrNull('+0:00', '%z', 'UTC'));
SELECT isNull(parseDateTimeOrNull('0:', '%e', 'UTC')) SETTINGS parsedatetime_e_requires_space_padding = 1;
SELECT isNull(parseDateTimeOrNull('a9', '%e', 'UTC')) SETTINGS parsedatetime_e_requires_space_padding = 1;
SELECT isNull(parseDateTimeOrNull('9:', '%e', 'UTC')) SETTINGS parsedatetime_e_requires_space_padding = 1;
SELECT parseDateTime(' 9', '%e', 'UTC') = toDateTime('2000-01-09 00:00:00', 'UTC') SETTINGS parsedatetime_e_requires_space_padding = 1;
SELECT parseDateTime('19', '%e', 'UTC') = toDateTime('2000-01-19 00:00:00', 'UTC') SETTINGS parsedatetime_e_requires_space_padding = 1;
SELECT parseDateTimeOrZero('2024-0:-06', '%F', 'UTC') = toDateTime('1970-01-01 00:00:00', 'UTC');
SELECT parseDateTime('2024-0:-06', '%F', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime64('11/06/2:', '%D', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- mysqlDayOfMonth: %d requires two digits ---';
SELECT parseDateTime('2024-11-06 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC');
SELECT parseDateTime('2024-11-6 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2024-11-0: 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2024-11-/6 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('', '%d', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('6', '%d', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('a6', '%d', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('6a', '%d', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2024-11-6 10:00:00', '%Y-%m-%e %H:%i:%s', 'UTC') SETTINGS parsedatetime_e_requires_space_padding = 0;
SELECT isNull(parseDateTimeOrNull('2024-11-6 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC'));
SELECT parseDateTimeOrZero('2024-11-6 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC') = toDateTime('1970-01-01', 'UTC');
SELECT isNull(parseDateTime64OrNull('2024-11-0: 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC'));
SELECT parseDateTime64OrZero('2024-11-0: 10:00:00', '%Y-%m-%d %H:%i:%s', 'UTC') = toDateTime64('1970-01-01 00:00:00', 6, 'UTC');

SELECT '--- 12-hour format: %h / %I + %p ---';
SELECT parseDateTime('11:30:00 PM', '%h:%i:%s %p', 'UTC');
SELECT parseDateTime('11:30:00 AM', '%h:%i:%s %p', 'UTC');
SELECT parseDateTime('12:00:00 AM', '%I:%i:%s %p', 'UTC');
SELECT parseDateTime('12:00:00 PM', '%I:%i:%s %p', 'UTC');

SELECT '--- %s timestamp: out-of-range, malformed ---';
SELECT parseDateTime('1234567890', '%s'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- Error fallback: parseDateTimeOrZero / parseDateTimeOrNull ---';
SELECT parseDateTimeOrZero('bad', '%Y');
SELECT parseDateTimeOrNull('bad', '%Y');
SELECT parseDateTimeOrZero('Xyz', '%a');
SELECT parseDateTimeOrNull('Xyz', '%a');

SELECT '--- Timezone argument ---';
SELECT parseDateTime('2023-01-02 03:04:05', '%Y-%m-%d %H:%i:%s', 'UTC');
SELECT parseDateTime('2023-01-02 03:04:05', '%Y-%m-%d %H:%i:%s', 'Asia/Tokyo');

SELECT '--- Literal characters in format ---';
SELECT parseDateTime('T2023-01-02Z', 'T%Y-%m-%dZ');

SELECT '--- Joda literals: escaping and missing quotes ---';
SELECT parseDateTimeInJodaSyntax('2023 AD', 'yyyy'' ''G');
SELECT parseDateTimeInJodaSyntax('2023', 'yyyy'''); -- { serverError BAD_ARGUMENTS }

SELECT '--- Joda fields ---';
SELECT parseDateTimeInJodaSyntax('2023-01-02', 'yyyy-MM-dd');
SELECT parseDateTimeInJodaSyntax('2023-01-02 03:04:05', 'yyyy-MM-dd HH:mm:ss');
SELECT parseDateTimeInJodaSyntax('0023', 'yyyy'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT '--- parseDateTime64 variants ---';
SELECT parseDateTime64('2023-01-02 03:04:05.123456', '%Y-%m-%d %H:%i:%s.%f');
SELECT parseDateTime64OrZero('bad', '%Y');
SELECT parseDateTime64OrNull('bad', '%Y');
SELECT parseDateTime64InJodaSyntax('2023-01-02 03:04:05.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS');
SELECT parseDateTime64InJodaSyntaxOrZero('bad', 'yyyy');
SELECT parseDateTime64InJodaSyntaxOrNull('bad', 'yyyy');

SELECT '--- parseDateTime64 wrong type argument ---';
SELECT parseDateTime64('2023', '%Y', 6); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- DateTime timestamps must fit UInt32 after applying the time zone, without constraining DateTime64.
SELECT '--- DateTime timestamp range: issue 126868 ---';
SELECT s, toUInt32(parseDateTimeOrNull(s, '%Y-%m-%d %H:%i:%s', 'UTC')), toUInt32(parseDateTimeOrZero(s, '%Y-%m-%d %H:%i:%s', 'UTC'))
FROM (SELECT arrayJoin(['1969-12-31 23:59:59', '1970-01-01 00:00:00', '2024-01-01 00:00:00', '2106-02-07 06:28:15', '2106-02-07 06:28:16', '2106-12-31 00:00:00']) AS s) ORDER BY s;
SELECT s, toUInt32(parseDateTimeInJodaSyntaxOrNull(s, 'yyyy-MM-dd HH:mm:ss', 'UTC')), toUInt32(parseDateTimeInJodaSyntaxOrZero(s, 'yyyy-MM-dd HH:mm:ss', 'UTC'))
FROM (SELECT arrayJoin(['1969-12-31 23:59:59', '1970-01-01 00:00:00', '2024-01-01 00:00:00', '2106-02-07 06:28:15', '2106-02-07 06:28:16', '2106-12-31 00:00:00']) AS s) ORDER BY s;
SELECT toUInt32(parseDateTime('2106-02-07 06:28:15', '%Y-%m-%d %H:%i:%s', 'UTC')),
    toUInt32(parseDateTimeInJodaSyntax('2106-02-07 06:28:15', 'yyyy-MM-dd HH:mm:ss', 'UTC'));
SELECT s, toUInt32(parseDateTimeOrNull(s, '%Y-%m-%d %H:%i:%s', 'Asia/Tokyo')), toUInt32(parseDateTimeOrZero(s, '%Y-%m-%d %H:%i:%s', 'Asia/Tokyo'))
FROM (SELECT arrayJoin(['1970-01-01 08:59:59', '2106-02-07 15:28:15', '2106-02-07 15:28:16']) AS s) ORDER BY s;
SELECT s, toUInt32(parseDateTimeInJodaSyntaxOrNull(s, 'yyyy-MM-dd HH:mm:ss', 'Asia/Tokyo')), toUInt32(parseDateTimeInJodaSyntaxOrZero(s, 'yyyy-MM-dd HH:mm:ss', 'Asia/Tokyo'))
FROM (SELECT arrayJoin(['1970-01-01 08:59:59', '2106-02-07 15:28:15', '2106-02-07 15:28:16']) AS s) ORDER BY s;
SELECT toUInt32(parseDateTime('2106-02-07 15:28:15 +0900', '%Y-%m-%d %H:%i:%s %z', 'UTC')),
    isNull(parseDateTimeOrNull('2106-02-07 15:28:16 +0900', '%Y-%m-%d %H:%i:%s %z', 'UTC')),
    toUInt32(parseDateTimeOrZero('2106-02-07 15:28:16 +0900', '%Y-%m-%d %H:%i:%s %z', 'UTC'));
SELECT toUInt32(parseDateTimeInJodaSyntax('2106-02-07 15:28:15 +0900', 'yyyy-MM-dd HH:mm:ss Z', 'UTC')),
    isNull(parseDateTimeInJodaSyntaxOrNull('2106-02-07 15:28:16 +0900', 'yyyy-MM-dd HH:mm:ss Z', 'UTC')),
    toUInt32(parseDateTimeInJodaSyntaxOrZero('2106-02-07 15:28:16 +0900', 'yyyy-MM-dd HH:mm:ss Z', 'UTC'));
SELECT toUInt32(parseDateTimeInJodaSyntax('2106-02-07 15:28:15 Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss z', 'UTC')),
    isNull(parseDateTimeInJodaSyntaxOrNull('2106-02-07 15:28:16 Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss z', 'UTC')),
    toUInt32(parseDateTimeInJodaSyntaxOrZero('2106-12-31 09:00:00 Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss z', 'UTC'));
SELECT parseDateTimeInJodaSyntax('2106-02-07 15:28:16 Asia/Tokyo', 'yyyy-MM-dd HH:mm:ss z', 'UTC'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTime('2106-02-07 06:28:16', '%Y-%m-%d %H:%i:%s', 'UTC'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTime('2106-12-31', '%F', 'UTC'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTime('1969-12-31', '%F', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('1970-01-01 08:59:59', '%Y-%m-%d %H:%i:%s', 'Asia/Tokyo'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTimeInJodaSyntax('2106-02-07 06:28:16', 'yyyy-MM-dd HH:mm:ss', 'UTC'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTimeInJodaSyntax('2106-12-31', 'yyyy-MM-dd', 'UTC'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTimeInJodaSyntax('1969-12-31', 'yyyy-MM-dd', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTimeInJodaSyntax('1970-01-01 08:59:59', 'yyyy-MM-dd HH:mm:ss', 'Asia/Tokyo'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT parseDateTime64('2106-12-31 23:59:59.123456', '%Y-%m-%d %H:%i:%s.%f', 'UTC'),
    parseDateTime64InJodaSyntax('2106-12-31 23:59:59.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS', 'UTC');
SELECT parseDateTime64('1969-12-31 23:59:59.123456', '%Y-%m-%d %H:%i:%s.%f', 'UTC'),
    parseDateTime64InJodaSyntax('1969-12-31 23:59:59.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS', 'UTC');
SELECT toUInt32(parseDateTime('2024-01-01 00:00:00.123456', '%Y-%m-%d %H:%i:%s.%f', 'UTC')),
    toUInt32(parseDateTimeInJodaSyntax('2024-01-01 00:00:00.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS', 'UTC')),
    toUInt32(parseDateTime('2106-02-07 06:28:15.999999', '%Y-%m-%d %H:%i:%s.%f', 'UTC')),
    toUInt32(parseDateTimeInJodaSyntax('2106-02-07 06:28:15.999999', 'yyyy-MM-dd HH:mm:ss.SSSSSS', 'UTC'));
