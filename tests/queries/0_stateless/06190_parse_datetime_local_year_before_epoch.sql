-- A DateTime is checked as an instant, so a local time on 1969-12-31 west of UTC can be a valid value.
SELECT s,
    toUInt32(parseDateTimeOrNull(s, '%Y-%m-%d %H:%i:%s', 'America/New_York')),
    toUInt32(parseDateTimeInJodaSyntaxOrNull(s, 'yyyy-MM-dd HH:mm:ss', 'America/New_York'))
FROM (SELECT arrayJoin(['1969-12-31 18:59:59', '1969-12-31 19:00:00', '1969-12-31 20:00:00', '1969-12-31 23:59:59', '1970-01-01 00:00:00']) AS s)
ORDER BY s;
SELECT toUInt32(parseDateTime(formatDateTime(toDateTime(0), '%Y-%m-%d %H:%i:%s', 'America/New_York'), '%Y-%m-%d %H:%i:%s', 'America/New_York'));
SELECT toUInt32(parseDateTimeOrZero('1969-12-31 19:00:01', '%Y-%m-%d %H:%i:%s', 'America/New_York')), toUInt32(parseDateTimeOrZero('1969-12-31 18:59:59', '%Y-%m-%d %H:%i:%s', 'America/New_York'));

-- A value before the epoch is still an error, with the code it had for a year before 1970.
SELECT parseDateTime('1969-12-31 18:59:59', '%Y-%m-%d %H:%i:%s', 'America/New_York'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTimeInJodaSyntax('1969-12-31 18:59:59', 'yyyy-MM-dd HH:mm:ss', 'America/New_York'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('1969-12-31 23:59:59', '%Y-%m-%d %H:%i:%s', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('1968-12-31 23:00:00', '%Y-%m-%d %H:%i:%s', 'America/New_York'); -- { serverError CANNOT_PARSE_DATETIME }
