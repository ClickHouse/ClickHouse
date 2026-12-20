-- An offset from UTC is accepted as a time zone name: `+03:00`, `-0530`, `+3`, also after `UTC` or
-- `GMT`. It is an alias of the time zone with this fixed offset, whose canonical name is
-- `Fixed/UTC±HH:MM:SS`, or `UTC` for the zero offset. So an offset has many spellings and one zone,
-- and the spellings add nothing to what the cache of `DateLUT` can hold.
-- https://github.com/ClickHouse/pg_clickhouse/issues/582

-- The sign is the one of ISO 8601: positive is east of Greenwich, also after `UTC` or `GMT`.
WITH toDateTime('2024-01-15 10:30:45', 'UTC') AS t
SELECT toTimeZone(t, '+03:00'), toTimeZone(t, '-05:00'), toTimeZone(t, 'UTC+3'), toTimeZone(t, 'GMT-5'), toHour(t, '+05:30'), toMinute(t, '+05:45');

-- It is the offset that a date and time with an offset is parsed with.
SELECT toDateTime('2024-01-15 13:30:45', '+03:00') = parseDateTimeBestEffort('2024-01-15T13:30:45+03:00', 'UTC'),
       toDateTime('2024-01-15 13:30:45', 'UTC+3') = parseDateTimeBestEffort('2024-01-15 13:30:45 UTC+3', 'UTC');

-- The spellings of one offset.
SELECT timeZoneOf(toDateTime(0, '+03:00')), timeZoneOf(toDateTime(0, '+0300')), timeZoneOf(toDateTime(0, '+03')), timeZoneOf(toDateTime(0, '+3')),
       timeZoneOf(toDateTime(0, '+3:00')), timeZoneOf(toDateTime(0, '+03:00:00')), timeZoneOf(toDateTime(0, '+3:00:00'));
SELECT timeZoneOf(toDateTime(0, 'UTC+03:00')), timeZoneOf(toDateTime(0, 'UTC+0300')), timeZoneOf(toDateTime(0, 'UTC+3')),
       timeZoneOf(toDateTime(0, 'GMT+03:00')), timeZoneOf(toDateTime(0, 'GMT+03')), timeZoneOf(toDateTime(0, 'GMT+3'));
SELECT timeZoneOf(toDateTime(0, '-05:30')), timeZoneOf(toDateTime(0, '-0530')), timeZoneOf(toDateTime(0, '-5:30')),
       timeZoneOf(toDateTime(0, 'UTC-05:30')), timeZoneOf(toDateTime(0, 'GMT-5:30'));

-- The offsets that are accepted are the ones that have a canonical name: a whole number of quarters
-- of an hour, no further from UTC than 14 hours.
SELECT timeZoneOf(toDateTime(0, '+14:00')), timeZoneOf(toDateTime(0, '-14:00')), timeZoneOf(toDateTime(0, '+12:45')),
       timeZoneOf(toDateTime(0, '+00:15')), timeZoneOf(toDateTime(0, '-00:15'));

-- The zero offset is UTC.
SELECT timeZoneOf(toDateTime(0, '+00:00')), timeZoneOf(toDateTime(0, '-00:00')), timeZoneOf(toDateTime(0, '+0000')), timeZoneOf(toDateTime(0, '+0')),
       timeZoneOf(toDateTime(0, '-0')), timeZoneOf(toDateTime(0, 'UTC+0')), timeZoneOf(toDateTime(0, 'UTC-00:00')), timeZoneOf(toDateTime(0, 'GMT+00:00'));

-- The names of the time zone database win: `GMT+0`, `GMT-0` and `GMT0` are in it, and `Etc/GMT+3`
-- keeps the sign of POSIX, the opposite of the one of `GMT+3`.
SELECT timeZoneOf(toDateTime(0, 'GMT+0')), timeZoneOf(toDateTime(0, 'GMT-0')), timeZoneOf(toDateTime(0, 'GMT0')), timeZoneOf(toDateTime(0, 'Etc/GMT+3'));
WITH toDateTime('2024-01-15 10:30:45', 'UTC') AS t
SELECT toHour(t, 'Etc/GMT+3'), toHour(t, 'GMT+3'), toHour(t, 'Etc/GMT-3'), toHour(t, 'GMT-3');

-- Every place that takes a time zone takes an offset.
SELECT CAST('2024-01-15 10:30:45' AS DateTime('+03:00')) AS a, toUnixTimestamp(a), CAST('2024-01-15 10:30:45.123' AS DateTime64(3, 'UTC-5')) AS b, toUnixTimestamp(b);
WITH toDateTime('2024-01-15 10:30:45', 'UTC') AS t
SELECT toString(t, '+03:00'), formatDateTime(t, '%F %T', '-08:00'), toStartOfDay(t, '+13:00'), toDate(t, '-11'), toUnixTimestamp('2024-01-15 10:30:45', '+0530');
SELECT now('+03:00') = now('Fixed/UTC+03:00:00'), toTypeName(now64(3, 'UTC+3')), timeZoneOffset(toDateTime(0, '-03:30'));

-- Not an offset that a time zone can have.
SELECT toDateTime(0, '+14:15'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '-14:15'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+15'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+24:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+03:07'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+03:00:01'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'UTC+0307'); -- { serverError BAD_ARGUMENTS }

-- The components are not normalized: `+00:75` is not a spelling of `+01:15`.
SELECT toDateTime(0, '+00:75'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+01:60'); -- { serverError BAD_ARGUMENTS }

-- Not a spelling of an offset.
SELECT toDateTime(0, '+'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+03:'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+3:5'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+003'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+030'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+03000'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+03:00:00:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '++3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+ 3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, ' +3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '+3 '); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '03:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, '3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'UTC+'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'UTC +3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'UT+3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Z+3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Europe/Berlin+3'); -- { serverError BAD_ARGUMENTS }

-- The names are case-sensitive, like the names of the time zone database.
SELECT toDateTime(0, 'utc+3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'gmt+3'); -- { serverError BAD_ARGUMENTS }

-- The canonical name has one spelling, as before.
SELECT toDateTime(0, 'Fixed/UTC+3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Fixed/+03:00'); -- { serverError BAD_ARGUMENTS }

-- A name is matched as a whole and by its length.
SELECT toDateTime(0, '+03:00\0'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'UTC+3\0suffix'); -- { serverError BAD_ARGUMENTS }
SELECT CAST(0 AS DateTime64(3, '+03:00\0suffix')); -- { serverError BAD_ARGUMENTS }

-- The setting is validated where it is set, so it cannot be accepted and then fail on every query.
SET session_timezone = '+03:07'; -- { serverError BAD_ARGUMENTS }
SET session_timezone = 'utc+3'; -- { serverError BAD_ARGUMENTS }
