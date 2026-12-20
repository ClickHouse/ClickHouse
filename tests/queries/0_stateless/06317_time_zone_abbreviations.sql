-- A common abbreviation is accepted as a time zone name: `PST`, `CEST`, `MSK`. It is an alias of the
-- time zone with the fixed offset that the abbreviation stands for, whose canonical name is
-- `Fixed/UTC±HH:MM:SS`. The abbreviations are the ones that the time zone database uses for the
-- current time of its zones.
-- https://github.com/ClickHouse/pg_clickhouse/issues/582

-- Every abbreviation: its canonical name, and whether its offset is the one that the time zone
-- database has for a zone of this abbreviation in the season of this abbreviation.
-- 1705320000 is 2024-01-15 12:00:00 UTC and 1721044800 is 2024-07-15 12:00:00 UTC.

-- North America.
SELECT 'NST', timeZoneOf(toDateTime(0, 'NST')), timeZoneOffset(toDateTime(1705320000, 'NST')) = timeZoneOffset(toDateTime(1705320000, 'America/St_Johns'));
SELECT 'NDT', timeZoneOf(toDateTime(0, 'NDT')), timeZoneOffset(toDateTime(1721044800, 'NDT')) = timeZoneOffset(toDateTime(1721044800, 'America/St_Johns'));
SELECT 'AST', timeZoneOf(toDateTime(0, 'AST')), timeZoneOffset(toDateTime(1705320000, 'AST')) = timeZoneOffset(toDateTime(1705320000, 'America/Halifax'));
SELECT 'ADT', timeZoneOf(toDateTime(0, 'ADT')), timeZoneOffset(toDateTime(1721044800, 'ADT')) = timeZoneOffset(toDateTime(1721044800, 'America/Halifax'));
SELECT 'EDT', timeZoneOf(toDateTime(0, 'EDT')), timeZoneOffset(toDateTime(1721044800, 'EDT')) = timeZoneOffset(toDateTime(1721044800, 'America/New_York'));
SELECT 'CST', timeZoneOf(toDateTime(0, 'CST')), timeZoneOffset(toDateTime(1705320000, 'CST')) = timeZoneOffset(toDateTime(1705320000, 'America/Chicago'));
SELECT 'CDT', timeZoneOf(toDateTime(0, 'CDT')), timeZoneOffset(toDateTime(1721044800, 'CDT')) = timeZoneOffset(toDateTime(1721044800, 'America/Chicago'));
SELECT 'MDT', timeZoneOf(toDateTime(0, 'MDT')), timeZoneOffset(toDateTime(1721044800, 'MDT')) = timeZoneOffset(toDateTime(1721044800, 'America/Denver'));
SELECT 'PST', timeZoneOf(toDateTime(0, 'PST')), timeZoneOffset(toDateTime(1705320000, 'PST')) = timeZoneOffset(toDateTime(1705320000, 'America/Los_Angeles'));
SELECT 'PDT', timeZoneOf(toDateTime(0, 'PDT')), timeZoneOffset(toDateTime(1721044800, 'PDT')) = timeZoneOffset(toDateTime(1721044800, 'America/Los_Angeles'));
SELECT 'AKST', timeZoneOf(toDateTime(0, 'AKST')), timeZoneOffset(toDateTime(1705320000, 'AKST')) = timeZoneOffset(toDateTime(1705320000, 'America/Anchorage'));
SELECT 'AKDT', timeZoneOf(toDateTime(0, 'AKDT')), timeZoneOffset(toDateTime(1721044800, 'AKDT')) = timeZoneOffset(toDateTime(1721044800, 'America/Anchorage'));
SELECT 'HDT', timeZoneOf(toDateTime(0, 'HDT')), timeZoneOffset(toDateTime(1721044800, 'HDT')) = timeZoneOffset(toDateTime(1721044800, 'America/Adak'));

-- Europe.
SELECT 'WEST', timeZoneOf(toDateTime(0, 'WEST')), timeZoneOffset(toDateTime(1721044800, 'WEST')) = timeZoneOffset(toDateTime(1721044800, 'Europe/Lisbon'));
SELECT 'BST', timeZoneOf(toDateTime(0, 'BST')), timeZoneOffset(toDateTime(1721044800, 'BST')) = timeZoneOffset(toDateTime(1721044800, 'Europe/London'));
SELECT 'CEST', timeZoneOf(toDateTime(0, 'CEST')), timeZoneOffset(toDateTime(1721044800, 'CEST')) = timeZoneOffset(toDateTime(1721044800, 'Europe/Berlin'));
SELECT 'EEST', timeZoneOf(toDateTime(0, 'EEST')), timeZoneOffset(toDateTime(1721044800, 'EEST')) = timeZoneOffset(toDateTime(1721044800, 'Europe/Athens'));
SELECT 'MSK', timeZoneOf(toDateTime(0, 'MSK')), timeZoneOffset(toDateTime(1705320000, 'MSK')) = timeZoneOffset(toDateTime(1705320000, 'Europe/Moscow'));

-- Africa.
SELECT 'WAT', timeZoneOf(toDateTime(0, 'WAT')), timeZoneOffset(toDateTime(1705320000, 'WAT')) = timeZoneOffset(toDateTime(1705320000, 'Africa/Lagos'));
SELECT 'CAT', timeZoneOf(toDateTime(0, 'CAT')), timeZoneOffset(toDateTime(1705320000, 'CAT')) = timeZoneOffset(toDateTime(1705320000, 'Africa/Maputo'));
SELECT 'SAST', timeZoneOf(toDateTime(0, 'SAST')), timeZoneOffset(toDateTime(1705320000, 'SAST')) = timeZoneOffset(toDateTime(1705320000, 'Africa/Johannesburg'));
SELECT 'EAT', timeZoneOf(toDateTime(0, 'EAT')), timeZoneOffset(toDateTime(1705320000, 'EAT')) = timeZoneOffset(toDateTime(1705320000, 'Africa/Nairobi'));

-- Asia.
SELECT 'IDT', timeZoneOf(toDateTime(0, 'IDT')), timeZoneOffset(toDateTime(1721044800, 'IDT')) = timeZoneOffset(toDateTime(1721044800, 'Asia/Jerusalem'));
SELECT 'PKT', timeZoneOf(toDateTime(0, 'PKT')), timeZoneOffset(toDateTime(1705320000, 'PKT')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Karachi'));
SELECT 'WIB', timeZoneOf(toDateTime(0, 'WIB')), timeZoneOffset(toDateTime(1705320000, 'WIB')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Jakarta'));
SELECT 'WITA', timeZoneOf(toDateTime(0, 'WITA')), timeZoneOffset(toDateTime(1705320000, 'WITA')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Makassar'));
SELECT 'WIT', timeZoneOf(toDateTime(0, 'WIT')), timeZoneOffset(toDateTime(1705320000, 'WIT')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Jayapura'));
SELECT 'HKT', timeZoneOf(toDateTime(0, 'HKT')), timeZoneOffset(toDateTime(1705320000, 'HKT')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Hong_Kong'));
SELECT 'JST', timeZoneOf(toDateTime(0, 'JST')), timeZoneOffset(toDateTime(1705320000, 'JST')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Tokyo'));
SELECT 'KST', timeZoneOf(toDateTime(0, 'KST')), timeZoneOffset(toDateTime(1705320000, 'KST')) = timeZoneOffset(toDateTime(1705320000, 'Asia/Seoul'));

-- Australia and Oceania, where the summer is in January.
SELECT 'AWST', timeZoneOf(toDateTime(0, 'AWST')), timeZoneOffset(toDateTime(1705320000, 'AWST')) = timeZoneOffset(toDateTime(1705320000, 'Australia/Perth'));
SELECT 'ACST', timeZoneOf(toDateTime(0, 'ACST')), timeZoneOffset(toDateTime(1721044800, 'ACST')) = timeZoneOffset(toDateTime(1721044800, 'Australia/Adelaide'));
SELECT 'ACDT', timeZoneOf(toDateTime(0, 'ACDT')), timeZoneOffset(toDateTime(1705320000, 'ACDT')) = timeZoneOffset(toDateTime(1705320000, 'Australia/Adelaide'));
SELECT 'AEST', timeZoneOf(toDateTime(0, 'AEST')), timeZoneOffset(toDateTime(1721044800, 'AEST')) = timeZoneOffset(toDateTime(1721044800, 'Australia/Sydney'));
SELECT 'AEDT', timeZoneOf(toDateTime(0, 'AEDT')), timeZoneOffset(toDateTime(1705320000, 'AEDT')) = timeZoneOffset(toDateTime(1705320000, 'Australia/Sydney'));
SELECT 'NZST', timeZoneOf(toDateTime(0, 'NZST')), timeZoneOffset(toDateTime(1721044800, 'NZST')) = timeZoneOffset(toDateTime(1721044800, 'Pacific/Auckland'));
SELECT 'NZDT', timeZoneOf(toDateTime(0, 'NZDT')), timeZoneOffset(toDateTime(1705320000, 'NZDT')) = timeZoneOffset(toDateTime(1705320000, 'Pacific/Auckland'));
SELECT 'ChST', timeZoneOf(toDateTime(0, 'ChST')), timeZoneOffset(toDateTime(1705320000, 'ChST')) = timeZoneOffset(toDateTime(1705320000, 'Pacific/Guam'));
SELECT 'SST', timeZoneOf(toDateTime(0, 'SST')), timeZoneOffset(toDateTime(1705320000, 'SST')) = timeZoneOffset(toDateTime(1705320000, 'Pacific/Pago_Pago'));

-- The designators of UTC in ISO 8601 and in RFC 2822.
SELECT timeZoneOf(toDateTime(0, 'Z')), timeZoneOf(toDateTime(0, 'UT'));

-- The examples of the issue.
WITH toDateTime64('2024-01-15 10:30:45.5', 6, 'UTC') AS ts
SELECT toHour(ts, 'PST'), toTimeZone(ts, 'PST'), toDate(toTimeZone(ts, 'PST'));

-- An abbreviation is the name of an offset and not of a region: `PST` is eight hours behind UTC in
-- summer as well, when Los Angeles is seven hours behind.
SELECT timeZoneOffset(toDateTime(1721044800, 'PST')), timeZoneOffset(toDateTime(1721044800, 'America/Los_Angeles')),
       timeZoneOffset(toDateTime(1705320000, 'CEST')), timeZoneOffset(toDateTime(1705320000, 'Europe/Berlin'));

-- The names of the time zone database win, with the meaning that they have there: `CET`, `EET`, `MET`
-- and `WET` are zones with daylight saving time.
SELECT timeZoneOf(toDateTime(0, 'CET')), timeZoneOf(toDateTime(0, 'EET')), timeZoneOf(toDateTime(0, 'MET')), timeZoneOf(toDateTime(0, 'WET')),
       timeZoneOf(toDateTime(0, 'EST')), timeZoneOf(toDateTime(0, 'MST')), timeZoneOf(toDateTime(0, 'HST')), timeZoneOf(toDateTime(0, 'GMT')), timeZoneOf(toDateTime(0, 'UTC'));
SELECT timeZoneOffset(toDateTime(1705320000, 'CET')), timeZoneOffset(toDateTime(1721044800, 'CET')),
       timeZoneOffset(toDateTime(1705320000, 'EST')), timeZoneOffset(toDateTime(1721044800, 'EST'));

-- Every place that takes a time zone takes an abbreviation.
SELECT CAST('2024-01-15 10:30:45' AS DateTime('JST')) AS a, toUnixTimestamp(a), CAST('2024-01-15 10:30:45.123' AS DateTime64(3, 'EDT')) AS b, toUnixTimestamp(b);
WITH toDateTime('2024-01-15 10:30:45', 'UTC') AS t
SELECT toString(t, 'MSK'), formatDateTime(t, '%F %T', 'AEDT'), toStartOfDay(t, 'NZDT'), toDate(t, 'SST'), toUnixTimestamp('2024-01-15 10:30:45', 'ACST');
SELECT now('PST') = now('Fixed/UTC-08:00:00'), toTypeName(now64(3, 'BST'));

-- `IST` is the time of India, of Israel and of Ireland, so it is not accepted.
SELECT toDateTime(0, 'IST'); -- { serverError BAD_ARGUMENTS }

-- Abbreviations that the time zone database does not use for the current time of a zone.
SELECT toDateTime(0, 'MSD'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'PT'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'ZULU'); -- { serverError BAD_ARGUMENTS }

-- The names are case-sensitive, like the names of the time zone database.
SELECT toDateTime(0, 'pst'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Pst'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'CHST'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'z'); -- { serverError BAD_ARGUMENTS }

-- An abbreviation is not a part of another specification.
SELECT timeZoneOf(toDateTime(0, 'PST8PDT')), timeZoneOffset(toDateTime(1721044800, 'PST8PDT'));
SELECT toDateTime(0, 'PST8'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'PST+3'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'PST-08:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Fixed/PST'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'US/PST'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, ' PST'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'PST '); -- { serverError BAD_ARGUMENTS }

-- A name is matched as a whole and by its length.
SELECT toDateTime(0, 'PST\0'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Z\0suffix'); -- { serverError BAD_ARGUMENTS }
SELECT CAST(0 AS DateTime64(3, 'CEST\0suffix')); -- { serverError BAD_ARGUMENTS }

-- The setting is validated where it is set, so it cannot be accepted and then fail on every query.
SET session_timezone = 'IST'; -- { serverError BAD_ARGUMENTS }
SET session_timezone = 'pst'; -- { serverError BAD_ARGUMENTS }
