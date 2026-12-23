-- An unknown time zone name in the parsed string is a parse error, so the OrNull and OrZero variants return NULL and zero.
SELECT parseDateTimeInJodaSyntaxOrNull('2024-10-09 10:30:10 Not/Timezone', 'yyyy-MM-dd HH:mm:ss z', 'UTC');
SELECT parseDateTimeInJodaSyntaxOrZero('2024-10-09 10:30:10 Not/Timezone', 'yyyy-MM-dd HH:mm:ss z', 'UTC');
SELECT parseDateTime64InJodaSyntaxOrNull('2024-10-09 10:30:10.123 Not/Timezone', 'yyyy-MM-dd HH:mm:ss.SSS z', 'UTC');
SELECT parseDateTime64InJodaSyntaxOrZero('2024-10-09 10:30:10.123 Not/Timezone', 'yyyy-MM-dd HH:mm:ss.SSS z', 'UTC');
SELECT s, parseDateTimeInJodaSyntaxOrNull(s, 'yyyy-MM-dd HH:mm:ss z', 'UTC')
FROM values('s String', '2024-10-09 10:30:10 America/Los_Angeles', '2024-10-09 10:30:10 Not/Timezone', '2024-10-09 10:30:10 Europe/Amsterdam');
SELECT parseDateTimeInJodaSyntax('2024-10-09 10:30:10 Not/Timezone', 'yyyy-MM-dd HH:mm:ss z', 'UTC'); -- { serverError BAD_ARGUMENTS }
SELECT parseDateTime64InJodaSyntax('2024-10-09 10:30:10.123 Not/Timezone', 'yyyy-MM-dd HH:mm:ss.SSS z', 'UTC'); -- { serverError BAD_ARGUMENTS }

-- A missing zone name must not resolve to the session time zone.
SET session_timezone = 'Asia/Tokyo';
SELECT parseDateTimeInJodaSyntaxOrNull('2024-10-09 10:30:10', 'yyyy-MM-dd HH:mm:ssz', 'UTC');
SELECT parseDateTimeInJodaSyntaxOrZero('2024-10-09 10:30:10', 'yyyy-MM-dd HH:mm:ssz', 'UTC');
SELECT parseDateTime64InJodaSyntaxOrNull('2024-10-09 10:30:10.123', 'yyyy-MM-dd HH:mm:ss.SSSz', 'UTC');
SELECT parseDateTime64InJodaSyntaxOrZero('2024-10-09 10:30:10.123', 'yyyy-MM-dd HH:mm:ss.SSSz', 'UTC');
SELECT parseDateTimeInJodaSyntax('2024-10-09 10:30:10', 'yyyy-MM-dd HH:mm:ssz', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime64InJodaSyntax('2024-10-09 10:30:10.123', 'yyyy-MM-dd HH:mm:ss.SSSz', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
