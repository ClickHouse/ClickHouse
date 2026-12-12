-- Tests for https://github.com/ClickHouse/ClickHouse/issues/128267 and https://github.com/ClickHouse/ClickHouse/issues/135498

SELECT '-- 1. Issue reproducer';
SELECT parseDateTime('2026-10-25 Sun 12:00:00', '%Y-%m-%d %a %H:%i:%s', 'UTC');
SELECT parseDateTime('2026-10-25 Sunday', '%Y-%m-%d %W', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sun 12:00:00', 'yyyy-MM-dd EEE HH:mm:ss', 'UTC');
SELECT parseDateTime('Sun 2026-10-25 12:00:00', '%a %Y-%m-%d %H:%i:%s', 'UTC');

SELECT '-- 2. MySQL: weekday after date';
SELECT parseDateTime('2026-10-25 Sun', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime('2026-10-25 Sunday', '%Y-%m-%d %W', 'UTC');
SELECT parseDateTime('2026-10-25 7', '%Y-%m-%d %u', 'UTC');
SELECT parseDateTime('2026-10-25 0', '%Y-%m-%d %w', 'UTC');
SELECT parseDateTime('2026-10-25 12:00:00 Sun', '%Y-%m-%d %H:%i:%s %a', 'UTC');
SELECT parseDateTime('25/10/2026 Sun', '%d/%m/%Y %a', 'UTC');
SELECT parseDateTime('10-25 Sun 2026', '%m-%d %a %Y', 'UTC');
SELECT parseDateTime('25 Oct 2026 Sunday', '%d %b %Y %W', 'UTC');

SELECT '-- 3. MySQL: weekday before date';
SELECT parseDateTime('Sun 2026-10-25', '%a %Y-%m-%d', 'UTC');
SELECT parseDateTime('Sunday 2026-10-25', '%W %Y-%m-%d', 'UTC');
SELECT parseDateTime('7 2026-10-25', '%u %Y-%m-%d', 'UTC');
SELECT parseDateTime('0 2026-10-25', '%w %Y-%m-%d', 'UTC');
SELECT parseDateTime('2026 Sun 10 25', '%Y %a %m %d', 'UTC');
SELECT parseDateTime('Sun, 25 Oct 2026 12:00:00', '%a, %d %b %Y %H:%i:%s', 'UTC');

SELECT '-- 4. MySQL: week number with date';
SELECT parseDateTime('2026-10-25 43', '%Y-%m-%d %V', 'UTC');
SELECT parseDateTime('2026-10-25 10', '%Y-%m-%d %V', 'UTC');
SELECT parseDateTime('43 2026-10-25', '%V %Y-%m-%d', 'UTC');
SELECT parseDateTime('2026-10-25 Sun 43', '%Y-%m-%d %a %V', 'UTC');

SELECT '-- 5. Joda: weekday after date';
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sun', 'yyyy-MM-dd E', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sun', 'yyyy-MM-dd EEE', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sunday', 'yyyy-MM-dd EEEE', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-10-25 7', 'yyyy-MM-dd e', 'UTC');
SELECT parseDateTimeInJodaSyntax('25 Oct 2026 Sunday', 'dd MMM yyyy EEEE', 'UTC');

SELECT '-- 6. Joda: weekday before date';
SELECT parseDateTimeInJodaSyntax('Sun 2026-10-25', 'EEE yyyy-MM-dd', 'UTC');
SELECT parseDateTimeInJodaSyntax('7 2026-10-25', 'e yyyy-MM-dd', 'UTC');
SELECT parseDateTimeInJodaSyntax('Sun, 25 Oct 2026', 'EEE, dd MMM yyyy', 'UTC');

SELECT '-- 7. Joda: week number with date';
SELECT parseDateTimeInJodaSyntax('2026-10-25 43', 'yyyy-MM-dd ww', 'UTC');
SELECT parseDateTimeInJodaSyntax('43 2026-10-25', 'ww yyyy-MM-dd', 'UTC');

SELECT '-- 8. Day of year with weekday';
SELECT parseDateTime('2026 298 Sun', '%Y %j %a', 'UTC');
SELECT parseDateTime('2026 Sun 298', '%Y %a %j', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 298 Sun', 'yyyy D E', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 Sun 298', 'yyyy E D', 'UTC');

SELECT '-- 9. Other variants';
SELECT str_to_date('2026-10-25 Sun', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTimeOrZero('2026-10-25 Sun', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTimeOrNull('2026-10-25 Sun', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime64('2026-10-25 Sun 12:00:00.123456', '%Y-%m-%d %a %H:%i:%s.%f', 'UTC');
SELECT parseDateTimeInJodaSyntaxOrZero('2026-10-25 Sun', 'yyyy-MM-dd EEE', 'UTC');
SELECT parseDateTimeInJodaSyntaxOrNull('2026-10-25 Sun', 'yyyy-MM-dd EEE', 'UTC');

SELECT '-- 10. Month or day only';
SELECT parseDateTime('2026-10 Sun', '%Y-%m %a', 'UTC');
SELECT parseDateTime('2026-25 Sun', '%Y-%d %a', 'UTC');

SELECT '-- 11. Wrong weekday';
SELECT parseDateTime('2026-10-25 Mon', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime('Mon 2026-10-25', '%a %Y-%m-%d', 'UTC');

SELECT '-- 12. Week fields only';
SELECT parseDateTime('Mon', '%a', 'UTC');
SELECT parseDateTime('Sunday', '%W', 'UTC');
SELECT parseDateTime('2026 43 Sun', '%Y %V %a', 'UTC');
SELECT parseDateTime('2026 Sun', '%Y %a', 'UTC');
SELECT parseDateTime('2015-53-1', '%G-%V-%u', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-43-7', 'xxxx-ww-e', 'UTC');

SELECT '-- 13. Year boundaries';
SELECT parseDateTime('2025-12-29 Mon', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime('2026-01-01 Thu', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime('2026-12-31 Thu', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTime('2027-01-01 Fri', '%Y-%m-%d %a', 'UTC');
SELECT parseDateTimeInJodaSyntax('2027-01-01 Fri', 'yyyy-MM-dd EEE', 'UTC');

SELECT '-- 14. Time zones';
SELECT parseDateTime('2026-10-25 Sun 12:00:00', '%Y-%m-%d %a %H:%i:%s', 'Europe/Berlin');
SELECT parseDateTime('2026-10-25 Sun 12:00:00', '%Y-%m-%d %a %H:%i:%s', 'Asia/Kolkata');
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sun 12:00:00', 'yyyy-MM-dd EEE HH:mm:ss', 'America/New_York');

SELECT '-- 15. ISO week-year with a calendar date';
SELECT parseDateTime('2025-12-29 2026-01-1', '%Y-%m-%d %G-%V-%u', 'UTC');
SELECT parseDateTime('2026-01-1 2025-12-29', '%G-%V-%u %Y-%m-%d', 'UTC');
SELECT parseDateTime('2025-12-29 2026', '%Y-%m-%d %G', 'UTC');
SELECT parseDateTime('2021-01-01 2020 Fri', '%Y-%m-%d %G %a', 'UTC');
SELECT parseDateTime('2026-01-1', '%G-%V-%u', 'UTC');
SELECT parseDateTime('2026', '%G', 'UTC');
SELECT parseDateTime('26', '%g', 'UTC');

SELECT '-- 16. Joda week-year';
SELECT parseDateTimeInJodaSyntax('10-25 2026', 'MM-dd xxxx', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026-10-25 2026 Sun', 'yyyy-MM-dd xxxx EEE', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 Sun 2026-10-25', 'xxxx EEE yyyy-MM-dd', 'UTC');
SELECT parseDateTimeInJodaSyntax('2025 2026 12-29 01 1', 'yyyy xxxx MM-dd ww e', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 43 7', 'xxxx ww e', 'UTC');
SELECT parseDateTimeInJodaSyntax('298 2026', 'D xxxx', 'UTC');
SELECT parseDateTimeInJodaSyntax('2025', 'xxxx', 'UTC');

SELECT '-- 17. Day of year with a calendar date: month and day win';
SELECT parseDateTime('2026-03-01 298', '%Y-%m-%d %j', 'UTC');
SELECT parseDateTime('2026 298 03-01', '%Y %j %m-%d', 'UTC');
SELECT parseDateTime('2026 10 298', '%Y %m %j', 'UTC');
SELECT parseDateTime('2026 298 10', '%Y %j %m', 'UTC');

SELECT '-- 18. Century';
SELECT parseDateTime('20 26-10-25', '%C %g-%m-%d', 'UTC');
SELECT parseDateTime('20 2026', '%C %G', 'UTC');
SELECT parseDateTime('2026 20', '%G %C', 'UTC');
SELECT parseDateTime('20-10-25', '%C-%m-%d', 'UTC');

SELECT '-- 19. Contradicting or invalid fields';
SELECT parseDateTime('2026 2030', '%Y %G', 'UTC');
SELECT parseDateTime('2030 2026', '%G %Y', 'UTC');
SELECT parseDateTime('2025-06-01 53', '%Y-%m-%d %V', 'UTC');
SELECT parseDateTime('53 2025-06-01', '%V %Y-%m-%d', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 2025', 'xxxx yyyy', 'UTC');
SELECT parseDateTime('2026-02-30 Mon', '%Y-%m-%d %a', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('Mon 2026-02-30', '%a %Y-%m-%d', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTimeOrNull('2026-02-30 Mon', '%Y-%m-%d %a', 'UTC');

SELECT '-- 20. Joda time zone name';
SELECT parseDateTimeInJodaSyntax('2026-10-25 Sun 12:00:00 Europe/Berlin', 'yyyy-MM-dd EEE HH:mm:ss z', 'UTC');
SELECT parseDateTimeInJodaSyntax('2026 43 7 12:00:00 Europe/Berlin', 'xxxx ww e HH:mm:ss z', 'UTC');
