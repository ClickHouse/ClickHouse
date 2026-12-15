-- A century after a calendar year replaced the year, so the same date parsed differently depending on field order.
SET session_timezone = 'UTC';

SELECT parseDateTime('2026-10-25 20', '%Y-%m-%d %C');
SELECT parseDateTime('20 2026-10-25', '%C %Y-%m-%d');
SELECT parseDateTime('25-10-25 20', '%y-%m-%d %C');
SELECT parseDateTimeOrNull('2026-10-25 20', '%Y-%m-%d %C'), parseDateTimeOrZero('2026-10-25 20', '%Y-%m-%d %C');
SELECT parseDateTime64('2026-10-25 20', '%Y-%m-%d %C');
SELECT str_to_date('2026-10-25 20', '%Y-%m-%d %C');
SELECT parseDateTimeInJodaSyntax('2026-10-25 20', 'yyyy-MM-dd CC');
SELECT parseDateTime64InJodaSyntax('2026-10-25 20', 'yyyy-MM-dd CC');

-- The year also wins over a century it does not belong to, in both orders.
SELECT parseDateTime('2026 19', '%Y %C'), parseDateTime('19 2026', '%C %Y');

-- A century alone still gives the first year of the century.
SELECT parseDateTime('20-10-25', '%C-%m-%d');
