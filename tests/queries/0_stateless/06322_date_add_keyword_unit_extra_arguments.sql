-- The keyword-unit form `dateAdd(unit, value, date)` takes exactly two arguments after the unit.
SELECT dateAdd(day, 1, toDate('2026-01-01'));
SELECT dateSub(day, 1, toDate('2026-01-01'));
SELECT dateAdd(day, 1, toDate('2026-01-01'), missing_column); -- { clientError SYNTAX_ERROR }
SELECT dateSub(day, 1, toDate('2026-01-01'), missing_column); -- { clientError SYNTAX_ERROR }
SELECT DATE_ADD(YEAR, 1, DATE '2022-01-01', 'UTC'); -- { clientError SYNTAX_ERROR }
SELECT DATE_SUB(YEAR, 1, DATE '2022-01-01', 1); -- { clientError SYNTAX_ERROR }
SELECT TIMESTAMPADD(YEAR, 1, DATE '2022-01-01', 1); -- { clientError SYNTAX_ERROR }
SELECT TIMESTAMP_ADD(YEAR, 1, DATE '2022-01-01', 1); -- { clientError SYNTAX_ERROR }
SELECT TIMESTAMPSUB(YEAR, 1, DATE '2022-01-01', 1); -- { clientError SYNTAX_ERROR }
SELECT TIMESTAMP_SUB(YEAR, 1, DATE '2022-01-01', 1); -- { clientError SYNTAX_ERROR }
SELECT DATEADD(day, 1, toDate('2026-01-01'), 2, 3); -- { clientError SYNTAX_ERROR }
SELECT DATESUB(day, 1, toDate('2026-01-01'), 2); -- { clientError SYNTAX_ERROR }
-- The server-side parser rejects it too.
SELECT formatQuery('SELECT dateAdd(day, 1, d, x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT dateAdd(day, 1, d)');
