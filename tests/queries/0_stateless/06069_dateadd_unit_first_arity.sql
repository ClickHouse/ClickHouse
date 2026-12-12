-- Unit-first DATEADD/DATESUB take exactly value and date after the interval unit.
SELECT DATEADD(YEAR, 1, DATE '2022-01-01');
SELECT DATEADD(YEAR, 1, DATE '2022-01-01', 1); -- { serverError SYNTAX_ERROR }
SELECT DATE_ADD(YEAR, 1, DATE '2022-01-01', 'UTC'); -- { serverError SYNTAX_ERROR }
SELECT DATESUB(YEAR, 1, DATE '2022-01-01', 1); -- { serverError SYNTAX_ERROR }

