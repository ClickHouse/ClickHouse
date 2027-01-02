-- Every interval unit of the INTERVAL operator accepts several keyword
-- synonyms (parseIntervalKind, src/Parsers/parseIntervalKind.cpp). A synonym
-- must mean exactly the canonical unit: the same Interval<Unit> data type and
-- the same date arithmetic.
-- Expected behaviour source:
-- docs/reference/data-types/special-data-types/interval.mdx, which lists the
-- units DAY, WEEK, QUARTER and YEAR and states that each interval unit has its
-- own data type (IntervalDay for DAY, and so on).
-- The synonyms checked here (DD, WW, QUARTERS, SQL_TSI_QUARTER, Q,
-- SQL_TSI_YEAR) were used by no stateless test. Each row asserts the data type
-- of the interval and the date it produces. 2024-03-15 is used because none of
-- the results falls on a month-length or leap-day boundary, so the correct
-- value does not depend on how such a boundary is rounded. All results are of
-- type Date and therefore do not depend on the time zone.

SELECT toTypeName(INTERVAL 1 DD), toDate('2024-03-15') + INTERVAL 1 DD;
SELECT toTypeName(INTERVAL 1 WW), toDate('2024-03-15') + INTERVAL 1 WW;
SELECT toTypeName(INTERVAL 1 QUARTERS), toDate('2024-03-15') + INTERVAL 1 QUARTERS;
SELECT toTypeName(INTERVAL 1 SQL_TSI_QUARTER), toDate('2024-03-15') + INTERVAL 1 SQL_TSI_QUARTER;
SELECT toTypeName(INTERVAL 1 Q), toDate('2024-03-15') + INTERVAL 1 Q;
SELECT toTypeName(INTERVAL 1 SQL_TSI_YEAR), toDate('2024-03-15') + INTERVAL 1 SQL_TSI_YEAR;
