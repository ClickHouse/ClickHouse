-- https://github.com/ClickHouse/ClickHouse/issues/146039

SELECT toDate('2026-01-01') + INTERVAL '1 day';
SELECT toDate('2026-01-01') + INTERVAL '1 day 2 hour';
SELECT toDate('2026-01-01') + INTERVAL '1 day !'; -- { clientError SYNTAX_ERROR }
SELECT toDate('2026-01-01') + INTERVAL '1 day 2 hour !'; -- { clientError SYNTAX_ERROR }
SELECT toDate('2026-01-01') + INTERVAL '1 day "'; -- { clientError SYNTAX_ERROR }
SELECT toDate('2026-01-01') + INTERVAL '1 day /*'; -- { clientError SYNTAX_ERROR }
