-- Grammar of the REFRESH clause of a refreshable materialized view, per
-- docs/reference/statements/create/view.mdx ("Refreshable Materialized View"):
--   REFRESH [EVERY|AFTER interval [OFFSET interval]] [RANDOMIZE FOR interval]
--   [DEPENDS ON [db.]name [, ...]] [SETTINGS name = value [, ...]] [APPEND [INCREMENTAL]]
-- where `interval` is a sequence of `number SECOND|MINUTE|HOUR|DAY|WEEK|MONTH|YEAR`.
-- So each of EVERY / AFTER / OFFSET / RANDOMIZE FOR must be followed by an interval,
-- DEPENDS ON by a list of identifiers, SETTINGS by `name = value` pairs. Anything else is a
-- syntax error, and the clause has to be rejected rather than parsed as a different, valid
-- definition (e.g. silently stopping before the offending token and reading the rest as the
-- TO/AS part). The docs' OFFSET examples (`EVERY 1 MONTH OFFSET 5 DAY 2 HOUR`) shift the
-- refresh inside its period, so an offset that is not smaller than the period is rejected too.
--
-- The parse runs inside formatQuery(), i.e. server-side, hence serverError.

-- A clause that uses every form at once round-trips byte-identically.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 2 DAY OFFSET 3 HOUR RANDOMIZE FOR 4 MINUTE DEPENDS ON a.b, c.d SETTINGS refresh_retries = 7 APPEND TO dst AS SELECT 1$$);

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH AFTER 0 SECOND APPEND INCREMENTAL TO dst AS SELECT 1$$);

-- AFTER and EVERY need an interval.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH AFTER zzz TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY zzz TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }

-- OFFSET needs an interval, and it has to be smaller than the period it shifts inside of.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR OFFSET zzz TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR OFFSET 2 HOUR TO dst AS SELECT 1$$); -- { serverError BAD_ARGUMENTS }

-- RANDOMIZE FOR needs an interval.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR RANDOMIZE FOR zzz TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }

-- DEPENDS ON needs a non-empty list of (compound) identifiers, not a literal.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR DEPENDS ON 123 TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }

-- Refresh SETTINGS are written like a SET query, so a bare literal is rejected.

SELECT formatQuerySingleLine($$CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR SETTINGS 42 TO dst AS SELECT 1$$); -- { serverError SYNTAX_ERROR }
