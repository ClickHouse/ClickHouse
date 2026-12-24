-- `ASTRefreshStrategy::readJSON` rebuilds a `REFRESH` clause from the writer's own JSON and re-checks the
-- schedule-shape invariants of `ParserRefreshStrategy`. Behaviour source: the `CREATE MATERIALIZED VIEW ...
-- REFRESH` reference (`docs/reference/statements/create/view.mdx`, mirrored in the documentation block of
-- `src/Parsers/ParserCreateQuery.cpp`), which documents `[SETTINGS name = value [, ...]]` and `[APPEND
-- [INCREMENTAL]]` as parts of the clause and lists `REFRESH EVERY 1 MONTH` and
-- `REFRESH EVERY 1 MONTH OFFSET 5 DAY 2 HOUR` among the valid schedules.
--
-- The optional parts below are the ones no round-trip test uses, so the reader's checks on them were only
-- ever run on their other side: a `settings` child, `INCREMENTAL` as opposed to plain `APPEND`, a
-- calendar-only period (`seconds = 0`, `months != 0`) against the zero-period rejection, and a
-- `schedule_kind` string that names no `RefreshScheduleKind` enumerator at all.
--
-- Each positive prints 1 for a byte-identical round-trip; the negative names its error code.

-- `SETTINGS` inside the REFRESH clause: the refresh settings are an `ASTSetQuery` child, restored as such
-- and re-rendered after the schedule.
SELECT formatQueryFromJSON(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR SETTINGS refresh_retries = 3 ENGINE = Memory AS SELECT 1$$))
    = formatQuerySingleLine($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR SETTINGS refresh_retries = 3 ENGINE = Memory AS SELECT 1$$);

-- `APPEND INCREMENTAL`: the writer emits `append` and `incremental` as two flags, and the reader rebuilds
-- the mode from both.
SELECT formatQueryFromJSON(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR APPEND INCREMENTAL ENGINE = Memory AS SELECT 1$$))
    = formatQuerySingleLine($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR APPEND INCREMENTAL ENGINE = Memory AS SELECT 1$$);

-- Only `incremental` selects `APPEND INCREMENTAL`: the same JSON without that flag is what plain `APPEND`
-- writes, and must format back as plain `APPEND`.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR APPEND INCREMENTAL ENGINE = Memory AS SELECT 1$$),
        '"append":true,"incremental":true', '"append":true'))
    = formatQuerySingleLine($$CREATE MATERIALIZED VIEW mv REFRESH AFTER 1 HOUR APPEND ENGINE = Memory AS SELECT 1$$);

-- A month interval has `seconds = 0`, so the rejection of a zero `EVERY` period has to look at `months`
-- too. `REFRESH EVERY 1 MONTH` is a documented schedule and must survive the round-trip.
SELECT formatQueryFromJSON(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 MONTH ENGINE = Memory AS SELECT 1$$))
    = formatQuerySingleLine($$CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 MONTH ENGINE = Memory AS SELECT 1$$);

-- The documented `EVERY 1 MONTH OFFSET 5 DAY 2 HOUR` schedule with every other optional part present: a
-- calendar period, an offset below it, a spread, dependencies, refresh settings and the append mode.
SELECT formatQueryFromJSON(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 MONTH OFFSET 5 DAY 2 HOUR RANDOMIZE FOR 1 MINUTE DEPENDS ON src SETTINGS refresh_retries = 3 APPEND INCREMENTAL ENGINE = Memory AS SELECT 1$$))
    = formatQuerySingleLine($$CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 MONTH OFFSET 5 DAY 2 HOUR RANDOMIZE FOR 1 MINUTE DEPENDS ON src SETTINGS refresh_retries = 3 APPEND INCREMENTAL ENGINE = Memory AS SELECT 1$$);

-- Negative: a `schedule_kind` that `magic_enum::enum_cast` cannot read at all. (The sentinel name
-- `UNKNOWN`, which does cast but names no schedule, is covered by 05227.)
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 MONTH ENGINE = Memory AS SELECT 1$$),
    '"schedule_kind":"EVERY"', '"schedule_kind":"DAILY"')); -- { serverError BAD_ARGUMENTS }
