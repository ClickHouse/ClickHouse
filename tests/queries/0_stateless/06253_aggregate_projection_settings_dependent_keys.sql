-- A key of a projection is computed with the settings of the `INSERT`, and the query is analyzed with its own settings.
-- A query must not take a key that depends on these settings for another expression than the key itself.

SET enable_parallel_replicas = 0;
-- The test uses keys that depend on the settings and on the time zone on purpose.
SET allow_unstable_functions_in_keys = 1;
SET allow_time_zone_dependent_functions_in_keys = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0;

-- A key that takes the day in the time zone of the session cannot serve another function of the day in a query that sets
-- the time zone of its session.
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    t DateTime,
    PROJECTION p (SELECT toStartOfDay(t), count() GROUP BY toStartOfDay(t))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET session_timezone = 'America/New_York';

SELECT toDate(t, 'America/New_York') AS d, count() FROM tab GROUP BY d ORDER BY d SETTINGS optimize_use_projection_day_keys = 0;
SELECT toDate(t, 'America/New_York') AS d, count() FROM tab GROUP BY d ORDER BY d SETTINGS optimize_use_projection_day_keys = 1;
SELECT count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS optimize_use_projection_day_keys = 1;

DROP TABLE tab;

-- Nor in a query that does not set it, because the `INSERT` could.
SET session_timezone = 'America/New_York';

CREATE TABLE tab
(
    t DateTime,
    PROJECTION p (SELECT toStartOfDay(t), count() GROUP BY toStartOfDay(t))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES (1709254800), (1709294400);

SET session_timezone = DEFAULT;

SELECT 'The INSERT sets the time zone', (SELECT groupArray((d, c)) FROM (SELECT toDate(t) AS d, count() AS c FROM tab GROUP BY d ORDER BY d) SETTINGS optimize_use_projection_day_keys = 0)
    = (SELECT groupArray((d, c)) FROM (SELECT toDate(t) AS d, count() AS c FROM tab GROUP BY d ORDER BY d) SETTINGS optimize_use_projection_day_keys = 1);
SELECT toDate(t) AS d, count() FROM tab GROUP BY d SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

-- A time zone argument folded from a function that is not deterministic, such as `currentDatabase`, can have another value
-- in the query than it had in the `INSERT`.
SET session_timezone = 'UTC';

CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p
    (
        SELECT toDate(t, if(currentDatabase() = 'system', 'UTC', 'America/New_York')), count()
        GROUP BY toDate(t, if(currentDatabase() = 'system', 'UTC', 'America/New_York'))
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

USE system;
SELECT toYYYYMM(t) AS m, count() FROM {CLICKHOUSE_DATABASE:Identifier}.tab GROUP BY m ORDER BY m SETTINGS optimize_use_projection_day_keys = 1;
SELECT toYYYYMM(t) AS m, count() FROM {CLICKHOUSE_DATABASE:Identifier}.tab GROUP BY m SETTINGS optimize_use_projection_day_keys = 1, force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
USE {CLICKHOUSE_DATABASE:Identifier};

DROP TABLE tab;

-- A time zone argument folded from deterministic functions can still depend on settings, as `CAST` of a `String` does.
SET cast_string_to_date_time_mode = 'best_effort';

CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p
    (
        SELECT toDate(t, if(toMonth(CAST('04/03/2024 00:00:00' AS DateTime('UTC'))) = 3, 'America/New_York', 'UTC')), count()
        GROUP BY toDate(t, if(toMonth(CAST('04/03/2024 00:00:00' AS DateTime('UTC'))) = 3, 'America/New_York', 'UTC'))
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET cast_string_to_date_time_mode = 'best_effort_us';

SELECT 'A folded time zone', toYYYYMM(t) AS m, count() FROM tab GROUP BY m ORDER BY m SETTINGS optimize_use_projection_day_keys = 1;
SELECT 'A folded time zone, a range', count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS optimize_use_projection_day_keys = 1;
SELECT 'A folded time zone, DISTINCT', groupArray(m) FROM (SELECT DISTINCT toYYYYMM(t) AS m FROM tab ORDER BY m) SETTINGS optimize_use_projection_day_keys = 1;
SELECT toYYYYMM(t) AS m, count() FROM tab GROUP BY m SETTINGS optimize_use_projection_day_keys = 1, force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SET cast_string_to_date_time_mode = DEFAULT;

-- A time zone computed from an expression over a column is not folded in the query tree, but in the actions, and its value
-- depends on `enable_extended_results_for_datetime_functions`.
SET enable_extended_results_for_datetime_functions = 0;

CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p
    (
        SELECT toDate(t, if(toTypeName(toStartOfDay(toDateTime64(t, 3, 'UTC'))) = 'DateTime(\'UTC\')', 'America/New_York', 'UTC')), count()
        GROUP BY toDate(t, if(toTypeName(toStartOfDay(toDateTime64(t, 3, 'UTC'))) = 'DateTime(\'UTC\')', 'America/New_York', 'UTC'))
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET enable_extended_results_for_datetime_functions = 1;

SELECT 'A time zone over a column', toYYYYMM(t) AS m, count() FROM tab GROUP BY m ORDER BY m SETTINGS optimize_use_projection_day_keys = 1;
SELECT 'A time zone over a column, a range', count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS optimize_use_projection_day_keys = 1;
SELECT 'A time zone over a column, DISTINCT', groupArray(m) FROM (SELECT DISTINCT toYYYYMM(t) AS m FROM tab ORDER BY m) SETTINGS optimize_use_projection_day_keys = 1;
SELECT toYYYYMM(t) AS m, count() FROM tab GROUP BY m SETTINGS optimize_use_projection_day_keys = 1, force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SET enable_extended_results_for_datetime_functions = DEFAULT;

SET cast_string_to_date_time_mode = DEFAULT;

-- The moment of the key has to be a column: an expression can depend on settings.
SET cast_string_to_date_time_mode = 'best_effort';

CREATE TABLE tab
(
    s String,
    PROJECTION p (SELECT toDate(CAST(s AS DateTime('UTC'))), count() GROUP BY toDate(CAST(s AS DateTime('UTC'))))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('04/03/2024 00:00:00');

SET cast_string_to_date_time_mode = 'best_effort_us';

SELECT toYYYYMM(CAST(s AS DateTime('UTC'))) AS m, count() FROM tab GROUP BY m ORDER BY m SETTINGS optimize_use_projection_day_keys = 1;

DROP TABLE tab;

SET cast_string_to_date_time_mode = DEFAULT;

-- A key with the time zone in its type can.
SET session_timezone = 'UTC';

CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p (SELECT toStartOfDay(t), count() GROUP BY toStartOfDay(t))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET session_timezone = 'America/New_York';

SELECT toDate(t) AS d, count() FROM tab GROUP BY d ORDER BY d SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SET session_timezone = 'UTC';

-- A cast of a `String` depends on `cast_string_to_date_time_mode`, so another spelling of it is another expression.
SET cast_string_to_date_time_mode = 'best_effort';

CREATE TABLE tab (s String) ENGINE = MergeTree ORDER BY CAST(s AS DateTime);
INSERT INTO tab SELECT formatDateTime(arrayJoin([toDate('2024-03-04'), toDate('2024-04-03')]), '%d/%m/%Y 00:00:00');

SET cast_string_to_date_time_mode = 'best_effort_us';

SELECT CAST(s AS DATETIME) AS d FROM tab ORDER BY d LIMIT 1 SETTINGS optimize_read_in_order = 0;
SELECT CAST(s AS DATETIME) AS d FROM tab ORDER BY d LIMIT 1 SETTINGS optimize_read_in_order = 1;

DROP TABLE tab;

-- Nor is a cast of a cast of a `String`.
SET cast_string_to_date_time_mode = 'best_effort';

CREATE TABLE tab (s String) ENGINE = MergeTree ORDER BY CAST(CAST(s AS DateTime('UTC')) AS Date);
INSERT INTO tab VALUES ('04/03/2024 00:00:00'), ('03/04/2024 00:00:00');

SET cast_string_to_date_time_mode = 'best_effort_us';

SELECT CAST(CAST(s AS DateTime('UTC')) AS DATE) AS d FROM tab ORDER BY d LIMIT 1 SETTINGS optimize_read_in_order = 0;
SELECT CAST(CAST(s AS DateTime('UTC')) AS DATE) AS d FROM tab ORDER BY d LIMIT 1 SETTINGS optimize_read_in_order = 1;

DROP TABLE tab;

SET cast_string_to_date_time_mode = DEFAULT;

-- `formatRowNoNewline` writes the names of its arguments, so they are a part of its result.
CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p
    (
        SELECT formatRowNoNewline('JSONEachRow', CAST(t AS DATE)), count()
        GROUP BY formatRowNoNewline('JSONEachRow', CAST(t AS DATE))
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00');

SELECT formatRowNoNewline('JSONEachRow', CAST(t AS Date)) AS r, count() FROM tab GROUP BY r SETTINGS optimize_use_projections = 0;
SELECT formatRowNoNewline('JSONEachRow', CAST(t AS Date)) AS r, count() FROM tab GROUP BY r SETTINGS optimize_use_projections = 1;
SELECT formatRowNoNewline('JSONEachRow', CAST(t AS DATE)) AS r, count() FROM tab GROUP BY r SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;
