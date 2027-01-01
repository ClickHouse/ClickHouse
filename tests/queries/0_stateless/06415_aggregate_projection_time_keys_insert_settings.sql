SET enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_implicit_projections = 0;
SET optimize_use_projection_time_keys = 1, use_query_condition_cache = 0;

-- Both rows are in one hour in the time zone of the `INSERT`, on opposite sides of midnight in UTC.
DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    t DateTime,
    PROJECTION p (SELECT toStartOfHour(t), count() GROUP BY toStartOfHour(t))
)
ENGINE = MergeTree ORDER BY tuple();
SET session_timezone = 'Asia/Kolkata';
INSERT INTO tab VALUES (1704066300), (1704068100);
SET session_timezone = DEFAULT;

SELECT count() FROM tab WHERE t >= toDateTime('2024-01-01 00:00:00', 'UTC');
SELECT toDate(t, 'UTC') AS d, count() FROM tab GROUP BY d ORDER BY d;
SELECT count() FROM tab WHERE t >= toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
DROP TABLE tab;

-- An explicit time zone does not fix the parsing mode of the input to the key.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    s String,
    PROJECTION p (SELECT toStartOfHour(CAST(s AS DateTime('UTC'))), count() GROUP BY toStartOfHour(CAST(s AS DateTime('UTC'))))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('04/03/2024 00:00:00');
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT toYYYYMM(CAST(s AS DateTime('UTC'))) AS m, count() FROM tab GROUP BY m;
DROP TABLE tab;

-- The hour is stable, but the argument of `countIf` was true at insertion and is false in the query.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    t DateTime('UTC'),
    s String,
    PROJECTION p
    (
        SELECT toStartOfHour(t), count(), countIf(toMonth(CAST(s AS DateTime('UTC'))) = 3)
        GROUP BY toStartOfHour(t)
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00', '04/03/2024 00:00:00');
-- An exact key match still uses the existing projection optimization.
SELECT toStartOfHour(t) AS h, countIf(toMonth(CAST(s AS DateTime('UTC'))) = 3) FROM tab GROUP BY h SETTINGS force_optimize_projection_name = 'p';
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT toYYYYMM(t) AS m, countIf(toMonth(CAST(s AS DateTime('UTC'))) = 3) FROM tab GROUP BY m;
SELECT toYYYYMM(t) AS m, countIf(toMonth(CAST(s AS DateTime('UTC'))) = 3) FROM tab GROUP BY m SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
-- The query can still read the other aggregate from the same projection.
SELECT toYYYYMM(t) AS m, count() FROM tab GROUP BY m SETTINGS force_optimize_projection_name = 'p';
DROP TABLE tab;

-- A second key can depend on settings even if the query uses it verbatim.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    t DateTime('UTC'),
    s String,
    PROJECTION p
    (
        SELECT toStartOfHour(t), toMonth(CAST(s AS DateTime('UTC'))), count()
        GROUP BY toStartOfHour(t), toMonth(CAST(s AS DateTime('UTC')))
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00', '04/03/2024 00:00:00');
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT toYYYYMM(t) AS m, toMonth(CAST(s AS DateTime('UTC'))) AS parsed, count() FROM tab GROUP BY m, parsed;
DROP TABLE tab;

-- The projection filter can select different rows at insertion and at query time.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    t DateTime('UTC'),
    s String,
    PROJECTION p
    (
        SELECT toStartOfHour(t), count()
        WHERE toMonth(CAST(s AS DateTime('UTC'))) = 3
        GROUP BY toStartOfHour(t)
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:00:00', '04/03/2024 00:00:00');
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT count() FROM tab WHERE toMonth(CAST(s AS DateTime('UTC'))) = 3 AND t >= '2024-03-01 01:00:00';
DROP TABLE tab;

-- The interval folds to 30 minutes at insertion and to 5 minutes in the query.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    t DateTime('UTC'),
    PROJECTION p
    (
        SELECT toStartOfInterval(t, toIntervalMinute(if(toMonth(CAST('04/03/2024' AS DateTime('UTC'))) = 3, 30, 5))) AS k, count()
        GROUP BY k
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab VALUES ('2024-03-01 01:05:00'), ('2024-03-01 01:20:00');
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT toStartOfFifteenMinutes(t) AS k, count() FROM tab GROUP BY k ORDER BY k;
DROP TABLE tab;

-- The size of `groupArray` folds to 1 at insertion and to 10 in the query.
SET cast_string_to_date_time_mode = 'best_effort';
CREATE TABLE tab
(
    t DateTime('UTC'),
    x UInt64,
    PROJECTION p
    (
        SELECT toStartOfHour(t), groupArray(if(toMonth(CAST('04/03/2024' AS DateTime('UTC'))) = 3, 1, 10))(x)
        GROUP BY toStartOfHour(t)
    )
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab SELECT toDateTime('2024-03-01 01:00:00', 'UTC'), number FROM numbers(3);
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT toYYYYMM(t) AS m, length(groupArray(if(toMonth(CAST('04/03/2024' AS DateTime('UTC'))) = 3, 1, 10))(x)) FROM tab GROUP BY m;
SELECT toYYYYMM(t) AS m, length(groupArray(if(toMonth(CAST('04/03/2024' AS DateTime('UTC'))) = 3, 1, 10))(x)) FROM tab GROUP BY m SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
DROP TABLE tab;

-- A literal parameter does not prevent the substitution.
CREATE TABLE tab
(
    t DateTime('UTC'),
    x UInt64,
    PROJECTION p (SELECT toStartOfHour(t), groupArray(10)(x) GROUP BY toStartOfHour(t))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab SELECT toDateTime('2024-03-01 01:00:00', 'UTC'), number FROM numbers(3);
SELECT toYYYYMM(t) AS m, length(groupArray(10)(x)) FROM tab GROUP BY m SETTINGS force_optimize_projection_name = 'p';
DROP TABLE tab;
SET cast_string_to_date_time_mode = DEFAULT;
