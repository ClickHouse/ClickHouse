-- `toStartOfDay` without a time zone argument takes the day in the time zone of the session, while `toDate` takes it in the
-- time zone bound to the column. A projection keyed by `toDate(t)` must not serve `toStartOfDay(t)` when they differ.

SET session_timezone = 'UTC', optimize_use_projections = 1, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS session_day;
CREATE TABLE session_day
(
    t DateTime,
    PROJECTION p (SELECT toDate(t), count() GROUP BY toDate(t))
) ENGINE = MergeTree ORDER BY t;
INSERT INTO session_day VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET session_timezone = 'America/New_York';

SELECT toStartOfDay(t) AS d, count() FROM session_day GROUP BY d ORDER BY d SETTINGS optimize_use_projection_time_keys = 0;
SELECT toStartOfDay(t) AS d, count() FROM session_day GROUP BY d ORDER BY d SETTINGS optimize_use_projection_time_keys = 1;

-- The key takes the day in the time zone of the session, so it is not used even in the time zone of the column.
SELECT toStartOfDay(t, 'UTC') AS d, count() FROM session_day GROUP BY d ORDER BY d SETTINGS optimize_use_projection_time_keys = 1;

DROP TABLE session_day;

-- The same through `_minmax_count_projection` of a table partitioned by the day.
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS session_day_partitioned;
CREATE TABLE session_day_partitioned (t DateTime) ENGINE = MergeTree PARTITION BY toDate(t) ORDER BY t;
INSERT INTO session_day_partitioned VALUES ('2024-03-01 01:00:00'), ('2024-03-01 12:00:00');

SET session_timezone = 'America/New_York';

SELECT toStartOfDay(t) AS d, count() FROM session_day_partitioned GROUP BY d ORDER BY d
SETTINGS optimize_use_implicit_projections = 1, optimize_use_projection_time_keys = 1;

DROP TABLE session_day_partitioned;
