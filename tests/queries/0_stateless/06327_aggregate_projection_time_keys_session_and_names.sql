-- Tags: no-random-detach
-- no-random-detach: a `DateTime` column without a time zone takes the time zone in effect when the table is attached,
--   so a reattach under `session_timezone = 'Asia/Katmandu'` changes the results that the test expects for UTC

-- A key of an aggregate projection that is a function of time without a time zone in its arguments or in the type of
-- the column was computed in the time zone in effect when the parts were written. It must not be taken in the time zone
-- of the session of the query.
-- `toStartOfInterval` and `dateTrunc` take the time zone from their arguments, not from the type of their result.
-- `CAST(x, 'INT')` and `CAST(x, 'Int32')` have the same value but other names, and `formatRow` writes the names.
-- The results must be the same as without projections.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0;

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS a;
CREATE TABLE a (t DateTime, PROJECTION p (SELECT toStartOfHour(t), count() GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO a VALUES ('2024-01-01 00:15:00'), ('2024-01-01 00:45:00');

DROP TABLE IF EXISTS b;
CREATE TABLE b (t DateTime, PROJECTION p (SELECT toStartOfHour(t, 'Asia/Kathmandu'), count() GROUP BY toStartOfHour(t, 'Asia/Kathmandu'))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO b VALUES ('2024-01-01 00:15:00'), ('2024-01-01 00:45:00');

-- Asia/Kathmandu is 5:45 from UTC: its hours start at a quarter of an hour of UTC.
-- The name is an alias that is not in `zone.tab`, from which the time zone of the server is chosen in CI.
SET session_timezone = 'Asia/Katmandu';

SELECT 'a', count() FROM a WHERE t >= toDateTime('2024-01-01 00:15:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 0;
SELECT 'a', count() FROM a WHERE t >= toDateTime('2024-01-01 00:15:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 1;

SELECT 'b dateTrunc', count() FROM b WHERE dateTrunc('day', t) = toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 0;
SELECT 'b dateTrunc', count() FROM b WHERE dateTrunc('day', t) = toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 1;
SELECT 'b toStartOfInterval', count() FROM b WHERE toStartOfInterval(t, INTERVAL 1 DAY) = toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 0;
SELECT 'b toStartOfInterval', count() FROM b WHERE toStartOfInterval(t, INTERVAL 1 DAY) = toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS optimize_use_projection_time_keys = 1;

DROP TABLE a;
DROP TABLE b;

DROP TABLE IF EXISTS c;
CREATE TABLE c
(
    t UInt64,
    PROJECTION p (SELECT formatRowNoNewline('JSONEachRow', t::INT), count() GROUP BY formatRowNoNewline('JSONEachRow', t::INT))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO c VALUES (1), (1);

SELECT 'c', formatRowNoNewline('JSONEachRow', t::Int32) AS k, count() FROM c GROUP BY k;
SELECT 'c', count() FROM c WHERE length(formatRowNoNewline('JSONEachRow', t::Int32)) = 22;
-- The same spelling is the same expression.
SELECT 'c', formatRowNoNewline('JSONEachRow', t::INT) AS k, count() FROM c GROUP BY k SETTINGS force_optimize_projection_name = 'p';

DROP TABLE c;
