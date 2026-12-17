-- Random settings limits: optimize_use_projections=(1, 1)
-- `CAST(x AS DATE)`, `CAST(x AS Date)` and `x::Date` are one expression: a key of a query matches a key of a projection
-- whatever the spelling of the type name is. It is so only for a conversion that does not depend on the settings: the key of
-- a projection is computed with the settings of the `INSERT`, and a cast of a `String` depends, for example, on
-- `cast_string_to_date_time_mode`.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;
-- Here a key is matched as it is: a key that is the day of `t` can serve other functions of the day.
SET optimize_use_projection_day_keys = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    t DateTime('UTC'),
    str String,
    x UInt64,
    PROJECTION p_date (SELECT CAST(t AS DATE), count(), sum(x) GROUP BY CAST(t AS DATE)),
    PROJECTION p_int (SELECT x::INT, count(), sum(x) GROUP BY x::INT),
    PROJECTION p_time (SELECT CAST(str, 'DateTime(\'UTC\')'), count(), sum(x) GROUP BY CAST(str, 'DateTime(\'UTC\')'))
)
ENGINE = MergeTree ORDER BY x;

INSERT INTO tab VALUES ('2024-02-29 23:59:59', '1709251199', 1), ('2024-03-01 00:00:00', '1709251200', 2), ('2024-03-01 12:00:00', '1709251200', 4);

SELECT 'CAST(t AS DATE)', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_date';
SELECT 'CAST(t AS Date)', groupArray((k, c, s)) FROM (SELECT CAST(t AS Date) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_date';
SELECT 'CAST(t, \'Date\')', groupArray((k, c, s)) FROM (SELECT CAST(t, 'Date') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_date';
SELECT 't::Date', groupArray((k, c, s)) FROM (SELECT t::Date AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_date';
SELECT 't::date in a filter', count(), sum(x) FROM tab WHERE t::date = '2024-03-01' SETTINGS force_optimize_projection_name = 'p_date';

SELECT 'CAST(x AS Int32)', groupArray((k, c, s)) FROM (SELECT CAST(x AS Int32) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_int';
SELECT 'x::INTEGER', groupArray((k, c, s)) FROM (SELECT x::INTEGER AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_int';

-- A cast of a `String` matches only the same spelling.
SELECT 'CAST(str) of the same spelling', groupArray((k, c, s)) FROM (SELECT CAST(str, 'DateTime(\'UTC\')') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_time';
SELECT 'CAST(str AS DateTime(\'UTC\'))', groupArray((k, c, s)) FROM (SELECT CAST(str AS DateTime('UTC')) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p_time';
SELECT str::TIMESTAMP('UTC') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p_time'; -- { serverError INCORRECT_DATA }

-- Another type is another expression, and so is the same type with another time zone.
SELECT CAST(t AS Date32) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p_date'; -- { serverError INCORRECT_DATA }
SELECT CAST(x AS Int64) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p_int'; -- { serverError INCORRECT_DATA }
SELECT CAST(str AS DateTime('Asia/Tokyo')) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p_time'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;
