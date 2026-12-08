-- A projection is analyzed with the server settings, while it is calculated with the settings of the inserting session,
-- so its calculated columns are converted to the types of the projection metadata, whatever the settings of the session are.
-- `to_start_of_interval_preserves_argument_type = 0` (which `compatibility` sets for old versions) makes
-- `toStartOfInterval` of a `DateTime64` return `DateTime` instead of `DateTime64`.

SET to_start_of_interval_preserves_argument_type = 0;

DROP TABLE IF EXISTS t_projection_settings_create;
CREATE TABLE t_projection_settings_create
(
    dt DateTime64(3, 'UTC'),
    v Float32,
    PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) GROUP BY k)
)
ENGINE = MergeTree ORDER BY dt;

INSERT INTO t_projection_settings_create SELECT toDateTime64('2022-12-12 12:00:00', 3, 'UTC') + number, number FROM numbers(1000);
SELECT column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_settings_create' AND active ORDER BY column;
SELECT count(), sum(v) FROM t_projection_settings_create;
DROP TABLE t_projection_settings_create;

DROP TABLE IF EXISTS t_projection_settings_alter;
CREATE TABLE t_projection_settings_alter (dt DateTime64(3, 'UTC'), v Float32) ENGINE = MergeTree ORDER BY dt;
ALTER TABLE t_projection_settings_alter ADD PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) GROUP BY k);

INSERT INTO t_projection_settings_alter SELECT toDateTime64('2022-12-12 12:00:00', 3, 'UTC') + number, number FROM numbers(1000);
SELECT column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_settings_alter' AND active ORDER BY column;
SELECT count() FROM t_projection_settings_alter;
DROP TABLE t_projection_settings_alter;
