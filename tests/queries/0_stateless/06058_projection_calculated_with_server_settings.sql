-- A projection is analyzed and calculated with the server values of the settings that change result types.
-- `to_start_of_interval_preserves_argument_type = 0` (which `compatibility` sets for old versions) makes
-- `toStartOfInterval` of a `DateTime64` return `DateTime` instead of `DateTime64`, and saturate out of the `DateTime` range.
-- Such a setting of the inserting session must not change the projection, so it agrees with the table.

DROP TABLE IF EXISTS t_projection_settings_create;
CREATE TABLE t_projection_settings_create
(
    dt DateTime64(3, 'UTC'),
    v UInt64,
    PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) GROUP BY k)
)
ENGINE = MergeTree ORDER BY dt
SETTINGS add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';
-- Both queries of `system.projection_parts_columns` below expect two parts.
SYSTEM STOP MERGES t_projection_settings_create;

INSERT INTO t_projection_settings_create SELECT toDateTime64('2200-12-12 12:00:00', 3, 'UTC') + number * 300, number + 1 FROM numbers(2)
SETTINGS to_start_of_interval_preserves_argument_type = 0, enable_extended_results_for_datetime_functions = 0;

SELECT count() FROM t_projection_settings_create;

INSERT INTO t_projection_settings_create SELECT toDateTime64('2200-12-12 12:00:00', 3, 'UTC') + number * 300, number + 1 FROM numbers(2);
SELECT column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_settings_create' AND active ORDER BY column;

SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) FROM t_projection_settings_create GROUP BY k ORDER BY k
SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'p', optimize_use_projections = 1;
SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) FROM t_projection_settings_create GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
DROP TABLE t_projection_settings_create;

DROP TABLE IF EXISTS t_projection_settings_alter;
CREATE TABLE t_projection_settings_alter (dt DateTime64(3, 'UTC'), v UInt64) ENGINE = MergeTree ORDER BY dt;
SYSTEM STOP MERGES t_projection_settings_alter;
ALTER TABLE t_projection_settings_alter ADD PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS k, sum(v) GROUP BY k)
SETTINGS to_start_of_interval_preserves_argument_type = 0;

INSERT INTO t_projection_settings_alter SELECT toDateTime64('2022-12-12 12:00:00', 3, 'UTC') + number, number FROM numbers(1000)
SETTINGS to_start_of_interval_preserves_argument_type = 0;
INSERT INTO t_projection_settings_alter SELECT toDateTime64('2022-12-12 12:00:00', 3, 'UTC') + number, number FROM numbers(1000);
SELECT column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_settings_alter' AND active ORDER BY column;
SELECT count() FROM t_projection_settings_alter;
DROP TABLE t_projection_settings_alter;
