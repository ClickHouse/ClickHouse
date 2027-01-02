SET enable_time_series_table = 1;

CREATE MATERIALIZED VIEW ts_mv ENGINE = TimeSeries AS SELECT 'm' AS metric_name;

-- the view stores the engine but lacks the inner table definitions of a `TimeSeries` table.
CREATE TABLE explicit_copy AS ts_mv ENGINE = TimeSeries; -- { serverError INCORRECT_QUERY }
CREATE TABLE implicit_copy AS ts_mv; -- { serverError INCORRECT_QUERY }
CREATE TABLE partial_copy AS ts_mv SETTINGS recent_samples_ttl_seconds = 86400; -- { serverError INCORRECT_QUERY }

CREATE TABLE mv_copy AS ts_mv ENGINE = Memory;
SELECT name, engine FROM system.tables
WHERE database = currentDatabase() AND name IN ('explicit_copy', 'implicit_copy', 'partial_copy', 'mv_copy')
ORDER BY name;

DROP TABLE mv_copy SYNC;
DROP TABLE ts_mv SYNC;
