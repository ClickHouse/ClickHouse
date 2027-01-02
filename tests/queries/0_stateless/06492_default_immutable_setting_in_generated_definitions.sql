-- Tags: no-replicated-database
-- Tag no-replicated-database: a refreshable materialized view without `APPEND` requires a replicated target there

-- A table created with `index_granularity = DEFAULT` stores the concrete value of this immutable setting next to the reset.
-- The definitions that ClickHouse creates from it must not be rejected as repeating the setting.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS mv_default;
DROP TABLE IF EXISTS target_default;
DROP TABLE IF EXISTS restored_default;
DROP TABLE IF EXISTS ts_default;

CREATE TABLE target_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = DEFAULT;

-- A refresh creates a new table from the stored definition of the target.
CREATE MATERIALIZED VIEW mv_default REFRESH EVERY 10 YEAR TO target_default EMPTY AS SELECT toUInt64(1) AS x;
SYSTEM REFRESH VIEW mv_default;
SYSTEM WAIT VIEW mv_default;
SELECT 'refresh', * FROM target_default;

-- `RESTORE` replays the stored definition.
BACKUP TABLE target_default TO Memory('06492_backup') FORMAT Null;
RESTORE TABLE target_default AS restored_default FROM Memory('06492_backup') FORMAT Null;
SELECT 'restore', * FROM restored_default;

-- The definition of an inner table gets the concrete value next to the reset.
CREATE TABLE ts_default ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree SETTINGS index_granularity = DEFAULT;
SELECT 'time series', count() FROM system.tables WHERE database = currentDatabase() AND name = 'ts_default';

DROP TABLE mv_default;
DROP TABLE target_default;
DROP TABLE restored_default;
DROP TABLE ts_default;
