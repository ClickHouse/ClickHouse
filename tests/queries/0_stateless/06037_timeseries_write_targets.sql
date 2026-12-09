-- Tags: no-fasttest
-- Tag no-fasttest: the TimeSeries engine and its functions are experimental, so this runs in the same
-- lane as the rest of the TimeSeries tests.
--
-- timeSeriesWriteTargets() returns the target tables an INSERT into a TimeSeries table writes to
-- in-process, with the columns the INSERT names in each of them and whether the current user may
-- INSERT those columns there. The write probe over a Distributed table asks a replica this before it
-- sends the batch to any shard, so a denial is refused before any shard takes its rows.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_write_targets;
CREATE TABLE ts_write_targets ENGINE = TimeSeries;

SELECT '-- the targets a write of the three written columns reaches, in the order the INSERT writes them';
SELECT
    target_database,
    replaceRegexpOne(target_table, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<uuid>') AS target_table,
    target_columns,
    granted
FROM timeSeriesWriteTargets(currentDatabase(), 'ts_write_targets', 'metric_name', 'tags', 'samples')
ORDER BY target_table;

SELECT '-- a write naming no column assumes every column of the table, and reaches the metric families target too';
SELECT
    target_database,
    replaceRegexpOne(target_table, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<uuid>') AS target_table,
    target_columns,
    granted
FROM timeSeriesWriteTargets(currentDatabase(), 'ts_write_targets')
ORDER BY target_table;

DROP TABLE ts_write_targets;