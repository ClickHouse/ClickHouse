-- Since version 15 of the TimeSeries table engine the default type of the `id` column is `Tuple(UInt64, UUID)`.
-- Tables of earlier versions get `Tuple(UInt64, LowCardinality(UUID))` by default.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_v14;
DROP TABLE IF EXISTS ts_v14_copy;

CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE ts_v14 ENGINE = TimeSeries SETTINGS version = 14;
CREATE TABLE ts_v14_copy AS ts_v14 ENGINE = TimeSeries;

SELECT '-- the default id is not dictionary-encoded';
SELECT extract(create_table_query, 'TAGS INNER COLUMNS \((`id` .*?), `metric_name`')
FROM system.tables WHERE database = currentDatabase() AND name = 'ts';

SELECT '-- version 14: the default id is dictionary-encoded';
SELECT extract(create_table_query, 'TAGS INNER COLUMNS \((`id` .*?), `metric_name`')
FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v14';

SELECT '-- a copy of a table of version 14 gets a later version and inherits the id type';
SELECT extract(create_table_query, 'version = (\d+)') != '14', extract(create_table_query, 'TAGS INNER COLUMNS \((`id` .*?), `metric_name`')
FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v14_copy';

DROP TABLE ts_v14_copy;
DROP TABLE ts_v14;
DROP TABLE ts;
