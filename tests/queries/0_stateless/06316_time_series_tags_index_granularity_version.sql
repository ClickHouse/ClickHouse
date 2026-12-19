-- Tags: no-replicated-database
-- Tag no-replicated-database: plain `DETACH TABLE` is not allowed there, only `DETACH TABLE PERMANENTLY`.

-- The default `index_granularity` of an inner tags table is 1024 for tables of version 17 or later
-- and 8192 for the earlier versions, unless `tags_index_granularity` is set.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_latest;
DROP TABLE IF EXISTS ts_16;
DROP TABLE IF EXISTS ts_latest_4096;
DROP TABLE IF EXISTS ts_16_1024;
DROP TABLE IF EXISTS ts_copy_of_16;
DROP TABLE IF EXISTS ts_copy_of_16_8192;

CREATE TABLE ts_latest ENGINE = TimeSeries;
CREATE TABLE ts_16 ENGINE = TimeSeries SETTINGS version = 16;
CREATE TABLE ts_latest_4096 ENGINE = TimeSeries SETTINGS tags_index_granularity = 4096;
CREATE TABLE ts_16_1024 ENGINE = TimeSeries SETTINGS version = 16, tags_index_granularity = 1024;
CREATE TABLE ts_copy_of_16 AS ts_16;
CREATE TABLE ts_copy_of_16_8192 AS ts_16 SETTINGS tags_index_granularity = 8192;

SELECT '--- created ---';
SELECT name,
       extract(create_table_query, 'version = (\d+)') AS version,
       extract(extract(create_table_query, 'TAGS INNER ENGINE = (.*?)(?: [A-Z ]+ INNER |$)'), 'index_granularity = (\d+)') AS tags_granularity
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'ts\_%' ORDER BY name;

DETACH TABLE ts_latest;
DETACH TABLE ts_16;
DETACH TABLE ts_latest_4096;
DETACH TABLE ts_16_1024;
DETACH TABLE ts_copy_of_16;
DETACH TABLE ts_copy_of_16_8192;
ATTACH TABLE ts_latest;
ATTACH TABLE ts_16;
ATTACH TABLE ts_latest_4096;
ATTACH TABLE ts_16_1024;
ATTACH TABLE ts_copy_of_16;
ATTACH TABLE ts_copy_of_16_8192;

SELECT '--- after DETACH/ATTACH ---';
SELECT name,
       extract(create_table_query, 'version = (\d+)') AS version,
       extract(extract(create_table_query, 'TAGS INNER ENGINE = (.*?)(?: [A-Z ]+ INNER |$)'), 'index_granularity = (\d+)') AS tags_granularity
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'ts\_%' ORDER BY name;

SELECT '--- the inner tags tables ---';
SELECT t.name, extract(i.engine_full, 'index_granularity = (\d+)') AS tags_granularity
FROM system.tables AS t
INNER JOIN system.tables AS i ON i.database = t.database AND i.name = concat('.inner_id.tags.', toString(t.uuid))
WHERE t.database = currentDatabase() AND t.name LIKE 'ts\_%' ORDER BY t.name;

DROP TABLE ts_latest;
DROP TABLE ts_16;
DROP TABLE ts_latest_4096;
DROP TABLE ts_16_1024;
DROP TABLE ts_copy_of_16;
DROP TABLE ts_copy_of_16_8192;
