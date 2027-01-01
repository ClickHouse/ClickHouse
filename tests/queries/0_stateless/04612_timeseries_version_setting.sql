-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-replicated-database: plain `DETACH TABLE` is not allowed there, only `DETACH TABLE PERMANENTLY`.
--
-- Coverage for the `version` setting of the TimeSeries table engine (see TimeSeriesVersion.h): it persists
-- in the table metadata, cannot be changed, and every supported version works. The pinning of the version
-- at CREATE time is covered by the unit test gtest_normalize_time_series_definition.cpp.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_version;
DROP TABLE IF EXISTS ts_version_12;
DROP TABLE IF EXISTS ts_version_11;
DROP TABLE IF EXISTS ts_version_10;
DROP TABLE IF EXISTS ts_version_9;
DROP TABLE IF EXISTS ts_version_8;
DROP TABLE IF EXISTS ts_version_7;
DROP TABLE IF EXISTS ts_version_6;
DROP TABLE IF EXISTS ts_version_5;
DROP TABLE IF EXISTS ts_version_4;
DROP TABLE IF EXISTS ts_version_3;
DROP TABLE IF EXISTS ts_version_2;
DROP TABLE IF EXISTS ts_version_1;
DROP TABLE IF EXISTS ts_version_0;

CREATE TABLE ts_version ENGINE = TimeSeries SETTINGS tags_to_columns = {'job':'job'};

SELECT '--- the version survives DETACH/ATTACH ---';
DETACH TABLE ts_version;
ATTACH TABLE ts_version;
SELECT extract(create_table_query, 'version = (\d+)')
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version';

SELECT '--- the version cannot be altered ---';
ALTER TABLE ts_version MODIFY SETTING version = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE ts_version RESET SETTING version; -- { serverError NOT_IMPLEMENTED }

SELECT '--- altering another setting does not drop the version or other settings from the metadata ---';
ALTER TABLE ts_version MODIFY SETTING tags_deduplication_cache_expiration_seconds = 600;
SELECT extract(create_table_query, 'version = (\d+)'),
       position(create_table_query, 'tags_to_columns') > 0,
       position(create_table_query, 'tags_deduplication_cache_expiration_seconds') > 0,
       position(create_table_query, 'recent_samples_ttl_seconds') > 0
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version';

SELECT '--- PromQL works on tables of every supported version ---';
CREATE TABLE ts_version_12 ENGINE = TimeSeries SETTINGS version = 12;
CREATE TABLE ts_version_11 ENGINE = TimeSeries SETTINGS version = 11;
CREATE TABLE ts_version_10 ENGINE = TimeSeries SETTINGS version = 10;
CREATE TABLE ts_version_9 ENGINE = TimeSeries SETTINGS version = 9;
CREATE TABLE ts_version_8 ENGINE = TimeSeries SETTINGS version = 8;
CREATE TABLE ts_version_7 ENGINE = TimeSeries SETTINGS version = 7;
CREATE TABLE ts_version_6 ENGINE = TimeSeries SETTINGS version = 6;
CREATE TABLE ts_version_5 ENGINE = TimeSeries SETTINGS version = 5;
CREATE TABLE ts_version_4 ENGINE = TimeSeries SETTINGS version = 4;
CREATE TABLE ts_version_3 ENGINE = TimeSeries SETTINGS version = 3;
CREATE TABLE ts_version_2 ENGINE = TimeSeries SETTINGS version = 2;
CREATE TABLE ts_version_1 ENGINE = TimeSeries SETTINGS version = 1;
CREATE TABLE ts_version_0 ENGINE = TimeSeries SETTINGS version = 0;
SELECT count() FROM prometheusQuery(ts_version_0, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_1, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_2, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_3, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_4, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_5, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_6, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_7, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_8, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_9, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_10, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_11, 'up', time = 1000);
SELECT count() FROM prometheusQuery(ts_version_12, 'up', time = 1000);

SELECT '--- a table of version 0 is stored without the setting, as the servers before the setting wrote it ---';
-- The stored definition has no version, but create_table_query prints it: a CREATE query without it gets the latest version.
SELECT extract(create_table_query, 'version = (\d+)')
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version_0';
ALTER TABLE ts_version_0 MODIFY COMMENT 'c';
ALTER TABLE ts_version_0 MODIFY SETTING filter_by_min_time_and_max_time = 0;
SELECT extract(create_table_query, 'version = (\d+)'), position(create_table_query, 'filter_by_min_time_and_max_time') > 0
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version_0';
ALTER TABLE ts_version_0 RESET SETTING filter_by_min_time_and_max_time;
SELECT extract(create_table_query, 'version = (\d+)')
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version_0';
DETACH TABLE ts_version_0;
ATTACH TABLE ts_version_0;
-- Still version 0 after the reload: that version names the column with samples `time_series`.
SELECT name FROM system.columns
    WHERE database = currentDatabase() AND table = 'ts_version_0' AND name IN ('time_series', 'samples');
-- Another version keeps the setting.
ALTER TABLE ts_version_1 MODIFY COMMENT 'c';
SELECT extract(create_table_query, 'version = (\d+)')
    FROM system.tables WHERE database = currentDatabase() AND name = 'ts_version_1';

SELECT '--- a stored definition without the setting is formatted as version 0 ---';
SELECT formatQuerySingleLine('ATTACH TABLE ts ENGINE = TimeSeries METRIC FAMILIES db.m');
SELECT formatQuerySingleLine('ATTACH TABLE ts ENGINE = TimeSeries SETTINGS version = 4 METRIC FAMILIES db.m');
SELECT formatQuerySingleLine('CREATE TABLE ts ENGINE = TimeSeries METRIC FAMILIES db.m');

DROP TABLE ts_version_0;
DROP TABLE ts_version_1;
DROP TABLE ts_version_2;
DROP TABLE ts_version_3;
DROP TABLE ts_version_4;
DROP TABLE ts_version_5;
DROP TABLE ts_version_6;
DROP TABLE ts_version_7;
DROP TABLE ts_version_8;
DROP TABLE ts_version_9;
DROP TABLE ts_version_10;
DROP TABLE ts_version_11;
DROP TABLE ts_version_12;
DROP TABLE ts_version;
