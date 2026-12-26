-- Tags: no-fasttest, shard
-- no-fasttest: PromQL requires ANTLR4.

SET allow_experimental_time_series_table = 1;
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS selector_source;
DROP TABLE IF EXISTS selector_alias;
CREATE TABLE selector_source ENGINE = TimeSeries;
CREATE TABLE selector_alias ENGINE = TimeSeries;
INSERT INTO selector_source (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(140, 3), 7)]);
INSERT INTO selector_alias (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(140, 3), 13)]);

-- A shard never sees the outer `WITH` clause.
WITH currentDatabase() AS db_name, 'selector_source' AS table_name
SELECT value FROM remote('127.0.0.1', timeSeriesSelector(db_name, table_name, 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value'))
SETTINGS prefer_localhost_replica = 0;

-- Bind the values of named arguments, leaving the keys intact even if they match aliases.
WITH currentDatabase() AS db_name, 'selector' AS prefix, 'm' AS selector, 140 AS end_time
SELECT value FROM remote('127.0.0.1', timeSeriesSelector(
    database = db_name, table = concat(prefix, '_source'), selector = selector,
    min_time = 0, max_time = end_time, return_columns = 'timestamp_and_value'))
SETTINGS prefer_localhost_replica = 0;

-- Use the local replica so that unqualified names refer to the test database.
SET prefer_localhost_replica = 1;

-- A source expression can also use a constant from the outer `WITH` clause.
WITH 'selector' AS source_prefix
SELECT value FROM cluster('test_shard_localhost', timeSeriesSelector(concat(source_prefix, '_source'), 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value'));

-- The alias takes precedence even when a table with the same name exists.
WITH 'selector_source' AS selector_alias
SELECT value FROM cluster('test_shard_localhost', timeSeriesSelector(selector_alias, 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value'));

-- An ordinary identifier still names the table on the shard.
SELECT value FROM cluster('test_shard_localhost', timeSeriesSelector(selector_alias, 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value'));

DROP TABLE selector_alias;
DROP TABLE selector_source;
