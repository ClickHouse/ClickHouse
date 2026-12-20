-- Tags: no-replicated-database
-- no-replicated-database: TRUNCATE ALL TABLES is not supported for Replicated databases.

-- A `TimeSeries` table remembers the time series and the metric families it has written to its target tables
-- (the deduplication caches) and does not write them again. When `TRUNCATE` removes the rows of a target table,
-- the caches must be cleared, whichever table the statement names. Otherwise a time series inserted again gets
-- its samples but not its tags, and is not visible until the entry of the cache expires.
-- https://github.com/ClickHouse/ClickHouse/issues/130993

SET allow_experimental_time_series_table = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

SELECT '-- the inner tables are truncated, and the table owning them is not';
CREATE TABLE ts_owned ENGINE = TimeSeries;
INSERT INTO ts_owned (metric_name, tags, samples, metric_family, type, help)
    VALUES ('owned', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)], 'owned', 'gauge', 'Owned');
SELECT metric_name, arrayMap(s -> s.2, samples), type FROM ts_owned;
TRUNCATE ALL TABLES FROM {CLICKHOUSE_DATABASE:Identifier} NOT LIKE 'ts_owned';
SELECT count() FROM ts_owned;
INSERT INTO ts_owned (metric_name, tags, samples, metric_family, type, help)
    VALUES ('owned', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 2.)], 'owned', 'gauge', 'Owned');
SELECT metric_name, arrayMap(s -> s.2, samples), type FROM ts_owned;

SELECT '-- all the tables of a database with the external targets of a table in it and of a table in another database';
CREATE TABLE samples (id UUID, timestamp DateTime64(3), value Float64)
    ENGINE = MergeTree ORDER BY (id, timestamp);
CREATE TABLE tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))
    ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE metrics (metric_family String, type LowCardinality(String), unit LowCardinality(String), help String)
    ENGINE = ReplacingMergeTree ORDER BY metric_family;

-- Version 9 creates the inner tables for the recent samples and the time ranges by default; the other tables here have no inner tables.
-- The targets are named without a database: they are the tables of the current database, also for a table created in another one.
CREATE TABLE ts_external ENGINE = TimeSeries SETTINGS version = 9
    SAMPLES samples TAGS tags METRIC FAMILIES metrics;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts_other ENGINE = TimeSeries
    SETTINGS version = 9, store_time_ranges = 0, recent_samples_ttl_seconds = 0
    SAMPLES samples TAGS tags METRIC FAMILIES metrics;

INSERT INTO ts_external (metric_name, tags, samples, metric_family, type, help)
    VALUES ('external', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)], 'external', 'gauge', 'External');
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_other (metric_name, tags, samples, metric_family, type, help)
    VALUES ('other', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)], 'other', 'gauge', 'Other');
SELECT (SELECT count() FROM samples), (SELECT count() FROM tags), (SELECT count() FROM metrics);

TRUNCATE ALL TABLES FROM {CLICKHOUSE_DATABASE:Identifier};
SELECT (SELECT count() FROM samples), (SELECT count() FROM tags), (SELECT count() FROM metrics), (SELECT count() FROM ts_owned);

INSERT INTO ts_owned (metric_name, tags, samples, metric_family, type, help)
    VALUES ('owned', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 3.)], 'owned', 'gauge', 'Owned');
INSERT INTO ts_external (metric_name, tags, samples, metric_family, type, help)
    VALUES ('external', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 3.)], 'external', 'gauge', 'External');
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_other (metric_name, tags, samples, metric_family, type, help)
    VALUES ('other', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 3.)], 'other', 'gauge', 'Other');
SELECT (SELECT count() FROM samples), (SELECT count() FROM tags), (SELECT count() FROM metrics);
SELECT metric_name, arrayMap(s -> s.2, samples), type FROM ts_owned;
SELECT metric_name, arrayMap(s -> s.2, samples), type FROM ts_external WHERE metric_name = 'external';
SELECT metric_name, arrayMap(s -> s.2, samples), type FROM {CLICKHOUSE_DATABASE_1:Identifier}.ts_other WHERE metric_name = 'other';

SELECT '-- one target is truncated by its name';
TRUNCATE TABLE tags;
INSERT INTO ts_external (metric_name, tags, samples) VALUES ('external', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:01', 3), 4.)]);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_other (metric_name, tags, samples) VALUES ('other', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:01', 3), 4.)]);
SELECT count() FROM tags;

SELECT '-- one target is selected by the filter';
TRUNCATE TABLES FROM {CLICKHOUSE_DATABASE:Identifier} LIKE 'metrics';
INSERT INTO ts_external (metric_name, tags, samples, metric_family, type, help)
    VALUES ('external', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:02', 3), 5.)], 'external', 'gauge', 'External');
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_other (metric_name, tags, samples, metric_family, type, help)
    VALUES ('other', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:02', 3), 5.)], 'other', 'gauge', 'Other');
SELECT count() FROM metrics;

SELECT '-- a target is an Alias, and the table behind it is selected by the filter';
CREATE TABLE real_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))
    ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
CREATE TABLE tags_alias ENGINE = Alias(currentDatabase(), 'real_tags');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts_alias ENGINE = TimeSeries
    SETTINGS version = 9, store_time_ranges = 0, recent_samples_ttl_seconds = 0
    SAMPLES samples TAGS tags_alias METRIC FAMILIES metrics;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_alias (metric_name, tags, samples) VALUES ('alias', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)]);
SELECT count() FROM real_tags;
TRUNCATE TABLES FROM {CLICKHOUSE_DATABASE:Identifier} LIKE 'real_tags';
SELECT count() FROM real_tags;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_alias (metric_name, tags, samples) VALUES ('alias', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:01', 3), 2.)]);
SELECT count() FROM real_tags;

SELECT '-- the Alias is truncated, and another table writes to the table behind it';
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts_real ENGINE = TimeSeries
    SETTINGS version = 9, store_time_ranges = 0, recent_samples_ttl_seconds = 0
    SAMPLES samples TAGS real_tags METRIC FAMILIES metrics;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_real (metric_name, tags, samples) VALUES ('real', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)]);
SELECT count() FROM real_tags;
TRUNCATE TABLE tags_alias;
SELECT count() FROM real_tags;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_alias (metric_name, tags, samples) VALUES ('alias', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:02', 3), 3.)]);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts_real (metric_name, tags, samples) VALUES ('real', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:01', 3), 2.)]);
SELECT count() FROM real_tags;

SELECT '-- a TimeSeries table is a target of another TimeSeries table';
CREATE TABLE ts_store ENGINE = TimeSeries;
CREATE TABLE ts_writer ENGINE = TimeSeries SETTINGS version = 9 METRIC FAMILIES ts_store;
INSERT INTO ts_writer (metric_family, type) VALUES ('written', 'gauge');
-- Parallel replicas are disabled for these queries: the initiator sends the argument of `timeSeriesMetricFamilies` to the
-- replicas unqualified, so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT count() FROM timeSeriesMetricFamilies(ts_store) SETTINGS enable_parallel_replicas = 0;
TRUNCATE TABLE ts_store;
INSERT INTO ts_writer (metric_family, type) VALUES ('written', 'gauge');
SELECT count() FROM timeSeriesMetricFamilies(ts_store) SETTINGS enable_parallel_replicas = 0;
-- The same when an inner table of the target is truncated, and the target itself is not.
TRUNCATE TABLES FROM {CLICKHOUSE_DATABASE:Identifier} LIKE '.inner%.metricfamilies.%';
INSERT INTO ts_writer (metric_family, type) VALUES ('written', 'gauge');
SELECT count() FROM timeSeriesMetricFamilies(ts_store) SETTINGS enable_parallel_replicas = 0;

SELECT '-- a table with external targets only is still not truncated by its name';
TRUNCATE TABLE ts_external; -- { serverError INCORRECT_QUERY }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE ts_writer;
DROP TABLE ts_store;
DROP TABLE ts_owned;
DROP TABLE ts_external;
DROP TABLE tags_alias;
DROP TABLE real_tags;
DROP TABLE metrics;
DROP TABLE tags;
DROP TABLE samples;
