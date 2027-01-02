-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-replicated-database: `DatabaseReplicated::dropTable` does not drop `TimeSeries` inner tables
-- synchronously, so the deferred inner DROPs are rejected with "ON CLUSTER is not allowed for Replicated database".

-- A `TimeSeries` id of type `Tuple(UInt64, LowCardinality(UUID))` keeps the identifiers
-- dictionary-encoded: the id generator chosen for the type wraps the tags hash in `toLowCardinality`,
-- and the whole-metric primary-key range conditions are still emitted. Queries behave
-- exactly as with a plain `Tuple(UInt64, UUID)` id.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_lc;
DROP TABLE IF EXISTS ts_plain;
DROP TABLE IF EXISTS ts_custom_gen;

-- The dictionary-encoded layout is declared explicitly, the default id type is plain.
CREATE TABLE ts_lc ENGINE = TimeSeries TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UUID)));

SELECT '-- the declared id type is dictionary-encoded';

SELECT type FROM system.columns
WHERE database = currentDatabase() AND table LIKE '.inner_id.tags.%' AND name = 'id';

SELECT '-- the id generator chosen for the type dictionary-encodes the tags hash';

SELECT default_expression FROM system.columns
WHERE database = currentDatabase() AND table LIKE '.inner_id.tags.%' AND name = 'id';

INSERT INTO ts_lc (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.), (toDateTime64(300, 3), 3.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.), (toDateTime64(250, 3), 20.)]),
    ('foo', map(), [(toDateTime64(100, 3), 5.)]),
    ('bar', map('env', 'dev'), [(toDateTime64(100, 3), 100.), (toDateTime64(300, 3), 300.)]);

SELECT '-- the selector returns the id with the declared type';

SELECT toTypeName(id) FROM timeSeriesSelector(ts_lc, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_samples') LIMIT 1;

SELECT '-- whole-metric selector: results, the id set stays in the plan';

SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_lc, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_samples')) ORDER BY value, timestamp;

SELECT plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT sum(length(samples)) FROM timeSeriesSelector(ts_lc, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_samples')));

SELECT '-- partial selector: results';

SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_lc, 'foo{env="prod"}', min_time = 0, max_time = 1000, return_columns = 'id_samples')) ORDER BY value, timestamp;
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_lc, 'foo{env!=""}', min_time = 0, max_time = 1000, return_columns = 'id_samples')) ORDER BY value, timestamp;

SELECT '-- prometheus query evaluation over the dictionary-encoded ids';

SELECT tags, round(value, 6) FROM prometheusQuery(ts_lc, 'foo', time = 250) ORDER BY ALL;
SELECT tags, round(value, 6) FROM prometheusQuery(ts_lc, 'sum by (env) (rate(foo[5m]))', time = 400) ORDER BY ALL;

SELECT '-- the same queries over the plain layout return the same results';

CREATE TABLE ts_plain ENGINE = TimeSeries TAGS INNER COLUMNS (id Tuple(UInt64, UUID));

INSERT INTO ts_plain (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.), (toDateTime64(300, 3), 3.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.), (toDateTime64(250, 3), 20.)]),
    ('foo', map(), [(toDateTime64(100, 3), 5.)]),
    ('bar', map('env', 'dev'), [(toDateTime64(100, 3), 100.), (toDateTime64(300, 3), 300.)]);

SELECT tags, round(value, 6) FROM prometheusQuery(ts_plain, 'foo', time = 250) ORDER BY ALL;
SELECT tags, round(value, 6) FROM prometheusQuery(ts_plain, 'sum by (env) (rate(foo[5m]))', time = 400) ORDER BY ALL;

SELECT '-- a custom generator with a LowCardinality id also works';

CREATE TABLE ts_custom_gen ENGINE = TimeSeries
TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UUID)) DEFAULT tuple(sipHash64(tags), toLowCardinality(reinterpretAsUUID(sipHash128(metric_name, tags)))));

INSERT INTO ts_custom_gen (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.)]);

SELECT toTypeName(id) FROM timeSeriesSelector(ts_custom_gen, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_samples') LIMIT 1;
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_custom_gen, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_samples')) ORDER BY value, timestamp;

DROP TABLE ts_lc;
DROP TABLE ts_plain;
DROP TABLE ts_custom_gen;
