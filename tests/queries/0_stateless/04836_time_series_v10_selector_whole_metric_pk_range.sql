-- Tags: no-fasttest, long, no-msan
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` (and every PromQL selector evaluated through it) filters the samples table with
-- `id IN <tags subquery>`. With a two-component id layout `Tuple(hash(metric_name), hash(tags))`
-- all series of one metric occupy one continuous primary-key range. For a table storing one sample per row
-- (version 10 and earlier; a table with buckets of samples reads the samples table with the id set only,
-- see 05446_time_series_selector_id_set_bucketed_samples), when a selector matches the WHOLE
-- metric (verified by a probe on the tags table at query build time), the generated WHERE additionally
-- carries `id >= tuple(hash('metric'), min) AND id <= tuple(hash('metric'), max)` and the id set is
-- excluded from primary-key index analysis (`use_index_for_in_with_subqueries_max_values = 1`): index
-- analysis then works on the continuous range instead of running a generic exclusion search with the
-- whole set. The `id IN <set>` condition always stays in the WHERE, so the returned rows never change.
-- The range is wrapped in `indexHint`, so it reaches index analysis without being evaluated per
-- row. The range conditions contain the max-UUID literal. The checks below look for it in the
-- `Condition:` line of `EXPLAIN indexes = 1`, that is, in what primary-key index analysis actually
-- received, rather than anywhere in the plan text.
-- `Condition: true` cannot tell an always-true atom from an unknown one (`KeyCondition` describes
-- both as `True`), so the part-pruning check on `ts_prune` below is what detects a range that
-- reaches index analysis but no longer constrains the read.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_clustered;
DROP TABLE IF EXISTS ts_plain;
DROP TABLE IF EXISTS ts_custom_gen;
DROP TABLE IF EXISTS ts_foreign_id;
DROP TABLE IF EXISTS ts_u64;
DROP TABLE IF EXISTS ts_prune;

-- The metric-clustered layout: id = tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))).
-- Inner target tables (their names contain dots and the table UUID - the qualified references of the
-- range conditions must still resolve).
CREATE TABLE ts_clustered ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id Tuple(UInt64, UUID));

INSERT INTO ts_clustered (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.), (toDateTime64(300, 3), 3.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.), (toDateTime64(250, 3), 20.)]),
    ('foo', map(), [(toDateTime64(100, 3), 5.)]),
    ('bar', map('env', 'dev'), [(toDateTime64(100, 3), 100.), (toDateTime64(300, 3), 300.)]);

SELECT '-- whole-metric selector: same rows as a filtered read, and the WHERE carries the id range';

SELECT timestamp, value FROM timeSeriesSelector(ts_clustered, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range, plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- the range is an index condition only: it is not part of any row-level filter';

SELECT
    countIf(explain ILIKE '%Condition:%' AND explain ILIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%') > 0 AS range_in_index_condition,
    countIf(explain ILIKE '%filter column:%' AND explain ILIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%') = 0 AS range_not_row_level,
    -- control for the check above: filter descriptions are printed and this pattern does match them
    countIf(explain ILIKE '%filter column:%' AND explain ILIKE '%timestamp%') > 0 AS filter_lines_present
FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value'));

SELECT '-- whole-metric-by-data selector (a matcher every series passes): the range is still emitted';

SELECT timestamp, value FROM timeSeriesSelector(ts_clustered, 'foo{env=~".*"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo{env=~".*"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- partial-metric selector (a matcher filters some series out): falls back to the id set only';

SELECT timestamp, value FROM timeSeriesSelector(ts_clustered, 'foo{env="prod"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;
SELECT timestamp, value FROM timeSeriesSelector(ts_clustered, 'foo{env!=""}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo{env="prod"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- regex matcher on the metric name: falls back';

SELECT timestamp, value FROM timeSeriesSelector(ts_clustered, '{__name__=~"foo|bar", env="dev"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_clustered, '{__name__=~"foo|bar"}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- selector with no series in the time range: empty result either way';

SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo', min_time = 2000, max_time = 3000, return_columns = 'id_timestamp_value');
SELECT count() FROM timeSeriesSelector(ts_clustered, 'no_such_metric', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value');

SELECT '-- full PromQL evaluations over whole-metric and partial selectors';

SELECT * FROM prometheusQuery(ts_clustered, 'sum(foo)', time = 250) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_clustered, 'sum by (env) (foo)', start_time = 100, end_time = 300, step = 100) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_clustered, 'foo{env="dev"} or bar', start_time = 100, end_time = 300, step = 100) ORDER BY ALL;

SELECT '-- the id set stays in the row-level filter: series of another metric are never returned';

-- `foo` and `bar` have different first id components, so this holds by the range too; the check
-- documents that the kept `id IN <set>` condition is what guarantees it on any layout.
SELECT count() FROM timeSeriesSelector(ts_clustered, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')
WHERE id IN (SELECT id FROM timeSeriesSelector(ts_clustered, 'bar', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value'));

SELECT '-- single-component id layout: no metric clustering, no id range, same results';

CREATE TABLE ts_plain ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id UUID);

INSERT INTO ts_plain (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.)]);

SELECT timestamp, value FROM timeSeriesSelector(ts_plain, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_plain, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- custom id generator: no structural guarantee, no id range, same results';

CREATE TABLE ts_custom_gen ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS (id Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(tags), reinterpretAsUUID(sipHash128(metric_name, tags))));

INSERT INTO ts_custom_gen (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.)]);

SELECT timestamp, value FROM timeSeriesSelector(ts_custom_gen, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_custom_gen, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- a series written with another id generator has an id outside the range: the probe detects it and falls back';

CREATE TABLE ts_foreign_id ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id Tuple(UInt64, UUID));

-- A series written with another id generator (e.g. before the inner tables were altered): the first component of its id
-- isn't the hash of the metric name, so the id lies outside the id range of the metric `foo`.
-- The table name is qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_foreign_id) (id, metric_name, tags) VALUES
    (tuple(1, toUUID('00000000-0000-0000-0000-000000000001')), 'foo', map('__name__', 'foo', 'env', 'old'));
INSERT INTO FUNCTION timeSeriesTimeRanges({CLICKHOUSE_DATABASE:Identifier}.ts_foreign_id) (id, min_time, max_time) VALUES
    (tuple(1, toUUID('00000000-0000-0000-0000-000000000001')), toDateTime64(100, 3), toDateTime64(100, 3));
INSERT INTO FUNCTION timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_foreign_id) (id, timestamp, value) VALUES
    (tuple(1, toUUID('00000000-0000-0000-0000-000000000001')), toDateTime64(100, 3), 1.);

-- A series written through the table gets a canonical (metric-clustered) id.
INSERT INTO ts_foreign_id (metric_name, tags, samples) VALUES
    ('foo', map('env', 'new'), [(toDateTime64(200, 3), 2.)]);

-- Both series must be returned.
SELECT timestamp, value FROM timeSeriesSelector(ts_foreign_id, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_foreign_id, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- Tuple(UInt64, UInt64) id layout: the range is emitted with the max-UInt64 literal';

CREATE TABLE ts_u64 ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id Tuple(UInt64, UInt64));

INSERT INTO ts_u64 (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(150, 3), 10.)]);

SELECT timestamp, value FROM timeSeriesSelector(ts_u64, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value') ORDER BY value, timestamp;

SELECT plan LIKE '%18446744073709551615%' AS has_id_range
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_u64, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value')));

SELECT '-- the index-only range still drops the part that holds another metric';

-- Two parts, one metric each: `max_bytes_to_merge_at_max_space_in_pool = 1` keeps them apart.
-- `foo` has two series, so its id set holds two values and
-- `use_index_for_in_with_subqueries_max_values = 1` excludes it from index analysis: the range is
-- then the only condition that can drop the `bar` part, which `id_set_not_in_index_analysis`
-- asserts rather than assumes.
CREATE TABLE ts_prune ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id Tuple(UInt64, UUID))
SAMPLES INNER ENGINE = MergeTree ORDER BY (id, timestamp)
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts_prune (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(100, 3), 2.)]);
INSERT INTO ts_prune (metric_name, tags, samples) VALUES
    ('bar', map('env', 'prod'), [(toDateTime64(100, 3), 4.)]);

SELECT sum(value), count() FROM timeSeriesSelector(ts_prune, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value');

SELECT
    countIf(explain LIKE '%Parts: 1/2%') > 0 AS prunes_the_other_metrics_part,
    countIf(explain ILIKE '%Condition:%' AND explain ILIKE '%element set%') = 0 AS id_set_not_in_index_analysis
FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_prune, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value'));

DROP TABLE ts_prune;
DROP TABLE ts_u64;
DROP TABLE ts_foreign_id;
DROP TABLE ts_custom_gen;
DROP TABLE ts_plain;
DROP TABLE ts_clustered;
