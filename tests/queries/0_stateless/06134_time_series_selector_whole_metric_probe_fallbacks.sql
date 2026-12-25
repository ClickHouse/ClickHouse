-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` (and every PromQL selector evaluated through it) filters the samples table with
-- `id IN <tags subquery>`. For a table storing one sample per row, when the selector matches the WHOLE
-- metric the generated WHERE additionally carries the primary-key range of the metric
-- (`indexHint(id >= tuple(hash(metric_name), min) AND id <= tuple(hash(metric_name), max))`), so that index
-- analysis works on a continuous range instead of running a generic exclusion search with the whole id set.
-- Expected behaviour: the doc comment of `tryMakeWholeMetricIDRangeConditions`
-- (src/Storages/StorageTimeSeriesSelector.cpp) -- the range is emitted only when
--   1. the matchers select exactly one metric,
--   2. the samples table stores `id` physically with exactly the type the range is made for
--      (the type of the tags table's `id`), and
--   3. a probe on the tags table finds no time-eligible series of the metric that fails the matchers
--      other than the one on `__name__`.
-- Each case below takes one of these decisions the other way; the cases differ only in the selector or in
-- the table, never in what the selector must return. `has_id_range` looks for the max-UUID literal of the
-- range in the plan of `EXPLAIN indexes = 1`, that is, in what primary-key index analysis received, as
-- 04836_time_series_v10_selector_whole_metric_pk_range does; the last case uses `has_range_hint` instead,
-- see there. `keeps_id_set` asserts the invariant that makes the decision advisory: the `id IN <set>`
-- condition stays in the WHERE either way, so the rows returned are the same whether the range is emitted.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_probe_metrics;
DROP TABLE IF EXISTS ts_probe_samples_id_type;
DROP TABLE IF EXISTS ts_probe_samples_id_control;

-- The metric-clustered layout: id = tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))),
-- so all series of one metric occupy one continuous primary-key range of the samples table.
CREATE TABLE ts_probe_metrics ENGINE = TimeSeries SETTINGS version = 10 TAGS INNER COLUMNS (id Tuple(UInt64, UUID));

INSERT INTO ts_probe_metrics (metric_name, tags, samples) VALUES
    ('alpha', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('alpha', map('env', 'dev'), [(toDateTime64(100, 3), 2.)]),
    ('beta', map('env', 'prod'), [(toDateTime64(100, 3), 3.)]);

SELECT '-- two metrics in one selector: no single metric range, so no range condition';

-- A regex of two alternatives on `__name__` selects both metrics: every series of both is returned.
SELECT value FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha|beta"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') ORDER BY value;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range, plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan
      FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha|beta"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

SELECT '-- the metric selected by a regex of one alternative: the range is emitted';

-- A PromQL regex matcher is fully anchored, so `=~"alpha"` selects the metric `alpha` and nothing else.
SELECT value FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') ORDER BY value;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range, plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan
      FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

SELECT '-- a second matcher on __name__ that no series of the metric fails: the range is still emitted';

-- `__name__!="beta"` is neither the equality nor the regex that selects the metric, so it is one of the
-- "other matchers" the probe looks for a counterexample to. No series of `alpha` is named `beta`,
-- so the selector still matches the whole metric.
SELECT value FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha", __name__!="beta"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') ORDER BY value;

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range, plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan
      FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha", __name__!="beta"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

SELECT '-- a second matcher on __name__ that every series of the metric fails: the probe falls back';

-- Every series of `alpha` fails `__name__!="alpha"`: the selector selects none of them, the probe finds
-- the contradiction and the range is not emitted.
SELECT count() FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha", __name__!="alpha"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value');

SELECT plan LIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%' AS has_id_range, plan LIKE '%IN subquery%' AS keeps_id_set
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan
      FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_probe_metrics, '{__name__=~"alpha", __name__!="alpha"}', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

SELECT '-- samples `id` of an equal but differently named type: no range condition, same rows';

-- Two tables that differ ONLY in the declared type of the samples `id` column: `SimpleAggregateFunction(any, T)`
-- compares equal to `T`, so the engine accepts the declaration, but it is a different data type, so the samples
-- table does not store `id` with exactly the type of the tags table's `id` that the range is made for. Same inner
-- engines, same two series of one metric, same whole-metric selector: the control shows the asserted observable
-- when the type guard passes. `has_range_hint` looks for the `indexHint()` wrapper of the range conditions in the
-- plan rows of the main query, that is, up to the read of the samples table (the set subquery reading the time
-- ranges table has an `indexHint()` of its own), and not for the literal, because neither table is ordered by `id`
-- (`SimpleAggregateFunction` cannot be part of a sorting key), so a range on `id` would not reach primary-key
-- analysis even where it is emitted.
CREATE TABLE ts_probe_samples_id_control ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS (id Tuple(UInt64, UUID))
SAMPLES INNER COLUMNS (id Tuple(UInt64, UUID)) SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp
TIME RANGES INNER COLUMNS (id Tuple(UInt64, UUID))
RECENT SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp;

CREATE TABLE ts_probe_samples_id_type ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS (id Tuple(UInt64, UUID))
SAMPLES INNER COLUMNS (id SimpleAggregateFunction(any, Tuple(UInt64, UUID))) SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp
TIME RANGES INNER COLUMNS (id Tuple(UInt64, UUID))
RECENT SAMPLES INNER ENGINE = MergeTree ORDER BY timestamp;

INSERT INTO ts_probe_samples_id_control (metric_name, tags, samples) VALUES
    ('gamma', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]), ('gamma', map('env', 'dev'), [(toDateTime64(100, 3), 2.)]);
INSERT INTO ts_probe_samples_id_type (metric_name, tags, samples) VALUES
    ('gamma', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]), ('gamma', map('env', 'dev'), [(toDateTime64(100, 3), 2.)]);

SELECT value FROM timeSeriesSelector(ts_probe_samples_id_control, 'gamma', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') ORDER BY value;
SELECT value FROM timeSeriesSelector(ts_probe_samples_id_type, 'gamma', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value') ORDER BY value;

-- the control: the samples `id` has exactly the type of the tags `id`, so the range conditions are emitted
SELECT arrayExists(x -> x LIKE '%indexHint()%', arraySlice(rows, 1, idx)) AS has_range_hint, arrayExists(x -> x LIKE '%IN subquery%', rows) AS keeps_id_set
FROM (SELECT groupArray(explain) AS rows, arrayFirstIndex(x -> x LIKE '%inner_id.samples%', rows) AS idx
      FROM (EXPLAIN SELECT count() FROM timeSeriesSelector(ts_probe_samples_id_control, 'gamma', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

-- the equal but differently named samples `id` type: no range conditions
SELECT arrayExists(x -> x LIKE '%indexHint()%', arraySlice(rows, 1, idx)) AS has_range_hint, arrayExists(x -> x LIKE '%IN subquery%', rows) AS keeps_id_set
FROM (SELECT groupArray(explain) AS rows, arrayFirstIndex(x -> x LIKE '%inner_id.samples%', rows) AS idx
      FROM (EXPLAIN SELECT count() FROM timeSeriesSelector(ts_probe_samples_id_type, 'gamma', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value')));

DROP TABLE ts_probe_samples_id_type;
DROP TABLE ts_probe_samples_id_control;
DROP TABLE ts_probe_metrics;
