-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: without a local plan, the plan of a parallel replicas read does not show the filters of the replicas.

-- A selector filters the recent samples table by one PREWHERE condition, `NOT (id NOT IN (...) OR max_time < ... OR min_time > ...)`:
-- conditions joined with AND would be separate read steps. The conditions on `bucket` are for the index only.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

-- The test runner sets `optimize_move_to_prewhere`, and the selector keeps its conditions in WHERE if a user has set it.
SET optimize_move_to_prewhere = DEFAULT;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_v12;
DROP TABLE IF EXISTS ts_uint32;
DROP VIEW IF EXISTS source;

-- The TTL of 70 years keeps the samples of 2023 in the recent samples tables until 2093, after the latest clock of the "clock offset" CI job (2080).
-- The buckets end at multiples of 300 seconds, e.g. at 1700000100.
-- Every row is a granule of its own in the first two tables, so too narrow conditions on `bucket` can skip rows of the result.
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 2207520000, recent_samples_bucket_step_seconds = 300, recent_samples_index_granularity = 1;

-- In version 12 a bucket includes its start instead of its end, and the time ranges table is joined to the tags table.
CREATE TABLE ts_v12 ENGINE = TimeSeries
SETTINGS version = 12, recent_samples_ttl_seconds = 2207520000, recent_samples_bucket_step_seconds = 300, recent_samples_index_granularity = 1
TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(metric_name, tags));

CREATE VIEW source AS SELECT * FROM values(
    'metric_name String, tags Map(String, String), samples Array(Tuple(DateTime64(3), Float64)), histograms Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))',
    ('m', map('env', 'prod'), [(1699999500, 1), (1699999800, 2), (1699999800.001, 3), (1699999950, 4), (1700000100, 5), (1700000100.001, 6)], [(1699999800, 1, 1, [(0, 1)]), (1699999950, 2, 2, [(0, 2)])]),
    ('m', map('env', 'dev'), [(1699999650, 11), (1700000090, 12)], [(1700000090, 3, 3, [(0, 3)])]),
    ('other', map('env', 'prod'), [(1699999950, 21), (1700000100, 22)], []));

INSERT INTO ts (metric_name, tags, samples, histograms) SELECT * FROM source;
INSERT INTO ts_v12 (metric_name, tags, samples, histograms) SELECT * FROM source;

SELECT '-- one condition without `bucket`, the primary key is used with `id` and `bucket`';
SELECT
    countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples,
    countIf(explain ILIKE '%Prewhere filter column:%id NOT IN%max_time < %min_time > %' AND explain NOT ILIKE '% AND %' AND explain NOT ILIKE '%bucket%') AS one_condition,
    countIf(explain ILIKE '%Condition:%(id in %' AND explain ILIKE '%(bucket in %') AS key_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts, 'm', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')
);

SELECT
    countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples,
    countIf(explain ILIKE '%Prewhere filter column:%id NOT IN%max_time < %min_time > %' AND explain NOT ILIKE '% AND %' AND explain NOT ILIKE '%bucket%') AS one_condition,
    countIf(explain ILIKE '%Condition:%(id in %' AND explain ILIKE '%(bucket in %') AS key_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')
);

SELECT
    countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples,
    countIf(explain ILIKE '%Prewhere filter column:%id NOT IN%max_time < %' AND explain NOT ILIKE '%min_time > %' AND explain NOT ILIKE '% AND %' AND explain NOT ILIKE '%bucket%') AS one_condition,
    countIf(explain ILIKE '%Condition:%(id in %' AND explain ILIKE '%(bucket in %') AS key_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts, 'm', min_time = 1699999800, return_columns = 'id_samples')
);

SELECT
    countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples,
    countIf(explain ILIKE '%Prewhere filter column:%id NOT IN%max_time < %' AND explain NOT ILIKE '%min_time > %' AND explain NOT ILIKE '% AND %' AND explain NOT ILIKE '%bucket%') AS one_condition,
    countIf(explain ILIKE '%Condition:%(id in %' AND explain ILIKE '%(bucket in %') AS key_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999800, return_columns = 'id_samples')
);

SELECT '-- no such condition if `optimize_move_to_prewhere` is set, and for the samples table';
SELECT count() FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts, 'm', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')
    SETTINGS optimize_move_to_prewhere = 1
) WHERE explain ILIKE '%Prewhere filter column:%NOT IN%';

SELECT count() FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts, 'm', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')
    SETTINGS optimize_move_to_prewhere = 0
) WHERE explain ILIKE '%Prewhere filter column:%NOT IN%';

SELECT count() FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts, 'm', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')
    SETTINGS time_series_prefer_recent_samples_table = 0
) WHERE explain ILIKE '%Prewhere filter column:%NOT IN%';

SELECT '-- the same samples as in the samples table';
SELECT 'ts, whole bucket', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999800.001, max_time = 1700000100, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999800.001, max_time = 1700000100, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, samples at both bounds', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, inside one bucket', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1699999900, max_time = 1700000000, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1699999900, max_time = 1700000000, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, several buckets', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1699999500, max_time = 1700000100.001, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1699999500, max_time = 1700000100.001, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, only min_time', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999950, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999950, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, no samples in the range', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1700001000, max_time = 1700002000, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'm', min_time = 1700001000, max_time = 1700002000, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, no time series', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'unknown', min_time = 1699999500, max_time = 1700000200, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts, 'unknown', min_time = 1699999500, max_time = 1700000200, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);

SELECT 'ts_v12, whole bucket', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999800.001, max_time = 1700000100, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999800.001, max_time = 1700000100, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, samples at both bounds', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999800, max_time = 1700000100, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, inside one bucket', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999900, max_time = 1700000000, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999900, max_time = 1700000000, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, several buckets', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999500, max_time = 1700000100.001, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1699999500, max_time = 1700000100.001, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, only min_time', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999950, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999950, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, no samples in the range', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1700001000, max_time = 1700002000, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'm', min_time = 1700001000, max_time = 1700002000, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, no time series', (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'unknown', min_time = 1699999500, max_time = 1700000200, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_v12, 'unknown', min_time = 1699999500, max_time = 1700000200, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);

SELECT '-- the row of the bucket matches the range by min_time and max_time, but has no samples in it';
SELECT count() FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1700000000, max_time = 1700000050, return_columns = 'id_samples');
SELECT count() FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1700000000, max_time = 1700000050, return_columns = 'id_samples');

SELECT '-- histograms';
SELECT 'ts, histograms', (SELECT arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_histograms')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_histograms') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts, samples_and_histograms', (SELECT (arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))), arraySort(groupArrayArray(arrayMap(s -> s.2, samples)))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_samples_histograms')) AS recent,
    recent = (SELECT (arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))), arraySort(groupArrayArray(arrayMap(s -> s.2, samples)))) FROM timeSeriesSelector(ts, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_samples_histograms') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, histograms', (SELECT arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_histograms')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_histograms') SETTINGS time_series_prefer_recent_samples_table = 0);
SELECT 'ts_v12, samples_and_histograms', (SELECT (arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))), arraySort(groupArrayArray(arrayMap(s -> s.2, samples)))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_samples_histograms')) AS recent,
    recent = (SELECT (arraySort(groupArrayArray(arrayMap(h -> h.count_int, histograms))), arraySort(groupArrayArray(arrayMap(s -> s.2, samples)))) FROM timeSeriesSelector(ts_v12, 'm{env="prod"}', min_time = 1699999900, max_time = 1700000100, return_columns = 'id_samples_histograms') SETTINGS time_series_prefer_recent_samples_table = 0);

-- A range without min_time is in the TTL only if the TTL covers the minimum of the timestamp type.
CREATE TABLE ts_uint32 (samples Array(Tuple(UInt32, Float64))) ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 4000000000, recent_samples_bucket_step_seconds = 300;
INSERT INTO ts_uint32 (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(600, 1), (900, 2), (901, 3)]), ('other', map('env', 'prod'), [(600, 21)]);

SELECT '-- without min_time, and without both bounds';
SELECT
    countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples,
    countIf(explain ILIKE '%Prewhere filter column:%id NOT IN%min_time > %' AND explain NOT ILIKE '%max_time < %' AND explain NOT ILIKE '% AND %' AND explain NOT ILIKE '%bucket%') AS one_condition,
    countIf(explain ILIKE '%Condition:%(id in %' AND explain ILIKE '%(bucket in %') AS key_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts_uint32, 'm', max_time = 900, return_columns = 'id_samples')
);
SELECT (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_uint32, 'm', max_time = 900, return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_uint32, 'm', max_time = 900, return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);

SELECT countIf(explain ILIKE '%recentsamples%') AS reads_recent_samples, countIf(explain ILIKE '%Prewhere filter column:%NOT IN%') AS one_condition
FROM (
    EXPLAIN actions = 1, indexes = 1
    SELECT * FROM timeSeriesSelector(ts_uint32, 'm', return_columns = 'id_samples')
);
SELECT (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_uint32, 'm', return_columns = 'id_samples')) AS recent,
    recent = (SELECT arraySort(groupArrayArray(arrayMap(s -> s.2, samples))) FROM timeSeriesSelector(ts_uint32, 'm', return_columns = 'id_samples') SETTINGS time_series_prefer_recent_samples_table = 0);

DROP TABLE ts;
DROP TABLE ts_v12;
DROP TABLE ts_uint32;
DROP VIEW source;
