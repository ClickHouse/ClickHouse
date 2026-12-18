-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: every parallel replica reads all rows of the tables behind `timeSeriesTimeRanges`, so each row
-- is returned once per replica until https://github.com/ClickHouse/ClickHouse/pull/119350 is merged.

-- The argument `return_columns` of `timeSeriesSelector` ('tags' by default):
--   'tags' returns `id` and `tags` (a `Map(String, String)` sorted by name, as `timeSeriesTagsToMap` returns) of the time series, one row per time series,
--     without reading the samples; the tags are the same as `timeSeriesIdToTags(id)` gives for the same time series read with 'samples';
--   the other values return the samples: 'samples', 'histograms', 'samples_and_histograms', 'timestamp_and_value'.
-- `store_tags_in_context` (false by default) tells whether the tags of the time series are registered for `timeSeriesIdToTags`.
-- The arguments `database`, `table`, `selector`, `min_time`, `max_time`, `return_columns` and `store_tags_in_context` can be given by name in any order;
--   an absent `min_time` or `max_time` bound is unlimited.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_cols;
DROP TABLE IF EXISTS ts_plain;
DROP TABLE IF EXISTS ts_old;
DROP TABLE IF EXISTS ts_ranges;
DROP TABLE IF EXISTS ts_hist;

-- The tables are of version 12, the latest version whose tags table stores one row per time series
-- (version 13 and later store a row of a time series per time bucket); the version 14 case is tested at the end.
CREATE TABLE ts_cols ENGINE = TimeSeries SETTINGS version = 12, tags_to_columns = {'job': 'job_column', 'instance': 'instance_column'}, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_plain ENGINE = TimeSeries SETTINGS version = 12, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_old ENGINE = TimeSeries SETTINGS version = 10, recent_samples_ttl_seconds = 0;

INSERT INTO ts_cols (metric_name, tags, samples) VALUES
    ('http_requests', {'job': 'crawler', 'instance': 'host1:8080', 'region': 'eu'}, [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)]),
    ('http_requests', {'job': 'crawler', 'instance': 'host2:8080'}, [(toDateTime64(100, 3), 3.), (toDateTime64(4000, 3), 4.)]),
    ('http_requests', {'region': 'us'}, [(toDateTime64(150, 3), 5.)]),
    ('http_errors', {'job': 'api', 'instance': 'host1:8080', 'code': '500'}, [(toDateTime64(4000, 3), 6.)]),
    ('up', {}, [(toDateTime64(100, 3), 1.)]);

INSERT INTO ts_plain (metric_name, tags, samples) VALUES
    ('m', {'b': '2', 'a': '1', 'z': '', 'c': '3'}, [(toDateTime64(100, 3), 1.)]),
    ('m', {'a': '1'}, [(toDateTime64(100, 3), 2.)]),
    ('n', {}, [(toDateTime64(100, 3), 3.)]);

INSERT INTO ts_old (metric_name, tags, samples) VALUES
    ('m', {'a': '1', 'b': '2'}, [(toDateTime64(100, 3), 1.), (toDateTime64(4000, 3), 2.)]),
    ('m', {'a': '3'}, [(toDateTime64(100, 3), 3.)]);

SELECT '-- the returned columns';
DESCRIBE timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'tags');
DESCRIBE timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'tags', store_tags_in_context = false);

SELECT '-- the database, the table and the selector by name';
SELECT count() FROM timeSeriesSelector(table = 'ts_cols', selector = 'up', return_columns = 'tags');
SELECT count() FROM timeSeriesSelector(database = currentDatabase(), table = 'ts_cols', selector = 'http_requests', return_columns = 'tags');
SELECT count() FROM timeSeriesSelector('ts_cols', selector = 'http_requests', min_time = 0, max_time = 5000, return_columns = 'tags');
SELECT count() FROM timeSeriesSelector('ts_cols', 'http_requests', database = currentDatabase(), min_time = 0, max_time = 5000, return_columns = 'tags');

SELECT '-- the series with their tags: metric name and tag columns';
SELECT tags FROM timeSeriesSelector(ts_cols, '{__name__=~"http_.*"}', min_time = 0, max_time = 5000, return_columns = 'tags') ORDER BY tags;

SELECT '-- the tags are sorted, a tag with an empty value is dropped, no tag columns';
SELECT tags FROM timeSeriesSelector(ts_plain, '{__name__=~".+"}', min_time = 0, max_time = 5000, return_columns = 'tags') ORDER BY tags;

SELECT '-- the id has the type of the id of the tags table, the same as with the samples';
SELECT toTypeName(id) = (SELECT toTypeName(id) FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000, return_columns = 'samples') LIMIT 1)
FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000, return_columns = 'tags');

-- The tags of 'tags' must equal timeSeriesIdToTags(id) of the same time series read with 'samples'.
-- Each query below prints the number of time series returned by 'tags' and by 'samples', how many of them are returned by both
-- but have different tags, and how many are returned by 'samples' but not by 'tags'.
SELECT '-- tags vs timeSeriesIdToTags: metric name matchers and tag columns';
SELECT 'ts_cols http_requests [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {job="crawler"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{job="crawler"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{job="crawler"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols http_requests{region=~"e.|us"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests{region=~"e.|us"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests{region=~"e.|us"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {__name__=~".+", __name__!="up", job!="api"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+", __name__!="up", job!="api"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+", __name__!="up", job!="api"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {instance="host1:8080"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{instance="host1:8080"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{instance="host1:8080"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {__name__=~".+", job!="crawler"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+", job!="crawler"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+", job!="crawler"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {__name__=~"http_.*", job=~"cr.*|api"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{__name__=~"http_.*", job=~"cr.*|api"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{__name__=~"http_.*", job=~"cr.*|api"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols nothing [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'nothing', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'nothing', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);

SELECT '-- tags vs timeSeriesIdToTags: no tag columns';
SELECT 'ts_plain m [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_plain, 'm', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_plain, 'm', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_plain {__name__=~".+"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_plain, '{__name__=~".+"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_plain, '{__name__=~".+"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_plain m{a="1", c="3"} [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_plain, 'm{a="1", c="3"}', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_plain, 'm{a="1", c="3"}', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);

-- The time range: 'tags' filters the time series by the time range of all their samples (the min and max time), not by their samples,
-- so it can return a time series which has no samples in the range, while 'samples' returns only the time series with samples in the range.
SELECT '-- tags vs timeSeriesIdToTags: time range';
SELECT 'ts_cols http_requests [0, 120]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 120, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 120, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols http_requests [3000, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 3000, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 3000, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols {__name__=~".+"} [3900, 4100]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+"}', min_time = 3900, max_time = 4100, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+"}', min_time = 3900, max_time = 4100, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols http_requests [1000, 3000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 1000, max_time = 3000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 1000, max_time = 3000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_cols http_requests [9000, 9001]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 9000, max_time = 9001, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 9000, max_time = 9001, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_old m [0, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 0, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_old m [3000, 5000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 3000, max_time = 5000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 3000, max_time = 5000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT 'ts_old m [1000, 3000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 1000, max_time = 3000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_old, 'm', min_time = 1000, max_time = 3000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);

SELECT '-- time range: the tags returned';
SELECT tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 3000, max_time = 5000, return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_old, 'm', min_time = 1000, max_time = 3000, return_columns = 'tags') ORDER BY tags;

-- An absent `min_time` or `max_time` bound is unlimited: the tags of every time series matching the selector are returned,
-- and the time range of the samples is unlimited too.
SELECT '-- optional time bounds: an absent bound is unlimited';
SELECT tags FROM timeSeriesSelector(ts_cols, '{__name__=~".+"}', return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_cols, 'http_requests', max_time = 120, return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 3000, return_columns = 'tags') ORDER BY tags;
SELECT (SELECT count() FROM timeSeriesSelector(ts_cols, 'up')) = (SELECT count() FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000));

-- A time series hidden by the time ranges table: it is written directly into the inner tables with a time range far from its samples.
-- The tables are qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
SELECT '-- time ranges table';
CREATE TABLE ts_ranges ENGINE = TimeSeries SETTINGS version = 12 TAGS INNER COLUMNS (id UInt64);
INSERT INTO ts_ranges (metric_name, tags, samples) VALUES ('m', map('host', 'h2'), [(toDateTime64(2000, 3), 3.)]);
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_ranges) (id, metric_name, tags) VALUES (1, 'm', map('__name__', 'm', 'host', 'h1'));
INSERT INTO FUNCTION timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_ranges) (id, samples, bucket, min_time, max_time) VALUES
    (1, [(toDateTime64(1000, 3), 1.), (toDateTime64(1060, 3), 2.)], toDateTime64(0, 3), toDateTime64(1000, 3), toDateTime64(1060, 3));
INSERT INTO FUNCTION timeSeriesTimeRanges({CLICKHOUSE_DATABASE:Identifier}.ts_ranges) (id, min_time, max_time) VALUES (1, toDateTime64(3000, 3), toDateTime64(3000, 3));
SELECT tags FROM timeSeriesSelector(ts_ranges, 'm', min_time = 0, max_time = 2500, return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_ranges, 'm', min_time = 2900, max_time = 3100, return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_ranges, '{host="h1"}', min_time = 0, max_time = 2500, return_columns = 'tags') ORDER BY tags;

SELECT '-- store_tags_in_context = true returns the same samples as the default';
SELECT (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true))
     = (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples'));
SELECT (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_old, 'm', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true))
     = (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_old, 'm', min_time = 0, max_time = 5000, return_columns = 'samples'));

SELECT '-- store_tags_in_context = true by name';
SELECT (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true))
     = (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = true));

SELECT '-- the default does not register the tags';
SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000, return_columns = 'samples'); -- { serverError BAD_ARGUMENTS }

SELECT '-- join tags with samples by id';
SELECT s.tags, arraySum(arrayMap(x -> x.2, p.samples)) AS sum_values
FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'tags') AS s
INNER JOIN (SELECT id, timeSeriesGroupArray(samples) AS samples FROM timeSeriesSelector(ts_cols, 'http_requests', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = false) GROUP BY id) AS p USING (id)
ORDER BY s.tags;

-- A table storing native histograms: 'samples' returns the float samples (the default of `store_tags_in_context` is false),
-- and 'tags' returns the time series with samples of either kind, as the stored time ranges cover both kinds.
SELECT '-- a table storing native histograms';
CREATE TABLE ts_hist ENGINE = TimeSeries SETTINGS version = 12, samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0;
INSERT INTO ts_hist (metric_name, tags, samples) VALUES ('h', map('kind', 'float'), [(toDateTime64(100, 3), 1.)]);
INSERT INTO ts_hist (metric_name, tags, histograms)
SELECT 'h', map('kind', 'histogram'), CAST([(toDateTime64(110, 3), 5, 2.5, [(0, 5)])], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts_hist (metric_name, tags, samples, histograms)
SELECT 'h', map('kind', 'mixed'), [(toDateTime64(100, 3), 7.)], CAST([(toDateTime64(110, 3), 5, 2.5, [(0, 5)])], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
DESCRIBE timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'tags');
DESCRIBE timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'samples', store_tags_in_context = false);
SELECT tags FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'tags') ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_hist, 'h', min_time = 105, max_time = 120, return_columns = 'tags') ORDER BY tags;
SELECT 'ts_hist h [0, 1000]' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'samples_and_histograms', store_tags_in_context = true) GROUP BY id) AS p USING (id);
SELECT (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'samples'))
     = (SELECT arraySort(groupArray((id, samples))) FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'samples', store_tags_in_context = true)),
       (SELECT count() FROM timeSeriesSelector(ts_hist, 'h', min_time = 0, max_time = 1000, return_columns = 'samples', store_tags_in_context = false)),
       (SELECT count() FROM timeSeriesSelector(ts_hist, 'h', min_time = 105, max_time = 120, return_columns = 'samples', store_tags_in_context = false));

SELECT '-- wrong return_columns';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000, return_columns = 'series'); -- { serverError BAD_ARGUMENTS }

SELECT '-- wrong store_tags_in_context';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, max_time = 5000, return_columns = 'samples', store_tags_in_context = 'false'); -- { serverError BAD_ARGUMENTS }

SELECT '-- an argument given both positionally and by name';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', selector = 'down'); -- { serverError BAD_ARGUMENTS }

SELECT '-- an unknown argument by name';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', foo = 1); -- { serverError BAD_ARGUMENTS }

SELECT '-- an argument by name given more than once';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', min_time = 0, min_time = 1); -- { serverError BAD_ARGUMENTS }

SELECT '-- min_time greater than max_time';
SELECT * FROM timeSeriesSelector(ts_cols, 'up', min_time = 10, max_time = 5); -- { serverError BAD_ARGUMENTS }

SELECT '-- too few arguments';
SELECT * FROM timeSeriesSelector(ts_cols); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT '-- the table by name is required';
SELECT * FROM timeSeriesSelector(selector = 'up'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT '-- the selector by name is required';
SELECT * FROM timeSeriesSelector(table = 'ts_cols'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A table of version 14 (the latest version): its tags table stores a row of a time series per time bucket with samples of it,
-- but 'tags' still returns one row per time series.
SELECT '-- a table of version 14 with bucketed tags';
CREATE TABLE ts_bucketed ENGINE = TimeSeries SETTINGS version = 14, recent_samples_ttl_seconds = 0;
INSERT INTO ts_bucketed (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.), (toDateTime64(90000, 3), 2.), (toDateTime64(200000, 3), 3.)]);
SELECT count() FROM timeSeriesTags(ts_bucketed);
SELECT tags FROM timeSeriesSelector(ts_bucketed, 'm', return_columns = 'tags');
SELECT 'ts_bucketed m' AS test, countIf(notEmpty(s_tags)) AS num_tags, countIf(notEmpty(p_tags)) AS num_samples,
    countIf(notEmpty(s_tags) AND notEmpty(p_tags) AND s_tags != p_tags) AS different, countIf(empty(s_tags) AND notEmpty(p_tags)) AS missing_in_tags
FROM (SELECT id, tags AS s_tags FROM timeSeriesSelector(ts_bucketed, 'm', return_columns = 'tags')) AS s
FULL JOIN (SELECT id, timeSeriesIdToTags(id) AS p_tags FROM timeSeriesSelector(ts_bucketed, 'm', min_time = 0, max_time = 300000, return_columns = 'samples', store_tags_in_context = true) GROUP BY id) AS p USING (id);

DROP TABLE ts_cols;
DROP TABLE ts_plain;
DROP TABLE ts_old;
DROP TABLE ts_ranges;
DROP TABLE ts_hist;
DROP TABLE ts_bucketed;