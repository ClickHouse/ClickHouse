-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The functions returning the tags of time series return them as `Map(String, String)`,
-- the same way the `tags` column of a `TimeSeries` table does.

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;

SELECT 'timeSeriesGroupToTags:';
SELECT toTypeName(tags), tags, tags['env'], tags['unknown'], mapKeys(tags), timeSeriesTagsToGroup(tags) = group
FROM
(
    SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests') AS group,
           timeSeriesGroupToTags(group) AS tags
);
SELECT toTypeName(tags), tags FROM (SELECT timeSeriesGroupToTags(timeSeriesTagsToGroup([])) AS tags);

SELECT 'timeSeriesIdToTags:';
SELECT toTypeName(timeSeriesIdToTags(id) AS tags), tags, tags['row']
FROM
(
    SELECT number AS n,
           timeSeriesStoreTags(number + 1000, [('region', 'eu')], '__name__', 'http_requests', 'row', toString(number)) AS id
    FROM numbers(2)
)
ORDER BY n;

DROP TABLE IF EXISTS ts;

CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('http_requests', {'job': 'api', 'instance': 'host1'}, [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2)]),
    ('http_requests', {'job': 'db', 'instance': 'host2'}, [(toDateTime64(100, 3), 3), (toDateTime64(110, 3), 4)]);

SELECT 'prometheusQuery, instant vector:';
SELECT toTypeName(tags), tags, tags['job'], value FROM prometheusQuery(ts, 'http_requests', time = 110) ORDER BY tags;
SELECT toTypeName(tags), tags, value FROM prometheusQuery(ts, 'sum by (job) (http_requests)', time = 110) ORDER BY tags;

SELECT 'prometheusQuery, no tags:';
SELECT toTypeName(tags), tags, value FROM prometheusQuery(ts, 'sum(http_requests)', time = 110);
SELECT toTypeName(tags), tags, value FROM prometheusQuery(ts, 'vector(7)', time = 110);

SELECT 'prometheusQuery, range vector:';
SELECT toTypeName(tags), tags, tags['instance'], arrayMap(x -> x.2, samples) FROM prometheusQuery(ts, 'http_requests[1m]', time = 110) ORDER BY tags;

SELECT 'prometheusQueryRange:';
SELECT toTypeName(tags), tags, arrayMap(x -> x.2, samples) FROM prometheusQuery(ts, 'http_requests', start_time = 100, end_time = 110, step = 10) ORDER BY tags;
SELECT toTypeName(tags), tags, arrayMap(x -> x.2, samples) FROM prometheusQuery(ts, 'vector(7)', start_time = 100, end_time = 110, step = 10);

SELECT 'filter by tags:';
SELECT value FROM prometheusQuery(ts, 'http_requests', time = 110) WHERE tags['job'] = 'db';
SELECT value FROM prometheusQuery(ts, 'http_requests', time = 110) WHERE tags = map('__name__', 'http_requests', 'instance', 'host1', 'job', 'api');

DROP TABLE ts;
