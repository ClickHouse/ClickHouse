-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: each replica returns the rows of `timeSeriesSamples` again, see https://github.com/ClickHouse/ClickHouse/issues/118130.

-- The inner tables are written without `optimize_on_insert` unless it is set explicitly: the rows of a series sent twice
-- in one insert stay separate rows (like the rows written by different inserts) until a merge, and the samples are the same.

SET allow_experimental_time_series_table = 1;
SET optimize_on_insert = DEFAULT;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('up', {'job': 'api'}, [(toDateTime64(1000, 3), 1.), (toDateTime64(1015, 3), 2.)]),
    ('up', {'job': 'web'}, [(toDateTime64(1000, 3), 3.)]),
    ('up', {'job': 'api'}, [(toDateTime64(1030, 3), 4.), (toDateTime64(1015, 3), 2.)]);

SELECT 'rows', count(), uniqExact(id, bucket) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);
SELECT 'tags', count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts);

-- Each row has its samples sorted and deduplicated by the sink, a sample sent twice is seen once per row.
SELECT 'samples', t.tags['job'], arraySort(groupArray(tuple(toUnixTimestamp(s.1), s.2)))
FROM (SELECT id, arrayJoin(samples) AS s FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) AS d
INNER JOIN timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) AS t USING (id)
GROUP BY t.tags['job'] ORDER BY ALL;

-- Queries see the same samples as when the rows are combined on insert.
SELECT 'query', tags['job'], arrayMap(x -> (toUnixTimestamp(x.1), x.2), samples)
FROM prometheusQuery({CLICKHOUSE_DATABASE:Identifier}.ts, 'up', start_time = 1000, end_time = 1030, step = 15) ORDER BY ALL;
SELECT 'query', tags['job'], arrayMap(x -> (toUnixTimestamp(x.1), x.2), samples)
FROM prometheusQuery({CLICKHOUSE_DATABASE:Identifier}.ts, 'count_over_time(up[1m])', start_time = 1030, end_time = 1030, step = 15) ORDER BY ALL;

DROP TABLE ts;
