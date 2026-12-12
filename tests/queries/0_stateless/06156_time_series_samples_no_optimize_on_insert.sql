-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: the replicas execute the `timeSeriesSamples` table function without coordinating
-- with the initiator, so every row is returned once per replica, see https://github.com/ClickHouse/ClickHouse/issues/118130.

-- The samples tables of a table with buckets of samples are written without `optimize_on_insert`: the rows of a series sent twice
-- in one insert stay separate rows (like the rows written by different inserts) until a merge, and the samples are the same.

SET allow_experimental_time_series_table = 1;
SET optimize_on_insert = 1;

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
FROM prometheusQueryRange({CLICKHOUSE_DATABASE:Identifier}.ts, 'up', 1000, 1030, 15) ORDER BY ALL;
SELECT 'query', tags['job'], arrayMap(x -> (toUnixTimestamp(x.1), x.2), samples)
FROM prometheusQueryRange({CLICKHOUSE_DATABASE:Identifier}.ts, 'count_over_time(up[1m])', 1030, 1030, 15) ORDER BY ALL;

DROP TABLE ts;
