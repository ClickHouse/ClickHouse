SET allow_experimental_time_series_table = 1;
SET enable_parallel_replicas = 0;
SET session_timezone = 'UTC';

-- Keep the physical tag and metric family rows so a missed duplicate remains visible after a merge.
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries
    SETTINGS tags_bucket_step_seconds = 86400, recent_samples_ttl_seconds = 0
    TAGS INNER ENGINE = MergeTree ORDER BY (id, bucket)
    METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family;

-- Warm every other key. Subsequent blocks mix hits and misses across shards.
INSERT INTO ts (metric_name, tags, samples, metric_family, type, help)
SELECT 'm', map('host', toString(number * 2)), [(toDateTime64(1000, 3), 1.)],
       concat('f', toString(number * 2)), 'gauge', 'original'
FROM numbers(512);

-- The second bucket is new even for a known series. Change one quarter of the descriptions.
INSERT INTO ts (metric_name, tags, samples, metric_family, type, help)
SELECT 'm', map('host', toString(number)), [(toDateTime64(1010, 3), 2.), (toDateTime64(87400, 3), 3.)],
       concat('f', toString(number)), 'gauge', if(number % 4 = 0, 'changed', 'original')
FROM numbers(1024);

-- Visit in reverse order and restore the old descriptions. The sample rows must still pass through.
INSERT INTO ts (metric_name, tags, samples, metric_family, type, help)
SELECT 'm', map('host', toString(1023 - number)), [(toDateTime64(87410, 3), 4.)],
       concat('f', toString(1023 - number)), 'gauge', 'original'
FROM numbers(1024);

SELECT toUnixTimestamp(bucket), count(), uniqExact(id)
FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) GROUP BY bucket ORDER BY bucket;
SELECT help, count(), uniqExact(metric_family)
FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) GROUP BY help ORDER BY help;
SELECT sum(length(samples)) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts);

DROP TABLE ts;
