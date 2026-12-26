-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The `ttl_seconds` setting sets the retention of both the inner `samples` table and the inner `tags` table.
-- The normalization of definitions with `ttl_seconds` is covered by `gtest_normalize_time_series_definition.cpp`.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS ttl_seconds = 2592000,
         samples_partition_by = 'toDate(toDateTime64(bucket, 0, \'UTC\') - 1)',
         tags_partition_by = 'toDate(toDateTime64(bucket, 0, \'UTC\') - 1)',
         recent_samples_ttl_seconds = 0;

SELECT '-- generated TTL and ttl_only_drop_parts on samples and tags';
SELECT splitByChar('.', name)[3] AS target,
       extract(engine_full, 'TTL (.*) SETTINGS') AS ttl,
       extract(engine_full, 'ttl_only_drop_parts = (\\d+)') AS drop_parts
FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner\_id.%' AND target IN ('samples', 'tags')
ORDER BY target;

SELECT '-- ttl_seconds cannot be altered after CREATE and requires version >= 13';
ALTER TABLE ts MODIFY SETTING ttl_seconds = 3600; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE ts RESET SETTING ttl_seconds; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE ts_old ENGINE = TimeSeries SETTINGS version = 12, ttl_seconds = 3600; -- { serverError INVALID_SETTING_VALUE }

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('old_only', {'job': 'test'}, [(now64(3) - INTERVAL 60 DAY, 1.0)]),
    ('long_lived', {'job': 'test'}, [(now64(3) - INTERVAL 60 DAY, 10.0), (now64(3) - INTERVAL 5 DAY, 20.0)]),
    ('recent_only', {'job': 'test'}, [(now64(3) - INTERVAL 1 MINUTE, 30.0)]);

OPTIMIZE TABLE ts FINAL;

SELECT '-- expired parts of both samples and tags are dropped';
SELECT splitByChar('.', table)[3] AS target, count()
FROM system.parts
WHERE database = currentDatabase() AND table LIKE '.inner\_id.%' AND active AND rows > 0 AND target IN ('samples', 'tags')
GROUP BY target
ORDER BY target;

SELECT '-- expired series and expired tags buckets are gone';
SELECT metric_name, count()
FROM (SELECT metric_name, bucket FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) GROUP BY metric_name, bucket)
GROUP BY metric_name
ORDER BY metric_name;

SELECT metric_name, arrayMap(x -> x.2, samples)
FROM ts FINAL
ORDER BY metric_name;

SELECT '-- PromQL sees live buckets and returns nothing in expired windows';
SELECT tags, value FROM prometheusQuery(ts, 'last_over_time({__name__=~".+"}[10d])', now()) ORDER BY ALL;
SELECT count() FROM prometheusQuery(ts, 'last_over_time({__name__=~".+"}[1d])', now() - INTERVAL 60 DAY + INTERVAL 1 MINUTE);

DROP TABLE ts;

SELECT '-- UInt32 timestamps';
CREATE TABLE ts (samples Array(Tuple(UInt32, Float64))) ENGINE = TimeSeries
SETTINGS ttl_seconds = 2592000,
         samples_partition_by = 'toDate(toDateTime64(bucket, 0, \'UTC\') - 1)',
         tags_partition_by = 'toDate(toDateTime64(bucket, 0, \'UTC\') - 1)',
         recent_samples_ttl_seconds = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('old_u32', {'job': 'test'}, [(toUInt32(now() - INTERVAL 60 DAY), 1.0)]),
    ('new_u32', {'job': 'test'}, [(toUInt32(now() - INTERVAL 1 MINUTE), 2.0)]);

OPTIMIZE TABLE ts FINAL;

SELECT metric_name, arrayMap(x -> x.2, samples) FROM ts FINAL ORDER BY metric_name;
SELECT metric_name FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) GROUP BY metric_name ORDER BY metric_name;

DROP TABLE ts;

SELECT '-- 100-year retention on version 13 keeps live samples and tags';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS version = 13, ttl_seconds = 3153600000, recent_samples_ttl_seconds = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES ('live', {'job': 'test'}, [(now64(3), 1.0)]);

OPTIMIZE TABLE ts FINAL;

SELECT (SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)),
       (SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts));

DROP TABLE ts;

SELECT '-- 100-year retention on default version keeps live samples and tags';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS ttl_seconds = 3153600000, recent_samples_ttl_seconds = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES ('live', {'job': 'test'}, [(now64(3), 1.0)]);

OPTIMIZE TABLE ts FINAL;

SELECT (SELECT count() FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)),
       (SELECT count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts));

DROP TABLE ts;
