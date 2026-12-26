-- The settings `samples_partition_by`, `samples_index_granularity`, `samples_index_granularity_bytes` and their `recent_samples_*`
-- counterparts define the partition key and the index granularity of the inner samples tables.

-- Disable force_primary_key_reverse_order: Test checks SHOW CREATE output of the inner tables
SET force_primary_key_reverse_order = 0;

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_v15;
DROP TABLE IF EXISTS ts_v16;

SELECT '-- the defaults: one partition per month for the samples table, 5-hour partitions for the recent samples table';

CREATE TABLE ts ENGINE = TimeSeries;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS inner_table, engine_full
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.%samples.%' ORDER BY inner_table;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map(), [(toDateTime64('2026-01-15 10:00:00', 3), 1.), (toDateTime64('2026-02-15 10:00:00', 3), 2.), (toDateTime64('2026-02-20 10:00:00', 3), 3.)]);
SELECT partition, sum(rows) AS rows
FROM system.parts WHERE database = currentDatabase() AND table LIKE '.inner\_id.samples.%' AND active
GROUP BY partition ORDER BY partition;
DROP TABLE ts;

SELECT '-- the settings define the partition keys and the index granularity';

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_partition_by = 'toStartOfWeek(bucket)', samples_index_granularity = 1024, samples_index_granularity_bytes = 4194304,
         recent_samples_partition_by = 'toStartOfHour(bucket)', recent_samples_index_granularity = 8192, recent_samples_index_granularity_bytes = 65536;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS inner_table, engine_full
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.%samples.%' ORDER BY inner_table;
DROP TABLE ts;

SELECT '-- the settings override the engine declaration, the declared values are kept if the settings are not set';

CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_partition_by = 'toStartOfWeek(bucket)', recent_samples_index_granularity_bytes = 131072
SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY toDate(bucket) SETTINGS index_granularity_bytes = 2097152
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree PARTITION BY toDate(bucket) SETTINGS index_granularity_bytes = 2097152;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS inner_table, engine_full
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.%samples.%' ORDER BY inner_table;
DROP TABLE ts;

SELECT '-- the samples tables require an engine of the AggregatingMergeTree family';

CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0 SAMPLES INNER ENGINE = Memory; -- { serverError INCORRECT_QUERY }
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0 SAMPLES INNER ENGINE = MergeTree ORDER BY (id, bucket); -- { serverError INCORRECT_QUERY }
CREATE TABLE ts ENGINE = TimeSeries RECENT SAMPLES INNER ENGINE = ReplacingMergeTree ORDER BY (id, bucket); -- { serverError INCORRECT_QUERY }

SELECT '-- v16+ inner MergeTree defaults can be overridden with INNER SETTINGS and follow version on CREATE AS';

CREATE TABLE ts ENGINE = TimeSeries
SAMPLES INNER SETTINGS merge_selector_base = 5, use_primary_key_cache = 0
RECENT SAMPLES INNER SETTINGS prewarm_primary_key_cache = 0, min_partition_age_to_force_merge_seconds = 0
TAGS INNER SETTINGS prewarm_mark_cache = 0, min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1;
CREATE TABLE ts_v15 AS ts SETTINGS version = 15;
CREATE TABLE ts_v16 AS ts_v15;

SELECT outer.name, splitByChar('.', inner.name)[3] AS inner_table, extract(inner.engine_full, 'SETTINGS (.*)$')
FROM system.tables AS inner
JOIN system.tables AS outer ON outer.database = inner.database AND splitByChar('.', inner.name)[4] = toString(outer.uuid)
WHERE inner.database = currentDatabase() AND outer.name IN ('ts', 'ts_v15', 'ts_v16') AND inner.name LIKE '.inner\_id.%' AND inner.name NOT LIKE '.inner\_id.metricfamilies.%'
ORDER BY outer.name, inner_table;

DROP TABLE ts_v16;
DROP TABLE ts_v15;
DROP TABLE ts;
