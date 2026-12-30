-- Tags: no-parallel
-- Tag no-parallel: the test runs `SYSTEM DROP TIME SERIES CACHES`.

SET enable_time_series_table = 1;
SET deduplicate_insert = 'disable'; -- a replicated inner table would skip a tags row written again
SET session_timezone = 'UTC';
-- Read the local tags table and query log on the same server that inserted the rows.
SET enable_parallel_replicas = 0;
SET async_insert = 0;
-- Keep each insert in one block even if a profile sets a low strict row or byte limit.
SET max_insert_block_size = 8192, min_insert_block_size_bytes = 0, max_insert_block_size_bytes = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;

DROP TABLE IF EXISTS ts, ts_custom, ts_v16, ts_v17;

-- Plain `MergeTree` keeps duplicate tag writes visible even after merges.
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS version = 17, recent_samples_ttl_seconds = 0, series_id_cache_size_bytes = 1048576
TAGS INNER COLUMNS (id Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))))
TAGS INNER ENGINE = MergeTree PARTITION BY metric_name ORDER BY (bucket, metric_name, id);

INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_01_cold' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86397, 3), 1.)]),
    ('cpu', {'host':'b', 'job':'api'}, [(toDateTime64(86397, 3), 10.)]);

-- A miss between two hits must keep each sample attached to its own identifier.
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_02_mixed' VALUES
    ('cpu', {'host':'b', 'job':'api'}, [(toDateTime64(86398, 3), 11.)]),
    ('mem', {'host':'a', 'job':'api'}, [(toDateTime64(86398, 3), 20.)]),
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86398, 3), 2.)]);

-- Different raw order, same canonical identifier and tag row.
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_03_reordered' VALUES
    ('cpu', {'job':'api', 'host':'b'}, [(toDateTime64(86399, 3), 12.)]);

-- Midnight closes the old bucket. One millisecond later the same series needs a new tag row.
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_04_midnight' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86400, 3), 3.)]);
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_05_new_day' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(fromUnixTimestamp64Milli(86400001), 4.)]);
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_06_warm' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86401, 3), 5.)]);

-- Two samples for two rows is insufficient to assume one sample per row.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('cpu', {'host':'a', 'job':'api'}, []),
    ('cpu', {'host':'b', 'job':'api'}, [(toDateTime64(86395, 3), 8.), (toDateTime64(86396, 3), 9.)]);

-- A hit in the same block must not bypass validation of a malformed row.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86402, 3), 6.)]),
    ('cpu', {'host':'a', '__name__':'mem'}, [(toDateTime64(86402, 3), 7.)]); -- { serverError ILLEGAL_TIME_SERIES_TAGS }

SELECT metric_name, tags['host'], toUnixTimestamp(bucket), count(),
    countIf(id = tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))))
FROM timeSeriesTags(ts) GROUP BY ALL ORDER BY ALL;
SELECT metric_name, tags['host'], arrayMap(s -> s.2, timeSeriesGroupArray(samples))
FROM ts GROUP BY metric_name, tags ORDER BY metric_name, tags['host'];

SYSTEM DROP TIME SERIES CACHES ts;
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_07_clear' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86402, 3), 6.)]);
SELECT count() FROM timeSeriesTags(ts);

-- Failing the tags pipeline must not publish either series as already written.
TRUNCATE TABLE ts;
INSERT INTO ts (metric_name, tags, samples) SETTINGS max_partitions_per_insert_block = 1, throw_on_max_partitions_per_insert_block = 1 VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86403, 3), 7.)]),
    ('mem', {'host':'a', 'job':'api'}, [(toDateTime64(86403, 3), 21.)]); -- { serverError TOO_MANY_PARTS }
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_08_retry' VALUES
    ('cpu', {'host':'a', 'job':'api'}, [(toDateTime64(86403, 3), 7.)]),
    ('mem', {'host':'a', 'job':'api'}, [(toDateTime64(86403, 3), 21.)]);
SELECT metric_name, sum(length(samples)) FROM ts GROUP BY metric_name ORDER BY metric_name;

-- Evict only the committed tag entry. The cached raw identity must not suppress a fresh write.
ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 200;
TRUNCATE TABLE ts;
INSERT INTO ts (metric_name, tags, samples) VALUES ('cpu', {}, [(toDateTime64(1, 3), 1.)]);
INSERT INTO ts (metric_name, tags, samples) VALUES ('mem', {}, [(toDateTime64(2, 3), 2.)]);
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_09_evicted' VALUES ('cpu', {}, [(toDateTime64(3, 3), 3.)]);
SELECT metric_name, count() FROM timeSeriesTags(ts) GROUP BY metric_name ORDER BY metric_name;

-- Replacing just the ID cache preserves the committed tag membership.
ALTER TABLE ts RESET SETTING series_id_cache_size_bytes;
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_10_disabled' VALUES ('cpu', {}, [(toDateTime64(4, 3), 4.)]);
ALTER TABLE ts MODIFY SETTING series_id_cache_size_bytes = 1048576;
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_11_reenabled' VALUES ('cpu', {}, [(toDateTime64(5, 3), 5.)]);
SELECT count() FROM timeSeriesTags(ts) WHERE metric_name = 'cpu';

-- Without tag deduplication, even a repeated raw identity must write its tags.
ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 0;
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_12_no_dedup' VALUES ('cpu', {}, [(toDateTime64(6, 3), 6.)]);
SELECT count() FROM timeSeriesTags(ts) WHERE metric_name = 'cpu';

-- A server supporting only versions through 16 cannot parse the setting, even when set to zero.
CREATE TABLE ts_v16 ENGINE = TimeSeries SETTINGS version = 16, series_id_cache_size_bytes = 0; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_v16 AS ts SETTINGS version = 16;
ALTER TABLE ts_v16 MODIFY SETTING series_id_cache_size_bytes = 0; -- { serverError INVALID_SETTING_VALUE }
ALTER TABLE ts_v16 MODIFY SETTING series_id_cache_size_bytes = 1048576; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_v17 AS ts SETTINGS version = 17;
SELECT name, position(create_table_query, 'series_id_cache_size_bytes = 1048576') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('ts_v16', 'ts_v17') ORDER BY name;

-- A matching tuple type alone does not establish that the generator is canonical.
CREATE TABLE ts_custom ENGINE = TimeSeries
SETTINGS version = 17, recent_samples_ttl_seconds = 0, series_id_cache_size_bytes = 1048576
TAGS INNER COLUMNS (id Tuple(UInt64, UUID) DEFAULT tuple(sipHash64(tags), reinterpretAsUUID(sipHash128(metric_name, tags))));
INSERT INTO ts_custom (metric_name, tags, samples) VALUES ('cpu', {}, [(toDateTime64(10, 3), 1.)]);
INSERT INTO ts_custom (metric_name, tags, samples) SETTINGS log_comment = 'series_id_13_custom' VALUES ('cpu', {}, [(toDateTime64(11, 3), 2.)]);
SELECT countIf(id = tuple(sipHash64(tags), reinterpretAsUUID(sipHash128(metric_name, tags)))) FROM timeSeriesTags(ts_custom);
SELECT sum(length(samples)) FROM ts_custom;

-- Duplicates in one cold block are pending until the tags pipeline commits.
ALTER TABLE ts MODIFY SETTING tags_deduplication_cache_size_bytes = 1048576;
TRUNCATE TABLE ts;
INSERT INTO ts (metric_name, tags, samples) SETTINGS log_comment = 'series_id_14_pending' VALUES
    ('cpu', {}, [(toDateTime64(20, 3), 1.)]),
    ('cpu', {}, [(toDateTime64(21, 3), 2.)]),
    ('mem', {}, [(toDateTime64(20, 3), 3.)]);

-- Remote write appends metadata after the rows containing samples.
INSERT INTO ts (metric_name, tags, samples, metric_family, type) SETTINGS log_comment = 'series_id_15_metadata' VALUES
    ('cpu', {}, [(toDateTime64(22, 3), 4.)], '', ''),
    ('', {}, [], 'cpu', 'gauge');
SELECT metric_name, count() FROM timeSeriesTags(ts) GROUP BY metric_name ORDER BY metric_name;
SELECT metric_name, sum(length(samples)) FROM ts WHERE metric_name != '' GROUP BY metric_name ORDER BY metric_name;
SELECT metric_family, type FROM timeSeriesMetricFamilies(ts);

SYSTEM FLUSH LOGS query_log;
-- Reordered input and a fresh ID cache miss the raw key but hit the committed tags.
SELECT log_comment,
    ProfileEvents['TimeSeriesIDCacheHits'], ProfileEvents['TimeSeriesIDCacheMisses'],
    ProfileEvents['TimeSeriesTagsDeduplicationCacheHits'], ProfileEvents['TimeSeriesTagsDeduplicationCacheMisses']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query
    AND type = 'QueryFinish' AND startsWith(log_comment, 'series_id_')
ORDER BY log_comment;

DROP TABLE ts, ts_custom, ts_v16, ts_v17;
