SET enable_time_series_table = 1, session_timezone = 'UTC', enable_parallel_replicas = 0, async_insert = 0;
SET max_threads = 1, max_insert_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 8192;
-- Keep each insert in one block even if a profile sets a low strict row or byte limit.
SET max_insert_block_size = 8192, min_insert_block_size_bytes = 0, max_insert_block_size_bytes = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0;

DROP TABLE IF EXISTS ts_churn;
CREATE TABLE ts_churn ENGINE = TimeSeries
SETTINGS version = 16, recent_samples_ttl_seconds = 0, series_id_cache_size_bytes = 1048576
TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

-- The first sighting should not allocate one entry per series. Repetition teaches the cache.
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(1, 3), 1.)] FROM numbers(256) SETTINGS log_comment = 'id_churn_01_first';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(2, 3), 2.)] FROM numbers(256) SETTINGS log_comment = 'id_churn_02_repeat';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(3, 3), 3.)] FROM numbers(256) SETTINGS log_comment = 'id_churn_03_warm';

-- A large block of new series must not displace the hot set. The next block mixes hot and new series.
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(4, 3), 4.)] FROM numbers(1000, 8192) SETTINGS log_comment = 'id_churn_04_storm';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(5, 3), 5.)] FROM numbers(128, 256) SETTINGS log_comment = 'id_churn_05_mixed';

-- The new half of the mixed block was only seen once. Its second appearance teaches the cache.
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(6, 3), 6.)] FROM numbers(256, 128) SETTINGS log_comment = 'id_churn_06_learn';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(86400, 3), 7.)] FROM numbers(384) SETTINGS log_comment = 'id_churn_07_midnight';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(86401, 3), 8.)] FROM numbers(384) SETTINGS log_comment = 'id_churn_08_new_day';
INSERT INTO ts_churn (metric_name, tags, samples)
SELECT 'cpu', map('host', toString(number)), [(toDateTime64(86402, 3), 9.)] FROM numbers(384) SETTINGS log_comment = 'id_churn_09_refreshed';

SELECT toUnixTimestamp(bucket), count(), uniqExact(id),
    countIf(id != tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags))))
FROM timeSeriesTags(ts_churn) GROUP BY bucket ORDER BY bucket;
SELECT sum(length(samples)) FROM ts_churn;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesIDCacheHits'], ProfileEvents['TimeSeriesIDCacheMisses'],
    ProfileEvents['TimeSeriesIDCacheBypassedRows'], ProfileEvents['TimeSeriesTagsDeduplicationCacheMisses']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query
    AND type = 'QueryFinish' AND query_kind = 'Insert' AND startsWith(log_comment, 'id_churn_')
ORDER BY log_comment;

DROP TABLE ts_churn;
