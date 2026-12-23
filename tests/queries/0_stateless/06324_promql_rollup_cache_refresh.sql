-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET time_series_rollup_cache_read_ahead_steps = 7;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_refresh ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, samples_bucket_step_seconds = 60;
INSERT INTO ts_refresh (metric_name, tags, samples)
SELECT arrayJoin(['a', 'b']), map('job', 'old'), arrayMap(i -> (i, toFloat64(i % 17)), range(60, 150));
INSERT INTO ts_refresh (metric_name, tags, samples) VALUES
    ('a', {'job':'new'}, [(103,1.), (104,3.), (105,5.), (106,1.), (110,4.)]),
    ('b', {'job':'new'}, [(103,2.), (104,4.), (105,6.), (106,8.), (110,10.)]);

-- Read ahead only after a one-step extension. A series whose first value is outside
-- the requested grid must be cached but must not appear in the current output.
SELECT tags, length(samples), toUInt32(samples[-1].1)
FROM prometheusQueryRange(ts_refresh, 'rate(a[5s]) / rate(b[5s])', 69, 101, 1)
ORDER BY tags SETTINGS log_comment = 'refresh_01';
SELECT tags, length(samples), toUInt32(samples[-1].1)
FROM prometheusQueryRange(ts_refresh, 'rate(a[5s]) / rate(b[5s])', 70, 102, 1)
ORDER BY tags SETTINGS log_comment = 'refresh_02';
SELECT tags, length(samples), toUInt32(samples[-1].1), samples[-1].2
FROM prometheusQueryRange(ts_refresh, 'rate(a[5s]) / rate(b[5s])', 72, 104, 1)
ORDER BY tags SETTINGS log_comment = 'refresh_03';

-- A write beyond the last requested timestamp changes an already prefetched point.
INSERT INTO ts_refresh (metric_name, tags, samples) VALUES ('a', {'job':'new'}, [(105.5, 11.)]);
SELECT tags, length(samples), toUInt32(samples[-1].1), round(samples[-1].2, 6)
FROM prometheusQueryRange(ts_refresh, 'rate(a[5s]) / rate(b[5s])', 74, 106, 1)
ORDER BY tags SETTINGS log_comment = 'refresh_04';
SELECT tags, length(samples), toUInt32(samples[-1].1), round(samples[-1].2, 6)
FROM prometheusQueryRange(ts_refresh, 'rate(a[5s]) / rate(b[5s])', 74, 106, 1)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

-- Stop at the inclusive end of the storage bucket (120), then at cache slot 127.
SELECT count() FROM prometheusQueryRange(ts_refresh, 'increase(a[5s])', 86, 118, 1);
SELECT count() FROM prometheusQueryRange(ts_refresh, 'increase(a[5s])', 87, 119, 1)
SETTINGS log_comment = 'refresh_05';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'increase(a[5s])', 88, 120, 1)
SETTINGS log_comment = 'refresh_06';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'increase(a[5s])', 89, 121, 1)
SETTINGS log_comment = 'refresh_07';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'irate(a[5s])', 93, 125, 1);
SELECT count() FROM prometheusQueryRange(ts_refresh, 'irate(a[5s])', 94, 126, 1)
SETTINGS log_comment = 'refresh_08';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'irate(a[5s])', 95, 127, 1)
SETTINGS log_comment = 'refresh_09';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'irate(a[5s])', 96, 128, 1)
SETTINGS log_comment = 'refresh_10';

-- A dense row and a row with holes must preserve the same timestamps as the uncached query.
SELECT tags, arrayMap(p -> toUInt32(p.1), samples)
FROM prometheusQueryRange(ts_refresh, 'irate(a[3s]) + irate(b[3s])', 100, 112, 1)
ORDER BY tags;
SELECT tags, arrayMap(p -> toUInt32(p.1), samples)
FROM prometheusQueryRange(ts_refresh, 'irate(a[3s]) + irate(b[3s])', 100, 112, 1)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

-- Switch the read-ahead cap while advancing the same grid one step at a time.
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate(b[4s])', 68, 100, 1)
SETTINGS time_series_rollup_cache_read_ahead_steps = 0;
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate(b[4s])', 69, 101, 1)
SETTINGS time_series_rollup_cache_read_ahead_steps = 0, log_comment = 'refresh_11';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate(b[4s])', 70, 102, 1)
SETTINGS time_series_rollup_cache_read_ahead_steps = 2, log_comment = 'refresh_12';

-- Dynamic selectors can expose a duplicate label set outside the query, so do not extend them.
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate({__name__=~"a|missing"}[5s])', 69, 101, 1);
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate({__name__=~"a|missing"}[5s])', 70, 102, 1)
SETTINGS log_comment = 'refresh_13';

-- The live tail plus lookback covers over half of a 10-minute panel. On a 1-hour
-- panel the same tail is short enough to reuse the counter subexpressions.
-- Count a single planning pass. Automatic parallel replicas may build the local plan twice.
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate(a[5m]) / rate(b[5m])', toUInt32(now()) - 600, toUInt32(now()), 60)
SETTINGS time_series_rollup_cache_timestamp_offset = 300, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    log_comment = 'counter_tail_short';
SELECT count() FROM prometheusQueryRange(ts_refresh, 'rate(a[5m]) / rate(b[5m])', toUInt32(now()) - 3600, toUInt32(now()), 60)
SETTINGS time_series_rollup_cache_timestamp_offset = 300, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    log_comment = 'counter_tail_long';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheShortRangeBypasses'], ProfileEvents['TimeSeriesRollupCacheMisses'],
    ProfileEvents['TimeSeriesRollupCachePrefetchedSteps']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'counter_tail_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCachePartialHits'],
    ProfileEvents['TimeSeriesRollupCacheFullHits'], ProfileEvents['TimeSeriesRollupCachePrefetchedSteps'],
    ProfileEvents['TimeSeriesRollupCacheWrittenBlocks']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'refresh_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_refresh;
