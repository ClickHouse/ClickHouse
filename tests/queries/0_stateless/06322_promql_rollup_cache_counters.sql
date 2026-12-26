-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_counters ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_counters (metric_name, tags, samples) VALUES
    ('req_total', {'job':'a'}, [(125,16.), (126,20.), (127,3.), (128,4.), (129,6.), (130,8.), (131,2.), (132,4.), (133,6.), (134,8.)]),
    ('sparse_total', {'job':'b'}, [(126,10.), (128,4.), (131,1.), (132,7.)]);

-- The first point of the next cache block depends on a reset in the previous block.
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'rate(req_total[3s])', 126, 127, 1)
SETTINGS log_comment = 'counter_01';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'rate(req_total[3s])', 126, 128, 1)
SETTINGS log_comment = 'counter_02';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'rate(req_total[3s]) * 10', 126, 128, 1)
SETTINGS log_comment = 'counter_03';

-- The same selector and window must use a separate key for each function. Fill two disjoint gaps.
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'increase(req_total[3s])', 127, 129, 1)
SETTINGS log_comment = 'counter_04';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'increase(req_total[3s])', 126, 130, 1)
SETTINGS log_comment = 'counter_05';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'increase(req_total[3s])', 126, 130, 1)
SETTINGS log_comment = 'counter_06';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'irate(req_total[3s])', 126, 128, 1)
SETTINGS log_comment = 'counter_07';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_counters, 'irate(req_total[3s])', 127, 129, 1)
SETTINGS log_comment = 'counter_08';

-- An evaluated but empty window stays empty. The sample on the open left boundary must be excluded.
SELECT arrayMap(p -> (toUInt32(p.1), p.2), samples) FROM prometheusQueryRange(ts_counters, 'irate(sparse_total[3s])', 127, 131, 1)
SETTINGS log_comment = 'counter_09';
SELECT arrayMap(p -> (toUInt32(p.1), p.2), samples) FROM prometheusQueryRange(ts_counters, 'irate(sparse_total[3s])', 127, 132, 1)
SETTINGS log_comment = 'counter_10';

-- A write at 126.5 changes both blocks through the selector lookback, including the point at 128.
INSERT INTO ts_counters (metric_name, tags, samples) VALUES ('req_total', {'job':'a'}, [(126.5, 25.)]);
SELECT arrayMap(p -> round(p.2, 9), samples) FROM prometheusQueryRange(ts_counters, 'rate(req_total[3s])', 126, 128, 1)
SETTINGS log_comment = 'counter_11';
SELECT arrayMap(p -> round(p.2, 9), samples) FROM prometheusQueryRange(ts_counters, 'rate(req_total[3s])', 126, 128, 1)
SETTINGS log_comment = 'counter_12';
SELECT tags['job'], arrayMap(p -> round(p.2, 9), samples) FROM prometheusQueryRange(ts_counters, 'sum by(job)(rate(req_total[3s]))', 128, 130, 1)
SETTINGS log_comment = 'counter_13';
SELECT tags['job'], arrayMap(p -> round(p.2, 9), samples) FROM prometheusQueryRange(ts_counters, 'sum by(job)(rate(req_total[3s])) * 2', 128, 130, 1)
SETTINGS log_comment = 'counter_14';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCachePartialHits'],
    ProfileEvents['TimeSeriesRollupCacheFullHits'], ProfileEvents['TimeSeriesRollupCacheReadPoints'],
    ProfileEvents['TimeSeriesRollupCacheWrittenBlocks']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'counter_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_counters;
