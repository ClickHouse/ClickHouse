-- Tags: no-fasttest
-- The PromQL selector needs ANTLR4.
SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET time_series_prefer_recent_samples_table = 1;
SET use_query_cache = 0;
SET use_query_condition_cache = 0;
SET use_time_series_rollup_cache = 0;
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_threads = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

-- Keep fixed timestamps in the recent window. Each series spans 16 consecutive
-- buckets of the same five-hour partition, with 15 samples per bucket.
CREATE TABLE ts_by_id ENGINE = TimeSeries
SETTINGS version = 16, recent_samples_ttl_seconds = 2147483647, recent_samples_index_granularity = 32;
CREATE TABLE ts_by_time ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 2147483647, recent_samples_index_granularity = 32;

INSERT INTO ts_by_id (metric_name, tags, samples)
SELECT 'm', map('job', toString(number)), arrayMap(i -> (1699992000 + i * 60, toFloat64(i)), range(1, 241))
FROM numbers(256);
INSERT INTO ts_by_time (metric_name, tags, samples)
SELECT 'm', map('job', toString(number)), arrayMap(i -> (1699992000 + i * 60, toFloat64(i)), range(1, 241))
FROM numbers(256);

-- Read exactly one right-closed bucket, with the lower bound one millisecond past the previous bucket.
SELECT count(), sum(length(samples)), sum(arraySum(p -> p.2, samples))
FROM timeSeriesSelector(ts_by_id, 'm', 1699998300.001, 1699999200, 'samples')
SETTINGS log_comment = 'recent_prune_id';
SELECT count(), sum(length(samples)), sum(arraySum(p -> p.2, samples))
FROM timeSeriesSelector(ts_by_time, 'm', 1699998300.001, 1699999200, 'samples')
SETTINGS log_comment = 'recent_prune_time';

-- The same interval from the main samples table contains exactly the same points.
SELECT count(), sum(length(samples)), sum(arraySum(p -> p.2, samples))
FROM timeSeriesSelector(ts_by_time, 'm', 1699998300.001, 1699999200, 'samples')
SETTINGS time_series_prefer_recent_samples_table = 0;

SYSTEM FLUSH LOGS query_log;
SELECT count() = 2,
       sumIf(ProfileEvents['SelectedMarks'], log_comment = 'recent_prune_time')
           < sumIf(ProfileEvents['SelectedMarks'], log_comment = 'recent_prune_id'),
       sumIf(read_bytes, log_comment = 'recent_prune_time') < sumIf(read_bytes, log_comment = 'recent_prune_id')
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment IN ('recent_prune_id', 'recent_prune_time');

DROP TABLE ts_by_time;
DROP TABLE ts_by_id;
