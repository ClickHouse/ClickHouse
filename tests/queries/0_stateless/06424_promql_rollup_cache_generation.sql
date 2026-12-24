-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_gen ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_other ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_gen (metric_name, tags, samples) VALUES ('m', {'job':'a'}, [(100, 1.), (500, 2.)]);

-- Warm two disjoint ranges and a cached empty result on another table.
SELECT count() FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 100, 110, 1);
SELECT count() FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 500, 510, 1);
SELECT count() FROM prometheusQueryRange(ts_other, 'max_over_time(m[1s])', 100, 110, 1);

-- Appending past the latest tracked step leaves the generation intact.
INSERT INTO ts_gen (metric_name, tags, samples) VALUES ('m', {'job':'a'}, [(511, 3.)]);
SELECT count() FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 500, 510, 1)
SETTINGS log_comment = 'ts_gen_1';

-- A write exactly at the boundary invalidates both ranges immediately, only for this table.
INSERT INTO ts_gen (metric_name, tags, samples) VALUES ('m', {'job':'a'}, [(510, 4.)]);
SELECT count() FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 100, 110, 1)
SETTINGS log_comment = 'ts_gen_2';
SELECT count() FROM prometheusQueryRange(ts_other, 'max_over_time(m[1s])', 100, 110, 1)
SETTINGS log_comment = 'ts_gen_3';

-- Only the earlier range has been refreshed. The old upper bound must no longer trigger invalidation.
INSERT INTO ts_gen (metric_name, tags, samples) VALUES ('m', {'job':'a'}, [(300, 5.)]);
SELECT count() FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 100, 110, 1)
SETTINGS log_comment = 'ts_gen_4';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_gen, 'max_over_time(m[1s])', 500, 510, 1)
SETTINGS log_comment = 'ts_gen_5';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'ts_gen_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_gen;
DROP TABLE ts_other;
