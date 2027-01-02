-- Tags: no-fasttest
-- The functions converting identifiers or groups of time series to tags share the tags collector of the query context, which
-- a plan fragment does not carry, so plan-based parallel replicas keeps a query that uses them local:
-- https://github.com/ClickHouse/ClickHouse/issues/136090
-- A PromQL query reads the tags as a column, so it uses the replicas.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS t_05979;
CREATE TABLE t_05979 ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO t_05979 (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]),
    ('a_total', {'job':'web'}, [(1000, 6.)]),
    ('a_total', {'job':'x'}, [(1000, 3.)]);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
-- Without the local plan every read goes to a remote replica.
SET parallel_replicas_local_plan = 0;

SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(t_05979, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value);

SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_05979, 'a_total{job!~"api|web"}', time = 1000));

SELECT tags, value FROM prometheusQuery(t_05979, 'sum by (job) (last_over_time(a_total[1m]))', time = 1000) ORDER BY tags;
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_05979, 'sum by (job) (last_over_time(a_total[1m]))', time = 1000));
SELECT tags, value FROM prometheusQuery(t_05979, 'label_replace(topk(2, a_total), "j", "$1", "job", "(.*)")', time = 1000) ORDER BY tags;
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_05979, 'label_replace(topk(2, a_total), "j", "$1", "job", "(.*)")', time = 1000));
SELECT tags, value FROM prometheusQuery(t_05979, 'a_total unless on(job) a_total{job="x"} or on(job) (a_total * 2)', time = 1000) ORDER BY tags;
SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_05979, 'a_total unless on(job) a_total{job="x"} or on(job) (a_total * 2)', time = 1000));

-- The tags collector.
SELECT timeSeriesIdToTags(id) AS tags FROM timeSeriesSelector(t_05979, 'a_total{job!~"api|web"}', store_tags_in_context = true);

SELECT countIf(explain ILIKE '%ReadFromParallelReplicas%')
FROM (EXPLAIN SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(t_05979, 'a_total{job!~"api|web"}', store_tags_in_context = true));

DROP TABLE t_05979;
