-- Tags: no-fasttest
-- The functions converting identifiers or groups of time series to tags share the tags collector of the query context, which
-- other replicas do not have, so query-based parallel replicas and parallel replicas with a custom key keep a query that uses
-- them local too: https://github.com/ClickHouse/ClickHouse/issues/136090
-- A PromQL query reads the tags as a column, so it uses the replicas.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS t_06168;
CREATE TABLE t_06168 ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO t_06168 (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]),
    ('a_total', {'job':'web'}, [(1000, 6.)]),
    ('a_total', {'job':'x'}, [(1000, 3.)]);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
-- Without the local plan every read goes to a remote replica.
SET parallel_replicas_local_plan = 0;

SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value);

SELECT countIf(explain ILIKE '%ReadFromRemoteParallelReplicas%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000));

SELECT timeSeriesIdToTags(id) AS tags FROM timeSeriesSelector(t_06168, 'a_total{job!~"api|web"}', store_tags_in_context = true);

SELECT countIf(explain ILIKE '%ReadFromRemoteParallelReplicas%')
FROM (EXPLAIN SELECT timeSeriesIdToTags(id) FROM timeSeriesSelector(t_06168, 'a_total{job!~"api|web"}', store_tags_in_context = true));

-- Parallel replicas with a custom key. They aren't supported with `serialize_query_plan`.
SET serialize_query_plan = 0;
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value)
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'sipHash64(id)';
SELECT countIf(explain ILIKE '%ReadFromRemote%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000))
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'sipHash64(id)';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value)
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'sipHash64(id)';
SELECT countIf(explain ILIKE '%ReadFromRemote%') > 0
FROM (EXPLAIN SELECT value FROM prometheusQuery(t_06168, 'a_total{job!~"api|web"}', time = 1000))
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'sipHash64(id)';
SELECT timeSeriesIdToTags(id) AS tags FROM timeSeriesSelector(t_06168, 'a_total{job!~"api|web"}', store_tags_in_context = true)
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'sipHash64(id)';
SELECT timeSeriesIdToTags(id) AS tags FROM timeSeriesSelector(t_06168, 'a_total{job!~"api|web"}', store_tags_in_context = true)
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'sipHash64(id)';

-- With a `cluster` table function the replicas execute the whole query, so a custom key still splits it between them.
DROP TABLE IF EXISTS t_06168_ids;
CREATE TABLE t_06168_ids (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06168_ids VALUES (0), (1);
SELECT timeSeriesGroupToTags(g) AS tags, count()
FROM cluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase(), t_06168_ids)
GROUP BY timeSeriesTagsToGroup([('a', toString(id))]) AS g
ORDER BY toString(tags)
SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'sipHash64(id)', prefer_localhost_replica = 0;
SELECT timeSeriesGroupToTags(g) AS tags, count()
FROM cluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase(), t_06168_ids)
GROUP BY timeSeriesTagsToGroup([('a', toString(id))]) AS g
ORDER BY toString(tags)
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'sipHash64(id)', prefer_localhost_replica = 0;

-- Given the tags themselves the functions don't use the tags collector, so the query uses parallel replicas.
SELECT countIf(explain ILIKE '%ReadFromRemoteParallelReplicas%') > 0
FROM (EXPLAIN SELECT timeSeriesRemoveTag(map('a', toString(id)), 'a') FROM t_06168_ids);

DROP TABLE t_06168_ids;
DROP TABLE t_06168;
