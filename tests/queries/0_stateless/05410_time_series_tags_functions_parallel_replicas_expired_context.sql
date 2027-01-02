-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- With parallel replicas and an empty samples table, the local plan is built from a copy of the query tree and
-- runs `timeSeriesStoreTags` after the context it was created with is gone.

SET allow_experimental_time_series_table = 1, session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS t_data;
DROP TABLE IF EXISTS t_tags;
DROP TABLE IF EXISTS t_ranges;

CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE t_data (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_tags (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_ranges (id UInt64) ENGINE = MergeTree ORDER BY id;

-- Time series with tags but without samples. They are written directly into the tags table, because an insert into `ts`
-- writes no tags for a time series without samples. The tags are written the way `ts` writes them, so the insert
-- with samples below gets the same identifiers.
-- The table name is qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) (metric_name, tags, bucket) VALUES
    ('req', map('__name__', 'req', 'instance', 'i1', 'job', 'api'), toDateTime64(0, 3)),
    ('req', map('__name__', 'req', 'instance', 'i2', 'job', 'db'), toDateTime64(0, 3)),
    ('lim', map('__name__', 'lim', 'instance', 'i1', 'job', 'api'), toDateTime64(0, 3));
INSERT INTO t_tags VALUES (1), (2), (3);
INSERT INTO t_ranges VALUES (1), (2), (3);

-- The test covers the local plan of query-based parallel replicas, which is built from a copy of the query tree.
-- For now both implementations keep a query with the functions over time series tags local
-- (https://github.com/ClickHouse/ClickHouse/issues/136090), so the queries below do not use parallel replicas. When the
-- tags travel with the data, they will: expect them to use parallel replicas again, which covers the local plan.
SET parallel_replicas_plan_based = 0;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, automatic_parallel_replicas_mode = 0,
    parallel_replicas_prefer_local_replica = 1, max_execution_time_leaf = 0;

SELECT 'empty data';
SELECT * FROM prometheusQuery('ts', 'req', start_time = 100, end_time = 120, step = 10) SETTINGS log_comment = '05410_empty_data';
SELECT * FROM prometheusQuery('ts', 'lim / on(instance) req{instance="i1"}', start_time = 100, end_time = 120, step = 10) SETTINGS log_comment = '05410_empty_data';
SELECT * FROM prometheusQuery('ts', 'count_values("v", req)', start_time = 100, end_time = 120, step = 10) SETTINGS log_comment = '05410_empty_data';
SELECT id FROM (SELECT id FROM (SELECT id FROM t_data WHERE id IN (SELECT timeSeriesStoreTags(t.id, [('a', 'b')]) FROM t_tags AS t ALL LEFT JOIN (SELECT id, 1 AS matched FROM t_ranges) AS r USING (id) WHERE r.matched = 1)))
SETTINGS log_comment = '05410_empty_data';
SELECT id FROM (SELECT id FROM (SELECT id FROM t_data WHERE id IN (SELECT timeSeriesTagsToGroup([('a', toString(t.id))]) FROM t_tags AS t ALL LEFT JOIN (SELECT id, 1 AS matched FROM t_ranges) AS r USING (id) WHERE r.matched = 1)))
SETTINGS log_comment = '05410_empty_data';

SYSTEM FLUSH LOGS query_log;
SELECT 'empty data used parallel replicas', countIf(ProfileEvents['ParallelReplicasQueryCount'] > 0), count()
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = '05410_empty_data'
SETTINGS enable_parallel_replicas = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('req', map('job', 'api', 'instance', 'i1'), [(toDateTime64(100, 3), 5.)]),
    ('req', map('job', 'db', 'instance', 'i2'), [(toDateTime64(100, 3), 5.)]),
    ('lim', map('job', 'api', 'instance', 'i1'), [(toDateTime64(100, 3), 5.)]);

SELECT 'with data';
SELECT tags, samples FROM prometheusQuery('ts', 'req', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT tags, samples FROM prometheusQuery('ts', 'lim / on(instance) req{instance="i1"}', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);

SELECT 'without parallel replicas';
SELECT number AS id, timeSeriesIdToTags(timeSeriesStoreTags(id, [('a', 'b')])) FROM numbers(1, 2) ORDER BY id SETTINGS enable_parallel_replicas = 0;
SELECT timeSeriesGroupToTags(timeSeriesTagsToGroup([('a', toString(number))])) FROM numbers(2) ORDER BY number SETTINGS enable_parallel_replicas = 0;
SELECT name, signature != '' FROM system.functions WHERE name IN ('timeSeriesStoreTags', 'timeSeriesTagsToGroup') ORDER BY name;

DROP TABLE ts;
DROP TABLE t_data;
DROP TABLE t_tags;
DROP TABLE t_ranges;
