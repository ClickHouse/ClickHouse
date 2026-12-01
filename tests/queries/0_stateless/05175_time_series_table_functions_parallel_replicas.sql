-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Reading through the `TimeSeries` table functions with parallel replicas.
-- Every replica must announce its parts to the coordinator instead of reading the whole table. The calls
-- name the database, because a replica resolves an unqualified name against its own current database.
-- See https://github.com/ClickHouse/ClickHouse/issues/118130

SET allow_experimental_time_series_table = 1;
-- Pinned because the body asserts analyzer-side behaviour: the `FINAL` refusal below is raised by the
-- planner, which the old analyzer does not reach, and the coordinated read it checks for is the one the
-- planner anchors. The legacy path has its own subcase further down, which sets `enable_analyzer = 0`
-- explicitly so it is covered whichever analyzer the job defaults to.
SET enable_analyzer = 1;
-- A plan-based parallel replica cannot find the tags collected by `timeSeriesStoreTags`:
-- https://github.com/ClickHouse/ClickHouse/issues/131138
SET parallel_replicas_plan_based = 0;
SET enable_parallel_replicas = 2, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas', parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_local_plan = 0;
SET automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES ('m1', {'job': 'j1'}, [(1, 1.), (2, 2.)]), ('m2', {'job': 'j2'}, [(1, 3.)]);
INSERT INTO ts (metric_family, type, unit, help) VALUES ('m1', 'gauge', '', 'help for m1'), ('m2', 'counter', '', 'help for m2');

SELECT '-- one-argument form';
SELECT metric_name FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY metric_name;
SELECT s.2 AS value FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) ARRAY JOIN samples AS s ORDER BY value;
SELECT metric_family, type FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts) ORDER BY metric_family;

-- Each replica must read only its own share of the parts.
SELECT '-- every row is returned once';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0;
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0;
SELECT count() FROM (SELECT * FROM timeSeriesMetricFamilies({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0;

SELECT '-- the same with a local plan';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, parallel_replicas_local_plan = 1;
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, parallel_replicas_local_plan = 1;

-- The read is coordinated over a query text rather than a shipped plan, so it must stay correct with
-- `serialize_query_plan` on as well.
SELECT '-- the same with serialize_query_plan';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, serialize_query_plan = 1;
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, serialize_query_plan = 1;
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, serialize_query_plan = 1, parallel_replicas_local_plan = 1;

-- The replicas resolve the name the same way whichever analyzer plans the query.
SELECT '-- the same without the analyzer';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, enable_analyzer = 0;
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts)) SETTINGS optimize_trivial_count_query = 0, enable_analyzer = 0;

-- Correct results alone would not show that the read was coordinated: an initiator that quietly gave up
-- on parallel replicas also returns each row once. Assert that the query was announced to more than one
-- replica. (`ParallelReplicasUsedCount` would be a stronger claim, but it counts the replicas the
-- coordinator actually handed marks to, which for a table this small is one whatever the planner did.)
SELECT '-- the read is announced to the other replicas';
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts))
    SETTINGS optimize_trivial_count_query = 0, log_comment = '05175_used_replicas';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ParallelReplicasAvailableCount'] > 1
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05175_used_replicas' AND type = 'QueryFinish' AND is_initial_query
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- The plan-based mode ships a plan fragment instead of the query. The fragment names the inner table the
-- call resolved to, and the read has to be coordinated under that name on the initiator as well, or it
-- returns rows more than once.
SELECT '-- plan-based mode';
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts))
    SETTINGS optimize_trivial_count_query = 0, parallel_replicas_plan_based = 1;
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts))
    SETTINGS optimize_trivial_count_query = 0, parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 1;

-- The custom-key modes fan out through a different path: it addresses the read by its own table id and
-- builds the query sent to the replicas separately, so it needs both the table identity and the qualified
-- call too. The key has to be numeric, and `id` is a tuple.
-- `serialize_query_plan` is pinned off because a custom key is refused outright when it is on, and the
-- job that ships plans turns it on for every query.
SELECT '-- custom key';
SELECT sum(length(samples)) FROM (SELECT * FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts))
    SETTINGS optimize_trivial_count_query = 0, enable_parallel_replicas = 1, serialize_query_plan = 0,
             parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'cityHash64(id)';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts))
    SETTINGS optimize_trivial_count_query = 0, enable_parallel_replicas = 1, serialize_query_plan = 0,
             parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'cityHash64(id)';

-- FINAL is not supported with parallel replicas: the query is rejected when they are forced and runs
-- without them otherwise.
SELECT '-- FINAL';
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) FINAL) SETTINGS optimize_trivial_count_query = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM (SELECT * FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts) FINAL) SETTINGS optimize_trivial_count_query = 0, enable_parallel_replicas = 1;

-- A JOIN with a `MergeTree` table on the left side is sent to the replicas as a whole, so the table
-- functions on the right side have to resolve there too.
SELECT '-- table functions on the right side of a JOIN';
CREATE TABLE mt (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO mt VALUES (1), (2), (3);
-- A row of the samples table is a bucket of a series, so this joins on the first sample of each bucket.
SELECT count() FROM mt AS l INNER JOIN timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts) AS r ON l.x = toUInt64(r.samples[1].2);
SELECT count() FROM mt AS l INNER JOIN timeSeriesSelector({CLICKHOUSE_DATABASE:Identifier}.ts, 'm1', toDateTime64(0, 3), toDateTime64(10, 3), 'timestamp_and_value') AS r ON l.x = toUInt64(r.value);
SELECT count() FROM mt AS l INNER JOIN prometheusQuery({CLICKHOUSE_DATABASE:Identifier}.ts, 'm1', toDateTime64(10, 3)) AS r ON l.x = toUInt64(r.value);
SELECT count() FROM mt AS l INNER JOIN (SELECT toUInt64(arrayMax(x -> x.2, samples)) AS x FROM prometheusQueryRange({CLICKHOUSE_DATABASE:Identifier}.ts, 'm1', toDateTime64(0, 3), toDateTime64(10, 3), INTERVAL 1 SECOND)) AS r ON l.x = r.x;

-- A parameterized view is also resolved as a table function node, but one carrying no `ITableFunction`
-- and therefore no read identity, so the gate above does not admit it as an anchor. It still reads with
-- parallel replicas, because the view's own read descends into a planner where the table underneath it is
-- an ordinary table - which is what this pins.
SELECT '-- a parameterized view still reads with parallel replicas';
CREATE TABLE pv_src (id String, x UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO pv_src SELECT if(number % 3 = 0, 'a', 'b'), number FROM numbers(3000);
CREATE VIEW pv AS SELECT count() AS c FROM pv_src WHERE id = {pid:String};
SELECT * FROM pv(pid = 'a') SETTINGS parallel_replicas_allow_view_over_mergetree = 1;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ParallelReplicasQueryCount'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
  AND query LIKE '%pv(pid%' AND query NOT LIKE '%system.query_log%'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- A table function that builds a storage of its own is not a reference to a table that every replica
-- has, so it must not drive the read. `timeSeriesSelector` reads through the `TimeSeries` table but
-- returns a storage of its own, so it stays on a single replica and still returns each row once.
SELECT '-- a table function that is not a plain table reference';
SELECT count() FROM (SELECT * FROM timeSeriesSelector({CLICKHOUSE_DATABASE:Identifier}.ts, 'm1', toDateTime64(0, 3), toDateTime64(10, 3), 'timestamp_and_value')) SETTINGS optimize_trivial_count_query = 0;

DROP VIEW pv;
DROP TABLE pv_src;
DROP TABLE mt;
DROP TABLE ts;
