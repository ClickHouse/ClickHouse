-- Tags: no-parallel, no-fasttest, no-flaky-check, shard
-- no-parallel, no-flaky-check: uses the global shard_0 / shard_1 databases of test_cluster_two_shards_different_databases.
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Raw samples are selected on every shard and the PromQL is evaluated on the initiator, so the answer
-- must be the same as evaluating it against one local TimeSeries table holding all of the data.

SET allow_experimental_time_series_table = 1;
SET distributed_foreground_insert = 1;
SET session_timezone = 'UTC'; -- the reference contains rendered DateTime64 values

DROP TABLE IF EXISTS ts_dist;
DROP TABLE IF EXISTS ts_all;
DROP TABLE IF EXISTS ts_one_shard;
DROP TABLE IF EXISTS ts_remote;
DROP TABLE IF EXISTS ts_remote_tf;
DROP TABLE IF EXISTS ts_nested;
DROP TABLE IF EXISTS ts_coarse;
DROP TABLE IF EXISTS ts_dead;
DROP TABLE IF EXISTS ts_dead_skip;
DROP TABLE IF EXISTS ts_stored;
DROP TABLE IF EXISTS ts_moved SYNC;
DROP ROW POLICY IF EXISTS p_05055_dist ON ts_dist;
DROP ROW POLICY IF EXISTS p_05055_all ON ts_all;
DROP ROW POLICY IF EXISTS p_05055_local ON shard_0.ts_local;
DROP DATABASE IF EXISTS shard_0;
DROP DATABASE IF EXISTS shard_1;

CREATE DATABASE shard_0;
CREATE DATABASE shard_1;
CREATE TABLE shard_0.ts_local ENGINE = TimeSeries;
CREATE TABLE shard_1.ts_local ENGINE = TimeSeries;

-- Sharded on the host tag, not on metric_name: the key has to split the series of one metric, otherwise
-- every aggregation below would be answerable by a single shard on its own.
CREATE TABLE ts_dist AS shard_0.ts_local
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_local, cityHash64(tags['host']));

-- h1 and h2 hash to one shard, h3 h4 h5 to the other, so both jobs of `m` straddle the two shards.
INSERT INTO ts_dist (metric_name, tags, samples) VALUES
    ('m', map('job', 'a', 'host', 'h1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2), (toDateTime64(120, 3), 3), (toDateTime64(130, 3), 4), (toDateTime64(140, 3), 5)]),
    ('m', map('job', 'a', 'host', 'h3'), [(toDateTime64(100, 3), 10), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 30), (toDateTime64(130, 3), 40), (toDateTime64(140, 3), 50)]),
    ('m', map('job', 'b', 'host', 'h2'), [(toDateTime64(100, 3), 100), (toDateTime64(110, 3), 200), (toDateTime64(120, 3), 300), (toDateTime64(130, 3), 400), (toDateTime64(140, 3), 500)]),
    ('m', map('job', 'b', 'host', 'h4'), [(toDateTime64(100, 3), 1000), (toDateTime64(110, 3), 2000), (toDateTime64(120, 3), 3000), (toDateTime64(130, 3), 4000), (toDateTime64(140, 3), 5000)]),
    ('solo', map('host', 'h5'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 8), (toDateTime64(120, 3), 9), (toDateTime64(130, 3), 10), (toDateTime64(140, 3), 11)]);

-- The oracle: the same five series in a single local TimeSeries table.
CREATE TABLE ts_all ENGINE = TimeSeries;
INSERT INTO ts_all (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_dist;

SELECT '--- both jobs of `m` straddle the two shards, `solo` sits on one of them ---';
SELECT tags['job'] AS job, uniqExact(_shard_num) AS shards FROM ts_dist WHERE metric_name = 'm' GROUP BY job ORDER BY job;
SELECT uniqExact(_shard_num) FROM ts_dist WHERE metric_name = 'solo';

SELECT '--- instant selector ---';
SELECT * FROM prometheusQuery(ts_dist, 'm', 140) ORDER BY ALL;

SELECT '--- rate(): every sample of a series has to reach the same group ---';
SELECT * FROM prometheusQuery(ts_dist, 'rate(m[40s])', 140) ORDER BY ALL;

SELECT '--- sum by (job): one row per job, each totalling series from both shards ---';
SELECT * FROM prometheusQuery(ts_dist, 'sum by (job) (m)', 140) ORDER BY ALL;
-- A shipped plan would resolve `ts_local` on the initiator, where it does not exist: the shards get the query text.
SELECT * FROM prometheusQuery(ts_dist, 'sum by (job) (m)', 140) ORDER BY ALL SETTINGS serialize_query_plan = 1;

SELECT '--- sum(): a single row with the total of all four series ---';
SELECT * FROM prometheusQuery(ts_dist, 'sum(m)', 140) ORDER BY ALL;

SELECT '--- topk over series the shards hold separately ---';
-- Distinct values, so the answer does not depend on the order the shards are read in: with a tie,
-- `topk` ranks by the group number, which is assigned in arrival order (true of one table too).
SELECT * FROM prometheusQuery(ts_dist, 'topk(2, m)', 140) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_dist, 'bottomk(1, m)', 140) ORDER BY ALL;

SELECT '--- a metric present on one shard only ---';
SELECT * FROM prometheusQuery(ts_dist, 'solo', 140) ORDER BY ALL;

SELECT '--- range query ---';
SELECT * FROM prometheusQueryRange(ts_dist, 'sum by (job) (m)', 120, 140, 10) ORDER BY ALL;

SELECT '--- the distributed answer equals the same PromQL over one local table ---';
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts_dist, 'sum by (job) (m)', 140) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts_all, 'sum by (job) (m)', 140) ORDER BY ALL));
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_dist, 'm', 100, 140, 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_all, 'm', 100, 140, 10) ORDER BY ALL));

SELECT '--- the promql dialect reads the Distributed table as well ---';
SET promql_table = 'ts_dist';
SET promql_evaluation_time = 140;
SET dialect = 'promql';
sum(m);
SET dialect = 'clickhouse';

-- With '' above each shard reads the table in its own default database; here the database is named.
SELECT '--- a Distributed table naming its target database explicitly ---';
CREATE TABLE ts_one_shard AS ts_all ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_all);
SELECT * FROM prometheusQuery(ts_one_shard, 'sum by (job) (m)', 140) ORDER BY ALL;

SELECT '--- rejected: the target is not a Distributed table over TimeSeries tables ---';
CREATE TABLE ts_remote AS shard_0.ts_local ENGINE = Remote('127.0.0.1', shard_0, ts_local);
SELECT * FROM prometheusQuery(ts_remote, 'm', 140); -- { serverError UNEXPECTED_TABLE_ENGINE }
CREATE TABLE ts_remote_tf (number UInt64) ENGINE = Remote('127.0.0.1', numbers(10));
SELECT * FROM prometheusQuery(ts_remote_tf, 'm', 140); -- { serverError UNEXPECTED_TABLE_ENGINE }
CREATE TABLE ts_nested AS ts_all ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_dist);
SELECT * FROM prometheusQuery(ts_nested, 'm', 140); -- { serverError UNEXPECTED_TABLE_ENGINE }

SELECT '--- rejected: the shard-local tables must declare the same samples type ---';
-- Legal for Distributed, which never validates the shard-side structure, but PromQL would parse
-- the times with the wrapper's scale and read with the shards'.
CREATE TABLE ts_coarse (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime64(0), Float64)))
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_local);
SELECT * FROM prometheusQuery(ts_coarse, 'm', 140); -- { serverError TYPE_MISMATCH }
-- A selector-free query reads no shard, so nothing is probed either.
SELECT count() FROM prometheusQuery(ts_coarse, '1 + 2', 140);
DROP TABLE ts_coarse;

SELECT '--- declared Distributed settings the generated read has to carry ---';
-- Only a shard that is really down tells a declared value apart from the default: with skipping
-- declared the live shard answers alone, and a query-level 0 still turns that back into an error.
SET send_logs_level = 'fatal';
CREATE TABLE ts_dead AS ts_all ENGINE = Distributed(test_unavailable_shard, currentDatabase(), ts_all);
CREATE TABLE ts_dead_skip AS ts_all ENGINE = Distributed(test_unavailable_shard, currentDatabase(), ts_all) SETTINGS skip_unavailable_shards = 1;
SELECT count() FROM prometheusQuery(ts_dead, 'm', 140); -- { serverError ALL_CONNECTION_TRIES_FAILED }
SELECT count() FROM prometheusQuery(ts_dead_skip, 'm', 140);
SELECT count() FROM prometheusQuery(ts_dead, 'm', 140) SETTINGS skip_unavailable_shards = 1;
SELECT count() FROM prometheusQuery(ts_dead_skip, 'm', 140) SETTINGS skip_unavailable_shards = 0; -- { serverError ALL_CONNECTION_TRIES_FAILED }
DROP TABLE ts_dead_skip;
DROP TABLE ts_dead;

SELECT '--- row policies and additional_table_filters: refused wherever the read would leave them unapplied ---';
-- A plain SELECT applies both; PromQL reads through the selector, which reads the inner tables and applies
-- neither, so the read is refused: over the wrapper for the wrapper's, on a single table for its own.
CREATE ROW POLICY p_05055_dist ON ts_dist USING metric_name = 'nothing_matches' TO ALL;
CREATE ROW POLICY p_05055_all ON ts_all USING metric_name = 'nothing_matches' TO ALL;
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140); -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM prometheusQuery(ts_all, 'm', 140); -- { serverError NOT_IMPLEMENTED }
DROP ROW POLICY p_05055_dist ON ts_dist;
DROP ROW POLICY p_05055_all ON ts_all;
-- On a shard-local table: a plain SELECT through the wrapper applies it on that shard, the selector there refuses it.
CREATE ROW POLICY p_05055_local ON shard_0.ts_local USING metric_name = 'nothing_matches' TO ALL;
SELECT count() FROM ts_dist;
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140); -- { serverError NOT_IMPLEMENTED }
DROP ROW POLICY p_05055_local ON shard_0.ts_local;
-- Keyed to the wrapper, to the shard-local table or to a single table: refused; a literal true restricts nothing, so it is not.
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140) SETTINGS additional_table_filters = {'ts_dist': 'metric_name != \'m\''}; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140) SETTINGS additional_table_filters = {'ts_local': 'metric_name != \'m\''}, log_comment = '05055_shard_local_filter'; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140) SETTINGS additional_table_filters = {'shard_0.ts_local': 'metric_name != \'m\''}, log_comment = '05055_shard_local_filter'; -- { serverError NOT_IMPLEMENTED }
-- Refused on the initiator, before any shard is asked anything; a name no shard resolves restricts nothing.
SYSTEM FLUSH LOGS query_log;
SELECT count() FROM system.query_log WHERE event_date >= yesterday() AND NOT is_initial_query AND initial_query_id IN (
    SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND is_initial_query AND current_database = currentDatabase() AND log_comment = '05055_shard_local_filter');
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140) SETTINGS additional_table_filters = {'other_db.ts_local': 'metric_name != \'m\''};
SELECT count() FROM prometheusQuery(ts_all, 'm', 140) SETTINGS additional_table_filters = {'ts_all': 'metric_name != \'m\''}; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM prometheusQuery(ts_dist, 'm', 140) SETTINGS additional_table_filters = {'ts_dist': '1'};

SELECT '--- a table created AS prometheusQuery reads the wrapper as it is at read time ---';
CREATE TABLE shard_0.ts_moved_to ENGINE = TimeSeries;
CREATE TABLE shard_1.ts_moved_to ENGINE = TimeSeries;
INSERT INTO shard_0.ts_moved_to (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(140, 3), 1000000)]);
-- Recreated under the same UUID, which is what the stored table names it by.
-- 3 allows an explicit UUID in a Replicated database without the warning that 1 logs.
SET database_replicated_allow_explicit_uuid = 3;
CREATE TABLE ts_moved UUID '05055000-0000-4000-8000-000000000001' AS shard_0.ts_local
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_local);
CREATE TABLE ts_stored AS prometheusQuery(ts_moved, 'sum(m)', 140);
SELECT value FROM ts_stored;
DROP TABLE ts_moved SYNC;
CREATE TABLE ts_moved UUID '05055000-0000-4000-8000-000000000001' AS shard_0.ts_local
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_moved_to);
SELECT value FROM ts_stored;
-- Its columns and parsed times follow the samples type it was created with: another one is refused.
CREATE TABLE shard_0.ts_moved_fine (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries;
CREATE TABLE shard_1.ts_moved_fine (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries;
DROP TABLE ts_moved SYNC;
CREATE TABLE ts_moved UUID '05055000-0000-4000-8000-000000000001' AS shard_0.ts_moved_fine
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_moved_fine);
SELECT value FROM ts_stored; -- { serverError INCOMPATIBLE_COLUMNS }
DROP TABLE ts_stored;
DROP TABLE ts_moved SYNC;

SELECT '--- the TimeSeries table functions still need a real TimeSeries table ---';
SELECT count() FROM timeSeriesData(currentDatabase(), 'ts_dist'); -- { serverError UNEXPECTED_TABLE_ENGINE }
SELECT count() FROM timeSeriesSamples(currentDatabase(), 'ts_dist'); -- { serverError UNEXPECTED_TABLE_ENGINE }
SELECT count() FROM timeSeriesTags(currentDatabase(), 'ts_dist'); -- { serverError UNEXPECTED_TABLE_ENGINE }
SELECT count() FROM timeSeriesMetrics(currentDatabase(), 'ts_dist'); -- { serverError UNEXPECTED_TABLE_ENGINE }
SELECT count() FROM timeSeriesSelector(currentDatabase(), 'ts_dist', 'm', min_time = 0, max_time = 0, return_columns = 'samples'); -- { serverError UNEXPECTED_TABLE_ENGINE }

DROP TABLE ts_nested;
DROP TABLE ts_remote_tf;
DROP TABLE ts_remote;
DROP TABLE ts_one_shard;
DROP TABLE ts_all;
DROP TABLE ts_dist;
DROP DATABASE shard_0;
DROP DATABASE shard_1;
