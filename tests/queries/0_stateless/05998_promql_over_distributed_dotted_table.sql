-- Tags: no-parallel, no-fasttest, shard
-- no-parallel: uses the global shard_0 / shard_1 databases of test_cluster_two_shards_different_databases.
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A Distributed table without a remote database reads its shard tables from the default database of each shard,
-- also when the name of the shard table contains a dot: PromQL must not read that name as `database.table`.

SET allow_experimental_time_series_table = 1;
SET distributed_foreground_insert = 1;

DROP TABLE IF EXISTS ts_dotted_dist;
DROP DATABASE IF EXISTS shard_0;
DROP DATABASE IF EXISTS shard_1;

CREATE DATABASE shard_0;
CREATE DATABASE shard_1;
CREATE TABLE shard_0.`metrics.v2` ENGINE = TimeSeries;
CREATE TABLE shard_1.`metrics.v2` ENGINE = TimeSeries;
CREATE TABLE ts_dotted_dist AS shard_0.`metrics.v2`
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', 'metrics.v2', cityHash64(tags['host']));

-- h1 and h3 hash to different shards.
INSERT INTO ts_dotted_dist (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(140, 3), 1)]),
    ('m', map('host', 'h3'), [(toDateTime64(140, 3), 10)]);

SELECT uniqExact(_shard_num) FROM ts_dotted_dist;
SELECT tags, value FROM prometheusQuery(ts_dotted_dist, 'm', time = 140) ORDER BY value;
SELECT value FROM prometheusQuery(ts_dotted_dist, 'sum(m)', time = 140);

DROP TABLE ts_dotted_dist;
DROP DATABASE shard_0;
DROP DATABASE shard_1;
