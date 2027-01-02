-- Tags: shard, no-parallel
-- Tag no-parallel: uses the fixed table `default.t_06017`.

-- With an empty remote database, a replica on this server that is queried over TCP (`prefer_localhost_replica = 0`, or
-- parallel replicas) reads the table in the default database of its session, not in the current database, so the order
-- check must look at that table. A serialized plan names the table in the current database instead, but the initiator falls
-- back to SQL when a replica does not support the plan, so both tables are checked then.

SET serialize_query_plan = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS dist_06017;
DROP TABLE IF EXISTS dist_replicas_06017;
DROP TABLE IF EXISTS dist_unavailable_06017;
DROP VIEW IF EXISTS view_06017;
DROP TABLE IF EXISTS t_06017;
DROP TABLE IF EXISTS default.t_06017;

CREATE TABLE dist_06017 (s Int8) ENGINE = Distributed(test_shard_localhost, '', t_06017);
CREATE TABLE dist_replicas_06017 (s Int8) ENGINE = Distributed(test_cluster_one_shard_three_replicas_localhost, '', t_06017);
CREATE TABLE dist_unavailable_06017 (s Int8) ENGINE = Distributed(test_cluster_1_shard_3_replicas_1_unavailable, '', t_06017);
CREATE VIEW view_06017 SQL SECURITY DEFINER AS SELECT s FROM dist_replicas_06017;

SELECT '-- Int8 in the current database, String in default';
CREATE TABLE t_06017 (s Int8) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_06017 SELECT number % 21 FROM numbers(100);
CREATE TABLE default.t_06017 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO default.t_06017 SELECT toString(number % 21) FROM numbers(100);

SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 1;
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 0; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2,
    parallel_replicas_mode = 'sampling_key'; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT s FROM dist_replicas_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost'; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT s FROM view_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT '-- String in the current database, Int8 in default';
DROP TABLE t_06017;
DROP TABLE default.t_06017;
CREATE TABLE t_06017 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_06017 SELECT toString(number % 21) FROM numbers(100);
CREATE TABLE default.t_06017 (s Int8) ENGINE = MergeTree ORDER BY s;
INSERT INTO default.t_06017 SELECT number % 21 FROM numbers(100);

SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 1; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 0;
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3 SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT s FROM dist_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2,
    parallel_replicas_mode = 'sampling_key';

SELECT s FROM view_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost'; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- No table in the current database, String in default';
DROP TABLE t_06017;
DROP TABLE default.t_06017;
CREATE TABLE default.t_06017 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO default.t_06017 SELECT toString(number % 21) FROM numbers(100);

SELECT s FROM dist_unavailable_06017 ORDER BY s DESC LIMIT 3
SETTINGS prefer_localhost_replica = 1, load_balancing = 'in_order'; -- { serverError INCOMPATIBLE_COLUMNS }

DROP VIEW view_06017;
DROP TABLE dist_06017;
DROP TABLE dist_replicas_06017;
DROP TABLE dist_unavailable_06017;
DROP TABLE default.t_06017;
