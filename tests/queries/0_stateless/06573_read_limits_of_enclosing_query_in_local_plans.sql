-- Tags: shard

-- A limit of the enclosing query is checked for every read under it, also when a subquery resets the setting for itself.
-- `sum(sipHash64(k))` is used because `sum(k)` and `count()` can be answered from the statistics of a part without a read.

DROP TABLE IF EXISTS t_limits, t_limits_dist, t_limits_empty, t_limits_empty_dist;

CREATE TABLE t_limits (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_limits_empty (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_limits_dist AS t_limits ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_limits);
CREATE TABLE t_limits_empty_dist AS t_limits_empty ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_limits_empty);

INSERT INTO t_limits SELECT number FROM numbers(1000);

SELECT '-- the local shard of a Distributed table';
SET prefer_localhost_replica = 1;
SELECT sum(sipHash64(k)) FROM (SELECT k FROM t_limits_dist SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500; -- { serverError TOO_MANY_ROWS }
SELECT sum(sipHash64(k)) FROM (SELECT k FROM t_limits_dist SETTINGS max_bytes_to_read = 0) SETTINGS max_bytes_to_read = 4000; -- { serverError TOO_MANY_BYTES }
SELECT sum(sipHash64(k)) FROM (SELECT k FROM t_limits_dist SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 1000;
SELECT sum(sipHash64(k)) FROM (SELECT k FROM t_limits_dist SETTINGS max_rows_to_read = 500) SETTINGS max_rows_to_read = 0; -- { serverError TOO_MANY_ROWS }

SELECT '-- totals and extremes of a remote shard are not read rows';
SELECT sum(number) FROM remote('127.0.0.2', numbers(2)) WITH TOTALS SETTINGS max_rows_to_read = 2, extremes = 1, prefer_localhost_replica = 0;

SELECT '-- a MergeTree table that `merge` reads next to a Distributed table';
SELECT * FROM (SELECT sum(sipHash64(k)) FROM merge(currentDatabase(), '^t_limits(_empty_dist)?$') SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500; -- { serverError TOO_MANY_ROWS }

SELECT '-- the local plan of parallel replicas';
-- The other replica is unreachable on purpose: only the local plan reads, so only it can check the limit.
SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'parallel_replicas_unavailable_first', max_parallel_replicas = 2, load_balancing = 'in_order', distributed_replica_max_ignored_errors = 1000;
SELECT count() FROM (EXPLAIN optimize = 0, description = 0 SELECT * FROM (SELECT sum(sipHash64(k)) FROM t_limits SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500) WHERE explain LIKE '%ReadFromLocalReplica%';
SELECT * FROM (SELECT sum(sipHash64(k)) FROM t_limits SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_limits_dist, t_limits_empty_dist, t_limits, t_limits_empty;
