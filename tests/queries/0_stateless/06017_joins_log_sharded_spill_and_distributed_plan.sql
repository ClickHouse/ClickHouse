-- `system.joins_log` logs a join executed by shards with the algorithm its shards switched to,
-- and logs the joins of the fragments of a distributed plan.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_joins = 1;
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
-- With parallel replicas every replica logs the join for the part of the probe side it read, and the replica
-- that reads the only granule of a small table is the first to ask for it. The test checks the rows of one query.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS joins_log_spill;
DROP TABLE IF EXISTS joins_log_dist_a;
DROP TABLE IF EXISTS joins_log_dist_b;

-- Joined partition by partition, every shard's build side is larger than `max_bytes_before_external_join`,
-- so every shard switches from `hash` to `grace_hash`.
CREATE TABLE joins_log_spill (k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY k % 4 ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO joins_log_spill SELECT number, number FROM numbers(1600000);

SELECT sum(r.v) FROM joins_log_spill AS l INNER JOIN joins_log_spill AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', query_plan_join_shard_by_partitions = 1, max_bytes_before_external_join = 2097152,
    max_threads = 4, log_comment = '06017_sharded_spill' FORMAT Null;

CREATE TABLE joins_log_dist_a (k UInt64) ENGINE = MergeTree ORDER BY k AS SELECT number FROM numbers(1000);
CREATE TABLE joins_log_dist_b (k UInt64) ENGINE = MergeTree ORDER BY k AS SELECT number FROM numbers(100);

-- The fragments are logged as queries of their own. `max_rows_to_group_by` is pinned because a limit makes
-- `make_distributed_plan` reject the query, and `distributed_plan_max_rows_to_broadcast` so that the join is shuffled.
SELECT count() FROM joins_log_dist_a AS a INNER JOIN joins_log_dist_b AS b ON a.k = b.k
SETTINGS join_algorithm = 'hash', make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_shuffle_join_bucket_count = 2,
    distributed_plan_default_reader_bucket_count = 1, distributed_plan_max_rows_to_broadcast = 10,
    max_rows_to_group_by = 0, log_comment = '06017_distributed_plan' FORMAT Null;

SYSTEM FLUSH LOGS query_log, joins_log;

SELECT '-- sharded spill';
SELECT j.algorithm, j.spilled_build_bytes > 0
FROM system.joins_log AS j
INNER JOIN system.query_log AS q ON j.query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.type = 'QueryFinish'
    AND q.log_comment = '06017_sharded_spill' AND j.event_date >= yesterday();

SELECT '-- distributed plan';
-- The joins of a deserialized plan collect their statistics as the joins of a planned query do.
SELECT count() > 0, groupUniqArray(j.algorithm), sum(j.output_rows), sum(j.build_rows), sum(j.probe_rows),
    sum(j.hash_table_entries), min(j.hash_table_peak_bytes) > 0
FROM system.joins_log AS j
INNER JOIN system.query_log AS q ON j.query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.type = 'QueryFinish'
    AND q.log_comment = '06017_distributed_plan' AND j.event_date >= yesterday();

DROP TABLE joins_log_spill;
DROP TABLE joins_log_dist_a;
DROP TABLE joins_log_dist_b;
