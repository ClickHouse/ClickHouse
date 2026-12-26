-- With `sampling_key` parallel replicas only the first replica reads a table without a sampling key, and that
-- must also hold for queries that are answered from a projection.

DROP TABLE IF EXISTS t_no_sampling_key;

CREATE TABLE t_no_sampling_key (p UInt8, x UInt64, PROJECTION prj (SELECT x % 10, sum(x) GROUP BY x % 10))
ENGINE = MergeTree PARTITION BY p ORDER BY x;
INSERT INTO t_no_sampling_key SELECT number % 2, number FROM numbers(1000);

SET enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', automatic_parallel_replicas_mode = 0,
    prefer_localhost_replica = 0, optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key);
SELECT min(p), max(p), count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key);
SELECT count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key) WHERE p = 1;

-- Merged all at once, so both replicas are asked.
SELECT p, count() FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key) GROUP BY p ORDER BY p
SETTINGS distributed_aggregation_memory_efficient = 0, enable_memory_bound_merging_of_aggregation_results = 0;

-- The second replica has no read that could use the projection, and that is not an error.
SELECT sum(x) FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key) WHERE x % 10 = 3
SETTINGS force_optimize_projection = 1;

-- Not answered from the metadata of the parts.
SELECT count(), sum(x) FROM remote('127.0.0.{2|3}', currentDatabase(), t_no_sampling_key);

DROP TABLE t_no_sampling_key;
