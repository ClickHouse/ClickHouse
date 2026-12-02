DROP TABLE IF EXISTS t0;
CREATE TABLE t0 (c0 Int) ENGINE = Memory();
SELECT 1 FROM t0 JOIN t0 tx ON tx.c0 = t0.c0 SETTINGS join_algorithm = 'grace_hash', grace_hash_join_max_buckets = 0; -- { clientError BAD_ARGUMENTS }

-- The initial number of buckets is a power of two that does not exceed `grace_hash_join_max_buckets`.
SET enable_parallel_replicas = 0;
SELECT extract(explain, 'buckets ([0-9.]+)')
FROM (EXPLAIN ANALYZE SELECT count() FROM numbers(1000) AS l JOIN numbers(1000) AS r ON l.number = r.number SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 4, grace_hash_join_max_buckets = 3)
WHERE explain ILIKE '%buckets%';
