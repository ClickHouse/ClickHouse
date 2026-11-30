-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN ANALYZE rejects distributed plans (NOT_IMPLEMENTED).

-- A `hash` join that switches to `grace_hash` part-way through its build starts with 2 buckets, so it does not
-- split the bucket right after the switch, unless the rows it holds have a single key. Results match the in-memory join.

SET join_algorithm = 'hash', max_bytes_ratio_before_external_join = 0, grace_hash_join_initial_buckets = 1;
SET collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET enable_parallel_replicas = 0, max_threads = 1, max_block_size = 8192, join_use_nulls = 0;

DROP VIEW IF EXISTS l;
DROP VIEW IF EXISTS r;
DROP VIEW IF EXISTS r1;
CREATE VIEW l AS SELECT number % 100000 + 20000 AS k FROM numbers(200000);
-- About 26 MB in memory: the threshold 40 MB switches at ~20 MB held, and each of 2 buckets then stays below its 20 MB split point.
CREATE VIEW r AS SELECT number AS k, repeat('x', 200) AS v FROM numbers(100000);
CREATE VIEW r1 AS SELECT intDiv(number, 1000000) AS k, repeat('x', 200) AS v FROM numbers(100000);

SELECT 'inner', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l INNER JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000;
SELECT 'inner', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l INNER JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 0;
SELECT 'left', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l LEFT JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000;
SELECT 'left', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l LEFT JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 0;
SELECT 'right', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l RIGHT JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000;
SELECT 'right', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l RIGHT JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 0;
SELECT 'full', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l FULL JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000;
SELECT 'full', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l FULL JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 0;
SELECT 'any inner', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l ANY INNER JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000;
SELECT 'any inner', count(), sum(cityHash64(l.k, r.k, r.v)) FROM l ANY INNER JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 0;

SELECT 'buckets, rehashes', extract(explain, 'buckets ([0-9.]+)'), extract(explain, 'rehashes ([0-9.]+)')
FROM (EXPLAIN ANALYZE SELECT count(), sum(cityHash64(l.k, r.k, r.v)) FROM l INNER JOIN r ON l.k = r.k SETTINGS max_bytes_before_external_join = 40000000)
WHERE explain ILIKE '%rehashes%';

-- One key cannot be split, so the join keeps 1 bucket. One right block: the switch comes when the build finishes.
SELECT 'one key', count(), sum(cityHash64(l.number, r1.v)) FROM numbers(2) AS l INNER JOIN r1 ON l.number = r1.k SETTINGS max_block_size = 1000000, max_bytes_before_external_join = 20000000;
SELECT 'one key', count(), sum(cityHash64(l.number, r1.v)) FROM numbers(2) AS l INNER JOIN r1 ON l.number = r1.k SETTINGS max_block_size = 1000000, max_bytes_before_external_join = 0;

SELECT 'one key: buckets, rehashes', extract(explain, 'buckets ([0-9.]+)'), extract(explain, 'rehashes ([0-9.]+)')
FROM (EXPLAIN ANALYZE SELECT count(), sum(cityHash64(l.number, r1.v)) FROM numbers(2) AS l INNER JOIN r1 ON l.number = r1.k SETTINGS max_block_size = 1000000, max_bytes_before_external_join = 20000000)
WHERE explain ILIKE '%rehashes%';

DROP VIEW l;
DROP VIEW r;
DROP VIEW r1;
