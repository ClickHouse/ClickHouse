-- Tags: no-parallel-replicas
-- no-parallel-replicas: EXPLAIN shows another plan with parallel replicas.

-- `query_plan_join_multiway_merge` combines only the joins executed as `full_sorting_merge`. `sorted_merge` and
-- `parallel_sorted_merge` build the same merge join, but their names say how it is parallelized: `sorted_merge` is
-- never sharded, and `parallel_sorted_merge` is sharded by primary key ranges whatever
-- `query_plan_join_shard_by_pk_ranges` says. A multiway join is sharded by that setting alone, so it would override
-- both: such joins stay a chain of two-input merge joins.

DROP TABLE IF EXISTS mm_a;
DROP TABLE IF EXISTS mm_b;
DROP TABLE IF EXISTS mm_c;

CREATE TABLE mm_a (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mm_b (id UInt64, b UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mm_c (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id;

-- Two parts per table, with duplicate keys and keys missing on some side.
INSERT INTO mm_a SELECT number, number FROM numbers(0, 20000);
INSERT INTO mm_a SELECT number, number * 2 FROM numbers(20000, 20000);
INSERT INTO mm_b SELECT number % 30000, number FROM numbers(0, 45000);
INSERT INTO mm_b SELECT number % 30000, number * 3 FROM numbers(45000, 15000);
INSERT INTO mm_c SELECT number * 2, number FROM numbers(0, 12000);
INSERT INTO mm_c SELECT number * 2, number FROM numbers(12000, 13000);

-- The sorted-merge algorithms are selected on the query plan, which exists only for the analyzer.
SET enable_analyzer = 1;
-- Pin the settings randomized in CI that the plan shape depends on.
SET optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, max_rows_in_set_to_optimize_join = 0;
SET max_threads = 4;
SET query_plan_join_multiway_merge = 1;

-- `full_sorting_merge`: one multiway join, sharded only when `query_plan_join_shard_by_pk_ranges` is set.
SELECT 'full_sorting_merge', countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sharding%')
FROM (EXPLAIN actions = 1 SELECT sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id)
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 0);
SELECT 'full_sorting_merge, sharded', countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sharding%')
FROM (EXPLAIN actions = 1 SELECT sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id)
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1);

-- `sorted_merge`: two merge joins, not sharded even with `query_plan_join_shard_by_pk_ranges`.
SELECT 'sorted_merge', countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sharding%')
FROM (EXPLAIN actions = 1 SELECT sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id)
    SETTINGS join_algorithm = 'sorted_merge', query_plan_join_shard_by_pk_ranges = 1);
SELECT 'sorted_merge, pipeline', countIf(explain LIKE '%MergeJoinTransform%') = 2
FROM (EXPLAIN PIPELINE SELECT sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id)
    SETTINGS join_algorithm = 'sorted_merge', query_plan_join_shard_by_pk_ranges = 1);

-- `parallel_sorted_merge`: two merge joins, both sharded even without `query_plan_join_shard_by_pk_ranges`.
SELECT 'parallel_sorted_merge', countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sharding%')
FROM (EXPLAIN actions = 1 SELECT sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id)
    SETTINGS join_algorithm = 'parallel_sorted_merge', query_plan_join_shard_by_pk_ranges = 0);

-- The results do not depend on the algorithm.
SELECT count(), sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id) SETTINGS join_algorithm = 'hash', query_plan_join_multiway_merge = 0;
SELECT count(), sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id) SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 0;
SELECT count(), sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id) SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1;
SELECT count(), sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id) SETTINGS join_algorithm = 'sorted_merge', query_plan_join_shard_by_pk_ranges = 1;
SELECT count(), sum(a), sum(b), sum(c) FROM mm_a JOIN mm_b USING (id) JOIN mm_c USING (id) SETTINGS join_algorithm = 'parallel_sorted_merge', query_plan_join_shard_by_pk_ranges = 0;

DROP TABLE mm_a;
DROP TABLE mm_b;
DROP TABLE mm_c;
