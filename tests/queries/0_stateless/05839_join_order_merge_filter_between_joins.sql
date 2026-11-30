-- A filter between joins splits join reordering in two: the join below it has no row count for the joins above it.
-- With `query_plan_merge_filters_into_join` a filter above an inner join is merged into the join graph, and the tables
-- below and above it are reordered together. The condition stays one residual filter and never becomes a join key.

SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
    use_hash_table_stats_for_join_reordering = 0, enable_join_runtime_filters = 0, enable_join_transitive_predicates = 0,
    enable_parallel_replicas = 0, explain_query_plan_default = 'legacy',
    query_plan_filter_push_down = 1, query_plan_merge_filter_into_join_condition = 1;

CREATE TABLE fact (k UInt64, d UInt64, q UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE inv (k UInt64, q UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE dim (d UInt64, v UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = '';

INSERT INTO fact SELECT number, number % 10, number % 7 FROM numbers(1000);
INSERT INTO inv SELECT number, number % 5 FROM numbers(5000);
INSERT INTO dim SELECT number, number * 10 FROM numbers(10);

SELECT 'not merged: the joins keep the written order';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q
    SETTINGS query_plan_merge_filters_into_join = 0)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q
SETTINGS query_plan_merge_filters_into_join = 0;

SET query_plan_merge_filters_into_join = 1;

SELECT 'merged: the small table is joined first';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q;

SELECT 'a filter above an outer join is not merged';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact LEFT JOIN inv ON fact.k = inv.k + 500 JOIN dim ON fact.d = dim.d WHERE coalesce(inv.q, 0) < fact.q)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact LEFT JOIN inv ON fact.k = inv.k + 500 JOIN dim ON fact.d = dim.d WHERE coalesce(inv.q, 0) < fact.q;

SELECT 'an equality and a disjunction are merged as well: the condition is not a join key';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q = fact.q
    SETTINGS query_plan_merge_filter_into_join_condition = 0)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q = fact.q
SETTINGS query_plan_merge_filter_into_join_condition = 0;
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q OR inv.q > fact.q + 3)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE inv.q < fact.q OR inv.q > fact.q + 3;

SELECT 'a conjunction is merged as one condition: its parts still guard each other';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d
    WHERE fact.q + inv.q > 0 AND intDiv(fact.q, fact.k) > inv.q AND fact.q < inv.q + 10)
WHERE explain LIKE '%Join: %';
SELECT count() FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d
WHERE fact.q + inv.q > 0 AND intDiv(fact.q, fact.k) > inv.q AND fact.q < inv.q + 10
SETTINGS short_circuit_function_evaluation = 'force_enable', join_algorithm = 'ie_join,hash';
