-- A filter between joins splits join reordering in two: the join below it has no row count for the joins above it.
-- With `query_plan_merge_filters_into_join` the filter is merged into the join graph, and the tables below and above it
-- are reordered together. Each part of the top-level `AND` of its condition is a filter after the first join that has
-- the tables it has to wait for. A part never becomes a join key.

SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
    use_hash_table_stats_for_join_reordering = 0, enable_join_runtime_filters = 0, enable_join_transitive_predicates = 0,
    enable_parallel_replicas = 0, explain_query_plan_default = 'legacy',
    query_plan_filter_push_down = 1, query_plan_merge_filter_into_join_condition = 1;

CREATE TABLE fact (k UInt64, d UInt64, q UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE inv (k UInt64, q UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE dim (d UInt64, v UInt64) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = '';
CREATE TABLE opt (k UInt64, z UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';

INSERT INTO fact SELECT number, number % 10, number % 7 FROM numbers(1000);
INSERT INTO inv SELECT number, number % 5 FROM numbers(5000);
INSERT INTO dim SELECT number, number * 10 FROM numbers(10);
INSERT INTO opt SELECT number * 2, number % 3 + 1 FROM numbers(100);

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

SELECT 'a filter above an outer join is merged';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact LEFT JOIN inv ON fact.k = inv.k + 500 JOIN dim ON fact.d = dim.d WHERE coalesce(inv.q, 0) < fact.q)
WHERE explain LIKE '%Join: %';
SELECT count(), sum(dim.v) FROM fact LEFT JOIN inv ON fact.k = inv.k + 500 JOIN dim ON fact.d = dim.d WHERE coalesce(inv.q, 0) < fact.q;
SELECT count(), sum(dim.v) FROM fact LEFT JOIN inv ON fact.k = inv.k + 500 JOIN dim ON fact.d = dim.d WHERE coalesce(inv.q, 0) < fact.q
SETTINGS query_plan_merge_filters_into_join = 0;

-- The rows of `fact` without a match get `opt.z = 0`, and only they pass the filter. Below the outer join the filter
-- would remove every row of `opt`.
SELECT 'a filter that reads the padded side of an outer join waits for that join';
SELECT if(explain LIKE '%Join: %', trimLeft(explain), concat('filter: ', extract(explain, 'ALIAS (.*) :: \\d+ -> __join_filter')))
FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact LEFT JOIN opt ON fact.k = opt.k JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE opt.z = 0)
WHERE explain LIKE '%Join: %' OR explain LIKE '%-> __join_filter_%';
SELECT count(), sum(dim.v) FROM fact LEFT JOIN opt ON fact.k = opt.k JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE opt.z = 0;
SELECT count(), sum(dim.v) FROM fact LEFT JOIN opt ON fact.k = opt.k JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d WHERE opt.z = 0
SETTINGS query_plan_merge_filters_into_join = 0;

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

-- Both parts read `dim`, so filter push-down leaves them in one filter above the join with `dim`.
SELECT 'each part of a conjunction goes to the first join that has its tables';
SELECT if(explain LIKE '%Join: %', trimLeft(explain), concat('filter: ', extract(explain, 'ALIAS (.*) :: \\d+ -> __join_filter')))
FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d JOIN opt ON fact.k = opt.k
    WHERE dim.v > fact.q * 10 AND dim.v + inv.q > 20)
WHERE explain LIKE '%Join: %' OR explain LIKE '%-> __join_filter_%';
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d JOIN opt ON fact.k = opt.k
WHERE dim.v > fact.q * 10 AND dim.v + inv.q > 20;
SELECT count(), sum(dim.v) FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d JOIN opt ON fact.k = opt.k
WHERE dim.v > fact.q * 10 AND dim.v + inv.q > 20
SETTINGS query_plan_merge_filters_into_join = 0;

-- `intDiv` divides by zero for the row with `fact.k = 0`, which the first part removes.
SELECT 'the parts that one join gets keep the written order: a part still guards the next one';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT count() FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d
    WHERE fact.q + inv.q > 0 AND intDiv(fact.q, fact.k) > inv.q AND fact.q < inv.q + 10)
WHERE explain LIKE '%Join: %';
SELECT count() FROM fact JOIN inv ON fact.k = inv.k JOIN dim ON fact.d = dim.d
WHERE fact.q + inv.q > 0 AND intDiv(fact.q, fact.k) > inv.q AND fact.q < inv.q + 10
SETTINGS short_circuit_function_evaluation = 'force_enable', join_algorithm = 'ie_join,hash';
