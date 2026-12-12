-- `ORDER BY rand()` is executed by shuffling (`query_plan_use_shuffle_for_order_by_rand`), which replaces the values
-- of the random key column. The description of that setting says it "applies when the `rand()` value is not used in
-- other expressions"; the comment above `useShuffleForOrderByRand` says the same: nothing else may depend on the value.
-- This test covers that refusal, for `rand()` used directly as the sort key and for an alias of it.
-- With the default `query_plan_execute_functions_after_sorting = 1` the other consumer is moved above the sorting,
-- so the expression below the sorting holds the bare `rand()` and the optimization still applies. The setting is
-- turned off here to keep the other consumer in the expression that the optimization inspects.

SET query_plan_use_shuffle_for_order_by_rand = 1;
SET query_plan_execute_functions_after_sorting = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
SET query_plan_optimize_lazy_materialization = 0;
SET explain_query_plan_default = 'legacy';
SET max_rows_to_sort = 0, max_bytes_to_sort = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;
SET max_threads = 4, max_block_size = 1000;

SELECT 'Shuffled: nothing else reads the random key';
SELECT countIf(explain LIKE '%Shuffle%'), countIf(explain LIKE '%Sorting%')
FROM (EXPLAIN SELECT number FROM numbers(1000) ORDER BY rand());

SELECT 'Sorted: the key is a `rand()` that another column reads';
SELECT countIf(explain LIKE '%Shuffle%'), countIf(explain LIKE '%Sorting%')
FROM (EXPLAIN SELECT rand() AS r, bitAnd(r, 7) AS m FROM numbers(1000) ORDER BY r);

SELECT 'Sorted: the key is an alias of a `rand()` that another column reads';
SELECT countIf(explain LIKE '%Shuffle%'), countIf(explain LIKE '%Sorting%')
FROM (EXPLAIN SELECT r, m FROM (SELECT rand() AS r, bitAnd(r, 7) AS m FROM numbers(1000)) ORDER BY r);

SELECT 'Sorted: the other column reads the key through a function of it';
SELECT countIf(explain LIKE '%Shuffle%'), countIf(explain LIKE '%Sorting%')
FROM (EXPLAIN SELECT bitAnd(r, 7) AS m FROM (SELECT rand() AS r FROM numbers(1000)) ORDER BY r);

SELECT 'The refused cases keep the key: sorted by it, and the other column agrees with it';
SELECT count(), arraySort(groupArray(r)) = groupArray(r), countIf(m != bitAnd(r, 7)), uniqExact(r) > 900
FROM (SELECT rand() AS r, bitAnd(r, 7) AS m FROM numbers(1000) ORDER BY r);
SELECT count(), arraySort(groupArray(r)) = groupArray(r), countIf(m != bitAnd(r, 7)), uniqExact(r) > 900
FROM (SELECT r, m FROM (SELECT rand() AS r, bitAnd(r, 7) AS m FROM numbers(1000)) ORDER BY r);
