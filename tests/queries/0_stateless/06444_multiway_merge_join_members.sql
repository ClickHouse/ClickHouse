-- The member check of the multiway merge join optimizer (`query_plan_join_multiway_merge`, an
-- experimental setting that is off by default, docs/en/operations/settings/settings.md): a join joins a
-- multiway group only when it is a non-parallel `full_sorting_merge` INNER ALL join over two inputs that
-- are sorted by its keys and are not filtered. Every shape below has three inputs, so it would be folded
-- into one `MultiwayMergeJoin` step if its member check were dropped. The first query of each pair counts
-- that step in the plan, the second one checks that the rows are the ones JOIN prescribes
-- (docs/en/sql-reference/statements/select/join.md), so the optimizer stays invisible in the result.

DROP TABLE IF EXISTS mw_left, mw_right, mw_third;

CREATE TABLE mw_left (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE mw_right (k UInt64, rv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE mw_third (k UInt64, tv UInt64) ENGINE = MergeTree ORDER BY k;

-- Every key once on the left and in the third table, twice on the right. So an ALL join of the three
-- returns 10 rows and sum(mw_left.k) = 2 * (0 + 1 + 2 + 3 + 4) = 20, while ANY keeps one match per left
-- row and returns 5 rows and sum(mw_left.k) = 10.
INSERT INTO mw_left SELECT number, number * 2 FROM numbers(5);
INSERT INTO mw_right SELECT intDiv(number, 2), number FROM numbers(10);
INSERT INTO mw_third SELECT number, number * 3 FROM numbers(5);

-- `query_plan_optimize_join_order_limit = 0` drops the row estimates that the join order needs and with
-- them this three-way shape, and a randomized join order would exchange the inputs: both are pinned.
-- CI may inject another join order algorithm, whose order (`mw_left` with `mw_third` first) is not folded.
-- Parallel replicas are pinned off: the step this test asks for loses rows when the group is read over
-- replicas, which is a property of that combination and not of the member check under test.
SET query_plan_join_multiway_merge = 1,
    query_plan_optimize_join_order_limit = 10,
    query_plan_optimize_join_order_randomize = 0,
    query_plan_optimize_join_order_algorithm = 'dpsub,greedy',
    enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0;

-- A hash join is not a merge join, so it cannot be a member.
SELECT 'hash', count() FROM (EXPLAIN SELECT count() FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'hash', count(), sum(mw_left.k) FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0;

-- `parallel_full_sorting_merge` builds the same join object with its parallel flag set. That join is
-- sharded by another optimizer instead, so it is not a member either.
SELECT 'parallel', count() FROM (EXPLAIN SELECT count() FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'parallel_full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'parallel', count(), sum(mw_left.k) FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'parallel_full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0;

-- The merge join implements ANY strictness, the multiway step does not: absorbing ANY joins into the
-- group would make them ALL joins and return the 10 rows of the ALL shape instead of 5.
SELECT 'any', count() FROM (EXPLAIN SELECT count() FROM mw_left ANY JOIN mw_right ON mw_left.k = mw_right.k ANY JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'any', count(), sum(mw_left.k) FROM mw_left ANY JOIN mw_right ON mw_left.k = mw_right.k ANY JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0;

-- `max_rows_in_set_to_optimize_join` puts a step under each merge-join sort that filters one side by the
-- keys of the other. An input behind such a filter is not a member.
SELECT 'setonfly', count() FROM (EXPLAIN SELECT count() FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 1000) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'setonfly', count(), sum(mw_left.k) FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 1000;

-- The accepted shape: two INNER ALL merge joins on the same key over three inputs become one step.
SELECT 'multiway', count() FROM (EXPLAIN SELECT count() FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'multiway', count(), sum(mw_left.k) FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0;

-- The same shape with the optimization off: no such step, and the same rows as with it.
SELECT 'off', count() FROM (EXPLAIN SELECT count() FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 0, query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0) WHERE explain LIKE '%MultiwayMergeJoin%';
SELECT 'off', count(), sum(mw_left.k) FROM mw_left JOIN mw_right ON mw_left.k = mw_right.k JOIN mw_third ON mw_right.k = mw_third.k
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 0, query_plan_join_swap_table = 0, max_rows_in_set_to_optimize_join = 0;

DROP TABLE mw_left, mw_right, mw_third;
