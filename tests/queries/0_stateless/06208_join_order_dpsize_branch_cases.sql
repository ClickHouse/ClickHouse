-- DPsize (`solve()` in src/Processors/QueryPlan/Optimizations/joinOrderDPSize.cpp) builds a join
-- order by enumerating every pair of disjoint relation subsets and deciding, per pair, whether it
-- is a join it may make and which of the remaining conjuncts that join must apply. Three of those
-- decisions are tested here. None of them is visible in the chosen join order, but each one taken
-- wrongly changes the result, so every case asserts a row count that no join order can change.
--
-- Per the documentation of `query_plan_optimize_join_order_algorithm`
-- (docs/en/reference/settings/session-settings/query-plan.mdx) `dpsize` "implements DPsize
-- algorithm currently only for Inner joins" and, when an algorithm "cannot handle the query",
-- "the next one is used as a fallback" -- here `greedy`.
-- `query_plan_optimize_join_order_max_searched_plans = 0` disables the enumeration limit ("Set to 0
-- to disable the limit"), so DPsize always runs to the end instead of giving way part-way.
--
-- Cases 1 and 2: a conjunct of an ON clause that references no relation at all (`materialize(1)`,
-- which is not folded into a literal) connects no pair of subsets, so DPsize cannot carry it as a
-- join edge. It must still be applied exactly once -- it is attached at the earliest, two-relation
-- join and skipped at every larger one. Dropping it would be a wrong result, which the false
-- constant of case 2 makes visible: `materialize(0)` must reject every row. The conjunct stays in
-- the ON clause only while the filter split is off (`query_plan_split_filter = 0`); with the split
-- it becomes a separate filter step and never reaches the join graph.
-- The nine equi-predicates on dp1.a make every pair of relations transitively connected, so DPsize
-- enumerates the full (3^9 - 2^10 + 1) / 2 = 9330 pairs of subsets of a nine-relation clique.
--
-- Case 3: for a chain of LEFT JOINs, DPsize is offered the pair ({dp1}, {dp2}) of the two right-hand
-- relations, which it must reject -- joining those two before dp9 would drop the unmatched rows of
-- dp9. No full plan is left for DPsize, so `greedy` plans the query and the LEFT JOIN semantics
-- hold: all ten rows of dp9 survive, matched or not.

DROP TABLE IF EXISTS dp1;
DROP TABLE IF EXISTS dp2;
DROP TABLE IF EXISTS dp3;
DROP TABLE IF EXISTS dp4;
DROP TABLE IF EXISTS dp5;
DROP TABLE IF EXISTS dp6;
DROP TABLE IF EXISTS dp7;
DROP TABLE IF EXISTS dp8;
DROP TABLE IF EXISTS dp9;

-- dp1 holds {0, 1}, dp2 holds {0, 1, 2}, ..., dp9 holds {0, ..., 9}; one row per value, so the nine
-- ranges intersect in the two rows of dp1.
CREATE TABLE dp1 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(2);
CREATE TABLE dp2 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(3);
CREATE TABLE dp3 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(4);
CREATE TABLE dp4 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(5);
CREATE TABLE dp5 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(6);
CREATE TABLE dp6 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(7);
CREATE TABLE dp7 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(8);
CREATE TABLE dp8 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(9);
CREATE TABLE dp9 (a UInt32) ENGINE = MergeTree ORDER BY a AS SELECT number FROM numbers(10);

-- Case 1: the constant conjunct is true, so it must not reject anything: the clique keeps the two
-- rows on which all nine ranges agree.
SELECT 'constant true', count() FROM dp1
    INNER JOIN dp2 ON dp1.a = dp2.a AND materialize(1)
    INNER JOIN dp3 ON dp1.a = dp3.a INNER JOIN dp4 ON dp1.a = dp4.a INNER JOIN dp5 ON dp1.a = dp5.a
    INNER JOIN dp6 ON dp1.a = dp6.a INNER JOIN dp7 ON dp1.a = dp7.a INNER JOIN dp8 ON dp1.a = dp8.a
    INNER JOIN dp9 ON dp1.a = dp9.a
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsize,greedy',
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_optimize_join_order_max_searched_plans = 0, query_plan_enable_optimizations = 1,
    query_plan_split_filter = 0, enable_join_transitive_predicates = 1, enable_parallel_replicas = 0;

-- Case 2: the same shape with a false constant conjunct, which must reject every row. A dropped
-- conjunct would answer 2 here.
SELECT 'constant false', count() FROM dp1
    INNER JOIN dp2 ON dp1.a = dp2.a AND materialize(0)
    INNER JOIN dp3 ON dp1.a = dp3.a INNER JOIN dp4 ON dp1.a = dp4.a INNER JOIN dp5 ON dp1.a = dp5.a
    INNER JOIN dp6 ON dp1.a = dp6.a INNER JOIN dp7 ON dp1.a = dp7.a INNER JOIN dp8 ON dp1.a = dp8.a
    INNER JOIN dp9 ON dp1.a = dp9.a
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsize,greedy',
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_optimize_join_order_max_searched_plans = 0, query_plan_enable_optimizations = 1,
    query_plan_split_filter = 0, enable_join_transitive_predicates = 1, enable_parallel_replicas = 0;

-- Case 3: dp1 matches 2 of the 10 rows of dp9 and dp2 matches 3 of them, but every row of dp9 is kept,
-- with at most one match per side. An inner join would answer 2.
SELECT 'left join chain', count() FROM dp9
    LEFT JOIN dp1 ON dp9.a = dp1.a
    LEFT JOIN dp2 ON dp9.a = dp2.a
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsize,greedy',
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_optimize_join_order_max_searched_plans = 0, query_plan_enable_optimizations = 1,
    query_plan_split_filter = 0, enable_join_transitive_predicates = 1, enable_parallel_replicas = 0;

DROP TABLE dp1;
DROP TABLE dp2;
DROP TABLE dp3;
DROP TABLE dp4;
DROP TABLE dp5;
DROP TABLE dp6;
DROP TABLE dp7;
DROP TABLE dp8;
DROP TABLE dp9;
