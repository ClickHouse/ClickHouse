-- The initiator's local plan is optimized on its own and then inserted into the plan of the query, where redundant sorts
-- are removed once more. Sorts that a merge join or a DISTINCT in order of that local plan needs must stay.
-- The EXPLAIN checks also show that the query used parallel replicas, and they do not depend on how many marks the initiator reads itself.

DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS c;
DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

-- The join keys are not in the order of the sorting key.
CREATE TABLE a (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 8;
CREATE TABLE b (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 8;
CREATE TABLE c (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 8;
INSERT INTO a SELECT number * 7 % 1000, number FROM numbers(1000);
INSERT INTO b SELECT number * 11 % 1000, number FROM numbers(1000);
INSERT INTO c SELECT number * 13 % 1000, number FROM numbers(1000);

CREATE TABLE l (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8;
CREATE TABLE r (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO l SELECT number FROM numbers(1000);
INSERT INTO r SELECT number % 10, number % 10 FROM numbers(1000);

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, parallel_replicas_prefer_local_join = 1;
SET join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_swap_table = 'false',
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_remove_redundant_sorting = 1, optimize_distinct_in_order = 1, explain_query_plan_default = 'legacy';

SELECT '-- multiway merge join, query-based';
SET parallel_replicas_plan_based = 0, query_plan_join_multiway_merge = 1;
SELECT count(), sum(a.k) FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.k;
SELECT countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromRemoteParallelReplicas%') > 0
FROM (EXPLAIN description = 0 SELECT count(), sum(a.k) FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.k);

SELECT '-- multiway merge join, plan-based';
SET parallel_replicas_plan_based = 1;
SELECT count(), sum(a.k) FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.k;
SELECT countIf(explain LIKE '%MultiwayMergeJoin%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN description = 0 SELECT count(), sum(a.k) FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.k);

SELECT '-- two-table merge join and inequality join';
SELECT countIf(explain LIKE '%Join%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN description = 0 SELECT count(), sum(a.k) FROM a JOIN b ON a.k = b.k);
SELECT countIf(explain LIKE '%InequalityJoin%'), countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN description = 0 SELECT count(), sum(a.k) FROM a JOIN b ON a.k < b.k AND a.v > b.v SETTINGS join_algorithm = 'inequality');

-- The sorts are the two of the merge join and the ORDER BY below the DISTINCT.
SET query_plan_optimize_join_order_limit = 0;

SELECT '-- DISTINCT in order below a merge join, plan-based';
SELECT count() FROM
(
    SELECT l.k, q.b FROM l JOIN (SELECT DISTINCT a, b FROM (SELECT a, b FROM r ORDER BY b, a)) AS q ON l.k = q.a LIMIT 1000000
);
SELECT countIf(explain LIKE '%Distinct%') > 0, countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromParallelReplicas%') > 0
FROM
(
    EXPLAIN description = 0 SELECT count() FROM
    (
        SELECT l.k, q.b FROM l JOIN (SELECT DISTINCT a, b FROM (SELECT a, b FROM r ORDER BY b, a)) AS q ON l.k = q.a LIMIT 1000000
    )
);

SELECT '-- DISTINCT in order below a merge join, query-based';
SET parallel_replicas_plan_based = 0;
SELECT count() FROM
(
    SELECT l.k, q.b FROM l JOIN (SELECT DISTINCT a, b FROM (SELECT a, b FROM r ORDER BY b, a)) AS q ON l.k = q.a LIMIT 1000000
);
SELECT countIf(explain LIKE '%Distinct%') > 0, countIf(explain LIKE '%Sorting%'), countIf(explain LIKE '%ReadFromRemoteParallelReplicas%') > 0
FROM
(
    EXPLAIN description = 0 SELECT count() FROM
    (
        SELECT l.k, q.b FROM l JOIN (SELECT DISTINCT a, b FROM (SELECT a, b FROM r ORDER BY b, a)) AS q ON l.k = q.a LIMIT 1000000
    )
);

DROP TABLE a;
DROP TABLE b;
DROP TABLE c;
DROP TABLE l;
DROP TABLE r;
