-- A view read with parallel replicas whose body filters by IN (subquery) under parallel_replicas_allow_in_with_subquery = 0
-- returns every row once, and is not sent to the replicas as a whole. index_granularity = 1 gives every replica marks.

DROP VIEW IF EXISTS v_pr_view_in_nested;
DROP VIEW IF EXISTS v_pr_view_in;
DROP VIEW IF EXISTS v_pr_view_in_plain;
DROP VIEW IF EXISTS v_pr_view_in_prewhere;
DROP VIEW IF EXISTS v_pr_view_in_select;
DROP VIEW IF EXISTS v_pr_view_in_table;
DROP VIEW IF EXISTS v_pr_view_in_over_view;
DROP VIEW IF EXISTS v_pr_view_in_inherited;
DROP VIEW IF EXISTS v_pr_view_in_union;
DROP VIEW IF EXISTS v_pr_view_in_outer;
DROP VIEW IF EXISTS v_pr_view_in_set;
DROP VIEW IF EXISTS v_pr_view_in_tuple;
DROP VIEW IF EXISTS v_pr_view_in_auto;
DROP VIEW IF EXISTS v_pr_view_in_off;
DROP VIEW IF EXISTS v_pr_view_in_mpr1;
DROP VIEW IF EXISTS v_pr_view_in_unused;
DROP VIEW IF EXISTS v_pr_view_plain;
DROP TABLE IF EXISTS t_pr_view;
DROP TABLE IF EXISTS t_pr_view_2;
DROP TABLE IF EXISTS t_pr_view_set;

CREATE TABLE t_pr_view (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
CREATE TABLE t_pr_view_2 (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
CREATE TABLE t_pr_view_set (a UInt64) ENGINE = Set;
INSERT INTO t_pr_view SELECT number FROM numbers(300);
INSERT INTO t_pr_view_2 SELECT number + 1000 FROM numbers(300);
INSERT INTO t_pr_view_set SELECT number FROM numbers(10);

CREATE VIEW v_pr_view_plain AS SELECT a FROM t_pr_view;
CREATE VIEW v_pr_view_in AS SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_nested AS SELECT a FROM v_pr_view_in;
CREATE VIEW v_pr_view_in_plain AS SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10));
CREATE VIEW v_pr_view_in_prewhere AS SELECT a FROM t_pr_view PREWHERE a IN (SELECT number FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_select AS SELECT a, a IN (SELECT number FROM numbers(10)) AS f FROM t_pr_view SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_table AS SELECT a FROM t_pr_view WHERE a + 1000 IN t_pr_view_2 SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_over_view AS SELECT a FROM v_pr_view_plain WHERE a IN (SELECT number FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_inherited AS SELECT a FROM (SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10))) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_union AS
    SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0
    UNION ALL
    SELECT a FROM t_pr_view_2 WHERE a IN (SELECT number + 1000 FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_outer AS SELECT a FROM (SELECT a FROM t_pr_view) WHERE a IN (SELECT number FROM numbers(10)) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_set AS SELECT a FROM t_pr_view WHERE a IN t_pr_view_set SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_tuple AS SELECT a FROM t_pr_view WHERE a IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9) SETTINGS parallel_replicas_allow_in_with_subquery = 0;
CREATE VIEW v_pr_view_in_auto AS SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10))
    SETTINGS parallel_replicas_allow_in_with_subquery = 0, automatic_parallel_replicas_mode = 1;
CREATE VIEW v_pr_view_in_off AS SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10))
    SETTINGS parallel_replicas_allow_in_with_subquery = 0, enable_parallel_replicas = 0;
CREATE VIEW v_pr_view_in_mpr1 AS SELECT a FROM t_pr_view WHERE a IN (SELECT number FROM numbers(10))
    SETTINGS parallel_replicas_allow_in_with_subquery = 0, max_parallel_replicas = 1;
CREATE VIEW v_pr_view_in_unused AS SELECT a, a IN (0, 1, 2) AS f FROM t_pr_view SETTINGS parallel_replicas_allow_in_with_subquery = 0;

SET automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0, parallel_replicas_min_number_of_rows_per_replica = 0;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_allow_view_over_mergetree = 1;

SELECT '-- results';
SELECT count(), sum(a) FROM v_pr_view_in SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_nested SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_plain SETTINGS parallel_replicas_allow_in_with_subquery = 0, parallel_replicas_local_plan = 0;
SET parallel_replicas_allow_in_with_subquery = 0;
SELECT count(), sum(a) FROM v_pr_view_in_plain SETTINGS parallel_replicas_local_plan = 0;
SET parallel_replicas_allow_in_with_subquery = 1;
SELECT count(), sum(a) FROM v_pr_view_in_prewhere SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(f) FROM v_pr_view_in_select SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_table SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_over_view SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_inherited SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_union SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in SETTINGS parallel_replicas_local_plan = 0, serialize_query_plan = 1;
SELECT count(), sum(a) FROM v_pr_view_in_outer SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_set SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_tuple SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_auto SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_off SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_mpr1 SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(a) FROM v_pr_view_in_unused SETTINGS parallel_replicas_local_plan = 0, max_rows_in_set = 1;
SELECT count(), sum(a) FROM v_pr_view_in_unused SETTINGS enable_parallel_replicas = 0, serialize_query_plan = 1, max_rows_in_set = 1;

SELECT '-- shipped to replicas';
SELECT 'plain', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_plain SETTINGS parallel_replicas_allow_in_with_subquery = 0)
WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%v_pr_view_plain%';
SELECT 'set', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in_set) WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%v_pr_view_in_set%';
SELECT 'in', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in) WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%';
SELECT 'in_root', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in_plain SETTINGS parallel_replicas_allow_in_with_subquery = 0)
WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%';
SELECT 'in_outer', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in_outer) WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%v_pr_view_in_outer%';
SELECT 'in_allowed', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in_plain SETTINGS parallel_replicas_allow_in_with_subquery = 1)
WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%v_pr_view_in_plain%';
SELECT 'tuple', count() > 0 FROM (EXPLAIN SELECT sum(a) FROM v_pr_view_in_tuple) WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%v_pr_view_in_tuple%';

DROP VIEW v_pr_view_in_nested;
DROP VIEW v_pr_view_in;
DROP VIEW v_pr_view_in_plain;
DROP VIEW v_pr_view_in_prewhere;
DROP VIEW v_pr_view_in_select;
DROP VIEW v_pr_view_in_table;
DROP VIEW v_pr_view_in_over_view;
DROP VIEW v_pr_view_in_inherited;
DROP VIEW v_pr_view_in_union;
DROP VIEW v_pr_view_in_outer;
DROP VIEW v_pr_view_in_set;
DROP VIEW v_pr_view_in_tuple;
DROP VIEW v_pr_view_in_auto;
DROP VIEW v_pr_view_in_off;
DROP VIEW v_pr_view_in_mpr1;
DROP VIEW v_pr_view_in_unused;
DROP VIEW v_pr_view_plain;
DROP TABLE t_pr_view;
DROP TABLE t_pr_view_2;
DROP TABLE t_pr_view_set;
