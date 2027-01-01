-- A join whose key types cannot be compared is an error even if no column of its other side is read.

SET enable_analyzer = 1;
SET query_plan_remove_unused_joins = 1;
SET query_plan_remove_unused_columns = 1; -- the columns of the other side that only a removed join read are pruned by it
SET explain_query_plan_default = 'legacy'; -- one line per step
SET enable_parallel_replicas = 0; -- the joins of the plan are counted

DROP TABLE IF EXISTS t0;
DROP TABLE IF EXISTS t1;

CREATE TABLE t0 (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t1 (k UInt64, x UInt64, s String, i Int64, d Dynamic) ENGINE = MergeTree ORDER BY k;

INSERT INTO t0 VALUES (1, 1), (2, 2);
INSERT INTO t1 VALUES (1, 1, '1', 1, 1);

SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k = t1.s; -- { serverError NO_COMMON_TYPE }
SELECT t0.k FROM t1 RIGHT ANY JOIN t0 ON t0.k = t1.s; -- { serverError NO_COMMON_TYPE }
SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k = t1.d; -- { serverError ILLEGAL_COLUMN }

-- `ALL` with a unique other side.
SELECT 1 FROM (SELECT count() AS k FROM numbers(1)) AS a RIGHT JOIN (SELECT toInt64(1) AS k) AS b ON a.k <=> b.k; -- { serverError NO_COMMON_TYPE }
SELECT t0.k FROM t0 LEFT JOIN (SELECT k, any(s) AS s FROM t1 GROUP BY k) AS d ON t0.k = d.k AND t0.k = d.s; -- { serverError NO_COMMON_TYPE }

-- Each disjunct has keys of its own.
SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.x = t1.x OR t0.k = t1.s; -- { serverError NO_COMMON_TYPE }
SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.x = t1.x OR (t0.k = t1.k AND t0.k <=> t1.i); -- { serverError NO_COMMON_TYPE }
-- The disjuncts are read in order: this key comes before the disjunct without a key.
SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k = t1.s OR t0.x > t1.x; -- { serverError NO_COMMON_TYPE }
SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON indexHint(t0.k > 0) AND (t0.k = t1.s OR t0.x > t1.x); -- { serverError NO_COMMON_TYPE }

-- Keys that can be compared do not keep the join.
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k = t1.i) WHERE explain LIKE '%Join (%';
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k <=> t1.k) WHERE explain LIKE '%Join (%';
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.x = t1.x OR t0.k = t1.i) WHERE explain LIKE '%Join (%';
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.k = t1.d SETTINGS allow_dynamic_type_in_join_keys = 1) WHERE explain LIKE '%Join (%';

-- A disjunct without a key: the join is not executed by keys, so the types in the other disjuncts are not checked.
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.x > t1.x OR t0.k = t1.d) WHERE explain LIKE '%BlockNestedLoopJoin%';
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT ANY JOIN t1 ON t0.x > t1.x OR t0.k = t1.d) WHERE explain LIKE '%BlockNestedLoopJoin%' SETTINGS query_plan_remove_unused_joins = 0;

-- `InequalityJoin` takes the two inequalities and evaluates the equalities as a filter.
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT JOIN (SELECT k, any(x) AS x, any(i) AS i FROM t1 GROUP BY k) AS d ON t0.k = d.k AND t0.k <=> d.i AND t0.x < d.x AND t0.x > d.k SETTINGS join_algorithm = 'inequality,hash') WHERE explain LIKE '%InequalityJoin%';
SELECT count() FROM (EXPLAIN SELECT t0.k FROM t0 LEFT JOIN (SELECT k, any(x) AS x, any(i) AS i FROM t1 GROUP BY k) AS d ON t0.k = d.k AND t0.k <=> d.i AND t0.x < d.x AND t0.x > d.k SETTINGS join_algorithm = 'inequality,hash') WHERE explain LIKE '%InequalityJoin%' SETTINGS query_plan_remove_unused_joins = 0;

DROP TABLE t0;
DROP TABLE t1;
