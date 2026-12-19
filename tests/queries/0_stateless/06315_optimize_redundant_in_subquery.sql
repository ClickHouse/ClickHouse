-- Test for OptimizeRedundantInSubqueryPass: `k IN (SELECT k FROM t)` is removed from the filter of a query that reads `t`.

SET enable_analyzer = 1;
SET optimize_redundant_in_subquery = 1;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_other;
DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_replacing;

CREATE TABLE t
(
    k UInt64,
    s String,
    lc LowCardinality(String),
    f Float64,
    d Date,
    n Nullable(UInt64),
    arr Array(UInt64),
    k_default UInt64 DEFAULT 42,
    k_alias UInt64 ALIAS k + 1,
    x UInt64
)
ENGINE = MergeTree ORDER BY k SAMPLE BY k;

INSERT INTO t (k, s, lc, f, d, n, arr, x) VALUES
    (1, 'a', 'a', 1.5, '2026-01-01', 1, [1], 10),
    (2, 'b', 'b', nan, '2026-01-02', NULL, [], 20),
    (3, 'c', 'c', -nan, '2026-01-03', 3, [3, 3], 30),
    (4, '', '', -0., '2026-01-04', NULL, [4], 40),
    (5, 'e', 'e', 0., '2026-01-05', 5, [], 50);

CREATE TABLE t_other (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_other VALUES (1), (2);

CREATE TABLE t_memory (k UInt64) ENGINE = Memory;
INSERT INTO t_memory VALUES (1), (2);

SELECT '-- Removed';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE t.k IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE s IN (SELECT s FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE lc IN (SELECT lc FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE d IN (SELECT DISTINCT d FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k GLOBAL IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t AS a WHERE a.k IN (SELECT b.k FROM t AS b);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t PREWHERE k IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t) SETTINGS transform_null_in = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t WHERE k IN (SELECT k FROM t) GROUP BY x;

SELECT '-- Removed from a conjunction';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE x > 10 AND k IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE x > 10 AND k IN (SELECT k FROM t) AND x < 50;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE (x > 10 AND k IN (SELECT k FROM t)) AND (s IN (SELECT s FROM t) AND x < 50);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t) AND s IN (SELECT s FROM t);
-- `f` alone is not a valid filter, so it is kept in `and`.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE f AND k IN (SELECT k FROM t);

SELECT '-- Kept';
-- Nullable: NULL is not in the set.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE n IN (SELECT n FROM t);
-- Not a scalar type.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE arr IN (SELECT arr FROM t);
-- Columns with a default expression or an alias.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k_default IN (SELECT k_default FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k_alias IN (SELECT k_alias FROM t);
-- Different columns, an expression, another table, another engine.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT x FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k + 0 FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k + 0 IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t_other);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t_memory WHERE k IN (SELECT k FROM t_memory);
-- The subquery filters rows.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t WHERE x > 10);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t ORDER BY k LIMIT 2);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t GROUP BY k HAVING count() > 1);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t SAMPLE 1 / 2);
-- Not a conjunct of the filter, or negated.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE x > 10 OR k IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k NOT IN (SELECT k FROM t);
-- Not only `t` in FROM.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT t.k FROM t JOIN t_other ON t.k = t_other.k WHERE t.k IN (SELECT k FROM t);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t ARRAY JOIN arr AS a WHERE k IN (SELECT k FROM t);
-- The setting is disabled.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t WHERE k IN (SELECT k FROM t) SETTINGS optimize_redundant_in_subquery = 0;

SELECT '-- Results';
SELECT k FROM t WHERE k IN (SELECT k FROM t) ORDER BY k;
SELECT k FROM t WHERE x > 10 AND s IN (SELECT s FROM t) ORDER BY k;
-- NaN and signed zeros: each value is found in the set.
SELECT count() FROM t WHERE f IN (SELECT f FROM t) SETTINGS optimize_redundant_in_subquery = 0;
SELECT count() FROM t WHERE f IN (SELECT f FROM t);
-- An alias of the condition, used in the projection.
SELECT k, k IN (SELECT k FROM t) AS c FROM t WHERE c ORDER BY k;
-- Rows with NULL are not returned.
SELECT k FROM t WHERE n IN (SELECT n FROM t) ORDER BY k;

SELECT '-- ReplacingMergeTree with FINAL';
CREATE TABLE t_replacing (id UInt64, k UInt64) ENGINE = ReplacingMergeTree ORDER BY id;
SYSTEM STOP MERGES t_replacing;
INSERT INTO t_replacing VALUES (1, 10), (2, 20);
INSERT INTO t_replacing VALUES (1, 11);
SELECT id, k FROM t_replacing FINAL WHERE k IN (SELECT k FROM t_replacing FINAL) ORDER BY id;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT id, k FROM t_replacing FINAL WHERE k IN (SELECT k FROM t_replacing FINAL);
-- Only the outer read has FINAL: the condition is kept, because the reads have different modifiers.
SELECT id, k FROM t_replacing FINAL WHERE k IN (SELECT k FROM t_replacing) ORDER BY id;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT id, k FROM t_replacing FINAL WHERE k IN (SELECT k FROM t_replacing);
-- Only the subquery has FINAL: the value 10 is not in the set.
SELECT id, k FROM t_replacing WHERE k IN (SELECT k FROM t_replacing FINAL) ORDER BY id, k;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT id, k FROM t_replacing WHERE k IN (SELECT k FROM t_replacing FINAL);
-- The `final` setting applies `FINAL` to both reads.
SELECT id, k FROM t_replacing WHERE k IN (SELECT k FROM t_replacing) ORDER BY id SETTINGS final = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT id, k FROM t_replacing WHERE k IN (SELECT k FROM t_replacing) SETTINGS final = 1;

DROP TABLE t;
DROP TABLE t_other;
DROP TABLE t_memory;
DROP TABLE t_replacing;
