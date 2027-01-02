-- A filter is not merged with the expressions below it when its condition would then exceed max_expanded_ast_elements.
-- The condition of this nested `a + a` chain expands to 2^(depth + 2) + 1 nodes: 1048577 at depth 18, 16385 at depth 12.
-- Also checked: index and projection analysis skip such a condition. At depth 12 the filters are merged and analyzed.

EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT count() FROM (SELECT a17 + a17 AS a18 FROM (SELECT a16 + a16 AS a17 FROM (SELECT a15 + a15 AS a16 FROM (SELECT a14 + a14 AS a15 FROM (SELECT a13 + a13 AS a14 FROM (SELECT a12 + a12 AS a13 FROM (SELECT a11 + a11 AS a12 FROM (SELECT a10 + a10 AS a11 FROM (SELECT a9 + a9 AS a10 FROM (SELECT a8 + a8 AS a9 FROM (SELECT a7 + a7 AS a8 FROM (SELECT a6 + a6 AS a7 FROM (SELECT a5 + a5 AS a6 FROM (SELECT a4 + a4 AS a5 FROM (SELECT a3 + a3 AS a4 FROM (SELECT a2 + a2 AS a3 FROM (SELECT a1 + a1 AS a2 FROM (SELECT val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1)))))))))))))))))))) WHERE a18 <= 0;

SELECT count() FROM (SELECT a17 + a17 AS a18 FROM (SELECT a16 + a16 AS a17 FROM (SELECT a15 + a15 AS a16 FROM (SELECT a14 + a14 AS a15 FROM (SELECT a13 + a13 AS a14 FROM (SELECT a12 + a12 AS a13 FROM (SELECT a11 + a11 AS a12 FROM (SELECT a10 + a10 AS a11 FROM (SELECT a9 + a9 AS a10 FROM (SELECT a8 + a8 AS a9 FROM (SELECT a7 + a7 AS a8 FROM (SELECT a6 + a6 AS a7 FROM (SELECT a5 + a5 AS a6 FROM (SELECT a4 + a4 AS a5 FROM (SELECT a3 + a3 AS a4 FROM (SELECT a2 + a2 AS a3 FROM (SELECT a1 + a1 AS a2 FROM (SELECT val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1)))))))))))))))))))) WHERE a18 <= 0;

EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT count() FROM (SELECT a11 + a11 AS a12 FROM (SELECT a10 + a10 AS a11 FROM (SELECT a9 + a9 AS a10 FROM (SELECT a8 + a8 AS a9 FROM (SELECT a7 + a7 AS a8 FROM (SELECT a6 + a6 AS a7 FROM (SELECT a5 + a5 AS a6 FROM (SELECT a4 + a4 AS a5 FROM (SELECT a3 + a3 AS a4 FROM (SELECT a2 + a2 AS a3 FROM (SELECT a1 + a1 AS a2 FROM (SELECT val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1)))))))))))))) WHERE a12 <= 0;

EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT count() FROM (SELECT a11 + a11 AS a12 FROM (SELECT a10 + a10 AS a11 FROM (SELECT a9 + a9 AS a10 FROM (SELECT a8 + a8 AS a9 FROM (SELECT a7 + a7 AS a8 FROM (SELECT a6 + a6 AS a7 FROM (SELECT a5 + a5 AS a6 FROM (SELECT a4 + a4 AS a5 FROM (SELECT a3 + a3 AS a4 FROM (SELECT a2 + a2 AS a3 FROM (SELECT a1 + a1 AS a2 FROM (SELECT val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1)))))))))))))) WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 1000;

EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT count() FROM (SELECT val, a17 + a17 AS a18 FROM (SELECT val, a16 + a16 AS a17 FROM (SELECT val, a15 + a15 AS a16 FROM (SELECT val, a14 + a14 AS a15 FROM (SELECT val, a13 + a13 AS a14 FROM (SELECT val, a12 + a12 AS a13 FROM (SELECT val, a11 + a11 AS a12 FROM (SELECT val, a10 + a10 AS a11 FROM (SELECT val, a9 + a9 AS a10 FROM (SELECT val, a8 + a8 AS a9 FROM (SELECT val, a7 + a7 AS a8 FROM (SELECT val, a6 + a6 AS a7 FROM (SELECT val, a5 + a5 AS a6 FROM (SELECT val, a4 + a4 AS a5 FROM (SELECT val, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1))))))))))))))))))) WHERE val >= 0) WHERE a18 <= 0 SETTINGS query_plan_split_filter = 0, query_plan_merge_filters = 1;

EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT count() FROM (SELECT val, a11 + a11 AS a12 FROM (SELECT val, a10 + a10 AS a11 FROM (SELECT val, a9 + a9 AS a10 FROM (SELECT val, a8 + a8 AS a9 FROM (SELECT val, a7 + a7 AS a8 FROM (SELECT val, a6 + a6 AS a7 FROM (SELECT val, a5 + a5 AS a6 FROM (SELECT val, a4 + a4 AS a5 FROM (SELECT val, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM (SELECT number - 1 AS val FROM numbers(1, 1))))))))))))) WHERE val >= 0) WHERE a12 <= 0 SETTINGS query_plan_split_filter = 0, query_plan_merge_filters = 1;

DROP TABLE IF EXISTS t_05872;
CREATE TABLE t_05872 (val Int64, PROJECTION p (SELECT val, count() GROUP BY val)) ENGINE = MergeTree ORDER BY val;
INSERT INTO t_05872 VALUES (0);

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT val, a17 + a17 AS a18 FROM (SELECT val, a16 + a16 AS a17 FROM (SELECT val, a15 + a15 AS a16 FROM (SELECT val, a14 + a14 AS a15 FROM (SELECT val, a13 + a13 AS a14 FROM (SELECT val, a12 + a12 AS a13 FROM (SELECT val, a11 + a11 AS a12 FROM (SELECT val, a10 + a10 AS a11 FROM (SELECT val, a9 + a9 AS a10 FROM (SELECT val, a8 + a8 AS a9 FROM (SELECT val, a7 + a7 AS a8 FROM (SELECT val, a6 + a6 AS a7 FROM (SELECT val, a5 + a5 AS a6 FROM (SELECT val, a4 + a4 AS a5 FROM (SELECT val, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM (SELECT val FROM t_05872))))))))))))))))))) WHERE a18 <= 0 AND val = 0 SETTINGS optimize_use_projections = 0, enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition%';

SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT val, a11 + a11 AS a12 FROM (SELECT val, a10 + a10 AS a11 FROM (SELECT val, a9 + a9 AS a10 FROM (SELECT val, a8 + a8 AS a9 FROM (SELECT val, a7 + a7 AS a8 FROM (SELECT val, a6 + a6 AS a7 FROM (SELECT val, a5 + a5 AS a6 FROM (SELECT val, a4 + a4 AS a5 FROM (SELECT val, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM (SELECT val FROM t_05872))))))))))))) WHERE a12 <= 0 AND val = 0 SETTINGS optimize_use_projections = 0, enable_parallel_replicas = 0) WHERE explain ILIKE '%Condition%';

SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT count() FROM (SELECT val, a17 + a17 AS a18 FROM (SELECT val, a16 + a16 AS a17 FROM (SELECT val, a15 + a15 AS a16 FROM (SELECT val, a14 + a14 AS a15 FROM (SELECT val, a13 + a13 AS a14 FROM (SELECT val, a12 + a12 AS a13 FROM (SELECT val, a11 + a11 AS a12 FROM (SELECT val, a10 + a10 AS a11 FROM (SELECT val, a9 + a9 AS a10 FROM (SELECT val, a8 + a8 AS a9 FROM (SELECT val, a7 + a7 AS a8 FROM (SELECT val, a6 + a6 AS a7 FROM (SELECT val, a5 + a5 AS a6 FROM (SELECT val, a4 + a4 AS a5 FROM (SELECT val, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM (SELECT val FROM t_05872))))))))))))))))))) WHERE a18 <= 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';

DROP TABLE t_05872;

-- Projection analysis uses the limit of the query with the filter, not the one of the nested query with the read.
DROP VIEW IF EXISTS v_05872_low;
DROP VIEW IF EXISTS v_05872_high;
DROP TABLE IF EXISTS t_05872_limits;
CREATE TABLE t_05872_limits (val Int64, v Int64, PROJECTION p (SELECT val, count() GROUP BY val), PROJECTION n (SELECT val, v ORDER BY v))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_05872_limits SELECT number, number FROM numbers(100000);
CREATE VIEW v_05872_low AS SELECT val, v, a11 + a11 AS a12 FROM (SELECT val, v, a10 + a10 AS a11 FROM (SELECT val, v, a9 + a9 AS a10 FROM (SELECT val, v, a8 + a8 AS a9 FROM (SELECT val, v, a7 + a7 AS a8 FROM (SELECT val, v, a6 + a6 AS a7 FROM (SELECT val, v, a5 + a5 AS a6 FROM (SELECT val, v, a4 + a4 AS a5 FROM (SELECT val, v, a3 + a3 AS a4 FROM (SELECT val, v, a2 + a2 AS a3 FROM (SELECT val, v, a1 + a1 AS a2 FROM (SELECT val, v, val + val AS a1 FROM t_05872_limits))))))))))) SETTINGS max_expanded_ast_elements = 1000;
CREATE VIEW v_05872_high AS SELECT val, v, a11 + a11 AS a12 FROM (SELECT val, v, a10 + a10 AS a11 FROM (SELECT val, v, a9 + a9 AS a10 FROM (SELECT val, v, a8 + a8 AS a9 FROM (SELECT val, v, a7 + a7 AS a8 FROM (SELECT val, v, a6 + a6 AS a7 FROM (SELECT val, v, a5 + a5 AS a6 FROM (SELECT val, v, a4 + a4 AS a5 FROM (SELECT val, v, a3 + a3 AS a4 FROM (SELECT val, v, a2 + a2 AS a3 FROM (SELECT val, v, a1 + a1 AS a2 FROM (SELECT val, v, val + val AS a1 FROM t_05872_limits))))))))))) SETTINGS max_expanded_ast_elements = 500000;
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT count() FROM v_05872_high WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 1000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT DISTINCT val FROM v_05872_high WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 1000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT val FROM v_05872_high WHERE v = 5 AND a12 <= 0 SETTINGS max_expanded_ast_elements = 1000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT count() FROM v_05872_low WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 500000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT DISTINCT val FROM v_05872_low WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 500000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
SELECT replace(trimLeft(explain), currentDatabase(), 'default') FROM (EXPLAIN SELECT val FROM v_05872_low WHERE v = 5 AND a12 <= 0 SETTINGS max_expanded_ast_elements = 500000, optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0) WHERE explain LIKE '%ReadFrom%';
DROP VIEW v_05872_low;
DROP VIEW v_05872_high;
DROP TABLE t_05872_limits;

-- The walk of index analysis ends at such a condition: a LIMIT above it does not reach the source,
SELECT a12 FROM (SELECT a11 + a11 AS a12 FROM (SELECT a10 + a10 AS a11 FROM (SELECT a9 + a9 AS a10 FROM (SELECT a8 + a8 AS a9 FROM (SELECT a7 + a7 AS a8 FROM (SELECT a6 + a6 AS a7 FROM (SELECT a5 + a5 AS a6 FROM (SELECT a4 + a4 AS a5 FROM (SELECT a3 + a3 AS a4 FROM (SELECT a2 + a2 AS a3 FROM (SELECT a1 + a1 AS a2 FROM (SELECT val + val AS a1 FROM (SELECT number AS val FROM numbers(10)))))))))))))) WHERE a12 > 0 LIMIT 1 OFFSET 1 SETTINGS max_expanded_ast_elements = 1000;

-- and the query condition cache does not store its result under the key of another filter.
DROP TABLE IF EXISTS t_05872_memory;
CREATE TABLE t_05872_memory (k UInt64) ENGINE = Memory;
INSERT INTO t_05872_memory VALUES (0);
SELECT k FROM (SELECT k, a12 FROM (SELECT k, a11 + a11 AS a12 FROM (SELECT k, a10 + a10 AS a11 FROM (SELECT k, a9 + a9 AS a10 FROM (SELECT k, a8 + a8 AS a9 FROM (SELECT k, a7 + a7 AS a8 FROM (SELECT k, a6 + a6 AS a7 FROM (SELECT k, a5 + a5 AS a6 FROM (SELECT k, a4 + a4 AS a5 FROM (SELECT k, a3 + a3 AS a4 FROM (SELECT k, a2 + a2 AS a3 FROM (SELECT k, a1 + a1 AS a2 FROM (SELECT k, val + val AS a1 FROM (SELECT k, k AS val FROM t_05872_memory))))))))))))) WHERE a12 > 0) WHERE k = 0 SETTINGS max_expanded_ast_elements = 1000, query_plan_merge_filters = 0, query_plan_filter_push_down = 0, optimize_move_to_prewhere = 0, use_query_condition_cache = 1;
SELECT k FROM (SELECT k, a12 FROM (SELECT k, a11 + a11 AS a12 FROM (SELECT k, a10 + a10 AS a11 FROM (SELECT k, a9 + a9 AS a10 FROM (SELECT k, a8 + a8 AS a9 FROM (SELECT k, a7 + a7 AS a8 FROM (SELECT k, a6 + a6 AS a7 FROM (SELECT k, a5 + a5 AS a6 FROM (SELECT k, a4 + a4 AS a5 FROM (SELECT k, a3 + a3 AS a4 FROM (SELECT k, a2 + a2 AS a3 FROM (SELECT k, a1 + a1 AS a2 FROM (SELECT k, val + val AS a1 FROM (SELECT k, k AS val FROM t_05872_memory))))))))))))) WHERE a12 >= 0) WHERE k = 0 SETTINGS max_expanded_ast_elements = 1000, query_plan_merge_filters = 0, query_plan_filter_push_down = 0, optimize_move_to_prewhere = 0, use_query_condition_cache = 1;
DROP TABLE t_05872_memory;

-- An implied indexHint pushed below the aggregation counts its condition too.
EXPLAIN actions = 0, compact = 0, pretty = 0, description = 0
SELECT a12, max(v) FROM (SELECT v, a11 + a11 AS a12 FROM (SELECT v, a10 + a10 AS a11 FROM (SELECT v, a9 + a9 AS a10 FROM (SELECT v, a8 + a8 AS a9 FROM (SELECT v, a7 + a7 AS a8 FROM (SELECT v, a6 + a6 AS a7 FROM (SELECT v, a5 + a5 AS a6 FROM (SELECT v, a4 + a4 AS a5 FROM (SELECT v, a3 + a3 AS a4 FROM (SELECT v, a2 + a2 AS a3 FROM (SELECT v, a1 + a1 AS a2 FROM (SELECT v, val + val AS a1 FROM (SELECT number - 1 AS val, number AS v FROM numbers(1, 1)))))))))))))) GROUP BY a12 HAVING a12 < max(v) AND max(v) < toUInt64(5) SETTINGS optimize_and_compare_chain = 1, max_expanded_ast_elements = 1000;

-- A `PREWHERE` on a view is rejected when the view makes its condition too large for the read. A smaller one is moved.
DROP VIEW IF EXISTS v_05872;
DROP TABLE IF EXISTS t_05872_view;
CREATE TABLE t_05872_view (val Int64) ENGINE = MergeTree ORDER BY val;
INSERT INTO t_05872_view VALUES (0);
CREATE VIEW v_05872 AS SELECT val, a3, a11 + a11 AS a12 FROM (SELECT val, a3, a10 + a10 AS a11 FROM (SELECT val, a3, a9 + a9 AS a10 FROM (SELECT val, a3, a8 + a8 AS a9 FROM (SELECT val, a3, a7 + a7 AS a8 FROM (SELECT val, a3, a6 + a6 AS a7 FROM (SELECT val, a3, a5 + a5 AS a6 FROM (SELECT val, a3, a4 + a4 AS a5 FROM (SELECT val, a3, a3 + a3 AS a4 FROM (SELECT val, a2 + a2 AS a3 FROM (SELECT val, a1 + a1 AS a2 FROM (SELECT val, val + val AS a1 FROM t_05872_view)))))))))));
SELECT count() FROM v_05872 PREWHERE a12 <= 0;
SELECT count() FROM v_05872 PREWHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 1000; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM v_05872 PREWHERE a3 <= 0 SETTINGS max_expanded_ast_elements = 1000;
SELECT count() FROM v_05872 WHERE a12 <= 0 SETTINGS max_expanded_ast_elements = 1000;
DROP VIEW v_05872;
DROP TABLE t_05872_view;
