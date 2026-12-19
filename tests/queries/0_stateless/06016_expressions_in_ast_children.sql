-- An expression of a query is a subtree of its AST, so whatever processes a query without knowing its kind
-- applies to the expression: the substitution of query parameters, the limits on the size and the depth of the AST,
-- the normalization of division and of set operations, the check of the query cache for non-deterministic functions,
-- the rename of a column.
-- These expressions used to be kept outside of the children of the AST, so all of that skipped them:
-- the function of `APPLY`, the partition of `CHECK TABLE`, the partitions of `BACKUP`,
-- the keys and the assignments of `TTL ... GROUP BY`, the conditions of a row policy.

CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree PARTITION BY a % 2 ORDER BY a;
INSERT INTO t SELECT number, number FROM numbers(10);

SELECT 'query parameters';
SET param_p = 1;
SET param_level = 0.5;
SELECT * APPLY(x -> x + {p:UInt64}) FROM t ORDER BY a LIMIT 1;
SELECT * APPLY(quantileExact({level:Float64})) FROM t;
CHECK TABLE t PARTITION {p:UInt64} SETTINGS check_query_single_value_result = 1;
BACKUP TABLE t PARTITION {p:UInt64} TO Null FORMAT Null;
SET param_n = 100;
CREATE TABLE t_ttl (a UInt64, b UInt64, d Date) ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(b) + {n:UInt64};
SELECT extract(create_table_query, 'SET b = max\\(b\\) \\+ _CAST\\(\\d+') FROM system.tables WHERE database = currentDatabase() AND name = 't_ttl';

SELECT 'size of the AST';
SET max_ast_elements = 40;
SELECT * APPLY(x -> x + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1) FROM t; -- { serverError TOO_BIG_AST }
SELECT * APPLY(quantiles(0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.1, 0.11, 0.12, 0.13, 0.14, 0.15, 0.16, 0.17, 0.18, 0.19, 0.2, 0.21, 0.22, 0.23, 0.24, 0.25, 0.26, 0.27, 0.28, 0.29, 0.3, 0.31, 0.32, 0.33, 0.34, 0.35, 0.36, 0.37, 0.38, 0.39, 0.4)) FROM t; -- { serverError TOO_BIG_AST }
CHECK TABLE t PARTITION tuple(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1); -- { serverError TOO_BIG_AST }
BACKUP TABLE t PARTITION tuple(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1) TO Null; -- { serverError TOO_BIG_AST }
CREATE TABLE t_big_ttl (a UInt64, b UInt64, d Date) ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(b) + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1; -- { serverError TOO_BIG_AST }
CREATE ROW POLICY p_06016 ON t USING a < 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 TO ALL; -- { serverError TOO_BIG_AST }
CREATE MASKING POLICY m_06016 ON t UPDATE b = 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 TO ALL; -- { serverError TOO_BIG_AST }
CREATE MASKING POLICY m_06016 ON t UPDATE b = 0 WHERE a < 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 TO ALL; -- { serverError TOO_BIG_AST }
SET max_ast_elements = DEFAULT;

SELECT 'depth of the AST';
SET max_ast_depth = 12;
SELECT * APPLY(x -> negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(x))))))))))))) FROM t; -- { serverError TOO_DEEP_AST }
CREATE ROW POLICY p_06016 ON t USING negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(negate(a)))))))))))) TO ALL; -- { serverError TOO_DEEP_AST }
SET max_ast_depth = DEFAULT;

SELECT 'division';
SET sql_compatible_division_for_integers = 1;
SELECT a / 2 FROM t WHERE a = 5;
SELECT * APPLY(x -> x / 2) FROM t WHERE a = 5;
-- The meaning of the division in a condition that is stored is the one of the query that creates the policy.
CREATE ROW POLICY p_06016 ON t USING a / 2 = 2 TO ALL;
SET sql_compatible_division_for_integers = 0;
SELECT a FROM t ORDER BY a;
DROP ROW POLICY p_06016 ON t;

SELECT 'set operations';
SELECT * APPLY(x -> x + (SELECT sum(c) FROM (SELECT 1 AS c UNION ALL SELECT 2 AS c))) FROM t WHERE a = 5;
-- The mode of a set operation in a condition that is stored is the one of the query that creates the policy.
CREATE ROW POLICY p_06016 ON t USING a IN (SELECT 1 UNION SELECT 2) TO ALL; -- { serverError EXPECTED_ALL_OR_DISTINCT }
SET union_default_mode = 'DISTINCT';
CREATE ROW POLICY p_06016 ON t USING a IN (SELECT 1 UNION SELECT 2) TO ALL;
SET union_default_mode = '';
SELECT select_filter FROM system.row_policies WHERE short_name = 'p_06016' AND database = currentDatabase();
DROP ROW POLICY p_06016 ON t;

SELECT 'query cache';
SELECT * APPLY(x -> x + rand()) FROM t SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS }
-- The function of `APPLY(f)` is a name, not an expression, so there is no function to find among the children.
SELECT * APPLY(rand) FROM t SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NONDETERMINISTIC_FUNCTIONS }
SELECT * APPLY(toString) FROM t WHERE a = 5 SETTINGS use_query_cache = 1;

SELECT 'rename of a column';
-- The assignments are idempotent: the rows of a group are aggregated again by every merge.
CREATE TABLE t_rename (a UInt64, b UInt64, c UInt64, d Date) ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(c), c = max(c);
ALTER TABLE t_rename RENAME COLUMN c TO renamed;
SELECT extract(create_table_query, 'SET \\w+ = max\\(\\w+\\), \\w+ = max\\(\\w+\\)') FROM system.tables WHERE database = currentDatabase() AND name = 't_rename';
-- The column that is assigned is a name in the assignment, not an identifier.
ALTER TABLE t_rename RENAME COLUMN b TO target;
SELECT extract(create_table_query, 'SET \\w+ = max\\(\\w+\\), \\w+ = max\\(\\w+\\)') FROM system.tables WHERE database = currentDatabase() AND name = 't_rename';
INSERT INTO t_rename VALUES (1, 1, 5, '2000-01-01'), (1, 2, 7, '2000-01-01'), (2, 3, 9, '2000-01-01');
OPTIMIZE TABLE t_rename FINAL;
SELECT a, target, renamed FROM t_rename ORDER BY a;

DROP TABLE t_rename;
DROP TABLE t_ttl;
DROP TABLE t;
