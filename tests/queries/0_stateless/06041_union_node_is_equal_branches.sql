-- GROUP BY validation looks up every SELECT expression among the GROUP BY keys by its tree hash and
-- `isEqualLocal` (src/Analyzer/ValidationUtils.cpp). When such an expression holds a UNION subquery,
-- UnionNode::updateTreeHashImpl and UnionNode::isEqualImpl decide, so two UNION subqueries that
-- differ in a recursive-CTE binding, in a CTE property, in the union mode or in the union-level
-- SETTINGS clause have to be told apart. Were they taken for one expression, `number` would be
-- accepted outside GROUP BY, against docs/reference/statements/select/group-by.mdx: every
-- expression in SELECT must be built from GROUP BY keys or from aggregate functions. The union
-- and CTE shapes follow docs/reference/statements/select/union.mdx and
-- docs/reference/statements/select/with.mdx.

-- Both unions are the same expression: accepted, and the three numbers fall into the two
-- IN results.
SELECT number IN (SELECT 1 UNION ALL SELECT 2) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION ALL SELECT 2)
ORDER BY 1;

-- A differing pair with `number` listed in GROUP BY: accepted, and IN is evaluated against the
-- union written in SELECT, so 1 and 2 are found and 0 is not.
SELECT number IN (SELECT 1 UNION ALL SELECT 2) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION DISTINCT SELECT 2), number
ORDER BY 1;

-- Below, `number` is left out of GROUP BY, so each query is accepted only if its two unions are
-- taken for one expression. Each pair is built so that the two UnionNodes differ in exactly one
-- of the properties that UnionNode::isEqualImpl compares and in nothing else: same is_subquery,
-- same is_cte, same CTE name, same arms.

-- A recursive-CTE binding against none. Both CTEs are named `r` and both are declared RECURSIVE,
-- so the union of the first one carries a recursive_cte_table and the union of the second one
-- does not, while the compared CTE name and all CTE flags are equal. (The arms of a
-- self-referencing CTE necessarily mention the CTE, so this one property cannot be varied with
-- the arms held equal.)
SELECT number IN (WITH RECURSIVE r AS
    (SELECT toUInt8(1) AS n UNION ALL SELECT toUInt8(n + 1) AS n FROM r WHERE n < 3)
    SELECT n FROM r) FROM numbers(3)
GROUP BY number IN (WITH RECURSIVE r AS
    (SELECT toUInt8(1) AS n UNION ALL SELECT toUInt8(2) AS n)
    SELECT n FROM r); -- { serverError NOT_AN_AGGREGATE }

-- MATERIALIZED against not materialized. The inner WITH shadows the outer one, so both unions
-- are CTEs named `a` over the same two arms and only is_materialized differs.
WITH a AS MATERIALIZED (SELECT 1 AS n UNION ALL SELECT 2 AS n)
SELECT number IN (SELECT n FROM a) FROM numbers(3)
GROUP BY number IN (WITH a AS (SELECT 1 AS n UNION ALL SELECT 2 AS n) SELECT n FROM a)
SETTINGS enable_materialized_cte = 0; -- { serverError NOT_AN_AGGREGATE }

-- RECURSIVE against not recursive, the same way: both unions are CTEs named `s` over the same
-- two arms, neither of them self-referencing, and only is_recursive_cte differs.
WITH RECURSIVE s AS (SELECT 1 AS n UNION ALL SELECT 2 AS n)
SELECT number IN (SELECT n FROM s) FROM numbers(3)
GROUP BY number IN (WITH s AS (SELECT 1 AS n UNION ALL SELECT 2 AS n) SELECT n FROM s); -- { serverError NOT_AN_AGGREGATE }

-- A CTE name against no CTE name: the union named directly as the right side of IN keeps the
-- name `c`, the one written inline has none, and nothing else differs.
WITH c AS (SELECT 1 AS n UNION ALL SELECT 2 AS n)
SELECT number IN (c) FROM numbers(3)
GROUP BY number IN (SELECT 1 AS n UNION ALL SELECT 2 AS n); -- { serverError NOT_AN_AGGREGATE }

-- UNION ALL against UNION DISTINCT: only the union mode differs.
SELECT number IN (SELECT 1 UNION ALL SELECT 2) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION DISTINCT SELECT 2); -- { serverError NOT_AN_AGGREGATE }

-- Below, the same SETTINGS clause sits on the last arm of both unions, so the arms stay equal.
-- A trailing clause of an unparenthesized arm is query-level and is kept on the union as well
-- (QueryTreeBuilder::buildSelectWithUnionExpression with
-- ASTSelectIntersectExceptQuery::getTrailingSettings), while a parenthesized arm keeps it for
-- itself. So the only difference is the union-level clause.

-- a union-level setting change
SELECT number IN (SELECT 1 UNION ALL SELECT 2 SETTINGS max_block_size = 100) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION ALL (SELECT 2 SETTINGS max_block_size = 100)); -- { serverError NOT_AN_AGGREGATE }

-- a union-level setting reset to its default
SELECT number IN (SELECT 1 UNION ALL SELECT 2 SETTINGS max_block_size = DEFAULT) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION ALL (SELECT 2 SETTINGS max_block_size = DEFAULT)); -- { serverError NOT_AN_AGGREGATE }

-- a union-level query parameter
SELECT number IN (SELECT 1 UNION ALL SELECT 2 SETTINGS param_x = 1) FROM numbers(3)
GROUP BY number IN (SELECT 1 UNION ALL (SELECT 2 SETTINGS param_x = 1)); -- { serverError NOT_AN_AGGREGATE }

-- A column alias list only renames the columns of a subquery. Here it renames `x` to `x`, so the two IN subqueries
-- are one expression and the query is accepted.
SELECT number IN (SELECT x FROM (SELECT 1 AS x) AS t(x)) FROM numbers(3)
GROUP BY number IN (SELECT x FROM (SELECT 1 AS x) AS t)
ORDER BY 1;

-- A list that renames the column to another name makes another expression.
SELECT number IN (SELECT y FROM (SELECT 1 AS x) AS t(y)) FROM numbers(3)
GROUP BY number IN (SELECT x FROM (SELECT 1 AS x) AS t); -- { serverError NOT_AN_AGGREGATE }
