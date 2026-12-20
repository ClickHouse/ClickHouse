-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_shared_subexpressions;
CREATE TABLE t_substrait_shared_subexpressions (x Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_substrait_shared_subexpressions VALUES (1);

SET max_expanded_ast_elements = 250;

SELECT count() FROM (EXPLAIN SUBSTRAIT
    SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (
    SELECT x + x AS x FROM t_substrait_shared_subexpressions)))));

EXPLAIN SUBSTRAIT
    SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (
    SELECT x + x AS x FROM t_substrait_shared_subexpressions))))); -- { serverError TOO_BIG_AST }

-- The limit is for the whole plan, so two branches of 5 levels do not fit either.
EXPLAIN SUBSTRAIT
    SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (
    SELECT x + x AS x FROM t_substrait_shared_subexpressions))))
    UNION ALL
    SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (SELECT x + x AS x FROM (
    SELECT x + x AS x FROM t_substrait_shared_subexpressions)))); -- { serverError TOO_BIG_AST }

DROP TABLE t_substrait_shared_subexpressions;
