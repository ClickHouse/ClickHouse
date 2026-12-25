EXPLAIN AST CREATE VIEW test_view_1_03280 (a, b] AS SELECT 1, 2; -- { clientError SYNTAX_ERROR }

EXPLAIN AST CREATE VIEW test_view_1_03280 ((a, b)) AS SELECT 1, 2; -- { clientError SYNTAX_ERROR }

SELECT b FROM
(
    SELECT number, number*2
    FROM numbers(2)
) AS x (a, b);

SELECT a FROM
(
    SELECT number, number*2
    FROM numbers(2)
) AS x (a, b);

SELECT a FROM
(
    SELECT number, number*2
    FROM numbers(2)
) AS x (a); -- { serverError BAD_ARGUMENTS }

SELECT c FROM
(
    SELECT number, number*2
    FROM numbers(2)
) as x (a, b); -- { serverError UNKNOWN_IDENTIFIER }

DROP VIEW IF EXISTS test_view_03280;

CREATE VIEW test_view_03280 (a,b) AS SELECT 1, 2;

SELECT a FROM test_view_03280;

SELECT b FROM test_view_03280;

SELECT c FROM test_view_03280;  -- { serverError UNKNOWN_IDENTIFIER }

DROP VIEW IF EXISTS test_view_03280;

CREATE VIEW test_view_1_03280 (a) AS SELECT 1, 2; -- { serverError BAD_ARGUMENTS }

WITH t (a, b) AS (
    SELECT 1, 2
)
SELECT a
FROM t;

WITH t (a, b) AS (
    SELECT 1, 2
)
SELECT b
FROM t;

WITH t (a) AS (
    SELECT * FROM numbers(1)
)
SELECT a
FROM t;

explain query tree dump_ast = 1 WITH t (a, b) AS (SELECT 1, 2) SELECT b FROM t;

WITH t (a) AS (
    SELECT 1, 2
)
SELECT b
FROM t; -- { serverError BAD_ARGUMENTS }

WITH t (a, b) AS (
    SELECT 1, 2
)
SELECT c
FROM t; -- { serverError UNKNOWN_IDENTIFIER }

-- A column alias list is part of a CTE definition: the inner `cte_shadow_03280(y)` reads the outer
-- `cte_shadow_03280(dummy)`, not the table, so the result is 0 + 1 + 1.
DROP TABLE IF EXISTS cte_shadow_03280;
CREATE TABLE cte_shadow_03280 (dummy UInt8) ENGINE = Memory;
INSERT INTO cte_shadow_03280 VALUES (0);
WITH cte_shadow_03280(dummy) AS (SELECT dummy + 1 AS dummy FROM cte_shadow_03280)
SELECT * FROM (WITH cte_shadow_03280(y) AS (SELECT dummy + 1 AS dummy FROM cte_shadow_03280) SELECT y FROM cte_shadow_03280);
DROP TABLE cte_shadow_03280;
