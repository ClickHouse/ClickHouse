-- A recursive member of a recursive CTE with `USING KEY` reads two tables that exist only in its scope:
-- the working table `<cte_name>` and the accumulated state `<cte_name>_settled`. There they have priority
-- over a common table expression of the same name, even if the member declares it itself, while a subquery
-- of the member that declares such a name reads what it declares. A view has to resolve the names the same
-- way as the query it was created from: each case prints the result of the query and then of the view.

SET enable_analyzer = 1;
SET allow_experimental_keyed_recursive_cte = 1;

-- If the member read the common table expression it declares, the recursion would stop at 1.
SELECT 'the member declares the name of the accumulated state, a subquery reads it';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

CREATE VIEW v_subquery AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

SELECT * FROM v_subquery;

SELECT 'the member declares the name of the accumulated state, a join reads it';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT t.k + 1 FROM t INNER JOIN t_settled AS s ON s.k = t.k WHERE t.k < 3
)
SELECT max(k), count() FROM t;

CREATE VIEW v_join AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT t.k + 1 FROM t INNER JOIN t_settled AS s ON s.k = t.k WHERE t.k < 3
)
SELECT max(k), count() FROM t;

SELECT * FROM v_join;

SELECT 'the member in parentheses declares the name of the accumulated state';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    (WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled))
)
SELECT max(k), count() FROM t;

CREATE VIEW v_parentheses AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    (WITH t_settled AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled))
)
SELECT max(k), count() FROM t;

SELECT * FROM v_parentheses;

SELECT 'the member declares the name of the accumulated state and another CTE that reads it';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k), other AS (SELECT k FROM t_settled)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM other)
)
SELECT max(k), count() FROM t;

CREATE VIEW v_other_cte AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t_settled AS (SELECT toUInt64(100) AS k), other AS (SELECT k FROM t_settled)
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM other)
)
SELECT max(k), count() FROM t;

SELECT * FROM v_other_cte;

-- The subquery has a scope of its own: it reads the common table expression, so the recursion stops at 1.
SELECT 'a subquery of the member declares the name of the accumulated state';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (WITH t_settled AS (SELECT toUInt64(100) AS k) SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

CREATE VIEW v_nested AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (WITH t_settled AS (SELECT toUInt64(100) AS k) SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

SELECT * FROM v_nested;

SELECT 'the member declares the name of the recursive CTE';
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3
)
SELECT max(k), count() FROM t;

CREATE VIEW v_own_name AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    WITH t AS (SELECT toUInt64(100) AS k)
    SELECT k + 1 FROM t WHERE k < 3
)
SELECT max(k), count() FROM t;

SELECT * FROM v_own_name;

SELECT 'an enclosing query declares the name of the recursive CTE';
WITH t AS (SELECT toUInt64(100) AS k)
SELECT * FROM
(
    WITH RECURSIVE t USING KEY (k) AS
    (
        SELECT toUInt64(1) AS k
        UNION ALL
        SELECT k + 1 FROM t WHERE k < 3
    )
    SELECT max(k), count() FROM t
);

CREATE VIEW v_enclosing AS
WITH t AS (SELECT toUInt64(100) AS k)
SELECT * FROM
(
    WITH RECURSIVE t USING KEY (k) AS
    (
        SELECT toUInt64(1) AS k
        UNION ALL
        SELECT k + 1 FROM t WHERE k < 3
    )
    SELECT max(k), count() FROM t
);

SELECT * FROM v_enclosing;

DROP VIEW v_subquery;
DROP VIEW v_join;
DROP VIEW v_parentheses;
DROP VIEW v_other_cte;
DROP VIEW v_nested;
DROP VIEW v_own_name;
DROP VIEW v_enclosing;
