-- Inside the recursive members of a recursive CTE with `USING KEY`, the name `<cte_name>_settled` is
-- the accumulated state, even if the query also declares a common table expression with this name.
-- A view has to resolve the name the same way as the query it was created from.

SET enable_analyzer = 1;
SET allow_experimental_keyed_recursive_cte = 1;

-- The common table expression of the same name is declared earlier in the same list. If the recursive
-- member read it instead of the accumulated state, the recursion would stop at 2.
SELECT 'query', 'same list';
WITH RECURSIVE t_settled AS (SELECT toUInt64(100) AS k),
t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

CREATE VIEW v_same_list AS
WITH RECURSIVE t_settled AS (SELECT toUInt64(100) AS k),
t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
)
SELECT max(k), count() FROM t;

SELECT 'view', 'same list';
SELECT * FROM v_same_list;

-- It is declared by an enclosing query.
SELECT 'query', 'enclosing query';
WITH t_settled AS (SELECT toUInt64(100) AS k)
SELECT * FROM
(
    WITH RECURSIVE t USING KEY (k) AS
    (
        SELECT toUInt64(1) AS k
        UNION ALL
        SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
    )
    SELECT max(k), count() FROM t
);

CREATE VIEW v_enclosing AS
WITH t_settled AS (SELECT toUInt64(100) AS k)
SELECT * FROM
(
    WITH RECURSIVE t USING KEY (k) AS
    (
        SELECT toUInt64(1) AS k
        UNION ALL
        SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
    )
    SELECT max(k), count() FROM t
);

SELECT 'view', 'enclosing query';
SELECT * FROM v_enclosing;

-- The seed and the outer query are not recursive members, so they read the common table expression,
-- while the recursive member reads the accumulated state under the same name.
SELECT 'query', 'seed and outer query';
WITH RECURSIVE t_settled AS (SELECT toUInt64(5) AS k),
t USING KEY (k) AS
(
    SELECT k FROM t_settled
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 8 AND k IN (SELECT k FROM t_settled)
)
SELECT min(t.k), max(t.k), count(), any(s.k) FROM t CROSS JOIN t_settled AS s;

CREATE VIEW v_seed_and_outer AS
WITH RECURSIVE t_settled AS (SELECT toUInt64(5) AS k),
t USING KEY (k) AS
(
    SELECT k FROM t_settled
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 8 AND k IN (SELECT k FROM t_settled)
)
SELECT min(t.k), max(t.k), count(), any(s.k) FROM t CROSS JOIN t_settled AS s;

SELECT 'view', 'seed and outer query';
SELECT * FROM v_seed_and_outer;

-- The body is in parentheses.
SELECT 'query', 'body in parentheses';
WITH RECURSIVE t_settled AS (SELECT toUInt64(100) AS k),
t USING KEY (k) AS
((
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
))
SELECT max(k), count() FROM t;

CREATE VIEW v_parentheses AS
WITH RECURSIVE t_settled AS (SELECT toUInt64(100) AS k),
t USING KEY (k) AS
((
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
))
SELECT max(k), count() FROM t;

SELECT 'view', 'body in parentheses';
SELECT * FROM v_parentheses;

DROP VIEW v_same_list;
DROP VIEW v_enclosing;
DROP VIEW v_seed_and_outer;
DROP VIEW v_parentheses;
