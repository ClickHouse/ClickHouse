-- The accumulated state of a recursive CTE with `USING KEY` is visible as `<cte_name>_settled` only inside
-- its recursive members. Everywhere else in the query the same name is an ordinary table, so a view has to
-- store it qualified with the database the view was created in, or it would read the table of the reader's
-- current database.

SET enable_analyzer = 1;
SET allow_experimental_keyed_recursive_cte = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- `t_settled` exists in the session database and in the database of the views, with different contents.
CREATE TABLE t_settled (k UInt64) ENGINE = Memory;
INSERT INTO t_settled VALUES (9);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_settled (k UInt64) ENGINE = Memory;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t_settled VALUES (7);

USE {CLICKHOUSE_DATABASE_1:Identifier};

-- The outer query reads the table.
CREATE VIEW v_outer AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3
)
SELECT max(t.k), any(s.k) FROM t CROSS JOIN t_settled AS s;

-- Another common table expression of the same list reads the table.
CREATE VIEW v_sibling AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 3
),
other AS (SELECT k FROM t_settled)
SELECT max(t.k), any(o.k) FROM t CROSS JOIN other AS o;

-- The seed reads the table, while the recursive member reads the accumulated state under the same name:
-- with the table instead of the accumulated state the recursion would stop at 8.
CREATE VIEW v_seed AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT k FROM t_settled
    UNION ALL
    SELECT k + 1 FROM t WHERE k < 10 AND k IN (SELECT k FROM t_settled)
)
SELECT min(k), max(k), count() FROM t;

SELECT 'creation database', 'outer', * FROM v_outer;
SELECT 'creation database', 'sibling', * FROM v_sibling;
SELECT 'creation database', 'seed', * FROM v_seed;

USE {CLICKHOUSE_DATABASE:Identifier};

SELECT 'other database', 'outer', * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_outer;
SELECT 'other database', 'sibling', * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_sibling;
SELECT 'other database', 'seed', * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_seed;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t_settled;
