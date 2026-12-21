-- Regression test: inside a recursive member of a recursive common table expression with `USING KEY`, the accumulated
-- state `<name>_settled` is not a table, even when the view is named like it. Such a view is moved to another database
-- by `RENAME TABLE` and by `RENAME DATABASE`.

SET enable_analyzer = 1;
SET enable_keyed_recursive_cte = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Atomic;

CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.t_settled AS
WITH RECURSIVE t USING KEY (k) AS
(
    SELECT toUInt64(1) AS k
    UNION ALL
    SELECT k + 1 FROM t_settled WHERE k < 3
)
SELECT * FROM t;

SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_settled ORDER BY k;

SELECT '-- RENAME TABLE';
RENAME TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_settled TO {CLICKHOUSE_DATABASE_2:Identifier}.t_settled;
SELECT * FROM {CLICKHOUSE_DATABASE_2:Identifier}.t_settled ORDER BY k;

SELECT '-- RENAME DATABASE';
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
RENAME DATABASE {CLICKHOUSE_DATABASE_2:Identifier} TO {CLICKHOUSE_DATABASE_1:Identifier};
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_settled ORDER BY k;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
