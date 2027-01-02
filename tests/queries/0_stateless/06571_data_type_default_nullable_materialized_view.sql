-- Tags: atomic-database

-- `data_type_default_nullable` applies to the columns of a materialized view once, not again to its inner table.
SET data_type_default_nullable = 1;

CREATE TABLE src (k UInt64 NOT NULL, v UInt32 NOT NULL) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv_select ENGINE = MergeTree ORDER BY k AS SELECT k, v FROM src;
CREATE MATERIALIZED VIEW mv_columns (k UInt64 NOT NULL, v UInt32) ENGINE = MergeTree ORDER BY k AS SELECT k, v FROM src;
INSERT INTO src VALUES (1, 2);
SELECT * FROM mv_select;
SELECT * FROM mv_columns;

-- A refresh creates the target again with the settings of the definer. They still apply to the query: `t` is `Nullable(UInt32)`.
CREATE USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS data_type_default_nullable = 1;
GRANT SELECT, INSERT, CREATE TABLE, CREATE VIEW, DROP TABLE, CREATE TEMPORARY TABLE ON *.*, TABLE ENGINE ON MergeTree TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE MATERIALIZED VIEW mv_refresh REFRESH EVERY 1 YEAR (k UInt64 NOT NULL, v UInt32, t String NOT NULL)
    ENGINE = MergeTree ORDER BY k DEFINER = CURRENT_USER SQL SECURITY DEFINER EMPTY
    AS SELECT k, v, toTypeName(v) AS t FROM values('k UInt64 NOT NULL, v UInt32', (1, 2));
SYSTEM REFRESH VIEW mv_refresh;
SYSTEM WAIT VIEW mv_refresh;
SELECT * FROM mv_refresh;

-- A `TO` table keeps its definition too.
CREATE TABLE target (k UInt64 NOT NULL) ENGINE = MergeTree ORDER BY tuple();
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE MATERIALIZED VIEW mv_to REFRESH EVERY 1 YEAR TO target
    DEFINER = CURRENT_USER SQL SECURITY DEFINER EMPTY AS SELECT k FROM values('k UInt64 NOT NULL', 1);
SYSTEM REFRESH VIEW mv_to;
SYSTEM WAIT VIEW mv_to;

SELECT v.name, c.name, c.type
FROM system.tables AS v INNER JOIN system.columns AS c ON c.database = v.database AND c.table = v.target_table
WHERE v.database = currentDatabase() AND v.engine = 'MaterializedView'
ORDER BY v.name, c.position;

DROP TABLE mv_to;
DROP TABLE target;
DROP TABLE mv_refresh;
DROP TABLE mv_columns;
DROP TABLE mv_select;
DROP TABLE src;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
