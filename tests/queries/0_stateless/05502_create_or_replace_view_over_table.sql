-- `CREATE OR REPLACE [MATERIALIZED] VIEW` must not replace a table and its data, just like `DROP VIEW` refuses to drop one.
-- https://github.com/ClickHouse/ClickHouse/issues/75690

DROP TABLE IF EXISTS t_05502;
DROP TABLE IF EXISTS src_05502;
DROP VIEW IF EXISTS v_05502;
DROP VIEW IF EXISTS v_05502_absent;

CREATE TABLE t_05502 (a Int) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05502 VALUES (1);

CREATE OR REPLACE VIEW t_05502 AS SELECT 2 AS b; -- { serverError INCORRECT_QUERY }
CREATE OR REPLACE MATERIALIZED VIEW t_05502 ENGINE = Memory AS SELECT 2 AS b; -- { serverError INCORRECT_QUERY }

-- The query is refused before the `POPULATE` runs, so the `throwIf` below is never reached.
CREATE TABLE src_05502 (x Int) ENGINE = MergeTree ORDER BY x;
INSERT INTO src_05502 VALUES (1);
CREATE OR REPLACE MATERIALIZED VIEW t_05502 ENGINE = Memory POPULATE AS SELECT throwIf(x = 1) AS b FROM src_05502; -- { serverError INCORRECT_QUERY }

SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_05502';
SELECT * FROM t_05502;


-- Replacing a view still works.
CREATE VIEW v_05502 AS SELECT 1 AS a;
CREATE OR REPLACE VIEW v_05502 AS SELECT 2 AS b;
SELECT * FROM v_05502;

-- A missing view is still created.
CREATE OR REPLACE VIEW v_05502_absent AS SELECT 3 AS c;
SELECT * FROM v_05502_absent;

DROP VIEW v_05502_absent;
DROP VIEW v_05502;
DROP TABLE src_05502;
DROP TABLE t_05502;

-- A `Memory` database has no atomic rename, so the replace drops the old object in place, and must refuse there too.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_05502 (a Int) ENGINE = MergeTree ORDER BY a;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t_05502 VALUES (4);
CREATE OR REPLACE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.t_05502 AS SELECT 5 AS b; -- { serverError INCORRECT_QUERY }
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_05502;

CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.v_05502 AS SELECT 1 AS a;
CREATE OR REPLACE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.v_05502 AS SELECT 6 AS b;
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_05502;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
