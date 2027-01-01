-- Tags: no-replicated-database
-- Tag no-replicated-database: the other replicas do not have the `Remote` database of the targets

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE source (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE target (x UInt64, s String) ENGINE = MergeTree ORDER BY x;

-- A `Remote` database creates a new table object on every lookup. Both shards are this server and have the same table.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Remote('127.0.0.{2,3}', {CLICKHOUSE_DATABASE:String}, 'default', '');

CREATE TABLE alias_table ENGINE = Alias({CLICKHOUSE_DATABASE_1:String}, 'target');
CREATE TABLE buffer_table (x UInt64, s String) ENGINE = Buffer({CLICKHOUSE_DATABASE_1:String}, 'target', 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
-- Each view adds another number, which shows the view that wrote a row.
CREATE MATERIALIZED VIEW mv TO {CLICKHOUSE_DATABASE_1:Identifier}.target (x UInt64, s String) AS SELECT x + 10 AS x, s FROM source;
CREATE MATERIALIZED VIEW mv_over_alias TO alias_table (x UInt64, s String) AS SELECT x + 20 AS x, s FROM source;
CREATE MATERIALIZED VIEW refreshable_mv REFRESH EVERY 1 YEAR APPEND TO {CLICKHOUSE_DATABASE_1:Identifier}.target (x UInt64, s String) EMPTY AS SELECT x + 30 AS x, s FROM source;

INSERT INTO source VALUES (1, 'source');
SYSTEM REFRESH VIEW refreshable_mv;
SYSTEM WAIT VIEW refreshable_mv;
INSERT INTO mv VALUES (2, 'mv');
INSERT INTO mv_over_alias VALUES (3, 'mv_over_alias');
INSERT INTO alias_table VALUES (4, 'alias');
INSERT INTO FUNCTION remote('127.0.0.2', currentDatabase(), 'alias_table') VALUES (5, 'remote over alias');
-- Each of the two shards runs the whole `INSERT SELECT`.
INSERT INTO alias_table SELECT x + 40, s FROM {CLICKHOUSE_DATABASE_1:Identifier}.source SETTINGS parallel_distributed_insert_select = 2;
INSERT INTO buffer_table VALUES (6, 'buffer');

-- Nine rows of the target, each read twice, and one row in the buffer.
SELECT count() FROM buffer_table;
OPTIMIZE TABLE buffer_table;
SELECT * FROM target ORDER BY x;

DROP TABLE refreshable_mv, mv_over_alias, mv, buffer_table, alias_table;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE source, target;
