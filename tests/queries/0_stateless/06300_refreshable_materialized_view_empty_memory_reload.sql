-- Tags: need-query-parameters

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE dst (id UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_inner REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY
AS SELECT toUInt64(1) AS id;
CREATE MATERIALIZED VIEW mv_to REFRESH EVERY 1 YEAR TO dst EMPTY
AS SELECT toUInt64(2) AS id;

-- Both views skip the initial refresh.
SYSTEM WAIT VIEW mv_inner;
SYSTEM WAIT VIEW mv_to;
SELECT count() FROM mv_inner;
SELECT count() FROM dst;

SYSTEM REFRESH VIEW mv_inner;
SYSTEM REFRESH VIEW mv_to;
SYSTEM WAIT VIEW mv_inner;
SYSTEM WAIT VIEW mv_to;
SELECT id FROM mv_inner;
SELECT id FROM dst;

-- Both targets lose their rows. Replaying `EMPTY` here would leave them empty for up to a year.
USE {CLICKHOUSE_DATABASE:Identifier};
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};
SYSTEM WAIT VIEW mv_inner;
SYSTEM WAIT VIEW mv_to;
SELECT id FROM mv_inner;
SELECT id FROM dst;

USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
