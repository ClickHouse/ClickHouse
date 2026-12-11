
-- The flush must not depend on the session database still existing when the destination is elsewhere.

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE t (x UInt64) ENGINE = Memory;
CREATE TABLE src (x UInt64) ENGINE = Memory;
CREATE TABLE dst (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv TO dst SQL SECURITY DEFINER AS SELECT x FROM src;

USE {CLICKHOUSE_DATABASE_1:Identifier};
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.t
SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 3600000
VALUES (1);
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.src
SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 3600000
VALUES (1);
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE:Identifier};
SYSTEM FLUSH ASYNC INSERT QUEUE t, src;
SELECT count() FROM t;
SELECT (SELECT count() FROM src), (SELECT count() FROM dst);
