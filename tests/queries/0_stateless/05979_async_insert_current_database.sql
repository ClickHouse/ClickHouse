-- `currentDatabase` must evaluate to the inserting session's database on the async insert flush path,
-- both in column defaults and in materialized views, not to the server's default database.

CREATE TABLE t_async_db (x UInt64, db_default String DEFAULT currentDatabase(), db_materialized String MATERIALIZED currentDatabase())
ENGINE = MergeTree ORDER BY x;

INSERT INTO t_async_db (x) SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (1);
INSERT INTO t_async_db (x) SETTINGS async_insert = 0 VALUES (2);

SELECT x, db_default = currentDatabase(), db_materialized = currentDatabase() FROM t_async_db ORDER BY x;

CREATE TABLE t_async_db_src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_async_db_dst (x UInt64, db String) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW t_async_db_mv TO t_async_db_dst AS SELECT x, currentDatabase() AS db FROM t_async_db_src;

INSERT INTO t_async_db_src SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (10);
INSERT INTO t_async_db_src SETTINGS async_insert = 0 VALUES (20);

SELECT x, db = currentDatabase() FROM t_async_db_dst ORDER BY x;
