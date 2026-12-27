-- Tags: zookeeper, no-ordinary-database, no-replicated-database
-- Tag zookeeper: the transaction log and the Replicated database of this test need Keeper
-- Tag no-ordinary-database: a transaction needs an Atomic database
-- Tag no-replicated-database: the test creates its own Replicated database

-- The body of a `SQL SECURITY DEFINER` view runs as the definer, in a context that is built from the
-- global context instead of the reader's one (`SQL security` in
-- docs/en/sql-reference/statements/create/view.md). That context must still carry the transaction the
-- statement around the view runs in, and every user name that is empty on it is stamped with the
-- definer while a name that the reader has set is kept as it is.
-- The view reports its own context, so a loss is visible in the result: `transactionID().1` is 0
-- outside a transaction, `currentUser()` returns the `initial_user` of the body and
-- `authenticatedUser()` returns its `authenticated_user`.

SET distributed_ddl_output_mode = 'none';
SET sql_security_view_isolation = 'opaque';

DROP TABLE IF EXISTS src_06456;
DROP TABLE IF EXISTS sink_06456;
DROP TABLE IF EXISTS runner_06456;
DROP VIEW IF EXISTS v_carry_06456;

-- The definer is a user of its own, so the name it stamps into an empty field is distinguishable
-- from the name of the client that reads the view. It equals the name of the test database.
CREATE USER IF NOT EXISTS {CLICKHOUSE_DATABASE:Identifier} NOT IDENTIFIED;
-- A query parameter is not accepted in the database of a `GRANT ... ON`, so the grant is on `*.*`.
GRANT SELECT, CREATE VIEW ON *.* TO {CLICKHOUSE_DATABASE:Identifier};

CREATE TABLE src_06456 (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO src_06456 VALUES (1), (2), (3);
-- A query parameter is not accepted after `DEFINER =` either, so the view is created by the definer
-- itself under `EXECUTE AS`, with `DEFINER = CURRENT_USER`.
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE VIEW v_carry_06456 (n UInt64, in_txn UInt8, cu String, au String)
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT n, transactionID().1 > 0 AS in_txn, currentUser() AS cu, authenticatedUser() AS au
FROM src_06456 WHERE n > 1;

-- 1. Read inside a transaction. The body keeps the reader's transaction, so it reports a non-empty
-- transaction id; a body context built from the global context alone would report 0. Both name
-- fields of the reader are non-empty, so they are kept as they are and not replaced by the definer.
SELECT count(), min(in_txn), min(cu) = currentUser(), min(au) = authenticatedUser() FROM v_carry_06456
SETTINGS implicit_transaction = 1, throw_on_unsupported_query_inside_transaction = 0, sql_security_view_isolation = 'opaque';

-- 2. A `CREATE TABLE ... AS SELECT` in a `Replicated` database: every replica fills its own copy from
-- the replayed DDL entry, so the populating `INSERT SELECT` reads the view from a context on which
-- none of the three user names is set. The definer is therefore stamped into every one of them, and
-- the body reports it (the name of the test database) both through `currentUser()`, which returns the
-- `initial_user` field, and through `authenticatedUser()`, which returns the `authenticated_user`
-- field. Leaving either field empty, or reporting the client that sent the DDL, changes the result.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/{database}/06456', 's1', 'r1');
-- The entry is replayed with the Replicated database as the current one, so the view is qualified.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dst ENGINE = MergeTree ORDER BY n
AS SELECT n, cu, au FROM {CLICKHOUSE_DATABASE:Identifier}.v_carry_06456;
SELECT count(), min(cu) = currentDatabase(), min(cu) = currentUser(), min(au) = currentDatabase()
FROM {CLICKHOUSE_DATABASE_1:Identifier}.dst;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;

-- 3. A job of a `QueryRunner` table with `SQL SECURITY NONE` runs with no user names and with the
-- authenticated user of the inserting session. Reading the `DEFINER` view from such a job stamps the
-- definer into the empty `initial_user`, which `currentUser()` returns, and keeps the authenticated
-- user of the client, which `authenticatedUser()` returns: the two names differ in the result.
CREATE TABLE sink_06456 (n UInt64, cu String, au String) ENGINE = MergeTree ORDER BY n;
CREATE TABLE runner_06456 (query String) ENGINE = QueryRunner SETTINGS mode = 'synchronous' SQL SECURITY NONE;
INSERT INTO runner_06456 SELECT 'INSERT INTO ' || currentDatabase() || '.sink_06456 SELECT n, cu, au FROM ' || currentDatabase() || '.v_carry_06456';
SELECT count(), min(cu) = currentDatabase(), min(au) = authenticatedUser() FROM sink_06456;

DROP TABLE runner_06456;
DROP VIEW v_carry_06456;
DROP TABLE sink_06456;
DROP TABLE src_06456;
DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
