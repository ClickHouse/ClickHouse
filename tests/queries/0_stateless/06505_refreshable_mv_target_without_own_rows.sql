-- Tags: no-fasttest, no-ordinary-database, no-replicated-database
-- no-fasttest: the MySQL and PostgreSQL engines are not in that build.
-- no-ordinary-database: a refresh without APPEND exchanges two tables.
-- no-replicated-database: such a database refuses these targets for another reason.

-- A refresh without APPEND exchanges the target with a copy of it, so the target must have its own rows.

CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO src VALUES (1), (2);
CREATE TABLE base (a UInt64) ENGINE = MergeTree ORDER BY a;

-- Nothing listens at this address, and nothing connects to it.
CREATE TABLE t_mysql (a UInt64) ENGINE = MySQL('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_postgresql (a UInt64) ENGINE = PostgreSQL('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_mysql_function (a UInt64) AS mysql('127.0.0.1:1', 'db', 't', 'user', 'password');
CREATE TABLE t_alias ENGINE = Alias('base');
CREATE TABLE t_buffer (a UInt64) ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000);
CREATE TABLE t_distributed (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), 'base');

CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_mysql EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_postgresql EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_mysql_function EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_alias EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_buffer EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t_distributed EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }

-- The inner table of a refused view is dropped.
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR (a UInt64) ENGINE = MySQL('127.0.0.1:1', 'db', 't', 'user', 'password') EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
SELECT 'inner tables', count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.%inner%';

-- A target that is a view: only a view that is not refreshable and has an inner table with its own rows is accepted.
CREATE MATERIALIZED VIEW mv_to TO base AS SELECT a FROM src;
CREATE MATERIALIZED VIEW mv_buffer ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) AS SELECT a FROM src;
CREATE MATERIALIZED VIEW mv_inner ENGINE = MergeTree ORDER BY a AS SELECT a FROM src;
CREATE MATERIALIZED VIEW rmv_inner REFRESH AFTER 1 YEAR ENGINE = MergeTree ORDER BY a EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_to EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_buffer EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO rmv_inner EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v_inner REFRESH AFTER 1 YEAR TO mv_inner EMPTY AS SELECT a FROM src;
SYSTEM REFRESH VIEW v_inner;
SYSTEM WAIT VIEW v_inner;
SYSTEM REFRESH VIEW v_inner;
SYSTEM WAIT VIEW v_inner;
SELECT 'two refreshes', a FROM v_inner ORDER BY a;

-- APPEND, and a Buffer without a destination.
CREATE MATERIALIZED VIEW v_append REFRESH AFTER 1 YEAR APPEND TO t_alias EMPTY AS SELECT a FROM src;
CREATE MATERIALIZED VIEW v_buffer REFRESH AFTER 1 YEAR ENGINE = Buffer('', '', 1, 100000, 100000, 100000, 100000, 100000000, 100000000) EMPTY AS SELECT a FROM src;
SYSTEM REFRESH VIEW v_buffer;
SYSTEM WAIT VIEW v_buffer;
SYSTEM REFRESH VIEW v_buffer;
SYSTEM WAIT VIEW v_buffer;
SELECT 'two refreshes, Buffer', a FROM v_buffer ORDER BY a;

-- A view that exists already is not checked when it is attached or restored.
CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO t EMPTY AS SELECT a FROM src;
EXCHANGE TABLES t AND t_alias;
DETACH TABLE v;
ATTACH TABLE v;
BACKUP TABLE v TO Memory('v') FORMAT Null;
DROP TABLE v;
RESTORE TABLE v FROM Memory('v') FORMAT Null;
SELECT 'restored', name FROM system.tables WHERE database = currentDatabase() AND name = 'v';

DROP TABLE v, v_buffer, v_append, v_inner, rmv_inner, mv_inner, mv_buffer, mv_to;
DROP TABLE t_alias, t, t_distributed, t_buffer, t_mysql_function, t_postgresql, t_mysql, base, src;
