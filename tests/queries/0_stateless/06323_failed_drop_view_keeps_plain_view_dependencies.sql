-- Tags: no-parallel, no-replicated-database, no-fasttest
-- no-parallel: the failpoint below is server-global, so a concurrent DROP TABLE would consume it.
-- no-replicated-database: there the DROP is enqueued in the replicated DDL log and returns before the
-- local drop runs, so the injected failure never reaches the client.

-- Regression test: a plain view that survives a failed `DROP VIEW` stays a dependent of its source.

-- ignore_drop_queries_probability = 0: the stress runner sets it to 0.2, which turns a DROP into a no-op.
-- ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which can rewrite a
-- DROP TABLE into a DETACH and defeat the expected errors below.
SET ignore_drop_queries_probability = 0;
SET ast_fuzzer_runs = 0;

CREATE TABLE t (id UInt64) ENGINE = Memory;
INSERT INTO t VALUES (42);
CREATE VIEW v AS SELECT * FROM t;

SYSTEM ENABLE FAILPOINT drop_table_fail_before_metadata_drop;
DROP VIEW v; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT drop_table_fail_before_metadata_drop;

SELECT * FROM v;
SELECT name, dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 't';
DROP TABLE t SETTINGS check_referential_table_dependencies = 1; -- { serverError HAVE_DEPENDENT_OBJECTS }

DROP VIEW v;
SELECT name, dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 't';
DROP TABLE t SETTINGS check_referential_table_dependencies = 1;
