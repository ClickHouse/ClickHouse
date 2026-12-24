-- Tags: no-parallel
-- Tag no-parallel: handlers are a system-global namespace and this test uses fixed handler names, so
-- concurrent copies of it would collide on CREATE/DROP HANDLER (same reason as 04305_create_handler_basic).

-- A handler whose query may mutate an *existing* session temporary table must list only mutating HTTP
-- methods (POST, PUT, DELETE): the `readonly = 2` mode that safe methods set does not block such a
-- mutation. `04828_handler_temporary_table_mutation_safe_methods` and
-- `04837_handler_alter_temporary_table_safe_methods` pin the query shapes that rule rejects. This test
-- pins the other side of the same decision - the shapes it does not reach, whose handler may therefore
-- still mix `GET` with a mutating method.
--
-- Expected behaviour source: the `METHODS` bullet of `ParserCreateHandlerQuery::getDocumentation()` in
-- src/Parsers/ParserCreateHandlerQuery.cpp, which is the `CREATE HANDLER` documentation. It enumerates
-- the fenced shapes - "an INSERT whose target table is not qualified with a database, a DROP TEMPORARY
-- TABLE, a DROP TABLE / TRUNCATE TABLE of a table not qualified with a database, and an ALTER of a
-- table not qualified with a database" - and states: "A database-qualified target can never be a
-- temporary table, so such queries are not subject to this rule."
--
-- The query of a handler is only parsed at creation time (the creating user has full access), so the
-- database and the tables named below need not exist and nothing is ever executed.

DROP HANDLER IF EXISTS h06267_drop_multi;
DROP HANDLER IF EXISTS h06267_drop_db;
DROP HANDLER IF EXISTS h06267_truncate_all;
DROP HANDLER IF EXISTS h06267_alter_db;
DROP HANDLER IF EXISTS h06267_detach;
DROP HANDLER IF EXISTS h06267_alter_table;

-- Every target of this multi-table DROP is qualified with a database, so none of them can resolve to a
-- session temporary table. (One unqualified name in the same list is enough to fence it - 04828.)
CREATE HANDLER h06267_drop_multi URL '/test_06267/drop_multi' METHODS (GET, POST) AS DROP TABLE d06267.a, d06267.b;

-- DROP DATABASE has no table target at all.
CREATE HANDLER h06267_drop_db URL '/test_06267/drop_db' METHODS (GET, POST) AS DROP DATABASE d06267;

-- TRUNCATE ALL TABLES FROM always names a database.
CREATE HANDLER h06267_truncate_all URL '/test_06267/truncate_all' METHODS (GET, POST) AS TRUNCATE ALL TABLES FROM d06267;

-- ALTER DATABASE has no table target either.
CREATE HANDLER h06267_alter_db URL '/test_06267/alter_db' METHODS (GET, POST) AS ALTER DATABASE d06267 MODIFY COMMENT 'c';

-- DETACH needs no fence whatever the name resolves to: DETACH of a temporary table is rejected outright
-- by InterpreterDropQuery (`04239_detach_table_on_temporary_table_103475` pins that SYNTAX_ERROR), so a
-- safe-method invocation of this handler can never detach one.
CREATE HANDLER h06267_detach URL '/test_06267/detach' METHODS (GET, POST) AS DETACH TABLE t06267;

SELECT name, methods, query FROM system.handlers WHERE name LIKE 'h06267\_%' ORDER BY name;

-- The minimal pair of the ALTER DATABASE handler above: the same command on a table that is not
-- qualified with a database may hit a session temporary table, so a safe method is refused.
CREATE HANDLER h06267_alter_table URL '/test_06267/alter_table' METHODS (GET, POST) AS ALTER TABLE t06267 MODIFY COMMENT 'c'; -- { serverError BAD_ARGUMENTS }

-- The same query is accepted once every allowed method is a mutating one.
CREATE HANDLER h06267_alter_table URL '/test_06267/alter_table' METHODS (POST) AS ALTER TABLE t06267 MODIFY COMMENT 'c';
SELECT name, methods FROM system.handlers WHERE name = 'h06267_alter_table';

DROP HANDLER h06267_drop_multi;
DROP HANDLER h06267_drop_db;
DROP HANDLER h06267_truncate_all;
DROP HANDLER h06267_alter_db;
DROP HANDLER h06267_detach;
DROP HANDLER h06267_alter_table;

SELECT count() FROM system.handlers WHERE name LIKE 'h06267\_%';
