-- More follow-ups of review comments on `standard` name matching.

-- Under the default `sensitive` matching, double quotes in the definitions of duplicated aliases do not make them different.
WITH (SELECT 1 AS x) AS s, (SELECT 1 AS "x") AS s SELECT s;
WITH (SELECT 1 AS x) AS s, (SELECT 1 AS "x") AS s SELECT s SETTINGS column_and_query_name_matching = 'standard'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- A double-quoted call to a lambda of the query is matched exactly.
WITH (x -> x + 1) AS "F", (x -> x + 100) AS f SELECT "F"(1), f(1), F(1) SETTINGS column_and_query_name_matching = 'sensitive';
WITH (x -> x + 1) AS "F", (x -> x + 100) AS f SELECT "F"(1), f(1) SETTINGS column_and_query_name_matching = 'standard';
WITH (x -> x + 1) AS "F" SELECT "F"(1) SETTINGS column_and_query_name_matching = 'standard';
WITH (x -> x + 1) AS "F" SELECT "f"(1) SETTINGS column_and_query_name_matching = 'standard'; -- { serverError UNKNOWN_FUNCTION }

-- Two new names of one `RENAME` must not differ only in case either.
DROP TABLE IF EXISTS rename_a_06155;
DROP TABLE IF EXISTS rename_b_06155;
DROP TABLE IF EXISTS Rename_Foo_06155;
DROP TABLE IF EXISTS rename_foo_06155;
CREATE TABLE rename_a_06155 (x UInt8) ENGINE = Memory;
CREATE TABLE rename_b_06155 (x UInt8) ENGINE = Memory;
SET database_and_table_name_matching = 'standard';
RENAME TABLE rename_a_06155 TO Rename_Foo_06155, rename_b_06155 TO rename_foo_06155; -- { serverError TABLE_ALREADY_EXISTS }
EXISTS TABLE rename_a_06155;
EXISTS TABLE rename_b_06155;
RENAME TABLE rename_a_06155 TO Rename_Foo_06155, rename_b_06155 TO "rename_foo_06155";
SET database_and_table_name_matching = 'sensitive';
EXISTS TABLE Rename_Foo_06155;
EXISTS TABLE rename_foo_06155;
DROP TABLE Rename_Foo_06155;
DROP TABLE rename_foo_06155;

-- `CREATE OR REPLACE VIEW` of a double-quoted name replaces exactly that view.
DROP VIEW IF EXISTS "View_06155";
DROP VIEW IF EXISTS "view_06155";
CREATE VIEW "View_06155" AS SELECT 1 AS x;
CREATE VIEW "view_06155" AS SELECT 2 AS x;
SET database_and_table_name_matching = 'standard';
CREATE OR REPLACE VIEW "View_06155" AS SELECT 3 AS x;
SELECT * FROM "View_06155";
SELECT * FROM "view_06155";
SET database_and_table_name_matching = 'sensitive';
DROP VIEW "View_06155";
DROP VIEW "view_06155";

-- `CREATE TEMPORARY TABLE IF NOT EXISTS` of a double-quoted name checks exactly that table.
CREATE TEMPORARY TABLE "Temp_06155" (x UInt8);
CREATE TEMPORARY TABLE "temp_06155" (x UInt8);
SET database_and_table_name_matching = 'standard';
CREATE TEMPORARY TABLE IF NOT EXISTS "Temp_06155" (x UInt8);
SET database_and_table_name_matching = 'sensitive';
SELECT 'temporary ok';

-- `DESCRIBE` keeps the double quotes of a table path of several parts.
DROP TABLE IF EXISTS `NS_06155.Tab`;
DROP TABLE IF EXISTS `ns_06155.tab`;
CREATE TABLE `NS_06155.Tab` (x UInt8) ENGINE = Memory;
CREATE TABLE `ns_06155.tab` (y UInt8) ENGINE = Memory;
SET enable_table_namespaces = 1, database_and_table_name_matching = 'standard';
DESCRIBE {CLICKHOUSE_DATABASE:Identifier}."NS_06155".Tab;
DESCRIBE {CLICKHOUSE_DATABASE:Identifier}."ns_06155".tab;
SET enable_table_namespaces = 0, database_and_table_name_matching = 'sensitive';
DROP TABLE `NS_06155.Tab`;
DROP TABLE `ns_06155.tab`;
