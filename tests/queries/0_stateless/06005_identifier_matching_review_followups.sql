-- Follow-ups of review comments on `standard` name matching.

-- A qualified `COLUMNS` list entry that is not double-quoted does not reach a column defined double-quoted.
SELECT t.COLUMNS(foo) FROM (SELECT 1 AS "Foo") AS t SETTINGS column_and_query_name_matching = 'standard'; -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }
SELECT t.COLUMNS("Foo") FROM (SELECT 1 AS "Foo") AS t SETTINGS column_and_query_name_matching = 'standard';
SELECT t.COLUMNS(foo) FROM (SELECT 2 AS Foo) AS t SETTINGS column_and_query_name_matching = 'standard';

-- Under `sensitive` matching double quotes do not change the binding, so these definitions are the same.
WITH (x -> x + 1) AS f, ("x" -> x + 1) AS f SELECT f(1) SETTINGS column_and_query_name_matching = 'sensitive';
WITH (x -> x + 1) AS f, (x -> "x" + 1) AS f SELECT f(1) SETTINGS column_and_query_name_matching = 'sensitive';
WITH (x -> x + 1) AS f, ("x" -> x + 1) AS f SELECT f(1) SETTINGS column_and_query_name_matching = 'standard'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- The cache of table function results tells double-quoted names apart: the first lambda captures the outer `x`.
SELECT a.y, b.y
FROM view(SELECT arrayMap("X" -> x + 1, [1]) AS y FROM (SELECT 100 AS x)) AS a
CROSS JOIN view(SELECT arrayMap(X -> x + 1, [1]) AS y FROM (SELECT 100 AS x)) AS b
SETTINGS column_and_query_name_matching = 'standard';

-- An ambiguous temporary table name is an error, not a reason to act on the table of the current database.
DROP TABLE IF EXISTS temp_06005;
CREATE TABLE temp_06005 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO temp_06005 VALUES (1);
CREATE TEMPORARY TABLE "Temp_06005" (x UInt8);
CREATE TEMPORARY TABLE "TEMP_06005" (x UInt8);
SET database_and_table_name_matching = 'standard';
TRUNCATE TABLE temp_06005; -- { serverError AMBIGUOUS_IDENTIFIER }
DROP TABLE temp_06005; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT count() FROM "temp_06005";

-- A temporary table found through the folded namespace is dropped, and a double-quoted name selects one of its case siblings.
INSERT INTO "Temp_06005" VALUES (1);
INSERT INTO "TEMP_06005" VALUES (2);
TRUNCATE TEMPORARY TABLE "Temp_06005";
SELECT count() FROM "Temp_06005";
SELECT count() FROM "TEMP_06005";
DROP TEMPORARY TABLE "Temp_06005";
DROP TEMPORARY TABLE temp_06005;
SELECT count() FROM system.tables WHERE is_temporary AND name ILIKE 'temp_06005';
SET database_and_table_name_matching = 'sensitive';
DROP TABLE temp_06005;

-- `RENAME` does not create a case sibling of an existing table, but can change the case of the renamed table.
DROP TABLE IF EXISTS rename_06005;
DROP TABLE IF EXISTS "Rename_06005";
DROP TABLE IF EXISTS other_06005;
CREATE TABLE rename_06005 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE other_06005 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
SET database_and_table_name_matching = 'standard';
RENAME TABLE other_06005 TO RENAME_06005; -- { serverError TABLE_ALREADY_EXISTS }
RENAME TABLE rename_06005 TO Rename_06005;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name ILIKE '%_06005' ORDER BY name;
SET database_and_table_name_matching = 'sensitive';
DROP TABLE "Rename_06005";
DROP TABLE other_06005;
