-- More follow-ups of review comments on `standard` name matching.

SELECT '-- Subscripting a column named `ARRAY` is not the array constructor';
SELECT array[1], arrayElement(array, 1) FROM (SELECT [9] AS ARRAY) SETTINGS column_and_query_name_matching = 'standard';
SELECT ARRAY[1], array[2, 3] SETTINGS column_and_query_name_matching = 'standard';

SELECT '-- The expansion of a SQL UDF keeps the double quotes of the alias of the call';
DROP FUNCTION IF EXISTS udf_alias_pin_06523;
CREATE FUNCTION udf_alias_pin_06523 AS x -> x;
SELECT udf_alias_pin_06523(1) AS "Foo", foo FROM values('foo UInt8', 10) SETTINGS column_and_query_name_matching = 'standard';
DROP TABLE IF EXISTS udf_alias_result_06523;
CREATE TABLE udf_alias_result_06523 ENGINE = Memory AS
SELECT udf_alias_pin_06523(1) AS "Foo", foo FROM values('foo UInt8', 10) SETTINGS column_and_query_name_matching = 'standard';
SELECT * FROM udf_alias_result_06523;
DROP TABLE udf_alias_result_06523;
DROP FUNCTION udf_alias_pin_06523;

SELECT '-- A lambda argument does not capture an exact reference to a pinned outer column in an alias expression';
WITH "Col" + 1 AS n SELECT arrayMap(Col -> n, [1]) FROM (SELECT 100 AS "Col") SETTINGS column_and_query_name_matching = 'standard';

SELECT '-- A double-quoted call of `Not` calls the lambda of this name';
WITH (x -> x + 1) AS "Not", (x -> x + 100) AS `not` SELECT "Not"(1), `not`(1) SETTINGS column_and_query_name_matching = 'standard';
SELECT "not"(1), NOT 1, not(0);

SELECT '-- EXISTS TEMPORARY TABLE keeps the double quotes of the name';
CREATE TEMPORARY TABLE "Foo_06523" (x UInt8);
EXISTS TEMPORARY TABLE "foo_06523" SETTINGS database_and_table_name_matching = 'standard';
EXISTS TEMPORARY TABLE foo_06523 SETTINGS database_and_table_name_matching = 'standard';
CREATE TEMPORARY TABLE "foo_06523" (x UInt8);
EXISTS TEMPORARY TABLE "Foo_06523" SETTINGS database_and_table_name_matching = 'standard';
EXISTS TEMPORARY VIEW "Foo_06523" SETTINGS database_and_table_name_matching = 'standard';
EXISTS TEMPORARY TABLE foo_06523 SETTINGS database_and_table_name_matching = 'standard'; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- Under the default `sensitive` matching, double quotes do not make duplicated definitions different';
WITH 1 AS k, 1 AS "k" SELECT * FROM values('a UInt8', 1) l JOIN values('k UInt8', 1) r USING (k) SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1;
WITH
    (WITH c AS (SELECT 1 AS x UNION ALL SELECT 2 AS x) SELECT sum(x) FROM c) AS s,
    (WITH "c" AS (SELECT 1 AS x UNION ALL SELECT 2 AS x) SELECT sum(x) FROM c) AS s
SELECT s;
WITH
    (x -> (SELECT * EXCEPT (x) FROM (SELECT 1 AS x, 2 AS y))) AS f,
    (x -> (SELECT * EXCEPT ("x") FROM (SELECT 1 AS x, 2 AS y))) AS f
SELECT f(1);
WITH
    (x -> (SELECT * EXCEPT (x) FROM (SELECT 1 AS x, 2 AS y))) AS f,
    (x -> (SELECT * EXCEPT ("x") FROM (SELECT 1 AS x, 2 AS y))) AS f
SELECT f(1) SETTINGS column_and_query_name_matching = 'standard'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT '-- A table identifier with more than two parts survives the format and reparse';
EXPLAIN AST SELECT * FROM db.ns.t;
