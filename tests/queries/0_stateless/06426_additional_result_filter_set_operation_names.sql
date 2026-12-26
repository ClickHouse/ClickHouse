-- `additional_result_filter` filters the result of a set operation, with the result's column names
-- (those of the first SELECT), not each SELECT with its own names.
-- https://github.com/ClickHouse/ClickHouse/issues/144458

SELECT 'UNION ALL';
SELECT 1 AS a UNION ALL SELECT 2 AS x SETTINGS additional_result_filter = 'a = 2';
SELECT 1 AS a, 2 AS b UNION ALL SELECT 1 AS b, 2 AS a SETTINGS additional_result_filter = 'a = 1';
SELECT number AS x FROM numbers(3) UNION ALL SELECT number AS y FROM numbers(3) SETTINGS additional_result_filter = 'x = 1';

SELECT 'UNION DISTINCT';
SELECT 1 AS a UNION DISTINCT SELECT 2 AS x SETTINGS additional_result_filter = 'a = 2';
SELECT 2 AS a, 1 AS b UNION DISTINCT SELECT 1 AS b, 2 AS a SETTINGS additional_result_filter = 'a = 1';

SELECT 'INTERSECT';
SELECT 1 AS a INTERSECT SELECT 1 AS x SETTINGS additional_result_filter = 'a = 1';
SELECT 1 AS a, 2 AS b INTERSECT SELECT 1 AS b, 2 AS a SETTINGS additional_result_filter = 'a = 1';
SELECT number AS a FROM numbers(3) INTERSECT SELECT number AS x FROM numbers(3) SETTINGS additional_result_filter = 'a = 1';

SELECT 'EXCEPT';
SELECT 1 AS a EXCEPT SELECT 2 AS x SETTINGS additional_result_filter = 'a = 1';
SELECT 1 AS a, 2 AS b EXCEPT SELECT 1 AS b, 2 AS a SETTINGS additional_result_filter = 'a = 1';
SELECT number AS a FROM numbers(3) EXCEPT SELECT number AS x FROM numbers(1) SETTINGS additional_result_filter = 'a = 1';

SELECT 'nested';
(SELECT 1 AS a, 2 AS b UNION ALL SELECT 1 AS b, 2 AS a) SETTINGS additional_result_filter = 'a = 1';
SELECT 1 AS a, 2 AS b UNION ALL (SELECT 1 AS b, 2 AS a UNION ALL SELECT 3 AS x, 4 AS y) SETTINGS additional_result_filter = 'a = 1';
(SELECT 1 AS a, 2 AS b UNION ALL SELECT 1 AS b, 2 AS a) UNION ALL SELECT 3 AS x, 4 AS y SETTINGS additional_result_filter = 'a = 1';

SELECT 'other';
SELECT 1 AS a UNION ALL SELECT 2 AS x SETTINGS additional_result_filter = 'x = 2'; -- { serverError UNKNOWN_IDENTIFIER }
SELECT 1 AS a UNION ALL SELECT 2 AS x SETTINGS additional_result_filter = 'a IN (SELECT 2)';
SELECT 1 AS a, 2 AS b UNION ALL SELECT 1 AS b, 2 AS a SETTINGS additional_result_filter = 'a = 1', limit = 10;
