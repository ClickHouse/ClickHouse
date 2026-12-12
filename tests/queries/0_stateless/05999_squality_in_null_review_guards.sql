SET in_null_as_unknown = 1;

SELECT 1 IN (x -> x); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT 1 NOT IN (x -> x); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT 1 IN (x -> x, NULL); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT count() IN () FROM numbers(3);
SELECT count() NOT IN () FROM numbers(3);
SELECT count() IN () FROM numbers(0);
SELECT arrayJoin([1, 2]) IN ();
SELECT arrayJoin([1, 2]) NOT IN ();

SELECT EXISTS(SELECT 1) SETTINGS execute_exists_as_scalar_subquery = 0;
SELECT * FROM (SELECT 1 WHERE EXISTS(SELECT 1)) LIMIT 0;

WITH x -> [42] AS `array` SELECT 1 IN (1, NULL);
WITH (a, b) -> 0 AS `equals` SELECT 1 IN (1, NULL);
WITH (a, b) -> 0 AS `or` SELECT 1 IN (1, NULL);
WITH x -> 1 AS `not` SELECT 1 NOT IN (1, NULL);

SELECT arrayMap(__in_null_list_left -> 1 IN (__in_null_list_left, NULL), [0, 1, 2]);
SELECT arrayMap(__in_null_list_left -> 1 IN (__in_null_list_left, 2), [0, 1, 2]);

DROP TABLE IF EXISTS squality_in_null_review_remote;
CREATE TABLE squality_in_null_review_remote (x UInt64) ENGINE = Memory;
INSERT INTO squality_in_null_review_remote VALUES (0), (1), (2);
SELECT x FROM remote('127.0.0.1', currentDatabase(), squality_in_null_review_remote)
WHERE has([toUInt64(1), toUInt64(2)], x)
ORDER BY x
SETTINGS prefer_localhost_replica = 0;
DROP TABLE squality_in_null_review_remote;
