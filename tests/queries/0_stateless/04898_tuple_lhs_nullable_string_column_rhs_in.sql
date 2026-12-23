-- A tuple LHS with a string column RHS compares the text of the tuple with the string, like
-- `IN (SELECT <string>)`. A NULL of a nullable string column is not a member; it used to fail
-- with CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN.

-- { echoOn }

SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT CAST(NULL AS Nullable(String)) AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT nullIn((1, 2), rhs), notNullIn((1, 2), rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS transform_null_in = 1;
SELECT (1, 2) IN (rhs) FROM (SELECT materialize(toLowCardinality(CAST(NULL AS Nullable(String)))) AS rhs);
SELECT toTypeName((1, 2) IN (rhs)), toTypeName((1, 2) NOT IN (rhs)), toTypeName(nullIn((1, 2), rhs)), toTypeName(notNullIn((1, 2), rhs)) FROM (SELECT materialize(toLowCardinality('(1,2)')) AS rhs);
CREATE TABLE lc_result ENGINE = Memory AS SELECT (1, 2) IN (rhs) AS matched FROM (SELECT materialize(toLowCardinality(toNullable('(1,2)'))) AS rhs);
SELECT matched, toTypeName(matched) FROM lc_result;
DROP TABLE lc_result;
SELECT (x, y) IN (rhs) FROM (SELECT 1 AS x, 2 AS y, materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (toNullable(1), 2) IN (rhs), toTypeName((toNullable(1), 2) IN (rhs)) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);

-- The column gives the answer of the subquery for the same value.
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT '(1, 2)') FROM (SELECT materialize('(1, 2)') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT 'not a tuple') FROM (SELECT materialize('not a tuple') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT CAST(NULL AS Nullable(String))) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, NULL) IN (rhs), (1, NULL) IN (SELECT '(1,NULL)') FROM (SELECT materialize('(1,NULL)') AS rhs);
SELECT ('a', 'b') IN (rhs), ('a', 'b') IN (SELECT '(''a'',''b'')') FROM (SELECT materialize(CAST('(''a'',''b'')' AS Nullable(String))) AS rhs);

-- NULL and other values mix per row within one column.
SELECT rhs, (1, 2) IN (rhs), (1, 2) NOT IN (rhs), nullIn((1, 2), rhs), notNullIn((1, 2), rhs)
FROM (SELECT arrayJoin([CAST(NULL AS Nullable(String)), '(1,2)', '(9,9)', 'not a tuple']) AS rhs) ORDER BY rhs;

-- A Nullable tuple LHS keeps its NULL result for a NULL value.
SELECT CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (rhs), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (rhs) FROM (SELECT materialize('(1,2)') AS rhs) SETTINGS enable_nullable_tuple_type = 1;
SELECT CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (rhs), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS enable_nullable_tuple_type = 1;
