-- Fixes bug: https://github.com/ClickHouse/ClickHouse/issues/91834

-- { echoOn }

SELECT 1 WHERE (assumeNotNull(materialize(NULL)), 1) <=> (1, 1); -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }

SELECT 1 WHERE assumeNotNull(materialize(NULL)) <=> 1; -- { serverError ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER }

SELECT 1 WHERE (1, 1) <=> (1, 1);

SELECT 1 WHERE (NULL, 1) <=> (NULL, 1);
SELECT 1 WHERE NULL <=> NULL;

-- A `Nothing` tuple element compared with NULL, a `Nullable` tuple, a `Dynamic` or a tuple without a common supertype.
SELECT [tuple(assumeNotNull(materialize(NULL))) <=> NULL, 1] FROM numbers(0);
SELECT [NULL <=> tuple(assumeNotNull(materialize(NULL))), 1] FROM numbers(0);
SELECT [tuple(assumeNotNull(materialize(NULL))) IS DISTINCT FROM NULL, 1] FROM numbers(0);
SELECT [tuple(assumeNotNull(materialize(NULL)), 1) <=> CAST((1, 1) AS Nullable(Tuple(UInt8, UInt8))), 1] FROM numbers(0);
SELECT [tuple(assumeNotNull(materialize(NULL)), toUInt64(1)) <=> CAST((-1, 1) AS Nullable(Tuple(Int64, Int64))), 1] FROM numbers(0);
SELECT [tuple(assumeNotNull(materialize(NULL))) <=> NULL::Dynamic, 1] FROM numbers(0);
SELECT [tuple(materialize([])[1]) <=> NULL, 1] FROM numbers(3); -- { serverError ILLEGAL_COLUMN }
SELECT [tuple([][1]) <=> NULL, 1]; -- { serverError ILLEGAL_COLUMN }
SELECT 1 = (SELECT [tuple(assumeNotNull(materialize(NULL))) <=> NULL, 1]); -- { serverError ILLEGAL_COLUMN }

DROP TABLE IF EXISTS t_nothing_tuple;
CREATE TABLE t_nothing_tuple (y Tuple(Nothing, UInt64)) ENGINE = Memory;
SELECT [y <=> NULL, 1] FROM t_nothing_tuple;
DROP TABLE t_nothing_tuple;

-- A `Nullable` tuple with a `Nothing` element compared with a tuple without a common supertype or with a `String` element.
SELECT [toNullable(tuple(assumeNotNull(materialize(NULL)), toUInt64(1))) <=> (toInt64(-1), toInt64(1)), 1] FROM numbers(0);
SELECT [toNullable(tuple(assumeNotNull(materialize(NULL)), toUInt64(1))) IS DISTINCT FROM (toInt64(-1), toInt64(1)), 1] FROM numbers(0);
SELECT [toNullable(tuple(assumeNotNull(materialize(NULL)), toFixedString('a', 1))) <=> (1, 'a'), 1] FROM numbers(0);
SELECT [toNullable(tuple(materialize([])[1], toUInt64(1))) <=> (toInt64(-1), toInt64(1)), 1] FROM numbers(3); -- { serverError ILLEGAL_COLUMN }

DROP TABLE IF EXISTS t_nullable_nothing_tuple;
CREATE TABLE t_nullable_nothing_tuple (x Nullable(Tuple(Nothing, UInt64))) ENGINE = Memory;
SELECT [x <=> (toInt64(-1), toInt64(1)), 1] FROM t_nullable_nothing_tuple;
INSERT INTO t_nullable_nothing_tuple SELECT NULL;
SELECT x <=> NULL, x IS DISTINCT FROM NULL FROM t_nullable_nothing_tuple;
DROP TABLE t_nullable_nothing_tuple;
