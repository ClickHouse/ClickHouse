-- `tupleElement` of the function `tuple` with a constant index is replaced by the element, so that the other elements
-- are not calculated and the optimizations of the element apply. The elements of a tuple keep their types,
-- so this is a way to choose an expression by the type of a column: `if` would convert both expressions to their common type.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_tuple_element;
CREATE TABLE t_tuple_element (k UInt32, x UInt16, s String, n Nullable(UInt16), a Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 10;
INSERT INTO t_tuple_element SELECT number, number % 10, toString(number), number, [1, 2] FROM numbers(1000);

SELECT 'The names and the types are those of the function';
SELECT (x, s).1, tupleElement((x, s), 2), (x, s, n).3, tupleElement((x, toString(x)), if(toTypeName(x) = 'String', 1, 2))
FROM t_tuple_element ORDER BY k LIMIT 1 FORMAT TSVWithNamesAndTypes;

SELECT 'The element replaces the function';
SELECT countIf(explain LIKE '%function_name: tuple%') AS tuple_functions, countIf(explain LIKE '%function_name: toString,%') AS conversions
FROM (EXPLAIN QUERY TREE SELECT (x, s).1, tupleElement((x, s), 2), tupleElement((s, toString(x)), if(toTypeName(s) = 'String', 1, 2)), ((x, s), n).1.2, (x, arrayMap(e -> e + x, a)).1 FROM t_tuple_element);

SELECT 'The element is chosen by the type of a column, and it has its own type, unlike an argument of the function if';
SELECT toTypeName(tupleElement((x, n), if(toTypeName(x) = 'UInt16', 1, 2))), toTypeName(tupleElement((x, n), if(toTypeName(x) = 'String', 1, 2))), toTypeName(if(toTypeName(x) = 'UInt16', x, n))
FROM t_tuple_element LIMIT 1;

SELECT 'The primary key is used';
SELECT count() FROM t_tuple_element WHERE (k, s).1 = 5 SETTINGS force_primary_key = 1;
SELECT count() FROM t_tuple_element WHERE tupleElement((k = 5, toString(k) = '5'), if(toTypeName(k) = 'UInt32', 1, 2)) SETTINGS force_primary_key = 1;

SELECT 'The keys and the aliases';
SELECT (x, s).1 AS z, z + 1, count() FROM t_tuple_element GROUP BY z ORDER BY z LIMIT 2;
SELECT (x, n).1 AS z FROM t_tuple_element ORDER BY z DESC, k LIMIT 1 BY z LIMIT 2;

SELECT 'On several shards';
SELECT (x, s).1, sum((k, s).1) FROM remote('127.0.0.{1,2}', currentDatabase(), t_tuple_element) GROUP BY 1 ORDER BY 1 LIMIT 2 FORMAT TSVWithNames;

SELECT 'Other forms of the function remain';
SELECT tupleElement((x, s), -1), tupleElement((x, s), 3, 'none'), tupleElement(materialize((x, s)), 1) FROM t_tuple_element ORDER BY k LIMIT 1;
SELECT countIf(explain LIKE '%function_name: tupleElement,%') AS functions
FROM (EXPLAIN QUERY TREE SELECT tupleElement((x, s), -1), tupleElement((x, s), 3, 'none'), tupleElement(materialize((x, s)), 1) FROM t_tuple_element);

SELECT 'An element that is calculated for more than its value remains';
SELECT countIf(explain LIKE '%function_name: tupleElement,%') AS functions
FROM (EXPLAIN QUERY TREE SELECT (x, throwIf(x > 100)).1, (x, arrayJoin(a)).1, (x, rand()).1, (x, x IN (SELECT 1)).1 FROM t_tuple_element);
SELECT (x, throwIf(k = 5, 'The other element is calculated')).1 FROM t_tuple_element FORMAT Null; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count(), sum(c) FROM (SELECT (x, arrayJoin(a)).1 AS c FROM t_tuple_element);
SELECT (5, sum(x)).1, (sum(x), max(x)).2 FROM t_tuple_element;
SELECT countIf(explain LIKE '%function_type: aggregate%') AS aggregate_functions
FROM (EXPLAIN QUERY TREE SELECT (sum(x), max(x)).2 FROM t_tuple_element);

SELECT 'The keys of ROLLUP stay different';
SELECT x, (x, s).1 AS z, count() FROM t_tuple_element WHERE k < 2 GROUP BY ROLLUP(x, z) ORDER BY ALL;

SELECT 'The setting';
SELECT countIf(explain LIKE '%function_name: tupleElement,%') AS functions
FROM (EXPLAIN QUERY TREE SELECT (x, s).1 FROM t_tuple_element SETTINGS optimize_tuple_element_of_tuple = 0);

DROP TABLE t_tuple_element;
