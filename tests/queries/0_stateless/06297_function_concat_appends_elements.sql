-- {echo}

-- The first argument is an array: the other arrays are concatenated, the other values are added as elements.
SELECT [1, 2] || 3 AS x, toTypeName(x);
SELECT [1] || 2 || [3, 4] || 5 AS x, toTypeName(x);
SELECT concat([1], 2, [3], 4) AS x, toTypeName(x);
SELECT [1, 2] || 300 AS x, toTypeName(x);
SELECT [1, 2] || -1 AS x, toTypeName(x);
SELECT [1, 2] || 1.5 AS x, toTypeName(x);
SELECT ['a', 'b'] || 'c' AS x, toTypeName(x);
SELECT [1, 2] || NULL AS x, toTypeName(x);
SELECT [] || 1 AS x, toTypeName(x);
SELECT [(1, 'a')] || (2, 'b') AS x, toTypeName(x);
SELECT ['a'] || toLowCardinality('b') AS x, toTypeName(x);
SELECT ['a'] || toFixedString('b', 1) AS x, toTypeName(x);
SELECT [1, 2] || 'a'; -- { serverError NO_COMMON_TYPE }
SELECT [1] || (2, 3); -- { serverError NO_COMMON_TYPE }

-- The first argument is a tuple: the other tuples are concatenated, the other values are added as elements.
SELECT (1, 2) || 3 AS x, toTypeName(x);
SELECT (1, 'a') || 'b' || (2, 'c') AS x, toTypeName(x);
SELECT (1, 2) || [3] AS x, toTypeName(x);
SELECT (1, 2) || map(1, 2) AS x, toTypeName(x);
SELECT CAST((1, 2), 'Tuple(a UInt8, b UInt8)') || 3 AS x, toTypeName(x);
SELECT tuple() || 1 AS x, toTypeName(x);
SELECT (1, 2) || NULL AS x, toTypeName(x);

-- A Nullable tuple is a tuple: the same results as tupleConcat.
SELECT CAST((1, 2), 'Nullable(Tuple(UInt8, UInt8))') || 3 AS x, toTypeName(x);
SELECT (1, 2) || CAST((3, 4), 'Nullable(Tuple(UInt8, UInt8))') AS x, toTypeName(x);
SELECT CAST(NULL, 'Nullable(Tuple(UInt8, UInt8))') || 3 AS x, toTypeName(x);
SELECT materialize(CAST((1, 2), 'Nullable(Tuple(UInt8, UInt8))')) || number AS x, toTypeName(x) FROM numbers(2);
SELECT (CAST((1, 2), 'Nullable(Tuple(UInt8, UInt8))') || 3) = tupleConcat(CAST((1, 2), 'Nullable(Tuple(UInt8, UInt8))'), tuple(3)),
       ((1, 2) || CAST((3, 4), 'Nullable(Tuple(UInt8, UInt8))')) = tupleConcat((1, 2), CAST((3, 4), 'Nullable(Tuple(UInt8, UInt8))'));

-- A chain is one call, and it returns what the left-grouped calls return.
SELECT (([1] || 2) || 3) = ([1] || 2 || 3);
SELECT (((1, 2) || [3]) || 4) = ((1, 2) || [3] || 4);

-- Non-constant arguments.
SELECT number, range(number) || number, (number, 'x') || number FROM numbers(4);
SELECT materialize([1, 2]) || materialize(toNullable(3)) AS x, toTypeName(x);
SELECT ['x'] || materialize(toLowCardinality(toNullable('a'))) AS x, toTypeName(x);

DROP TABLE IF EXISTS t_concat_elements;
CREATE TABLE t_concat_elements (id UInt32, arr Array(UInt32), tup Tuple(UInt32, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_concat_elements VALUES (1, [10], (100, 'a')), (2, [], (200, 'b'));
INSERT INTO t_concat_elements VALUES (3, [30, 31], (300, 'c'));
SELECT id, arr || id, tup || id FROM t_concat_elements ORDER BY id;
DROP TABLE t_concat_elements;

-- The same results as the functions that are reused.
SELECT ([1, 2] || 3) = arrayConcat([1, 2], [3]), (['a'] || 'b') = arrayConcat(['a'], ['b']), ((1, 2) || 3) = tupleConcat((1, 2), tuple(3));

-- A first argument that is not an array or a tuple keeps the conversion to strings.
SELECT 0 || [1, 2], 'With ' || ['a', 'b'], 'a' || 'b' || ['c'], map(1, 2) || 3, NULL || [1], 1 || 2, 'a' || 'b';

-- Dynamic and Variant arguments. A later one is one element as it is, a leading one picks the mode row by row.
SELECT [1, 2] || CAST(3 AS Dynamic) AS x, toTypeName(x);
SELECT (1, 2) || CAST(3 AS Dynamic) AS x, toTypeName(x);
SELECT number, [1] || d AS x, toTypeName(x) FROM (SELECT number, multiIf(number = 0, NULL, number = 1, CAST(2 AS Dynamic), CAST('a' AS Dynamic)) AS d FROM numbers(3)) ORDER BY number;
SELECT number, (1, 2) || v AS x, toTypeName(x) FROM (SELECT number, multiIf(number = 0, NULL, number = 1, CAST(2 AS Variant(UInt8, String)), CAST('a' AS Variant(UInt8, String))) AS v FROM numbers(3)) ORDER BY number;
SELECT number, CAST([1], 'Array(Variant(UInt8, String))') || v AS x, toTypeName(x) FROM (SELECT number, multiIf(number = 0, NULL, number = 1, CAST(2 AS Variant(UInt8, String)), CAST('a' AS Variant(UInt8, String))) AS v FROM numbers(3)) ORDER BY number;
SELECT [1, 2] || CAST(3 AS Variant(UInt8, String)); -- { serverError NO_COMMON_TYPE }
SELECT CAST([1, 2] AS Dynamic) || 3 AS x, toTypeName(x);
SELECT number, [1] || v FROM (SELECT number, if(number = 0, NULL, CAST(2 AS Variant(UInt8, String))) AS v FROM numbers(2)) ORDER BY number SETTINGS function_concat_appends_elements_to_arrays_and_tuples = 0;

-- An argument of type Nothing gives the result type Nothing, as with the setting disabled.
SELECT [1] || arrayJoin([]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT (1, 2) || arrayJoin([]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT [[1] || arrayJoin([])];
SELECT [(1, 2) || arrayJoin([])];

-- The setting and the compatibility setting restore the conversion to strings.
SELECT [1, 2] || 3, (1, 2) || 3 SETTINGS function_concat_appends_elements_to_arrays_and_tuples = 0;
SELECT [1, 2] || 3, (1, 2) || 3 SETTINGS compatibility = '26.12';
