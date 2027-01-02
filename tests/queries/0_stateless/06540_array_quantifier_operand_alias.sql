-- An alias defined on the left of an array `SOME` / `ALL` comparison is visible in the
-- rest of the query, as it is for `= SOME` (lowered to `has`), also when the comparison
-- is lowered to `arrayExists` / `arrayAll`.
-- https://github.com/ClickHouse/ClickHouse/issues/139148

SELECT (1 AS x) < SOME([1, 2, 3]), x;
SELECT (1 AS x) = SOME([1, 2, 3]), x;
SELECT (1 AS x) > SOME([0, 2]), x;
SELECT (2 AS x) >= ALL([1, 2]), x;
SELECT (2 AS x) >= ALL([1, 3]), x;
SELECT ('abc' AS s) LIKE SOME(['x%', 'a%']), s;
SELECT ('a%' AS s) LIKE SOME(['a#%', 'b']) ESCAPE '#', s;
SELECT ('ab' AS s) LIKE SOME(['a#%', 'b']) ESCAPE '#', s;
SELECT (NULL AS n) IS DISTINCT FROM SOME([NULL, 1]), n;
SELECT (NULL AS n) IS DISTINCT FROM ALL([NULL, 1]), n;

-- An alias nested in the operand.
SELECT ((1 AS x) + 1) < SOME([1, 2, 3]), x;
SELECT ((1 AS x) + 1) < SOME([1, 2]), x;

-- The alias is visible in the array expression, as with `= SOME`.
SELECT (1 AS x) < SOME([x, 2]);

-- An alias in the array expression (in parentheses, which `SOME(...)` needs for it) keeps working.
SELECT (1 AS x) < SOME(([1, 2] AS arr)), x, arr;

-- Two quantifiers in one query; the aliases used in `WHERE` and `ORDER BY`.
SELECT (number AS n) < SOME([1, 2]) AS a, (n * 10 AS m) >= ALL([10, 20]) AS b, n, m
FROM numbers(4)
WHERE n > 0
ORDER BY m DESC;

-- An operand from a table column, over arrays of different lengths, one of them empty,
-- with `NULL` in the operand and in the array. The aliased form gives the same result and
-- type as the same comparison without the alias.
DROP TABLE IF EXISTS t_quantifier_alias;
CREATE TABLE t_quantifier_alias (id UInt8, n Nullable(UInt8), a Array(Nullable(UInt8))) ENGINE = Memory;
INSERT INTO t_quantifier_alias VALUES (1, 1, [0, 2]), (2, 3, []), (3, 2, [1]), (4, NULL, [1, 2]), (5, 1, [NULL, 2]), (6, 1, [NULL]), (7, 5, [1, 2, 3, 4]);
SELECT
    id,
    ((n + 0) AS v) < SOME(a) AS some_alias, (n + 0) < SOME(a) AS some_plain,
    (n AS w) < ALL(a) AS all_alias, n < ALL(a) AS all_plain,
    v, w,
    toTypeName(some_alias) = toTypeName(some_plain) AND toTypeName(all_alias) = toTypeName(all_plain)
FROM t_quantifier_alias
ORDER BY id;
DROP TABLE t_quantifier_alias;

SELECT (NULL AS n) < SOME([1, 2]) AS r, n, toTypeName(r);
SELECT (1 AS x) < SOME([NULL, 2]) AS r, x, toTypeName(r);
SELECT (1 AS x) < ALL([NULL, 2]) AS r, x, toTypeName(r);

-- The array is written twice in the rewritten query, but computed once per row, so a
-- nondeterministic array never gives two arrays of different lengths.
SELECT count() FROM (SELECT (number AS x) < SOME(arrayMap(i -> rand(), range(rand() % 5))) AS r, x FROM numbers(10000));

-- As with `= SOME`: an alias defined twice with different expressions is an error only where
-- it is read, and the alias shadows a column of the same name, in the array expression too.
SELECT (number AS x) < SOME([1]), (number + 1 AS x) >= ALL([2]) FROM numbers(1);
SELECT (number AS x) < SOME([1]), (number + 1 AS x) >= ALL([2]), x FROM numbers(1); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT (number AS x) = SOME([1]), (number + 1 AS x) = SOME([2]), x FROM numbers(1); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT (n AS a) = SOME(a) FROM values('n UInt8, a Array(UInt8)', (1, [2])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT (n AS a) < SOME(a) FROM values('n UInt8, a Array(UInt8)', (1, [2])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT (n AS a) < SOME(a) FROM values('n UInt8, a Array(UInt8)', (1, [2])) SETTINGS prefer_column_name_to_alias = 1;

-- Aliases named like the lambda parameters, as `_a` and `_a1` chosen to avoid a collision.
-- A parameter must not bind such an alias: if it did, the first query would give 0 and the
-- second 1.
SELECT (2 AS _a) < SOME([1, 3]), _a;
SELECT ((2 AS _b) + 1) < SOME([3]), _b;
SELECT (1 AS _a1) < SOME([2]), _a1;
SELECT (1 AS _a) < SOME(array(1, 2, 3));
SELECT _a < SOME([2]) FROM (SELECT 1 AS _a);

-- The rewritten query formats to text that parses back to the same query.
SELECT formatQuery('SELECT (1 AS x) < SOME([1, 2]), x');
SELECT formatQuery('SELECT (\'a%\' AS s) LIKE ALL([\'a#%\']) ESCAPE \'#\', s');
SELECT formatQuery(q) = formatQuery(formatQuery(q))
FROM
(
    SELECT arrayJoin([
        'SELECT (1 AS x) < SOME([1, 2, 3]), x',
        'SELECT ((1 AS x) + 1) >= ALL([1, 2]), x',
        'SELECT (\'a%\' AS s) LIKE SOME([\'a#%\']) ESCAPE \'#\', s',
        'SELECT (NULL AS n) IS DISTINCT FROM SOME([NULL, 1]), n',
        'SELECT (1 AS x) < SOME(([1, 2] AS arr)), x, arr',
        'SELECT 1 < SOME([1, 2])']) AS q
);
