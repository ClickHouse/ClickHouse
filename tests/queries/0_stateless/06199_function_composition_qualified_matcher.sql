-- A qualified matcher on an argument of the left operand of the function composition operator `|`
-- still refers to the argument of the fused lambda, or to a table of the same name as without `|`.

SELECT arrayMap(x -> tuple(x.*), [(1, 2)]);
SELECT arrayMap((x -> tuple(x.*)) | identity, [(1, 2)]);
SELECT arrayMap((x -> tuple(x.* EXCEPT a)) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);
SELECT arrayMap((x -> tuple(x.COLUMNS('b'))) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);
SELECT arrayMap((x -> tuple(x.* APPLY (y -> y + x.a))) | identity, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);

SELECT arrayMap((x -> tuple(x.*)) | identity, [1]) FROM (SELECT 10 AS a, 20 AS b) AS x;
SELECT arrayMap((x -> tuple(x.*)) | identity, [(1, 2)]) FROM (SELECT 10 AS a, 20 AS b) AS x
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;
SELECT arrayMap((x -> x + 1) | (y -> tuple(y.*)), [1]) FROM (SELECT 10 AS a, 20 AS b) AS y;

-- The argument of the right operand may have the same name.
SELECT arrayMap((x -> tuple(x.*)) | (x -> x), [(1, 2)]) FROM (SELECT (10, 20) AS x);

-- A lambda called from the right operand may read a column of the same name, so the argument is renamed.
WITH (z -> z.1 + x) AS add_x SELECT arrayMap((x -> tuple(x.*)) | (y -> add_x(y)), [1]) FROM (SELECT 10 AS x) AS x;
