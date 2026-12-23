-- `UNION ALL` keeps a column constant only when the constants of all branches are the same values.
-- `Field` equality is true for `0.` and `-0.`, and for the values of other types in `Dynamic`.

SELECT x, 1 / x FROM (SELECT -0. AS x UNION ALL SELECT 0. AS x) ORDER BY 1 / x;
SELECT dynamicType(x), x FROM (SELECT CAST(toUInt8(1), 'Dynamic') AS x UNION ALL SELECT CAST(toUInt64(1), 'Dynamic') AS x) ORDER BY dynamicType(x);
SELECT dynamicType(x[1]), x FROM (SELECT CAST([toUInt8(1)], 'Array(Dynamic)') AS x UNION ALL SELECT CAST([toUInt64(1)], 'Array(Dynamic)') AS x) ORDER BY dynamicType(x[1]);

-- The same constants.
SELECT x FROM (SELECT 0. AS x UNION ALL SELECT 0. AS x);
SELECT x FROM (SELECT 1 AS x UNION ALL SELECT toUInt8(1) AS x);
