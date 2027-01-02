-- A `Variant` probe of `IN` whose array does not fit the `FixedArray` key of the set is not a member.
SELECT (0, CAST([1], 'Variant(Array(UInt8), String)')) IN (SELECT (0, [1, 2]::FixedArray(2, UInt8)));
SELECT (0, CAST([1], 'Variant(Array(UInt8), String)')) NOT IN (SELECT (0, [1, 2]::FixedArray(2, UInt8)));
SELECT (0, CAST([1, 2], 'Variant(Array(UInt8), String)')) IN (SELECT (0, [1, 2]::FixedArray(2, UInt8)));

-- A column mixing the alternatives that fit, that do not fit, and NULLs.
SELECT x, (0, x) IN (SELECT (0, [1, 2]::FixedArray(2, UInt8)))
FROM (SELECT arrayJoin([CAST([1], 'Variant(Array(UInt8), String)'), CAST([1, 2], 'Variant(Array(UInt8), String)'), CAST([1, 2, 3], 'Variant(Array(UInt8), String)'), NULL]) AS x);

