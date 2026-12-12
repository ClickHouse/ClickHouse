-- A composite holding `Dynamic` members, converted to a `Variant` without its type, goes first to an alternative
-- that holds the value unchanged: `[toUInt8(5)]` goes to `Array(UInt8)`, not to the earlier `Array(String)`
-- alternative as `['5']`.

SET allow_suspicious_variant_types = 1;

SELECT
    (1, CAST([toUInt8(5)], 'Variant(Array(String), Array(UInt8))')) IN ((1, CAST([toUInt8(5)], 'Array(Dynamic)'))),
    (1, CAST(['5'], 'Variant(Array(String), Array(UInt8))')) IN ((1, CAST([toUInt8(5)], 'Array(Dynamic)')));

SELECT x, variantType(x) FROM values('x Variant(Array(String), Array(UInt8))', CAST([toUInt8(5)], 'Array(Dynamic)'));
SELECT x, variantType(x) FROM values('x Variant(Array(String), Array(UInt8))', CAST(['5'], 'Array(Dynamic)'));
SELECT x, variantType(x) FROM values('x Variant(Tuple(String), Tuple(UInt8))', CAST(tuple(toUInt8(5)), 'Tuple(Dynamic)'));
SELECT x, variantType(x) FROM values('x Variant(Map(String, String), Map(String, UInt8))', CAST(map('a', toUInt8(5)), 'Map(String, Dynamic)'));
-- A value that no alternative holds unchanged is still converted.
SELECT x, variantType(x) FROM values('x Variant(Array(String), Array(UInt8))', CAST([toDate('2020-01-01')], 'Array(Dynamic)'));
