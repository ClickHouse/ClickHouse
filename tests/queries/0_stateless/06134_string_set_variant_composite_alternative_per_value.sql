-- A composite holding `Dynamic` members, converted to a `Variant` without its type, goes to the alternative
-- that takes the value with the members' own types: a `Date` member does not fit `Array(UInt8)`, so the
-- value goes to the `String` alternative as the text that `CAST` renders, not as its day number.

SELECT
    (1, '[''2020-01-01'']'::Variant(String, Array(UInt8))) IN ((1, CAST([toDate('2020-01-01')], 'Array(Dynamic)'))),
    (1, '[18262]'::Variant(String, Array(UInt8))) IN ((1, CAST([toDate('2020-01-01')], 'Array(Dynamic)')));

SELECT x, variantType(x) FROM values('x Variant(String, Array(UInt8))', CAST([toDate('2020-01-01')], 'Array(Dynamic)'));
-- A member that fits keeps the compound alternative.
SELECT x, variantType(x) FROM values('x Variant(String, Array(UInt8))', CAST([toUInt8(5)], 'Array(Dynamic)'));
SELECT x, variantType(x) FROM values('x Variant(String, Array(UInt8))', CAST([CAST('{"d":"2020-01-01"}', 'JSON')], 'Array(JSON)'));
-- Without a `String` alternative, the members of the compound alternative are converted with their own types.
SELECT x, variantType(x) FROM values('x Variant(Array(String), UInt8)', CAST([toDate('2020-01-01')], 'Array(Dynamic)'));

SELECT
    ['{"d":"2020-01-01"}'::Variant(String, Array(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]),
    ['{"d":18262}'::Variant(String, Array(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]);
