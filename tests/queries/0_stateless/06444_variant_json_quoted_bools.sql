-- Round-trip strings that the numeric alternative also accepts as booleans.
SELECT variantType(a), a, variantType(b), b
FROM format(JSONEachRow, 'a Variant(Int64, String), b Variant(Int64, String)',
    (SELECT formatRow('JSONEachRow', 'true'::Variant(Int64, String) AS a, 'false'::Variant(Int64, String) AS b)));

SELECT variantType(v), v FROM format(JSONEachRow, 'v Variant(Int64, String)', '{"v":true}{"v":false}{"v":"123"}');
SELECT variantType(v), v FROM format(JSONEachRow, 'v Variant(Int64, Date)', '{"v":"true"}'); -- { serverError INCORRECT_DATA }
