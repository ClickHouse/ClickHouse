-- Round-trip strings that the numeric alternative also accepts as booleans.
SELECT variantType(a), a, variantType(b), b
FROM format(JSONEachRow, 'a Variant(Int64, String), b Variant(Int64, String)',
    (SELECT formatRow('JSONEachRow', 'true'::Variant(Int64, String) AS a, 'false'::Variant(Int64, String) AS b)));

SELECT variantType(v), v FROM format(JSONEachRow, 'v Variant(Int64, String)', '{"v":true}{"v":false}{"v":"123"}');

-- Keep numeric conversion when there is no string alternative that fits.
SELECT variantType(v), v FROM format(JSONEachRow, 'v Variant(Int64, Date)', '{"v":"true"}');
SELECT variantType(v), v FROM format(JSONEachRow, 'v Variant(Int64, FixedString(4))', '{"v":"true"}{"v":"false"}');

-- Rejecting the inner value would select the other tuple and round the large integer.
SELECT variantType(v), v
FROM format(JSONEachRow, 'v Variant(Tuple(Variant(Int64, Date), UInt64, Int64, Bool), Tuple(String, Float64, String, String))',
    '{"v":["true",9007199254740993,"123",true]}');
