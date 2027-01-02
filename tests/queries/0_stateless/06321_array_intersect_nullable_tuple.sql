WITH
    [CAST(tuple(toUInt8(1)) AS Nullable(Tuple(UInt8)))] AS a,
    [tuple(toUInt8(1))] AS b
SELECT arrayIntersect(a, b), arrayIntersect(b, a), toTypeName(arrayIntersect(a, b)), arrayJaccardIndex(a, b);

WITH
    [CAST(NULL AS Nullable(Tuple(UInt8))), CAST(tuple(toUInt8(1)) AS Nullable(Tuple(UInt8)))] AS a,
    [tuple(toUInt8(0)), tuple(toUInt8(1))] AS b
SELECT arrayIntersect(a, b), arrayIntersect(b, a);

SELECT arrayIntersect(CAST([] AS Array(Nullable(Tuple(Array(UInt8))))), [tuple([toUInt8(1)])]);
