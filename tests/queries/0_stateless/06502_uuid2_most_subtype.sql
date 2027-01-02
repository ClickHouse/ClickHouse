-- The common subtype of `UUID` and `UUID2` is `UUID2`, as is their common supertype: `arrayIntersect` and
-- `arrayJaccardIndex` match the same identifiers of both types.

WITH '00112233-4455-6677-8899-aabbccddeeff' AS s, 'ffeeddcc-bbaa-9988-7766-554433221100' AS t
SELECT
    arrayIntersect([toUUID(s)], [toUUID2(s)]) AS a,
    toTypeName(a),
    arrayIntersect([toUUID2(s)], [toUUID(s)]),
    arrayIntersect([toUUID(s), toUUID(t)], [toUUID2(t)]),
    arrayIntersect([toUUID(s)], [toUUID2(t)]),
    arrayJaccardIndex([toUUID(s)], [toUUID2(s)]),
    arrayJaccardIndex([toUUID2(s)], [toUUID(s)]),
    arrayJaccardIndex([toUUID(s)], [toUUID2(t)]);

WITH '00112233-4455-6677-8899-aabbccddeeff' AS s
SELECT
    arrayIntersect([toNullable(toUUID(s)), NULL], [toUUID2(s)]) AS a,
    toTypeName(a),
    arrayIntersect([[toUUID(s)]], [[toUUID2(s)]]) AS b,
    toTypeName(b);

-- The result keeps the order of the first array.
WITH ['00000000-0000-0001-0000-000000000000', '00000000-0000-0000-0000-000000000001'] AS v
SELECT arrayIntersect(arrayMap(x -> toUUID(x), v), arrayMap(x -> toUUID2(x), v));

SELECT arrayIntersect([toUUID('00112233-4455-6677-8899-aabbccddeeff')], [1]); -- { serverError NO_COMMON_TYPE }
