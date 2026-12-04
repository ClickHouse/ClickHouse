-- `arrayMin` and `arrayMax` of a constant lambda result used to take the value through a `Field`, which does not keep
-- the active alternative of a `Variant`: a `UUID2` value was inserted as the `UUID` alternative, in the other layout.

SET allow_suspicious_variant_types = 1;

WITH '00000000-0000-0000-0000-000000000001' AS s
SELECT
    toString(arrayMin(x -> CAST(toUUID2(s) AS Variant(UUID1, UUID2)), [1, 2])),
    toString(arrayMax(x -> CAST(toUUID2(s) AS Variant(UUID1, UUID2)), [1, 2]));

WITH '00000000-0000-0000-0000-000000000001' AS s
SELECT
    arr,
    toString(arrayMin(x -> CAST(toUUID2(s) AS Variant(UUID1, UUID2)), arr)),
    toString(arrayMax(x -> CAST(toUUID2(s) AS Variant(UUID1, UUID2)), arr)),
    variantType(arrayMin(x -> CAST(toUUID2(s) AS Variant(UUID1, UUID2)), arr))
FROM (SELECT arrayJoin([[1, 2], [], [3]]) AS arr);
