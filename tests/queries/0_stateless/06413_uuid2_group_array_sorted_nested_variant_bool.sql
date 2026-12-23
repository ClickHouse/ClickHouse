-- `groupArraySorted` orders a `Bool` alternative of a `Variant` nested in a `Dynamic` value as before `UUID2`:
-- as the number it is in the `Field` of the value, so `false` is less than the integer 1 of another row.

SELECT toJSONString(groupArraySorted(1)(x))
FROM
(
    SELECT arrayJoin([
        CAST(tuple(CAST(1 AS Dynamic), CAST(false AS Variant(Bool, String))) AS Dynamic),
        CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic)
    ]) AS x
);

SELECT toJSONString(groupArraySorted(1)(x))
FROM
(
    SELECT arrayJoin([
        CAST(tuple(CAST(1 AS Dynamic), CAST(false AS Variant(Bool, String))) AS Dynamic(max_types = 0)),
        CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic(max_types = 0))
    ]) AS x
);

-- A `UUID2` alternative of a nested `Variant` is still ordered by its canonical bytes.
SELECT groupArraySorted(2)(x)
FROM
(
    SELECT arrayJoin([
        CAST(tuple(CAST(1 AS Dynamic), CAST(toUUID2('00000000-0000-0001-0000-000000000000') AS Variant(UUID2, String))) AS Dynamic),
        CAST(tuple(CAST(1 AS Dynamic), CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID2, String))) AS Dynamic)
    ]) AS x
);
