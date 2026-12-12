-- `groupArraySorted` orders the values nested in a `Dynamic` as their `Field`s, so a `Bool` next to a nested `Dynamic`
-- stays a `Bool` (which is ordered after the numbers) instead of becoming a number.
SELECT toJSONString(groupArraySorted(1)(x))
FROM (SELECT arrayJoin([
    CAST(tuple(CAST(1 AS Dynamic), false) AS Dynamic),
    CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic)]) AS x);

SELECT toJSONString(groupArraySorted(2)(x))
FROM (SELECT arrayJoin([
    CAST(tuple(CAST(1 AS Dynamic), false) AS Dynamic),
    CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic)]) AS x);

-- The same with a `UUID2` value next to the `Bool`, and in an `Array`.
SELECT toJSONString(groupArraySorted(1)(x))
FROM (SELECT arrayJoin([
    CAST(tuple(toUUID2('00000000-0000-0000-0000-000000000001'), [false]) AS Dynamic),
    CAST(tuple(toUUID2('00000000-0000-0000-0000-000000000001'), [toUInt8(1)]) AS Dynamic)]) AS x);
