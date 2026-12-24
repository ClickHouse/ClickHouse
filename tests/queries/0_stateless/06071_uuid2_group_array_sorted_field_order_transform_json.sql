-- `groupArraySorted` of a `Dynamic` or a `JSON` orders the values like the comparison of fields: the numbers of
-- different types by their values, and `NULL` first at every level of nesting, also in the shared variant and in a `JSON`.
SELECT groupArraySorted(1)(x), groupArraySorted(2)(x)
FROM (SELECT arrayJoin([CAST(toUInt8(1) AS Dynamic), CAST(toUInt64(2) AS Dynamic)]) AS x);

SELECT groupArraySorted(1)(CAST(tuple(x) AS Dynamic(max_types = 0)))
FROM (SELECT arrayJoin([toNullable(1), NULL]) AS x);

SELECT groupArraySorted(1)(CAST([x] AS Dynamic(max_types = 0)))
FROM (SELECT arrayJoin([toNullable(1), NULL]) AS x);

SELECT toJSONString(groupArraySorted(1)(CAST(j AS JSON(a Array(Nullable(UInt8))))))
FROM (SELECT arrayJoin(['{"a":[1]}', '{"a":[null]}']) AS j);

-- `UUID2` values keep their order by the canonical bytes in a `Dynamic`, in its shared variant and in a `JSON`.
SELECT groupArraySorted(1)(CAST(u AS Dynamic)), groupArraySorted(1)(CAST(u AS Dynamic(max_types = 0))), groupArraySorted(1)(CAST(tuple(u) AS Dynamic(max_types = 0)))
FROM
(
    SELECT arrayJoin([
        toUUID2('00000000-0000-0001-0000-000000000000'),
        toUUID2('00000000-0000-0000-0000-000000000001')]) AS u
);

SELECT toJSONString(groupArraySorted(1)(j))
FROM
(
    SELECT CAST(s AS JSON(max_dynamic_paths = 0)) AS j
    FROM
    (
        SELECT arrayJoin([
            '{"u":"00000000-0000-0001-0000-000000000000"}',
            '{"u":"00000000-0000-0000-0000-000000000001"}']) AS s
    )
);

SELECT toJSONString(groupArraySorted(1)(CAST(s AS JSON(u UUID2))))
FROM
(
    SELECT arrayJoin([
        '{"u":"00000000-0000-0001-0000-000000000000"}',
        '{"u":"00000000-0000-0000-0000-000000000001"}']) AS s
);

-- More values than the limit, so the threshold is used.
SELECT groupArraySorted(3)(if(number % 2, CAST(toUInt8(number % 200) AS Dynamic), CAST(toUInt64(1000 - number) AS Dynamic))) FROM numbers(1000) SETTINGS max_block_size = 17;

-- `transform` of a `JSON` with a typed `UUID2` path and a lookup with a `Variant(UUID1, UUID2)` typed path.
SET allow_suspicious_variant_types = 1;
WITH CAST('{"u":"00000000-0000-0000-0000-000000000001"}' AS JSON(u UUID2)) AS j
SELECT transform(j, [CAST(j AS JSON(u Variant(UUID1, UUID2)))], [7], 0);
