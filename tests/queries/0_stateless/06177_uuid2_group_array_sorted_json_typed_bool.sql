-- `groupArraySorted` orders `Dynamic` values without `UUID2` as their `Field`s: the typed `Bool` path of a `JSON` value
-- is a number in its `Field`, so `false` is less than `1`.

SELECT JSONExtractString(toJSONString(groupArraySorted(1)(x)[1]), 'b')
FROM
(
    SELECT arrayJoin([
        CAST(CAST('{"a":false,"b":"first"}' AS JSON(a Bool, b String)) AS Dynamic),
        CAST(CAST('{"a":1,"b":"second"}' AS JSON(a UInt8, b String)) AS Dynamic)
    ]) AS x
);

SELECT JSONExtractString(toJSONString(groupArraySorted(1)(x)[1]), 'b')
FROM
(
    SELECT arrayJoin([
        CAST(CAST('{"a":1,"b":"second"}' AS JSON(a UInt8, b String)) AS Dynamic),
        CAST(CAST('{"a":false,"b":"first"}' AS JSON(a Bool, b String)) AS Dynamic)
    ]) AS x
);
