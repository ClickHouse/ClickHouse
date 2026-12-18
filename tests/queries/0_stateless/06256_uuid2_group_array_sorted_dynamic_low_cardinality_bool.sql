-- A `LowCardinality(Nullable(Bool))` value nested in a `Dynamic` keeps its `Bool` type in the sort key of
-- `groupArraySorted`, as it does in the `Field` of the value, so it is ordered after an integer as before `UUID2`.

SET allow_suspicious_low_cardinality_types = 1;

SELECT toJSONString(groupArraySorted(1)(x))
FROM (SELECT arrayJoin([
    CAST(tuple(CAST(1 AS Dynamic), CAST(false AS LowCardinality(Nullable(Bool)))) AS Dynamic),
    CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic)]) AS x);

SELECT toJSONString(groupArraySorted(1)(x))
FROM (SELECT arrayJoin([
    CAST(tuple(CAST(1 AS Dynamic), CAST(NULL AS LowCardinality(Nullable(Bool)))) AS Dynamic),
    CAST(tuple(CAST(1 AS Dynamic), toUInt8(1)) AS Dynamic)]) AS x);
