-- `transform` with a lookup cast to a wider `Variant` with both `UUID` and `UUID2` takes the alternatives from the columns.
SET allow_suspicious_variant_types = 1;
WITH '00000000-0000-0000-0000-000000000001' AS s
SELECT transform(
    CAST(toUUID2(s) AS Variant(UUID1, UUID2, String)),
    [CAST(toUUID2(s) AS Variant(UUID1, UUID2))], [7], 0);
WITH '00000000-0000-0000-0000-000000000001' AS s
SELECT transform(
    CAST(toUUID(s) AS Variant(UUID1, UUID2, String)),
    [CAST(toUUID(s) AS Variant(UUID1, UUID2)), CAST(toUUID2(s) AS Variant(UUID1, UUID2))], [7, 8], 0);
WITH '00000000-0000-0000-0000-000000000001' AS s
SELECT transform(
    CAST(tuple(toUUID2(s)) AS Tuple(Variant(UUID1, UUID2, String))),
    [CAST(tuple(toUUID2(s)) AS Tuple(Variant(UUID1, UUID2)))], [7], 0);

-- `groupArraySorted` of a `Dynamic` puts `NaN` last and `NULL` first, like the comparison of fields.
SELECT groupArraySorted(2)(x), groupArraySorted(2)(CAST(x AS Dynamic)) FROM (SELECT arrayJoin([1., nan, 2.]) AS x);
SELECT groupArraySorted(3)(CAST(x AS Dynamic)) FROM (SELECT arrayJoin([nan, 3., NULL, 1., nan, 2.]) AS x);
SELECT groupArraySorted(10)(CAST(x AS Dynamic)) FROM (SELECT arrayJoin([nan, 3., NULL, 1., nan, 2.]) AS x);
SELECT groupArraySorted(3)(CAST(if(number % 7 = 0, nan, toFloat64(number)) AS Dynamic)) FROM numbers(1000);
SELECT groupArraySorted(3)(CAST(if(number % 7 = 0, NULL, toFloat64(1000 - number)) AS Dynamic)) FROM numbers(1000);
