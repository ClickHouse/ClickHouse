-- `groupArraySorted` and `transform` of `UUID2` values nested in a `Dynamic` inside a `Tuple` or a `JSON` in a `Dynamic`.

SET allow_suspicious_variant_types = 1;
SELECT toJSONString(groupArraySorted(1)(CAST(tuple(CAST(u AS Dynamic)) AS Dynamic))) FROM (SELECT arrayJoin([toUUID2('00000000-0000-0001-0000-000000000000'), toUUID2('00000000-0000-0000-0000-000000000001')]) AS u);
SELECT toJSONString(groupArraySorted(1)(CAST(tuple(CAST(u AS Dynamic)) AS Dynamic(max_types = 0)))) FROM (SELECT arrayJoin([toUUID2('00000000-0000-0001-0000-000000000000'), toUUID2('00000000-0000-0000-0000-000000000001')]) AS u);
SELECT toJSONString(groupArraySorted(1)(CAST(CAST(map('u', u)::Map(String, UUID2), 'JSON') AS Dynamic))) FROM (SELECT arrayJoin([toUUID2('00000000-0000-0001-0000-000000000000'), toUUID2('00000000-0000-0000-0000-000000000001')]) AS u);
WITH CAST(tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))) AS Dynamic) AS v SELECT transform(v, [v], [7], 0);
WITH CAST(tuple(CAST(toUUID('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))) AS Dynamic) AS v SELECT transform(v, [v], [7], 0);
WITH CAST(tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))) AS Dynamic(max_types = 0)) AS v SELECT transform(v, [v], [7], 0), toTypeName(v), v;
SELECT CAST(tuple(true, toUUID2('00000000-0000-0000-0000-000000000001')) AS Dynamic) AS d, dynamicType(d), [d];
