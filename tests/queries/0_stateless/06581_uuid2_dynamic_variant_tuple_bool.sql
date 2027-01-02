-- A `Bool` taken through `Dynamic` from the active alternative of a `Variant` that also has a `UUID2` value must be
-- equal to the same value taken directly. See https://github.com/ClickHouse/ClickHouse/pull/110084

SET allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1, allow_suspicious_variant_types = 1;

WITH tuple(CAST(tuple(false, toUUID2('00000000-0000-0000-0000-000000000001')) AS Variant(Tuple(Bool, UUID2), String))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(v, [v], [7], 0), transform(CAST(v AS Dynamic(max_types = 0)), [v], [7], 0);

WITH tuple(CAST(tuple(false, toUUID2('00000000-0000-0000-0000-000000000001')) AS Variant(Tuple(Bool, UUID2), String))) AS v
SELECT sumMapFiltered([v])([CAST(v AS Dynamic)], [7]);

WITH [CAST(tuple(true, toUUID2('00000000-0000-0000-0000-000000000001')) AS Variant(Tuple(Bool, UUID2), String))] AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(CAST(v AS Dynamic(max_types = 0)), [v], [7], 0);

-- The `UUID2` element keeps its identifier.
SELECT CAST(CAST(tuple(true, toUUID2('00000000-0000-0000-0000-000000000001')) AS Variant(Tuple(Bool, UUID2), String)) AS Dynamic);

-- Control without `UUID2`.
WITH tuple(CAST(tuple(false, toUUID('00000000-0000-0000-0000-000000000001')) AS Variant(Tuple(Bool, UUID), String))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(v, [v], [7], 0);
