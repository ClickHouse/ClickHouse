-- A `Bool` taken through `Dynamic` from a nested `Variant` that has an inactive `UUID2` alternative must be equal
-- to the same value taken directly, as for a `Variant` without `UUID2`.
-- See https://github.com/ClickHouse/ClickHouse/pull/110084

SET allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1, allow_suspicious_variant_types = 1;

WITH tuple(CAST(false AS Variant(Bool, UUID2))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(v, [v], [7], 0);

WITH tuple(CAST(false AS Variant(Bool, UUID2))) AS v
SELECT sumMapFiltered([v])([CAST(v AS Dynamic)], [7]);

WITH tuple(CAST(false AS Variant(Bool, UUID2))) AS v
SELECT transform(CAST(v AS Dynamic(max_types = 0)), [v], [7], 0);

WITH [CAST(true AS Variant(Bool, UUID2))] AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(CAST(v AS Dynamic(max_types = 0)), [v], [7], 0);

WITH map(1, CAST(true AS Variant(Bool, UUID2))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(CAST(v AS Dynamic(max_types = 0)), [v], [7], 0);

-- Control without `UUID2`.
WITH tuple(CAST(false AS Variant(Bool, UUID))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), transform(v, [v], [7], 0);

-- The active `UUID2` alternative keeps its identifier.
WITH tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(Bool, UUID2))) AS v
SELECT transform(CAST(v AS Dynamic), [v], [7], 0), CAST(v AS Dynamic);
