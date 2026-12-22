SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS map_alias_float_keys;
CREATE TABLE map_alias_float_keys
(
    id UInt8,
    raw Map(Float64, String),
    pairs Map(Tuple(Float32, String), String),
    attrs ALIAS mapFilter((k, v) -> 1 / k > 0, raw),
    filtered_pairs ALIAS mapFilter((k, v) -> 1 / k.1 > 0, pairs)
) ENGINE = Memory;

INSERT INTO map_alias_float_keys VALUES
    (1, map(toFloat64('-0'), 'minus'), map((toFloat32('-0'), 'x'), 'minus')),
    (2, map(toFloat64(0), 'plus'), map((toFloat32(0), 'x'), 'plus'));

-- Membership treats both zeros as equal, but the filter sees the stored sign.
SELECT id, has(attrs, toFloat64(0)), mapContainsKey(attrs, toFloat64(0)), has(filtered_pairs, (toFloat32(0), 'x'))
FROM map_alias_float_keys ORDER BY id SETTINGS optimize_map_alias_pushdown = 0;
SELECT id, has(attrs, toFloat64(0)), mapContainsKey(attrs, toFloat64(0)), has(filtered_pairs, (toFloat32(0), 'x'))
FROM map_alias_float_keys ORDER BY id SETTINGS optimize_map_alias_pushdown = 1;

DROP TABLE map_alias_float_keys;
