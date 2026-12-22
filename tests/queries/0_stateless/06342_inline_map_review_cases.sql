SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;

DROP TABLE IF EXISTS inline_map_cases;
CREATE TABLE inline_map_cases
(
    id UInt8,
    raw Map(String, String),
    fixed_key FixedString(2),
    value String,
    flag Bool,
    nullable_value Nullable(String),
    tuple_key Tuple(Int8),
    tuples Map(Tuple(Int8), String)
) ENGINE = Memory;
INSERT INTO inline_map_cases VALUES
    (1, map('k', 'old', 'x', 'first', 'x', 'second'), 'k', 'new', true, NULL, tuple(1), map(tuple(1), 'old'));

-- The right map replaces the old key. Both maps can contain duplicate keys.
WITH mapUpdate(raw, map('k', value, 'k', 'last')) AS m
SELECT m['k'], m['x'], m['missing'], has(m, 'k'), mapContainsKey(m, 'x') FROM inline_map_cases;

-- A present NULL and a missing key have the same value but different membership.
WITH map('k', nullable_value) AS m
SELECT m['k'], m['missing'], has(m, 'k'), mapContainsKey(m, 'missing') FROM inline_map_cases;

-- A shorter string must not acquire the padding of a `FixedString` key.
WITH map(fixed_key, value) AS m, toFixedString('k', 2) AS needle
SELECT m['k'], m[needle], has(m, 'k\0'), mapContainsKey(m, needle) FROM inline_map_cases;

-- Preserve the result type, including the missing key default.
SELECT map('k', flag)['k'] AS present, map('k', flag)['missing'] AS absent FROM inline_map_cases FORMAT JSONEachRow;

-- The inline map is built after the join, including on rows filled with defaults.
SELECT l.number, map('k', r.value)['k'], has(map('k', r.value), 'k')
FROM numbers(3) AS l LEFT JOIN inline_map_cases AS r ON l.number = r.id
ORDER BY l.number SETTINGS join_use_nulls = 0;

-- The subtotal receives the grouping key default, even for a constant lookup.
SELECT mapUpdate(raw, map('k', 'yes'))['k'] AS k, count() FROM inline_map_cases
GROUP BY k WITH ROLLUP ORDER BY k SETTINGS group_by_use_nulls = 0;

-- Unsupported operations must still raise their original exceptions.
SELECT map(tuple_key, value)[tuple(toInt8(1))] FROM inline_map_cases; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT has(mapUpdate(tuples, map(tuple_key, value)), tuple(toInt8(1))) FROM inline_map_cases; -- { serverError NOT_IMPLEMENTED }

DROP TABLE inline_map_cases;

-- Membership must preserve the key type's own equality semantics.
DROP TABLE IF EXISTS inline_map_other_keys;
CREATE TABLE inline_map_other_keys
(
    zero Float64,
    nan_key Tuple(Float64),
    variant_key Variant(Int64, Float64),
    dynamic_key Dynamic
) ENGINE = Memory;
INSERT INTO inline_map_other_keys VALUES (toFloat64('-0'), tuple(toFloat64('nan')), toInt64(1), toInt64(1));

SELECT has(map(zero, 'v'), toFloat64(0)),
       mapContainsKey(map(nan_key, 'v'), tuple(toFloat64('nan'))),
       has(map(variant_key, 'v'), CAST(toFloat64(1), 'Variant(Int64, Float64)')),
       mapContainsKey(map(dynamic_key, 'v'), CAST(toUInt64(1), 'Dynamic'))
FROM inline_map_other_keys;

DROP TABLE inline_map_other_keys;
