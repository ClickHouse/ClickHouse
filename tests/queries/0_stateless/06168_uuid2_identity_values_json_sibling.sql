-- An identical type must keep the active `UUID` / `UUID2` alternative of nested `Variant` values whatever its
-- siblings are: `JSON`, `Dynamic`, or a `Bool` holding a raw byte other than 0 or 1.
SET allow_suspicious_variant_types = 1;

SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), JSON)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], CAST('{}' AS JSON)));

SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), JSON)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], CAST('{"x": true, "y": 1}' AS JSON)));

SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Dynamic)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], CAST(true AS Dynamic)));

-- A raw `Bool` sibling is normalized to `true` without losing the alternative.
SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], reinterpret(unhex('02'), 'Bool')));

SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], reinterpret(unhex('02'), 'Bool')));

SELECT a.2 = true FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], reinterpret(unhex('02'), 'Bool')));
