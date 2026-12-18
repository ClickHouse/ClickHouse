-- An identical type that also contains `Bool` must keep the active `UUID` / `UUID2` alternative of nested `Variant` values.
SET allow_suspicious_variant_types = 1;
SET allow_suspicious_low_cardinality_types = 1;

SELECT a FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], true));

SELECT variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], true));

SELECT a, variantType(a.1[1]) FROM values(
    'a Tuple(Array(Variant(UUID1, UUID2)), Bool)',
    tuple([CAST(toUUID('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2))], false));

SELECT a FROM values(
    'a Tuple(Variant(UUID1, UUID2, Bool), Bool)',
    tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2, Bool)), true));

-- When the types differ (here `Nullable(Nothing)` and `Nullable(Bool)`), the value goes through a `Field`, where
-- the alternative of a nested `Variant(UUID1, UUID2)` value is not known, so the conversion is rejected.
SELECT a FROM values(
    'a Tuple(Variant(UUID1, UUID2, Bool), Nullable(Bool))',
    tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2, Bool)), NULL)); -- { serverError BAD_ARGUMENTS }

SELECT a FROM values(
    'a Array(Variant(UUID1, UUID2))',
    [CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2, String))]); -- { serverError BAD_ARGUMENTS }

-- A single `UUID2` alternative tells the layout.
SELECT a FROM values(
    'a Tuple(Variant(UUID1, String), Nullable(Bool))',
    tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID2, String)), NULL));

SELECT a FROM values(
    'a Map(String, Tuple(Variant(UUID1, UUID2), LowCardinality(Bool)))',
    map('k', tuple(CAST(toUUID2('00000000-0000-0000-0000-000000000001') AS Variant(UUID1, UUID2)), true::LowCardinality(Bool))));

-- A raw `Bool` byte is still normalized.
SELECT a FROM values('a Tuple(Bool, String)', tuple(reinterpret(2::UInt8, 'Bool'), 'x'));
