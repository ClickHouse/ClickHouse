-- Adaptors must not bypass the declared-type comparability check.
SELECT least(
    toUInt64(1)::Variant(AggregateFunction(sum, UInt64), UInt64),
    toUInt64(2)::Variant(AggregateFunction(sum, UInt64), UInt64))
SETTINGS least_greatest_legacy_null_behavior = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT greatest(
    toUInt64(1)::Variant(AggregateFunction(sum, UInt64), UInt64),
    toUInt64(2)::Variant(AggregateFunction(sum, UInt64), UInt64))
SETTINGS least_greatest_legacy_null_behavior = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT least(
    toUInt64(1)::Variant(AggregateFunction(sum, UInt64), UInt64),
    toUInt64(2)::Variant(AggregateFunction(sum, UInt64), UInt64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT greatest(
    toUInt64(1)::Variant(AggregateFunction(sum, UInt64), UInt64),
    toUInt64(2)::Variant(AggregateFunction(sum, UInt64), UInt64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT least(NULL::Dynamic, toUInt64(1)::Dynamic), greatest(toUInt64(1)::Dynamic, NULL::Dynamic)
SETTINGS least_greatest_legacy_null_behavior = 1;

SELECT least(toUInt64(1)::Variant(UInt64, String), toUInt64(2)::Variant(UInt64, String))
SETTINGS least_greatest_legacy_null_behavior = 1;
