#pragma once

#include <Interpreters/AggregatedDataVariants.h>

/// The variants of `APPLY_FOR_AGGREGATED_VARIANTS`, split into groups by the aggregation method. The per-method code of
/// `Aggregator` is instantiated for one group per translation unit (`Aggregator/Execute*.cpp`, `Aggregator/Merge*.cpp`
/// and `AdaptiveAggregation/Producer*.cpp`), so the instantiations, which dominate the build time of the aggregator,
/// compile in parallel. The groups are sized by the time their instantiations take to compile, not by the number of
/// variants.
///
/// Each variant is listed with its kind: `single` for a single-level variant, `convertible` for a single-level variant
/// of `APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL`, whose `_two_level` counterpart must be in the same group, and
/// `two_level` for a two-level variant. A new variant must be added to one of the groups: `Aggregator.cpp` checks that
/// the groups together list every variant once, with its kind.
///
/// Each group is the union of two subgroups, which the adaptive merge (`AdaptiveAggregation/Merge*.cpp`) instantiates in
/// a translation unit each, because its per-method code compiles longer than that of the other parts. The subgroups
/// are sized by that compile time too: a `_void` variant, without aggregate states, costs a fraction of the others.

/// A single numeric key (`AggregationMethodOneNumber`).
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER_NOT_NULLABLE(M) \
    M(key8,                 single) \
    M(key16,                single) \
    M(key32,                convertible) \
    M(key64,                convertible) \
    M(key32_void,           convertible) \
    M(key64_void,           convertible) \
    M(key32_void_two_level, two_level) \
    M(key64_void_two_level, two_level) \
    M(key32_two_level,      two_level) \
    M(key64_two_level,      two_level) \
    M(key64_hash64,         single) \
    M(key64_void_hash64,    single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER_NULLABLE(M) \
    M(nullable_key64_void_hash64,    single) \
    M(nullable_key64_hash64,         single) \
    M(nullable_key8,                 single) \
    M(nullable_key16,                single) \
    M(nullable_key32,                convertible) \
    M(nullable_key64,                convertible) \
    M(nullable_key32_two_level,      two_level) \
    M(nullable_key64_two_level,      two_level) \
    M(nullable_key32_void,           convertible) \
    M(nullable_key64_void,           convertible) \
    M(nullable_key32_void_two_level, two_level) \
    M(nullable_key64_void_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER_NOT_NULLABLE(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER_NULLABLE(M)


/// A single string or fixed string key (`AggregationMethodString`, `AggregationMethodFixedString`,
/// `AggregationMethodPackedString` and their `NoCache` forms).
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING_NOT_NULLABLE(M) \
    M(key_string,                  convertible) \
    M(key_packed_string,           convertible) \
    M(key_fixed_string,            convertible) \
    M(key_string_two_level,        two_level) \
    M(key_packed_string_two_level, two_level) \
    M(key_fixed_string_two_level,  two_level) \
    M(key_string_hash64,           single) \
    M(key_fixed_string_hash64,     single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING_NULLABLE(M) \
    M(nullable_key_string,                 convertible) \
    M(nullable_key_fixed_string,           convertible) \
    M(nullable_key_string_two_level,       two_level) \
    M(nullable_key_fixed_string_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING_NOT_NULLABLE(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING_NULLABLE(M)


/// Several fixed-size keys packed into one integer (`AggregationMethodKeysFixed`), without nullable or low
/// cardinality keys.
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED_NOT_VOID(M) \
    M(keys16,            single) \
    M(keys32,            convertible) \
    M(keys64,            convertible) \
    M(keys128,           convertible) \
    M(keys256,           convertible) \
    M(keys32_two_level,  two_level) \
    M(keys64_two_level,  two_level) \
    M(keys128_two_level, two_level) \
    M(keys256_two_level, two_level) \
    M(keys128_hash64,    single) \
    M(keys256_hash64,    single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED_VOID(M) \
    M(keys32_void,            convertible) \
    M(keys64_void,            convertible) \
    M(keys128_void,           convertible) \
    M(keys256_void,           convertible) \
    M(keys32_void_two_level,  two_level) \
    M(keys64_void_two_level,  two_level) \
    M(keys128_void_two_level, two_level) \
    M(keys256_void_two_level, two_level) \
    M(keys128_void_hash64,    single) \
    M(keys256_void_hash64,    single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED_NOT_VOID(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED_VOID(M)


/// Several fixed-size keys packed into one integer (`AggregationMethodKeysFixed`), with nullable or low
/// cardinality keys.
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED_NULLABLE(M) \
    M(nullable_keys128_void_hash64,    single) \
    M(nullable_keys256_void_hash64,    single) \
    M(nullable_keys128_hash64,         single) \
    M(nullable_keys256_hash64,         single) \
    M(nullable_keys128,                convertible) \
    M(nullable_keys256,                convertible) \
    M(nullable_keys128_two_level,      two_level) \
    M(nullable_keys256_two_level,      two_level) \
    M(nullable_keys128_void,           convertible) \
    M(nullable_keys256_void,           convertible) \
    M(nullable_keys128_void_two_level, two_level) \
    M(nullable_keys256_void_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED_LOW_CARDINALITY(M) \
    M(low_cardinality_keys128,           convertible) \
    M(low_cardinality_keys256,           convertible) \
    M(low_cardinality_keys128_two_level, two_level) \
    M(low_cardinality_keys256_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED_NULLABLE(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED_LOW_CARDINALITY(M)


/// Fixed-size keys together with one string key (`AggregationMethodKeysAndPackedString`).
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING_32_64(M) \
    M(keys32_packed_string,           convertible) \
    M(keys64_packed_string,           convertible) \
    M(keys32_packed_string_two_level, two_level) \
    M(keys64_packed_string_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING_OTHER(M) \
    M(keys128_packed_string,                convertible) \
    M(keys32_packed_string_void,            convertible) \
    M(keys64_packed_string_void,            convertible) \
    M(keys128_packed_string_void,           convertible) \
    M(keys128_packed_string_two_level,      two_level) \
    M(keys32_packed_string_void_two_level,  two_level) \
    M(keys64_packed_string_void_two_level,  two_level) \
    M(keys128_packed_string_void_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING_32_64(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING_OTHER(M)


/// Keys serialized into one string (`AggregationMethodSerialized` and its nullable and preallocated forms).
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED_NOT_VOID(M) \
    M(serialized,                             convertible) \
    M(nullable_serialized,                    convertible) \
    M(prealloc_serialized,                    convertible) \
    M(nullable_prealloc_serialized,           convertible) \
    M(serialized_two_level,                   two_level) \
    M(nullable_serialized_two_level,          two_level) \
    M(prealloc_serialized_two_level,          two_level) \
    M(nullable_prealloc_serialized_two_level, two_level) \
    M(serialized_hash64,                      single) \
    M(nullable_serialized_hash64,             single) \
    M(prealloc_serialized_hash64,             single) \
    M(nullable_prealloc_serialized_hash64,    single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED_VOID(M) \
    M(serialized_void,                             convertible) \
    M(nullable_serialized_void,                    convertible) \
    M(prealloc_serialized_void,                    convertible) \
    M(nullable_prealloc_serialized_void,           convertible) \
    M(serialized_void_two_level,                   two_level) \
    M(nullable_serialized_void_two_level,          two_level) \
    M(prealloc_serialized_void_two_level,          two_level) \
    M(nullable_prealloc_serialized_void_two_level, two_level) \
    M(serialized_void_hash64,                      single) \
    M(nullable_serialized_void_hash64,             single) \
    M(prealloc_serialized_void_hash64,             single) \
    M(nullable_prealloc_serialized_void_hash64,    single) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED_NOT_VOID(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED_VOID(M)


/// A single low cardinality key (`AggregationMethodSingleLowCardinalityColumn`).
#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY_NUMBER(M) \
    M(low_cardinality_key8,            single) \
    M(low_cardinality_key16,           single) \
    M(low_cardinality_key32,           convertible) \
    M(low_cardinality_key64,           convertible) \
    M(low_cardinality_key32_two_level, two_level) \
    M(low_cardinality_key64_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY_STRING(M) \
    M(low_cardinality_key_string,                 convertible) \
    M(low_cardinality_key_fixed_string,           convertible) \
    M(low_cardinality_key_string_two_level,       two_level) \
    M(low_cardinality_key_fixed_string_two_level, two_level) \

#define APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY_NUMBER(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY_STRING(M)


#define APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_ONE_NUMBER(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_STRING(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_FIXED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_NULLABLE_KEYS_FIXED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_KEYS_AND_PACKED_STRING(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_SERIALIZED(M) \
    APPLY_FOR_AGGREGATOR_VARIANT_GROUP_LOW_CARDINALITY(M)

/// Expand the arguments only for a variant of the given kinds.
#define AGGREGATOR_IF_SINGLE_LEVEL_single(...) __VA_ARGS__
#define AGGREGATOR_IF_SINGLE_LEVEL_convertible(...) __VA_ARGS__
#define AGGREGATOR_IF_SINGLE_LEVEL_two_level(...)
#define AGGREGATOR_IF_CONVERTIBLE_single(...)
#define AGGREGATOR_IF_CONVERTIBLE_convertible(...) __VA_ARGS__
#define AGGREGATOR_IF_CONVERTIBLE_two_level(...)
#define AGGREGATOR_IF_TWO_LEVEL_single(...)
#define AGGREGATOR_IF_TWO_LEVEL_convertible(...)
#define AGGREGATOR_IF_TWO_LEVEL_two_level(...) __VA_ARGS__
#define AGGREGATOR_IS_SINGLE_LEVEL_single true
#define AGGREGATOR_IS_SINGLE_LEVEL_convertible true
#define AGGREGATOR_IS_SINGLE_LEVEL_two_level false

/// The aggregation method of the variant `NAME`.
#define AGGREGATOR_VARIANT_METHOD(NAME) decltype(AggregatedDataVariants::NAME)::element_type
