#pragma once
#include <Core/Block_fwd.h>
#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/AggregatedData.h>
#include <Interpreters/AggregationCellIndex.h>
#include <Interpreters/AggregationMethod.h>
#include <Common/PODArray.h>

#include <atomic>
#include <concepts>
#include <memory>
#include <optional>
#include <type_traits>
#include <boost/noncopyable.hpp>


class MemoryTracker;

namespace DB
{

namespace ColumnsHashing
{
struct HashMethodContextSettings;
}

class Arena;
class Aggregator;

struct AggregatedDataVariants : private boost::noncopyable
{
    /** Working with states of aggregate functions in the pool is arranged in the following (inconvenient) way:
      * - when aggregating, states are created in the pool using IAggregateFunction::create (inside - `placement new` of arbitrary structure);
      * - they must then be destroyed using IAggregateFunction::destroy (inside - calling the destructor of arbitrary structure);
      * - if aggregation is complete, then, in the Aggregator::convertToBlocks function, pointers to the states of aggregate functions
      *   are written to ColumnAggregateFunction; ColumnAggregateFunction "acquires ownership" of them, that is - calls `destroy` in its destructor.
      * - if during the aggregation, before call to Aggregator::convertToBlocks, an exception was thrown,
      *   then the states of aggregate functions must still be destroyed,
      *   otherwise, for complex states (eg, AggregateFunctionUniq), there will be memory leaks;
      * - in this case, to destroy states, the destructor calls Aggregator::destroyAggregateStates method,
      *   but only if the variable aggregator (see below) is not nullptr;
      * - that is, until you transfer ownership of the aggregate function states in the ColumnAggregateFunction, set the variable `aggregator`,
      *   so that when an exception occurs, the states are correctly destroyed.
      *
      * PS. This can be corrected by making a pool that knows about which states of aggregate functions and in which order are put in it, and knows how to destroy them.
      * But this can hardly be done simply because it is planned to put variable-length strings into the same pool.
      * In this case, the pool will not be able to know with what offsets objects are stored.
      */
    const Aggregator * aggregator = nullptr;

    size_t keys_size{};  /// Number of keys. NOTE do we need this field?
    Sizes key_sizes;     /// Dimensions of keys, if keys of fixed length

    /// Pools for states of aggregate functions. Ownership will be later transferred to ColumnAggregateFunction.
    using ArenaPtr = std::shared_ptr<Arena>;
    using Arenas = std::vector<ArenaPtr>;
    Arenas aggregates_pools;
    Arena * aggregates_pool{};    /// The pool that is currently used for allocation.

    /// Accounts for the whole state of this table, including memory that aggregate
    /// states allocate outside the arenas. Attached by the aggregator on the first block.
    std::unique_ptr<MemoryTracker> memory_tracker;

    /** Specialization for the case when there are no keys, and for keys not fitted into max_rows_to_group_by.
      */
    AggregatedDataWithoutKey without_key = nullptr;

    /// Stats of a cache for consecutive keys optimization.
    /// Stats can be used to disable the cache in case of a lot of misses.
    ColumnsHashing::LastElementCacheStats consecutive_keys_cache_stats;

    // Disable consecutive key optimization for Uint8/16, because they use a FixedHashMap
    // and the lookup there is almost free, so we don't need to cache the last lookup result
    std::unique_ptr<AggregationMethodOneNumber<UInt8, AggregatedDataWithUInt8Key, false>>           key8;
    std::unique_ptr<AggregationMethodOneNumber<UInt16, AggregatedDataWithUInt16Key, false>>         key16;

    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64Key>>         key32;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64Key>>         key64;
    /// Void-mapped variants for `GROUP BY` of fixed-width keys with no aggregate functions (effectively
    /// `DISTINCT`): the cells store only the key, with no dead `AggregateDataPtr` slot. For the
    /// `AggregationMethodOneNumber` variants consecutive_keys_optimization is disabled (the cache stores a
    /// `value.second` that the void cell, value_type == Key, does not have, and unique-key workloads gain
    /// nothing from it); `AggregationMethodKeysFixed` already disables it by default.
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyVoid, false>> key32_void;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoid, false>> key64_void;
    std::unique_ptr<AggregationMethodStringNoCache<AggregatedDataWithShortStringKey>>               key_string;
    std::unique_ptr<AggregationMethodPackedString<AggregatedDataWithPackedStringKey>>        key_packed_string;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedString>>   keys32_packed_string;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedString>>   keys64_packed_string;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedString>>  keys128_packed_string;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringVoid>>   keys32_packed_string_void;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringVoid>>   keys64_packed_string_void;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringVoid>>  keys128_packed_string_void;
    std::unique_ptr<AggregationMethodFixedStringNoCache<AggregatedDataWithShortStringKey>>          key_fixed_string;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt16Key, false, false, false>>  keys16;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt32Key>>                   keys32;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt64Key>>                   keys64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128>>                   keys128;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256>>                   keys256;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyVoid>>             keys32_void;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyVoid>>             keys64_void;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128Void>>               keys128_void;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256Void>>               keys256_void;
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKey>>                          serialized;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKey>>                  nullable_serialized;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKey>>                  prealloc_serialized;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKey>>          nullable_prealloc_serialized;
    /// Void-mapped serialized variants for `GROUP BY` without aggregate functions (key-only cells).
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKeyVoid>>                      serialized_void;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKeyVoid>>              nullable_serialized_void;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKeyVoid>>              prealloc_serialized_void;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKeyVoid>>      nullable_prealloc_serialized_void;

    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyTwoLevel>> key32_two_level;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyTwoLevel>> key64_two_level;
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyVoidTwoLevel, false>> key32_void_two_level;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoidTwoLevel, false>> key64_void_two_level;
    std::unique_ptr<AggregationMethodStringNoCache<AggregatedDataWithShortStringKeyTwoLevel>>       key_string_two_level;
    std::unique_ptr<AggregationMethodPackedString<AggregatedDataWithPackedStringKeyTwoLevel>>       key_packed_string_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringTwoLevel>>  keys32_packed_string_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringTwoLevel>>  keys64_packed_string_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringTwoLevel>> keys128_packed_string_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringVoidTwoLevel>>  keys32_packed_string_void_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringVoidTwoLevel>>  keys64_packed_string_void_two_level;
    std::unique_ptr<AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringVoidTwoLevel>> keys128_packed_string_void_two_level;
    std::unique_ptr<AggregationMethodFixedStringNoCache<AggregatedDataWithShortStringKeyTwoLevel>>  key_fixed_string_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyTwoLevel>>           keys32_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyTwoLevel>>           keys64_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel>>           keys128_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel>>           keys256_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyVoidTwoLevel>>     keys32_void_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyVoidTwoLevel>>     keys64_void_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidTwoLevel>>       keys128_void_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidTwoLevel>>       keys256_void_two_level;
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKeyTwoLevel>>                  serialized_two_level;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKeyTwoLevel>>          nullable_serialized_two_level;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKeyTwoLevel>>          prealloc_serialized_two_level;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKeyTwoLevel>>  nullable_prealloc_serialized_two_level;
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKeyVoidTwoLevel>>              serialized_void_two_level;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKeyVoidTwoLevel>>      nullable_serialized_void_two_level;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKeyVoidTwoLevel>>      prealloc_serialized_void_two_level;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKeyVoidTwoLevel>> nullable_prealloc_serialized_void_two_level;

    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyHash64>>   key64_hash64;
    std::unique_ptr<AggregationMethodString<AggregatedDataWithStringKeyHash64>>              key_string_hash64;
    std::unique_ptr<AggregationMethodFixedString<AggregatedDataWithStringKeyHash64>>         key_fixed_string_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128Hash64>>             keys128_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256Hash64>>             keys256_hash64;
    /// Better-hash merge targets for the void methods (see AggregatedData.h). consecutive_keys_optimization
    /// is disabled for the OneNumber one, matching key64_void.
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoidHash64, false>> key64_void_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidHash64>>         keys128_void_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidHash64>>         keys256_void_hash64;
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKeyHash64>>                  serialized_hash64;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKeyHash64>>          nullable_serialized_hash64;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKeyHash64>>          prealloc_serialized_hash64;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKeyHash64>>  nullable_prealloc_serialized_hash64;
    std::unique_ptr<AggregationMethodSerialized<AggregatedDataWithStringKeyVoidHash64>>              serialized_void_hash64;
    std::unique_ptr<AggregationMethodNullableSerialized<AggregatedDataWithStringKeyVoidHash64>>      nullable_serialized_void_hash64;
    std::unique_ptr<AggregationMethodPreallocSerialized<AggregatedDataWithStringKeyVoidHash64>>      prealloc_serialized_void_hash64;
    std::unique_ptr<AggregationMethodNullablePreallocSerialized<AggregatedDataWithStringKeyVoidHash64>> nullable_prealloc_serialized_void_hash64;
    /// The nullable fixed-width set methods need the better hash for the same reason as the rest: their
    /// tables are the ones the external merge re-aggregates. The packed forms reuse the plain void hash64
    /// data with `has_nullable_keys`, a nullable packed key carrying its null map inside the key.
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoidHash64, false, true>> nullable_key64_void_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidHash64, true>>  nullable_keys128_void_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidHash64, true>>  nullable_keys256_void_hash64;
    /// The nullable fixed-width keys need the better hash for the same reason as their non-nullable
    /// counterparts. The packed forms reuse the plain `*Hash64` data: a nullable packed key carries its null
    /// map inside the key, so only `has_nullable_keys` differs.
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyHash64, true, true>> nullable_key64_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128Hash64, true>>       nullable_keys128_hash64;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256Hash64, true>>       nullable_keys256_hash64;

    /// Support for nullable keys.
    std::unique_ptr<AggregationMethodOneNumber<UInt8, AggregatedDataWithNullableUInt8Key, false, true>>         nullable_key8;
    std::unique_ptr<AggregationMethodOneNumber<UInt16, AggregatedDataWithNullableUInt16Key, false, true>>         nullable_key16;
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32Key, true, true>>         nullable_key32;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64Key, true, true>>         nullable_key64;
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyTwoLevel, true, true>>         nullable_key32_two_level;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyTwoLevel, true, true>>         nullable_key64_two_level;
    /// Void-mapped nullable single-number variants (GROUP BY without aggregates). consecutive_keys_optimization
    /// disabled (void cells have no value.second cache), nullable=true.
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyVoid, false, true>>         nullable_key32_void;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoid, false, true>>         nullable_key64_void;
    std::unique_ptr<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyVoidTwoLevel, false, true>> nullable_key32_void_two_level;
    std::unique_ptr<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoidTwoLevel, false, true>> nullable_key64_void_two_level;

    std::unique_ptr<AggregationMethodStringNoCache<AggregatedDataWithNullableShortStringKey, true>> nullable_key_string;
    std::unique_ptr<AggregationMethodFixedStringNoCache<AggregatedDataWithNullableShortStringKey, true>> nullable_key_fixed_string;
    std::unique_ptr<AggregationMethodStringNoCache<AggregatedDataWithNullableShortStringKeyTwoLevel, true>> nullable_key_string_two_level;
    std::unique_ptr<AggregationMethodFixedStringNoCache<AggregatedDataWithNullableShortStringKeyTwoLevel, true>> nullable_key_fixed_string_two_level;

    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128, true>>             nullable_keys128;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256, true>>             nullable_keys256;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel, true>>     nullable_keys128_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel, true>>     nullable_keys256_two_level;
    /// Void-mapped nullable packed-keys variants (null bitmap packed into the key, so the existing void maps
    /// are reused with has_nullable_keys=true).
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128Void, true>>         nullable_keys128_void;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256Void, true>>         nullable_keys256_void;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidTwoLevel, true>> nullable_keys128_void_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidTwoLevel, true>> nullable_keys256_void_two_level;
    /// Nullable fixed-width keys whose values fit in 128 bits but not with their null bitmap (see `NullableFixedKey`).
    std::unique_ptr<AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128Split>>             nullable_keys128_split;
    std::unique_ptr<AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitTwoLevel>>     nullable_keys128_split_two_level;
    std::unique_ptr<AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitVoid>>         nullable_keys128_split_void;
    std::unique_ptr<AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitVoidTwoLevel>> nullable_keys128_split_void_two_level;

    /// Support for low cardinality.
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt8, AggregatedDataWithNullableUInt8Key, false>>> low_cardinality_key8;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt16, AggregatedDataWithNullableUInt16Key, false>>> low_cardinality_key16;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64Key>>> low_cardinality_key32;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64Key>>> low_cardinality_key64;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodString<AggregatedDataWithNullableStringKey>>> low_cardinality_key_string;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodFixedString<AggregatedDataWithNullableStringKey>>> low_cardinality_key_fixed_string;

    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64KeyTwoLevel>>> low_cardinality_key32_two_level;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyTwoLevel>>> low_cardinality_key64_two_level;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodString<AggregatedDataWithNullableStringKeyTwoLevel>>> low_cardinality_key_string_two_level;
    std::unique_ptr<AggregationMethodSingleLowCardinalityColumn<AggregationMethodFixedString<AggregatedDataWithNullableStringKeyTwoLevel>>> low_cardinality_key_fixed_string_two_level;

    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128, false, true>>      low_cardinality_keys128;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256, false, true>>      low_cardinality_keys256;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel, false, true>> low_cardinality_keys128_two_level;
    std::unique_ptr<AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel, false, true>> low_cardinality_keys256_two_level;

    /// In this and similar macros, the option without_key is not considered.
    #define APPLY_FOR_AGGREGATED_VARIANTS(M) \
        M(key8,                       false) \
        M(key16,                      false) \
        M(key32,                      false) \
        M(key64,                      false) \
        M(key32_void,                 false) \
        M(key64_void,                 false) \
        M(keys32_void,                false) \
        M(keys64_void,                false) \
        M(keys128_void,               false) \
        M(keys256_void,               false) \
        M(key32_void_two_level,       true) \
        M(key64_void_two_level,       true) \
        M(keys32_void_two_level,      true) \
        M(keys64_void_two_level,      true) \
        M(keys128_void_two_level,     true) \
        M(keys256_void_two_level,     true) \
        M(key_string,                 false) \
        M(key_packed_string,          false) \
        M(keys32_packed_string,       false) \
        M(keys64_packed_string,       false) \
        M(keys128_packed_string,      false) \
        M(keys32_packed_string_void,  false) \
        M(keys64_packed_string_void,  false) \
        M(keys128_packed_string_void, false) \
        M(key_fixed_string,           false) \
        M(keys16,                    false) \
        M(keys32,                    false) \
        M(keys64,                    false) \
        M(keys128,                    false) \
        M(keys256,                    false) \
        M(serialized,                   false) \
        M(nullable_serialized,          false) \
        M(prealloc_serialized,          false) \
        M(nullable_prealloc_serialized, false) \
        M(serialized_void,                   false) \
        M(nullable_serialized_void,          false) \
        M(prealloc_serialized_void,          false) \
        M(nullable_prealloc_serialized_void, false) \
        M(serialized_void_two_level,                   true) \
        M(nullable_serialized_void_two_level,          true) \
        M(prealloc_serialized_void_two_level,          true) \
        M(nullable_prealloc_serialized_void_two_level, true) \
        M(serialized_void_hash64,                   false) \
        M(nullable_serialized_void_hash64,          false) \
        M(prealloc_serialized_void_hash64,          false) \
        M(nullable_prealloc_serialized_void_hash64, false) \
        M(nullable_key64_void_hash64,   false) \
        M(nullable_keys128_void_hash64, false) \
        M(nullable_keys256_void_hash64, false) \
        M(key32_two_level,            true) \
        M(key64_two_level,            true) \
        M(key_string_two_level,       true) \
        M(key_packed_string_two_level, true) \
        M(keys32_packed_string_two_level, true) \
        M(keys64_packed_string_two_level, true) \
        M(keys128_packed_string_two_level, true) \
        M(keys32_packed_string_void_two_level, true) \
        M(keys64_packed_string_void_two_level, true) \
        M(keys128_packed_string_void_two_level, true) \
        M(key_fixed_string_two_level, true) \
        M(keys32_two_level,          true) \
        M(keys64_two_level,          true) \
        M(keys128_two_level,          true) \
        M(keys256_two_level,          true) \
        M(serialized_two_level,                   true) \
        M(nullable_serialized_two_level,          true) \
        M(prealloc_serialized_two_level,          true) \
        M(nullable_prealloc_serialized_two_level, true) \
        M(key64_hash64,               false) \
        M(key64_void_hash64,          false) \
        M(keys128_void_hash64,        false) \
        M(keys256_void_hash64,        false) \
        M(key_string_hash64,          false) \
        M(key_fixed_string_hash64,    false) \
        M(keys128_hash64,             false) \
        M(keys256_hash64,             false) \
        M(serialized_hash64,                   false) \
        M(nullable_serialized_hash64,          false) \
        M(prealloc_serialized_hash64,          false) \
        M(nullable_prealloc_serialized_hash64, false) \
        M(nullable_key64_hash64,      false) \
        M(nullable_keys128_hash64,    false) \
        M(nullable_keys256_hash64,    false) \
        M(nullable_key8,             false) \
        M(nullable_key16,             false) \
        M(nullable_key32,             false) \
        M(nullable_key64,             false) \
        M(nullable_key32_two_level,   true) \
        M(nullable_key64_two_level,   true) \
        M(nullable_key32_void,             false) \
        M(nullable_key64_void,             false) \
        M(nullable_key32_void_two_level,   true) \
        M(nullable_key64_void_two_level,   true) \
        M(nullable_key_string,        false) \
        M(nullable_key_fixed_string,  false) \
        M(nullable_key_string_two_level, true) \
        M(nullable_key_fixed_string_two_level, true) \
        M(nullable_keys128,           false) \
        M(nullable_keys256,           false) \
        M(nullable_keys128_two_level, true) \
        M(nullable_keys256_two_level, true) \
        M(nullable_keys128_void,           false) \
        M(nullable_keys256_void,           false) \
        M(nullable_keys128_void_two_level, true) \
        M(nullable_keys256_void_two_level, true) \
        M(nullable_keys128_split,           false) \
        M(nullable_keys128_split_two_level, true) \
        M(nullable_keys128_split_void,           false) \
        M(nullable_keys128_split_void_two_level, true) \
        M(low_cardinality_key8, false) \
        M(low_cardinality_key16, false) \
        M(low_cardinality_key32, false) \
        M(low_cardinality_key64, false) \
        M(low_cardinality_keys128, false) \
        M(low_cardinality_keys256, false) \
        M(low_cardinality_key_string, false) \
        M(low_cardinality_key_fixed_string, false) \
        M(low_cardinality_key32_two_level, true) \
        M(low_cardinality_key64_two_level, true) \
        M(low_cardinality_keys128_two_level, true) \
        M(low_cardinality_keys256_two_level, true) \
        M(low_cardinality_key_string_two_level, true) \
        M(low_cardinality_key_fixed_string_two_level, true) \

    /// Only these variants need the adaptive producer and merge kernels. The planner requires a two-level
    /// form and rejects `LowCardinality` keys (see `AggregatingStep::adaptiveAggregatorRejectionReason`).
    #define APPLY_FOR_ADAPTIVE_VARIANTS(M) \
        M(key32)            \
        M(key64)            \
        M(key32_void)       \
        M(key64_void)       \
        M(keys32_void)      \
        M(keys64_void)      \
        M(keys128_void)     \
        M(keys256_void)     \
        M(key_string)       \
        M(key_packed_string) \
        M(keys32_packed_string) \
        M(keys64_packed_string) \
        M(keys128_packed_string) \
        M(keys32_packed_string_void) \
        M(keys64_packed_string_void) \
        M(keys128_packed_string_void) \
        M(key_fixed_string) \
        M(keys32)           \
        M(keys64)           \
        M(keys128)          \
        M(keys256)          \
        M(serialized)       \
        M(nullable_serialized) \
        M(prealloc_serialized) \
        M(nullable_prealloc_serialized) \
        M(serialized_void)       \
        M(nullable_serialized_void) \
        M(prealloc_serialized_void) \
        M(nullable_prealloc_serialized_void) \
        M(nullable_key32) \
        M(nullable_key64) \
        M(nullable_key32_void) \
        M(nullable_key64_void) \
        M(nullable_key_string) \
        M(nullable_key_fixed_string) \
        M(nullable_keys128) \
        M(nullable_keys256) \
        M(nullable_keys128_void) \
        M(nullable_keys256_void) \
        M(nullable_keys128_split) \
        M(nullable_keys128_split_void)

    #define APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M) \
        APPLY_FOR_ADAPTIVE_VARIANTS(M) \
        M(low_cardinality_key32) \
        M(low_cardinality_key64) \
        M(low_cardinality_keys128) \
        M(low_cardinality_keys256) \
        M(low_cardinality_key_string) \
        M(low_cardinality_key_fixed_string) \

    /// The variants whose table is a fixed hash map, bounded by the key space.
    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_WITH_FIXED_HASH_MAP(M) \
        M(key8)             \
        M(key16)            \
        M(nullable_key8) \
        M(nullable_key16) \
        M(keys16)           \
        M(low_cardinality_key8) \
        M(low_cardinality_key16) \

    /// The variants with a better hash function. Only `Aggregator::mergeBlocks` builds them (see
    /// `chooseMergeBlocksMethod`): their tables take the rows of partially aggregated blocks and are converted to a
    /// block. They never aggregate source rows, are never merged with another table and never become two-level, so
    /// the code of those paths is not compiled for them (see `MergeBlocksOnlyAggregationMethod`).
    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_OF_MERGE_BLOCKS(M) \
        M(key64_hash64)     \
        M(key64_void_hash64) \
        M(keys128_void_hash64) \
        M(keys256_void_hash64) \
        M(key_string_hash64)\
        M(key_fixed_string_hash64) \
        M(keys128_hash64)   \
        M(keys256_hash64)   \
        M(serialized_hash64) \
        M(nullable_serialized_hash64) \
        M(prealloc_serialized_hash64) \
        M(nullable_prealloc_serialized_hash64) \
        M(serialized_void_hash64) \
        M(nullable_serialized_void_hash64) \
        M(prealloc_serialized_void_hash64) \
        M(nullable_prealloc_serialized_void_hash64) \
        M(nullable_key64_void_hash64) \
        M(nullable_keys128_void_hash64) \
        M(nullable_keys256_void_hash64) \
        M(nullable_key64_hash64) \
        M(nullable_keys128_hash64) \
        M(nullable_keys256_hash64) \

    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_NOT_CONVERTIBLE_TO_TWO_LEVEL(M) \
        APPLY_FOR_VARIANTS_WITH_FIXED_HASH_MAP(M) \
        APPLY_FOR_VARIANTS_OF_MERGE_BLOCKS(M) \

    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_SINGLE_LEVEL(M) \
        APPLY_FOR_VARIANTS_NOT_CONVERTIBLE_TO_TWO_LEVEL(M) \
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M) \

    /// The single-level variants that aggregate source rows: all but those of `mergeBlocks`.
    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_SINGLE_LEVEL_AGGREGATING_ROWS(M) \
        APPLY_FOR_VARIANTS_WITH_FIXED_HASH_MAP(M) \
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M) \

    /// The map variants that have a key-only twin, `NAME_void`. `Aggregator` chooses the twin when there are no
    /// aggregate functions, so these variants and their two-level forms always have aggregate functions (see
    /// `AggregationMethodWithKeyOnlyTwin`).
    /// NOLINTNEXTLINE
    #define APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M) \
        M(key32) \
        M(key64) \
        M(keys32) \
        M(keys64) \
        M(keys128) \
        M(keys256) \
        M(serialized) \
        M(nullable_serialized) \
        M(prealloc_serialized) \
        M(nullable_prealloc_serialized) \
        M(nullable_key32) \
        M(nullable_key64) \
        M(nullable_keys128) \
        M(nullable_keys256) \
        M(nullable_keys128_split) \
        M(keys32_packed_string) \
        M(keys64_packed_string) \
        M(keys128_packed_string) \

    /// The two-level forms of `APPLY_FOR_ADAPTIVE_VARIANTS`.
    /// NOLINTNEXTLINE
    #define APPLY_FOR_ADAPTIVE_VARIANTS_TWO_LEVEL(M) \
        M(key32_two_level)            \
        M(key64_two_level)            \
        M(key32_void_two_level)       \
        M(key64_void_two_level)       \
        M(keys32_void_two_level)      \
        M(keys64_void_two_level)      \
        M(keys128_void_two_level)     \
        M(keys256_void_two_level)     \
        M(key_string_two_level)       \
        M(key_packed_string_two_level) \
        M(keys32_packed_string_two_level) \
        M(keys64_packed_string_two_level) \
        M(keys128_packed_string_two_level) \
        M(keys32_packed_string_void_two_level) \
        M(keys64_packed_string_void_two_level) \
        M(keys128_packed_string_void_two_level) \
        M(key_fixed_string_two_level) \
        M(keys32_two_level)           \
        M(keys64_two_level)           \
        M(keys128_two_level)          \
        M(keys256_two_level)          \
        M(serialized_two_level)       \
        M(nullable_serialized_two_level)       \
        M(prealloc_serialized_two_level)       \
        M(nullable_prealloc_serialized_two_level)       \
        M(serialized_void_two_level)       \
        M(nullable_serialized_void_two_level)       \
        M(prealloc_serialized_void_two_level)       \
        M(nullable_prealloc_serialized_void_two_level)       \
        M(nullable_key32_two_level) \
        M(nullable_key64_two_level) \
        M(nullable_key32_void_two_level) \
        M(nullable_key64_void_two_level) \
        M(nullable_key_string_two_level) \
        M(nullable_key_fixed_string_two_level) \
        M(nullable_keys128_two_level) \
        M(nullable_keys256_two_level) \
        M(nullable_keys128_void_two_level) \
        M(nullable_keys256_void_two_level) \
        M(nullable_keys128_split_two_level) \
        M(nullable_keys128_split_void_two_level)

    #define APPLY_FOR_VARIANTS_TWO_LEVEL(M) \
        APPLY_FOR_ADAPTIVE_VARIANTS_TWO_LEVEL(M) \
        M(low_cardinality_key32_two_level) \
        M(low_cardinality_key64_two_level) \
        M(low_cardinality_keys128_two_level) \
        M(low_cardinality_keys256_two_level) \
        M(low_cardinality_key_string_two_level) \
        M(low_cardinality_key_fixed_string_two_level) \

    #define APPLY_FOR_LOW_CARDINALITY_VARIANTS(M) \
        M(low_cardinality_key8) \
        M(low_cardinality_key16) \
        M(low_cardinality_key32) \
        M(low_cardinality_key64) \
        M(low_cardinality_keys128) \
        M(low_cardinality_keys256) \
        M(low_cardinality_key_string) \
        M(low_cardinality_key_fixed_string) \
        M(low_cardinality_key32_two_level) \
        M(low_cardinality_key64_two_level) \
        M(low_cardinality_keys128_two_level) \
        M(low_cardinality_keys256_two_level) \
        M(low_cardinality_key_string_two_level) \
        M(low_cardinality_key_fixed_string_two_level)

    enum class Type : uint8_t
    {
        EMPTY = 0,
        without_key,

    #define M(NAME, IS_TWO_LEVEL) NAME,
        APPLY_FOR_AGGREGATED_VARIANTS(M)
    #undef M
    };
    Type type = Type::EMPTY;
    bool top_k_heap_ever_rejected = false;

    /// The table admits no key outside the set `kept_keys_seed` holds, under
    /// `group_by_overflow_mode = ANY`. Only such a table may be flushed to a temporary file
    /// while the shared cutoff holds (see `ManyAggregatedData::SharedKeptKeys`): everything it
    /// contains is a kept key, and `Aggregator` re-seeds it with the kept keys after the flush
    /// so the remaining rows of those keys keep being aggregated.
    bool restricted_to_kept_keys = false;

    /// Keys with empty aggregate states, in the mergeable block layout; the `Aggregator` puts
    /// them back into the table after an external-aggregation spill has emptied it. With the
    /// shared cutoff of the trivial `GROUP BY ... LIMIT` optimization this is the frozen set
    /// shared by all the streams (`ManyAggregatedData::SharedKeptKeys::seed`), captured before
    /// the table is rebuilt around it, and set together with `restricted_to_kept_keys`; with a
    /// plain `max_rows_to_group_by` cap it is refreshed by every flush from what that flush
    /// wrote, which is every key the stream has admitted so far.
    ConstBlockPtr kept_keys_seed;

    /// The table is being rebuilt around the kept keys, or re-seeded with them after a flush.
    /// Those merges only re-insert data the table already held, so an external-aggregation spill
    /// in the middle of them must be skipped: it would empty the table while the rest of the
    /// rebuild is merged into it under `no_more_keys`, dropping everything accumulated so far.
    /// For the same reason they are not counted as a new overflow of `max_rows_to_group_by`.
    bool kept_keys_rebuild_in_progress = false;

    AggregatedDataVariants();
    ~AggregatedDataVariants();
    bool empty() const { return type == Type::EMPTY; }
    /// Whether any rows were aggregated: `empty` only says no method was ever initialized,
    /// while a table that was flushed to disk keeps its type with zero rows.
    /// `empty` is not the negation of `size` here, so the two checks are not redundant and
    /// `readability-container-size-empty` does not apply.
    /// NOLINTNEXTLINE(readability-container-size-empty)
    bool hasData() const { return !empty() && size() != 0; }
    void invalidate() { type = Type::EMPTY; }
    /// Tears the variants down after the aggregate states changed owner (`aggregator` must
    /// already be null): destroys the active method and with it the hash-table buffer, drops
    /// the arenas and the overflow row, and leaves the variants empty, with no arena. Calling
    /// this while the variants still own live nontrivial states would leak them undestroyed.
    void resetAfterStateOwnershipTransfer();
    /// The expected number of keys of a table, which `init` preallocates the table for.
    struct SizeHint
    {
        size_t keys = 0;
        /// The part of `keys` with an empty string, which a table of fixed-width keys and one `String` keeps
        /// in a sub-table of its own (see `KeysAndPackedStringHashTable`). Such a table is preallocated only
        /// when the hint tells this part. For a table that keeps the keys with a NULL apart (see
        /// `NullableFixedKeysHashTable`), the part of `keys` with a NULL.
        std::optional<size_t> keys_with_empty_string = std::nullopt;
    };

    void init(Type type_, const std::optional<SizeHint> & size_hint = std::nullopt);
    /// Number of rows (different keys).
    size_t size() const;
    /// The number of keys with an empty string in a table of fixed-width keys and one `String`, or with a NULL
    /// in a table that keeps those apart (see `SizeHint`), and 0 for the other methods.
    size_t sizeWithEmptyString() const;
    size_t sizeWithoutOverflowRow() const;
    /// Memory held by the variants: the arenas (keys and states) plus the active method's
    /// hash-table buffer, which dominates for inline states over fixed keys.
    size_t allocatedBytes() const;
    /// Bytes of the active method's hash-table buffer: its cells, which hold the keys (references to
    /// the bytes of string keys) and the states' pointers, or the states themselves where they are
    /// stored inline.
    size_t hashTableBufferBytes() const;
    /// Bytes that the keys and states took in the arenas. Unlike the arenas' allocated bytes,
    /// which grow by whole chunks of doubling size, they follow every allocation.
    size_t usedArenaBytes() const;
    /// Tracked size of the state; without a tracker (merge-only aggregation) only arenas and
    /// hash table are known.
    size_t memoryUsage() const;

    /// The adaptive bucket-parallel merge's arena slots, one per bucket, populated on the merge
    /// destination (see `Aggregator::createAdaptiveMergeDestination`). A slot holds the arena of
    /// the bucket's unit being merged, takes a fresh one for every unit and is reset when the
    /// bucket retires (see `Aggregator::mergeAndConvertAdaptiveBucket`), so a converted unit's
    /// drained and merged states free early. Deliberately outside `aggregates_pools`: the output
    /// conversion captures that list wholesale into every bucket's non-final and -State columns,
    /// while each conversion captures only the arena of its unit. States adopted from the
    /// producers' mixed arenas stay in `aggregates_pools` and live until the variants die.
    Arenas adaptive_merge_bucket_arenas;

    /// Keys consumed and produced by the two-level bucket merges that have completed
    /// (`Aggregator::mergeBucketImpl`). The buckets are uniform hash samples of one key set,
    /// so the measured result/input ratio predicts the merged size of the remaining buckets.
    std::atomic<UInt64> merged_buckets_input_keys{0};
    std::atomic<UInt64> merged_buckets_result_keys{0};
    const char * getMethodName() const;
    bool isTwoLevel() const;
    bool isConvertibleToTwoLevel() const;
    static bool isConvertibleToTwoLevel(Type type);
    /// Whether `type` is a method of fixed-width keys and one `String` key: `keys32_packed_string`,
    /// `keys64_packed_string`, `keys128_packed_string`, their key-only forms (`_void`) or a two-level form of
    /// them.
    static bool isKeysAndPackedString(Type type);
    /// The serialized method that replaces the single-level method `type` of fixed-width keys and one
    /// `String` key: `nullable_prealloc_serialized` when a key is nullable, which serializes the null maps,
    /// `prealloc_serialized` otherwise, and their key-only forms for a key-only `type`. The caller passes
    /// whether a key is nullable, because one method of the family serves both (see
    /// `AggregationMethodKeysAndPackedString`).
    static Type serializedMethodOfKeysAndPackedString(Type type, bool has_nullable_keys);
    void convertToTwoLevel();
    /// Builds the cell index of the single-level table (see `AggregationCellIndex`): its cells grouped by
    /// `partition_of(hash)`, so that a merge reads the cells of any run of consecutive partitions without
    /// walking the table, which spares its conversion to two-level. The caller guarantees that the method has
    /// a two-level counterpart and the table is single-level (see `isConvertibleToTwoLevel`), and that
    /// `partition_of` returns a partition below `num_partitions`. Counts the table in
    /// `AggregationIndexedTables`, as `convertToTwoLevel` counts a conversion.
    template <typename PartitionOf>
    void indexCells(size_t num_partitions, PartitionOf && partition_of);
    /// Whether `indexCells` indexed the table's cells and nothing cleared the index since (see `cell_index`).
    bool hasCellIndex() const { return cell_index.has_value(); }
    /// The cell index of the single-level table, which hands out the table's cells for writing. The caller
    /// guarantees that the table is indexed (see `hasCellIndex`).
    AggregationCellIndex & cellIndex() { return *cell_index; }
    /// Drops the cell index before an insertion into the table, which may move the cells it points to.
    void dropCellIndex() { cell_index.reset(); }
    /// Replaces the table and its arenas with an empty table of the same type and a fresh arena, which frees the
    /// memory of a table that was written to disk. The caller guarantees that the table has no states left to
    /// destroy.
    void replaceWithEmpty();
    bool isLowCardinality() const;
    /// Serialized hash methods; `Aggregator` passes non-nullable `LowCardinality` key columns
    /// to them without materializing full columns first.
    static bool isSerialized(Type type);
    bool isSerialized() const { return isSerialized(type); }
    static ColumnsHashing::HashMethodContextPtr createCache(Type type, const ColumnsHashing::HashMethodContextSettings & settings);
    bool topKHeapEverRejected() const;
    /// Whether the active method's top-K heap is inactive for the block about to be processed: it has
    /// already frozen, or `Aggregator::executeImpl` will certainly freeze it before processing row 0 of
    /// that block (see `TopKAggregationHeapBase::willBeInactive`). Conservative: when the shared-boundary
    /// exchange may still keep the heap running, the heap is reported as active.
    bool topKHeapInactive() const;

    /** Select the aggregation method based on the number and types of keys. */
    static Type chooseMethod(const DataTypes & key_types, Sizes & out_key_sizes);

private:
    /// The index of the cells of the single-level table (see `indexCells`). It points into the table's
    /// buffer, so it serves only while the table takes no more keys: the serial merge, which inserts into the
    /// first table, drops the index of that table first (see `dropCellIndex`), and `init`,
    /// `convertToTwoLevel` and `resetAfterStateOwnershipTransfer`, which replace the table, clear it.
    std::optional<AggregationCellIndex> cell_index;

    /// Stores the index that `indexCells` built, and counts it.
    void setCellIndex(AggregationCellIndex && index);

    [[noreturn]] void throwCannotIndexCells() const;
};

template <typename PartitionOf>
void AggregatedDataVariants::indexCells(size_t num_partitions, PartitionOf && partition_of)
{
    auto index_table = [&]<typename TwoLevelTable, typename Table>(std::type_identity<TwoLevelTable>, Table & table)
    {
        /// Spills and merges read the indexed cells as cells of a two-level bucket.
        static_assert(std::same_as<typename Table::CellsByKeyClass, typename TwoLevelTable::Impl::CellsByKeyClass>);
        setCellIndex(AggregationCellIndex(table, num_partitions, partition_of));
    };

    switch (type)
    {
    #define M(NAME) \
        case Type::NAME: \
            index_table(std::type_identity<decltype(NAME ## _two_level)::element_type::Data>{}, (NAME)->data); \
            break;

        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)

    #undef M
        default:
            throwCannotIndexCells();
    }
}

using AggregatedDataVariantsPtr = std::shared_ptr<AggregatedDataVariants>;
using ManyAggregatedDataVariants = std::vector<AggregatedDataVariantsPtr>;
using ManyAggregatedDataVariantsPtr = std::shared_ptr<ManyAggregatedDataVariants>;

/// Whether a merge can iterate the table's cells directly, as it can for `HashTable`.
template <typename Table>
concept IterableCells = requires (Table & table) { table.begin(); table.end(); };

/// The dispatch over the variants is generated for every variant, so a code path is compiled even for the variants
/// that never take it. These concepts name such variants: the code path gets an overload or a branch for them that
/// only throws, in place of its loops. Every variant has a method type of its own (`getDataVariant` is specialized
/// for each of them), so a concept holds for the variants of its list only.

/// The method of a variant that only `Aggregator::mergeBlocks` builds (see `APPLY_FOR_VARIANTS_OF_MERGE_BLOCKS`).
template <typename Method>
concept MergeBlocksOnlyAggregationMethod = false
#define M(NAME) || std::same_as<Method, decltype(AggregatedDataVariants::NAME)::element_type>
    APPLY_FOR_VARIANTS_OF_MERGE_BLOCKS(M)
#undef M
    ;

/// The method of a map variant that has a key-only twin, or of its two-level form (see
/// `APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN`).
template <typename Method>
concept AggregationMethodWithKeyOnlyTwin = false
#define M(NAME) \
    || std::same_as<Method, decltype(AggregatedDataVariants::NAME)::element_type> \
    || std::same_as<Method, decltype(AggregatedDataVariants::NAME##_two_level)::element_type>
    APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M)
#undef M
    ;

/// The method of a variant for `LowCardinality` keys (see `APPLY_FOR_LOW_CARDINALITY_VARIANTS`).
template <typename Method>
concept LowCardinalityAggregationMethod = false
#define M(NAME) || std::same_as<Method, decltype(AggregatedDataVariants::NAME)::element_type>
    APPLY_FOR_LOW_CARDINALITY_VARIANTS(M)
#undef M
    ;

/// The method of a variant that looks a key up once for the rows of a block that share it, when the key columns are
/// replicated (see `Aggregator::executeImplByGroups`): a method whose keys may come replicated (see
/// `aggregation_method_keys_may_be_replicated`) that keeps aggregate states and aggregates the rows of blocks.
template <typename Method>
concept AggregationMethodOfKeyGroups = aggregation_method_keys_may_be_replicated<Method>
    && MapAggregationState<typename Method::StateNoCache> && !MergeBlocksOnlyAggregationMethod<Method>;

/// The two-level twin of a convertible variant type; other types map to themselves.
inline AggregatedDataVariants::Type convertToTwoLevelTypeIfPossible(AggregatedDataVariants::Type type)
{
    using Type = AggregatedDataVariants::Type;
    switch (type)
    {
#define M(NAME) \
    case Type::NAME: \
        return Type::NAME##_two_level;
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
        default:
            return type;
    }
    UNREACHABLE();
}

}
