#pragma once

#include <atomic>
#include <bit>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>
#include <city.h>

#include <base/bit_cast.h>


#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeTuple.h>

#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HyperLogLogWithSmallSetOptimization.h>
#include <Common/SipHashStrings.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/ThetaSketchData.h>
#include <AggregateFunctions/UniqBatch.h>
#include <AggregateFunctions/UniqExactSet.h>
#include <AggregateFunctions/UniqVariadicHash.h>
#include <AggregateFunctions/UniquesHashSet.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnIndex.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Core/ProtocolDefines.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}
}

namespace DB
{
struct Settings;

/// uniq

struct AggregateFunctionUniqUniquesHashSetData
{
    using Set = UniquesHashSet<DefaultHash<UInt64>>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniq"; }
};

/// For a function that takes multiple arguments. Such a function pre-hashes them in advance, so TrivialHash is used here.
template <bool is_exact_, bool argument_is_tuple_>
struct AggregateFunctionUniqUniquesHashSetDataForVariadic
{
    using Set = UniquesHashSet<TrivialHash>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = true;
    constexpr static bool is_exact = is_exact_;
    constexpr static bool argument_is_tuple = argument_is_tuple_;

    static String getName() { return "uniq"; }
};


/// uniqHLL12

template <typename T, bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqHLL12Data
{
    using Set = HyperLogLogWithSmallSetOptimization<T, 16, 12>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqHLL12"; }
};

template <>
struct AggregateFunctionUniqHLL12Data<std::string_view, false>
{
    using Set = HyperLogLogWithSmallSetOptimization<UInt64, 16, 12>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqHLL12"; }
};

template <>
struct AggregateFunctionUniqHLL12Data<UUID, false>
{
    using Set = HyperLogLogWithSmallSetOptimization<UInt64, 16, 12>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqHLL12"; }
};

template <>
struct AggregateFunctionUniqHLL12Data<IPv6, false>
{
    using Set = HyperLogLogWithSmallSetOptimization<UInt64, 16, 12>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqHLL12"; }
};

template <bool is_exact_, bool argument_is_tuple_, bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqHLL12DataForVariadic
{
    using Set = HyperLogLogWithSmallSetOptimization<UInt64, 16, 12, TrivialHash>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = true;
    constexpr static bool is_exact = is_exact_;
    constexpr static bool argument_is_tuple = argument_is_tuple_;

    static String getName() { return "uniqHLL12"; }
};


/// uniqExact

template <typename T, bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqExactData
{
    using Key = T;

    using Set = UniqExactSet<Key, HashCRC32<Key>>;

    Set set;

    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = true;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqExact"; }
};

/// For rows, we put the SipHash values (128 bits) into the hash table.
template <bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqExactData<std::string_view, is_able_to_parallelize_merge_>
{
    using Key = UInt128;

    using Set = UniqExactSet<Key, UInt128TrivialHash>;

    Set set;

    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = true;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqExact"; }
};

/// For historical reasons IPv6 is treated as FixedString(16)
template <bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqExactData<IPv6, is_able_to_parallelize_merge_>
{
    using Key = UInt128;

    using Set = UniqExactSet<Key, UInt128TrivialHash>;

    Set set;

    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = true;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqExact"; }
};

template <bool is_exact_, bool argument_is_tuple_, bool is_able_to_parallelize_merge_>
struct AggregateFunctionUniqExactDataForVariadic : AggregateFunctionUniqExactData<std::string_view, is_able_to_parallelize_merge_>
{
    constexpr static bool is_able_to_parallelize_merge = is_able_to_parallelize_merge_;
    constexpr static bool is_parallelize_merge_prepare_needed = true;
    constexpr static bool is_variadic = true;
    constexpr static bool is_exact = is_exact_;
    constexpr static bool argument_is_tuple = argument_is_tuple_;
};

/// uniqTheta
#if USE_DATASKETCHES

struct AggregateFunctionUniqThetaData
{
    using Set = ThetaSketchData<UInt64>;
    Set set;

    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = false;

    static String getName() { return "uniqTheta"; }
};

template <bool is_exact_, bool argument_is_tuple_>
struct AggregateFunctionUniqThetaDataForVariadic : AggregateFunctionUniqThetaData
{
    constexpr static bool is_able_to_parallelize_merge = false;
    constexpr static bool is_parallelize_merge_prepare_needed = false;
    constexpr static bool is_variadic = true;
    constexpr static bool is_exact = is_exact_;
    constexpr static bool argument_is_tuple = argument_is_tuple_;
};

#endif

namespace detail
{

template <typename T>
struct IsUniqExactSet : std::false_type
{
};

template <typename T1, typename T2>
struct IsUniqExactSet<UniqExactSet<T1, T2>> : std::true_type
{
};

template <typename T>
struct IsUniquesHashSet : std::false_type
{
};

template <typename Hash>
struct IsUniquesHashSet<UniquesHashSet<Hash>> : std::true_type
{
};

/// The sets that implement `intersect`: `UniquesHashSet`, `UniqExactSet` and `ThetaSketchData`, but not HyperLogLog.
template <typename Set>
concept IntersectableSet = requires(Set & lhs, const Set & rhs) { lhs.intersect(rhs); };

/** Hash function for uniq.
  */
template <typename T, typename ColumnType>
struct AggregateFunctionUniqTraits
{
    static ALWAYS_INLINE auto hash(T x)
    {
        if constexpr (std::is_same_v<T, std::string_view>)
        {
            return CityHash_v1_0_2::CityHash64(x.data(), x.size());
        }
        else if constexpr (std::is_same_v<T, IPv6>)
        {
            /// For compatibility reasons IPv6 is hashed as FixedString(16).
            return CityHash_v1_0_2::CityHash64(reinterpret_cast<const char *>(&x), sizeof(x));
        }
        else if constexpr (is_floating_point<T>)
        {
            return bit_cast<UInt64>(x);
        }
        else if constexpr (sizeof(T) <= sizeof(UInt64))
        {
            return x;
        }
        else
        {
            return DefaultHash64<T>(x);
        }
    }

    static ALWAYS_INLINE auto hashExact(T x)
    {
        if constexpr (std::is_same_v<T, std::string_view>)
        {
            /// The strings come from the padded `ColumnString` and `ColumnFixedString`.
            return sipHash128Padded(x.data(), x.size());
        }
        else if constexpr (std::is_same_v<T, IPv6>)
        {
            SipHash hash;
            hash.update(reinterpret_cast<const char *>(&x), sizeof(x));
            return hash.get128();
        }
        else
        {
            return x;
        }
    }

    static ALWAYS_INLINE T value(const IColumn & column, size_t row_num)
    {
        if constexpr (std::is_same_v<T, std::string_view>)
        {
            return assert_cast<const ColumnType &>(column).getDataAt(row_num);
        }
        else
        {
            return assert_cast<const ColumnType &>(column).getData()[row_num];
        }
    }

    /// Whether `hashExactChunk` exists; it gives the hashes of `hashExact`, several values at a time.
    static constexpr bool has_batched_hash_exact = std::is_same_v<T, std::string_view> || std::is_same_v<T, IPv6>;

    /// keys[k] = hashExact(value(column, begin + rows[k])), for k in [0, num_rows). `rows` is increasing and below
    /// `chunk_rows` <= 256; it is not read when `num_rows == chunk_rows`.
    static void hashExactChunk(const IColumn & column, size_t begin, size_t chunk_rows, const UInt32 * rows, size_t num_rows, UInt128 * keys)
        requires has_batched_hash_exact
    {
        /// A group of `SipHashStrings::hashGroup` is 8 values; fewer are cheaper one at a time.
        if (num_rows < 8)
        {
            for (size_t k = 0; k < num_rows; ++k)
                keys[k] = hashExact(value(column, begin + (num_rows == chunk_rows ? k : rows[k])));
        }
        else if (num_rows == chunk_rows)
        {
            hashExactRange(column, begin, num_rows, keys);
        }
        else
        {
            std::array<UInt128, 256> row_hashes; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the hashes of `rows` are read
            chassert(chunk_rows <= row_hashes.size());
            hashExactRows(column, begin, rows, num_rows, row_hashes.data());
            for (size_t k = 0; k < num_rows; ++k)
                keys[k] = row_hashes[rows[k]];
        }
    }

    /// Hash only the positions used by this batch. A position may feed several groups.
    static PaddedPODArray<UInt128> hashExactIndexed(const IColumn & column, const ColumnIndex & indexes, size_t begin, size_t end)
        requires has_batched_hash_exact
    {
        PaddedPODArray<UInt32> rows;
        rows.reserve(column.size());
        indexes.forEachFirstReference(column.size(), begin, end, [&](size_t, size_t position)
        {
            rows.push_back(static_cast<UInt32>(position));
        });

        PaddedPODArray<UInt128> hashes(column.size());
        if (rows.size() == column.size())
            hashExactRange(column, 0, column.size(), hashes.data());
        else
            hashExactRows(column, 0, rows.data(), rows.size(), hashes.data());
        return hashes;
    }

private:
    /// hashes[i] = hashExact(value(column, begin + i)), for i in [0, num_rows).
    static void hashExactRange(const IColumn & column, size_t begin, size_t num_rows, UInt128 * hashes)
    {
        const auto & typed_column = assert_cast<const ColumnType &>(column);
        if constexpr (std::is_same_v<ColumnType, ColumnString>)
        {
            sipHash128PaddedStrings(
                reinterpret_cast<const char *>(typed_column.getChars().data()), typed_column.getOffsets().data() + begin, num_rows, hashes);
        }
        else
        {
            const auto [chars, n] = fixedSizeValues(typed_column);
            sipHash128PaddedFixedStrings(chars + begin * n, n, num_rows, hashes);
        }
    }

    /// hashes[rows[i]] = hashExact(value(column, begin + rows[i])), for i in [0, num_rows).
    static void hashExactRows(const IColumn & column, size_t begin, const UInt32 * rows, size_t num_rows, UInt128 * hashes)
    {
        const auto & typed_column = assert_cast<const ColumnType &>(column);
        if constexpr (std::is_same_v<ColumnType, ColumnString>)
        {
            sipHash128PaddedStringRows(
                reinterpret_cast<const char *>(typed_column.getChars().data()),
                typed_column.getOffsets().data() + begin,
                rows,
                num_rows,
                hashes);
        }
        else
        {
            const auto [chars, n] = fixedSizeValues(typed_column);
            sipHash128PaddedFixedStringRows(chars + begin * n, n, rows, num_rows, hashes);
        }
    }

    /// The bytes of a `FixedString` column, or of an `IPv6` column, which `hashExact` hashes as `FixedString(16)`.
    static std::pair<const char *, size_t> fixedSizeValues(const ColumnType & column)
    {
        if constexpr (std::is_same_v<ColumnType, ColumnFixedString>)
            return {reinterpret_cast<const char *>(column.getChars().data()), column.getN()};
        else
            return {reinterpret_cast<const char *>(column.getData().data()), sizeof(IPv6)};
    }
};


/** The structure for the delegation work to add elements to the `uniq` aggregate functions.
  * Used for partial specialization to add strings.
  */
template <typename T, typename ColumnType, typename Data>
struct Adder
{
    /// We have to introduce this template parameter (and a bunch of ugly code dealing with it), because we cannot
    /// add runtime branches in whatever_hash_set::insert - it will immediately pop up in the perf top.
    template <SetLevelHint hint = Data::is_able_to_parallelize_merge ? SetLevelHint::unknown : SetLevelHint::singleLevel>
    static void ALWAYS_INLINE add(Data & data, const IColumn ** columns, size_t num_args, size_t row_num)
    {
        if constexpr (Data::is_variadic)
        {
            if constexpr (IsUniqExactSet<typename Data::Set>::value)
                data.set.template insert<T, hint>(UniqVariadicHash<Data::is_exact, Data::argument_is_tuple>::apply(num_args, columns, row_num));
            else
                data.set.insert(T{UniqVariadicHash<Data::is_exact, Data::argument_is_tuple>::apply(num_args, columns, row_num)});
        }
#if USE_DATASKETCHES
        else if constexpr (std::is_same_v<Data, AggregateFunctionUniqThetaData>)
        {
            const auto & column = *columns[0];
            data.set.insertOriginal(column.getDataAt(row_num));
        }
#endif
        else
        {
            const auto value = AggregateFunctionUniqTraits<T, ColumnType>::value(*columns[0], row_num);
            const auto key = getKey(value);
            insertOneKey<hint>(data, key);
        }
    }

    static void addMany(Data & data, const IColumn ** columns, size_t num_args, size_t row_begin, size_t row_end, const char8_t * flags, const UInt8 * null_map)
    {
        bool use_single_level_hash_table = true;
        if constexpr (Data::is_able_to_parallelize_merge)
            use_single_level_hash_table = data.set.isSingleLevel();

        if (use_single_level_hash_table)
            addManyImpl<SetLevelHint::singleLevel>(data, columns, num_args, row_begin, row_end, flags, null_map);
        else
            addManyImpl<SetLevelHint::twoLevel>(data, columns, num_args, row_begin, row_end, flags, null_map);

        if constexpr (Data::is_able_to_parallelize_merge)
        {
            if (data.set.isSingleLevel() && data.set.worthConvertingToTwoLevel(data.set.size()))
                data.set.convertToTwoLevel();
        }
    }

private:
    static constexpr bool is_uniques_hash_set = std::is_same_v<Data, AggregateFunctionUniqUniquesHashSetData>;
    static constexpr bool is_hll = std::is_same_v<Data, AggregateFunctionUniqHLL12Data<T, Data::is_able_to_parallelize_merge>>;
    static constexpr bool is_uniq_exact = std::is_same_v<Data, AggregateFunctionUniqExactData<T, Data::is_able_to_parallelize_merge>>;

    /// The batched path applies to non-variadic functions whose sets support insertion of whole chunks of keys.
    static constexpr bool is_batchable = is_uniques_hash_set || is_hll || is_uniq_exact;
    static constexpr bool is_batched_hash = is_uniq_exact && AggregateFunctionUniqTraits<T, ColumnType>::has_batched_hash_exact;
    static constexpr size_t hash_chunk_size = 256;

    /// Returns the key inserted into the set:
    /// for `uniq` and `uniqHLL12` a 64-bit hash of the value cast to the set's value type,
    /// for `uniqExact` the value itself for native types, a 128-bit SipHash otherwise.
    static ALWAYS_INLINE auto getKey(T value)
    {
        if constexpr (is_uniques_hash_set || is_hll)
        {
            using ValueType = typename Data::Set::value_type;
            return static_cast<ValueType>(AggregateFunctionUniqTraits<T, ColumnType>::hash(value));
        }
        else if constexpr (is_uniq_exact)
        {
            return AggregateFunctionUniqTraits<T, ColumnType>::hashExact(value);
        }
        else
        {
            static_assert(false, "Unsupported set type");
        }
    }

    template <SetLevelHint hint, typename Key>
    static ALWAYS_INLINE void insertOneKey(Data & data, Key key)
    {
        if constexpr (is_uniq_exact)
            data.set.template insert<const Key &, hint>(key);
        else if constexpr (is_uniques_hash_set || is_hll)
            data.set.insert(key);
        else
            static_assert(false, "Unsupported set type");
    }

    template <SetLevelHint hint, typename Key>
    static ALWAYS_INLINE void insertManyKeys(Data & data, const Key * keys, size_t num_keys)
    {
        if constexpr (is_uniq_exact)
            data.set.template insertMany<hint>(keys, num_keys);
        else if constexpr (is_uniques_hash_set)
            data.set.template insertMany<Key, std::identity{}>(keys, num_keys);
        else if constexpr (is_hll)
            data.set.insertMany(keys, num_keys);
        else
            static_assert(false, "Unsupported set type");
    }

    /// Computes keys for a chunk of rows ahead into a stack buffer, so that the key computation
    /// pipelines independently of the set inserts, and inserts whole chunks via insertMany.
    /// Caches the last value to skip consecutive duplicates (skipping a duplicate never changes
    /// the state of the set); the cache is disabled adaptively when such duplicates are rare.
    template <SetLevelHint hint>
    static void addManyChunked(Data & data, const IColumn & column, size_t row_begin, size_t row_end)
    {
        if (row_begin >= row_end)
            return;

        /// Shortcut for numeric type for which hash function is cheap,
        /// and it doesn't make sense to batch its calculation with last value cache.
        if constexpr (!std::is_same_v<T, std::string_view> && !std::is_same_v<T, IPv6>)
        {
            if constexpr (is_uniques_hash_set)
            {
                const auto & column_data = assert_cast<const ColumnType &>(column).getData();
                data.set.template insertMany<T, AggregateFunctionUniqTraits<T, ColumnType>::hash>(column_data.data() + row_begin, row_end - row_begin);
                return;
            }
        }

        using Key = decltype(getKey(AggregateFunctionUniqTraits<T, ColumnType>::value(column, row_begin)));
        std::array<Key, hash_chunk_size> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are written before read
        std::array<UInt32, is_batched_hash ? hash_chunk_size : 0> key_rows; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

        size_t row = row_begin;

        bool use_last_value_cache = true;
        T last_value{};
        size_t cache_hits = 0;
        size_t num_processed = 0;

        while (row < row_end)
        {
            const size_t chunk_size = std::min(hash_chunk_size, row_end - row);
            size_t num_keys = 0;

            if (use_last_value_cache)
            {
                last_value = AggregateFunctionUniqTraits<T, ColumnType>::value(column, row);
                if constexpr (is_batched_hash)
                    key_rows[num_keys++] = 0;
                else
                    keys[num_keys++] = getKey(last_value);

                for (size_t i = 1; i < chunk_size; ++i)
                {
                    auto value = AggregateFunctionUniqTraits<T, ColumnType>::value(column, row + i);
                    if (bitEquals(value, last_value))
                        continue;

                    last_value = value;
                    if constexpr (is_batched_hash)
                        key_rows[num_keys++] = static_cast<UInt32>(i);
                    else
                        keys[num_keys++] = getKey(value);
                }
                if constexpr (is_batched_hash)
                    AggregateFunctionUniqTraits<T, ColumnType>::hashExactChunk(column, row, chunk_size, key_rows.data(), num_keys, keys.data());

                /// Disable the cache for the rest of the batch when consecutive duplicates are rare.
                cache_hits += chunk_size - num_keys;
                num_processed += chunk_size;

                if (cache_hits * 2 <= num_processed)
                    use_last_value_cache = false;
            }
            else
            {
                num_keys = chunk_size;

                if constexpr (is_batched_hash && std::is_same_v<T, std::string_view>)
                {
                    AggregateFunctionUniqTraits<T, ColumnType>::hashExactChunk(column, row, chunk_size, nullptr, chunk_size, keys.data());
                }
                else
                {
                    for (size_t i = 0; i < chunk_size; ++i)
                        keys[i] = getKey(AggregateFunctionUniqTraits<T, ColumnType>::value(column, row + i));
                }
            }

            insertManyKeys<hint>(data, keys.data(), num_keys);
            row += chunk_size;
        }
    }

    /// `addManyImpl` with `flags` or `null_map` for `is_batched_hash`: the rows that pass in a chunk are hashed together.
    template <SetLevelHint hint>
    static void addManyFiltered(Data & data, const IColumn & column, size_t row_begin, size_t row_end, const char8_t * flags, const UInt8 * null_map)
        requires is_batched_hash
    {
        std::array<UInt128, hash_chunk_size> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are read
        std::array<UInt32, hash_chunk_size> key_rows; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        for (size_t row = row_begin; row < row_end; row += hash_chunk_size)
        {
            const size_t chunk_size = std::min(hash_chunk_size, row_end - row);
            size_t num_keys = 0;
            /// Test the filter and null map once per 64 rows. Sparse filters select few keys per chunk.
            size_t i = 0;
            for (; i + 64 <= chunk_size; i += 64)
            {
                UInt64 mask = flags ? bytes64MaskToBits64Mask(flags + row + i) : ~UInt64{0};
                if (null_map)
                    mask &= ~bytes64MaskToBits64Mask(null_map + row + i);
                for (; mask; mask &= mask - 1)
                    key_rows[num_keys++] = static_cast<UInt32>(i + std::countr_zero(mask));
            }
            for (; i < chunk_size; ++i)
            {
                if ((!null_map || !null_map[row + i]) && (!flags || flags[row + i]))
                    key_rows[num_keys++] = static_cast<UInt32>(i);
            }
            if (!num_keys)
                continue;
            AggregateFunctionUniqTraits<T, ColumnType>::hashExactChunk(column, row, chunk_size, key_rows.data(), num_keys, keys.data());
            insertManyKeys<hint>(data, keys.data(), num_keys);
        }
    }

    template <SetLevelHint hint>
    static void addManyImpl(
        Data & data,
        const IColumn ** columns,
        size_t num_args,
        size_t row_begin,
        size_t row_end,
        const char8_t * flags,
        const UInt8 * null_map)
    {
        if constexpr (is_batched_hash)
        {
            if (flags || null_map)
            {
                addManyFiltered<hint>(data, *columns[0], row_begin, row_end, flags, null_map);
                return;
            }
        }

        if (flags && null_map)
        {
            for (size_t row = row_begin; row < row_end; ++row)
                if (!null_map[row] && flags[row])
                    add<hint>(data, columns, num_args, row);
        }
        else if (flags)
        {
            for (size_t row = row_begin; row < row_end; ++row)
                if (flags[row])
                    add<hint>(data, columns, num_args, row);
        }
        else if (null_map)
        {
            for (size_t row = row_begin; row < row_end; ++row)
                if (!null_map[row])
                    add<hint>(data, columns, num_args, row);
        }
        else if constexpr (!is_batchable)
        {
            for (size_t row = row_begin; row < row_end; ++row)
                add<hint>(data, columns, num_args, row);
        }
        else
        {
            chassert(num_args == 1);
            addManyChunked<hint>(data, *columns[0], row_begin, row_end);
        }
    }
};

}


/// Calculates the number of different values approximately or exactly.
template <typename T, typename ColumnType, typename Data>
class AggregateFunctionUniq final : public IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, ColumnType, Data>>
{
private:
    using DataSet = typename Data::Set;
    static constexpr size_t num_args = 1;
    static constexpr bool is_able_to_parallelize_merge = Data::is_able_to_parallelize_merge;
    static constexpr bool is_parallelize_merge_prepare_needed = Data::is_parallelize_merge_prepare_needed;
    static constexpr bool is_uniques_hash_set = detail::IsUniquesHashSet<DataSet>::value;
    static constexpr bool is_uniq_exact_set = detail::IsUniqExactSet<DataSet>::value;

    /// `uniqExact` with GROUP BY: a row whose place and value equal those of the previous row is not inserted,
    /// because inserting a key that a set already contains never changes it.
    template <bool check_places>
    void addBatchExact(size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const
    {
        using Traits = detail::AggregateFunctionUniqTraits<T, ColumnType>;
        using Key = typename DataSet::value_type;
        static constexpr auto hint = is_able_to_parallelize_merge ? SetLevelHint::unknown : SetLevelHint::singleLevel;
        static constexpr bool is_batched_hash = Traits::has_batched_hash_exact;
        /// The values of the other types are their keys.
        static_assert(is_batched_hash || std::is_same_v<std::decay_t<decltype(Traits::hashExact(T{}))>, T>);
        static constexpr size_t chunk_size = 256;

        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
        const IColumn & column = *columns[0];

        std::array<Key, chunk_size> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `count` entries are read
        std::array<UInt32, is_batched_hash ? chunk_size : 0> rows; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        std::array<DataSet *, chunk_size> sets; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        bool skip_repeats = true;
        AggregateDataPtr last_place = nullptr;
        T last_value{};
        size_t considered = 0;
        size_t repeats = 0;

        size_t row = row_begin;
        while (row < row_end)
        {
            const size_t chunk_begin = row;
            const size_t chunk_end = row + std::min(chunk_size, row_end - row);
            size_t count = 0;
            size_t chunk_considered = 0;
            for (; row < chunk_end; ++row)
            {
                if constexpr (check_places)
                {
                    if (!places[row])
                        continue;
                }
                if (flags && !flags[row])
                    continue;

                AggregateDataPtr place = places[row] + place_offset;
                if constexpr (is_batched_hash)
                {
                    if (skip_repeats)
                    {
                        ++chunk_considered;
                        const auto value = Traits::value(column, row);
                        if (place == last_place && bitEquals(value, last_value))
                            continue;
                        last_place = place;
                        last_value = value;
                    }
                    rows[count] = static_cast<UInt32>(row - chunk_begin);
                    sets[count++] = &this->data(place).set;
                }
                else
                {
                    ++chunk_considered;
                    const auto value = Traits::value(column, row);
                    /// Branch-free: on short runs a skip branch mispredicts more than a skipped insert saves.
                    const bool repeated = (place == last_place) & bitEquals(value, last_value);
                    keys[count] = value;
                    sets[count] = &this->data(place).set;
                    count += !repeated;
                    last_place = place;
                    last_value = value;
                }
            }

            if constexpr (is_batched_hash)
                Traits::hashExactChunk(column, chunk_begin, chunk_end - chunk_begin, rows.data(), count, keys.data());
            for (size_t i = 0; i < count; ++i)
                sets[i]->template insert<const Key &, hint>(keys[i]);

            if (!skip_repeats)
                continue;

            /// Repeats are rare: stop looking for them, and for the types without `hashExactChunk` use the per-row loop
            /// for the rest of the batch.
            considered += chunk_considered;
            repeats += chunk_considered - count;
            if (repeats * 2 <= considered)
            {
                if constexpr (is_batched_hash)
                {
                    skip_repeats = false;
                }
                else
                {
                    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, ColumnType, Data>>;
                    if constexpr (check_places)
                        Base::addBatch(row, row_end, places, place_offset, columns, arena, if_argument_pos);
                    else
                        Base::addBatchWithNonNullPlaces(row, row_end, places, place_offset, columns, arena, if_argument_pos);
                    return;
                }
            }
        }
    }

public:
    explicit AggregateFunctionUniq(const DataTypes & argument_types_)
        : IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, ColumnType, Data>>(argument_types_, {}, make_intrusive<DataTypeUInt64>())
    {
    }

    [[nodiscard]] String getName() const override { return Data::getName(); }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// Version 1 of the `uniq` state carries an additional small sample of 64-bit hashes,
    /// which fixes the overflow of the estimate at cardinalities above ten billion (issue #6078).
    [[nodiscard]] bool isVersioned() const override { return is_uniques_hash_set; }

    /// The default version - the one used when the type carries no explicit version - must stay 0,
    /// so that unversioned `AggregateFunction(uniq, ...)` types in persisted data keep the byte
    /// layout unversioned data always had. Version 1 applies only where it is spelled out
    /// in the type name (see `getStateType`) or derived from the negotiated revision on the `Native` wire.
    /// See the analogous comment for `quantileDeterministic` in AggregateFunctionQuantile.h for the full reasoning.
    [[nodiscard]] size_t getDefaultVersion() const override { return 0; }

    /// The state type spells the version out, so that the type name and the payload stay consistent
    /// on every medium the state can travel through.
    [[nodiscard]] DataTypePtr getStateType() const override
    {
        if constexpr (is_uniques_hash_set)
            return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), this->argument_types, this->parameters, 1);
        else
            return IAggregateFunction::getStateType();
    }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        if (is_uniques_hash_set && revision >= DBMS_MIN_REVISION_WITH_UNIQ_STATE_VERSION_1)
            return 1;
        return 0;
    }

    /// ALWAYS_INLINE is required to have better code layout for uniqHLL12 function
    void ALWAYS_INLINE add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        detail::Adder<T, ColumnType, Data>::add(this->data(place), columns, num_args, row_num);
    }

    void addBatch(size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        if constexpr (std::is_same_v<Data, AggregateFunctionUniqUniquesHashSetData>)
        {
            using Traits = detail::AggregateFunctionUniqTraits<T, ColumnType>;
            addBatchUniq<&DataSet::insertHash>(row_begin, row_end, places, place_offset, columns, if_argument_pos,
                [&](size_t row) { return DataSet::fullHash(Traits::hash(Traits::value(*columns[0], row))); },
                [&](AggregateDataPtr place) { return &this->data(place).set; });
        }
        else if constexpr (is_uniq_exact_set)
            addBatchExact</* check_places = */ true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        else
            IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, ColumnType, Data>>::addBatch(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchIndexed(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, const ColumnIndex & value_indexes, Arena * arena) const override
    {
        using Traits = detail::AggregateFunctionUniqTraits<T, ColumnType>;
        if constexpr (is_uniq_exact_set && Traits::has_batched_hash_exact)
        {
            /// Avoid a dictionary-sized buffer for a small slice of a large column.
            const size_t positions = columns[0]->size();
            if (positions <= row_end - row_begin && positions <= std::numeric_limits<UInt32>::max())
            {
                const auto hashes = Traits::hashExactIndexed(*columns[0], value_indexes, row_begin, row_end);
                static constexpr auto hint = is_able_to_parallelize_merge ? SetLevelHint::unknown : SetLevelHint::singleLevel;
                value_indexes.visitIndexes([&](const auto & indexes)
                {
                    for (size_t row = row_begin; row < row_end; ++row)
                    {
                        if (!places[row] || (row > row_begin && places[row] == places[row - 1] && indexes[row] == indexes[row - 1]))
                            continue;
                        auto & set = this->data(places[row] + place_offset).set;
                        set.template insert<const UInt128 &, hint>(hashes[indexes[row]]);
                    }
                });
                return;
            }
        }
        IAggregateFunction::addBatchIndexed(row_begin, row_end, places, place_offset, columns, value_indexes, arena);
    }

    void addBatchWithNonNullPlaces(size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        if constexpr (std::is_same_v<Data, AggregateFunctionUniqUniquesHashSetData>)
            addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        else if constexpr (is_uniq_exact_set)
            addBatchExact</* check_places = */ false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        else
            /// Unlike its addBatch, the base's non-null variant skips the per-row places[] test.
            IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, ColumnType, Data>>::addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void ALWAYS_INLINE addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena *, ssize_t if_argument_pos)
        const override
    {
        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        detail::Adder<T, ColumnType, Data>::addMany(this->data(place), columns, num_args, row_begin, row_end, flags, nullptr /* null_map */);
    }

    void addManyDefaults(
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
        detail::Adder<T, ColumnType, Data>::add(this->data(place), columns, num_args, 0);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        detail::Adder<T, ColumnType, Data>::addMany(this->data(place), columns, num_args, row_begin, row_end, flags, null_map);
    }

    [[nodiscard]] bool isParallelizeMergePrepareNeeded() const override { return is_parallelize_merge_prepare_needed; }

    size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return this->data(place).set.size();
        return 0;
    }

    [[nodiscard]] size_t getStateBytesPerDistinctInput() const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return Data::Set::getEstimatedBytesPerValue();
        return 0;
    }

    constexpr static bool parallelizeMergeWithKey() { return true; }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        if constexpr (is_parallelize_merge_prepare_needed)
        {
            DataSet::parallelizeMergePrepare(places, [this](AggregateDataPtr p) { return &this->data(p).set; }, thread_pool, is_cancelled);
        }
        else
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "parallelizeMergePrepare() is only implemented when is_parallelize_merge_prepare_needed is true for {} ", getName());
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).set.merge(this->data(rhs).set);
    }

    [[nodiscard]] bool canIntersect() const override { return detail::IntersectableSet<typename Data::Set>; }

    bool intersect(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if constexpr (detail::IntersectableSet<typename Data::Set>)
        {
            auto & set = this->data(place).set;
            set.intersect(this->data(rhs).set);
            return set.size() > 0;
        }
        else
            return IAggregateFunction::intersect(place, rhs, arena);
    }

    [[nodiscard]] bool isAbleToParallelizeMerge() const override { return is_able_to_parallelize_merge; }
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override { return !is_able_to_parallelize_merge; }
    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        if constexpr (is_able_to_parallelize_merge)
            return this->data(place).set.worthMergingInParallel(this->data(rhs).set);
        else
            return false;
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena *) const override
    {
        if constexpr (is_able_to_parallelize_merge)
            this->data(place).set.merge(this->data(rhs).set, &thread_pool, &is_cancelled);
        else
            this->data(place).set.merge(this->data(rhs).set);
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        if constexpr (is_able_to_parallelize_merge)
        {
            DataSet::parallelizeMergeMulti(places, [this](AggregateDataPtr p) { return &this->data(p).set; }, thread_pool, is_cancelled);
        }
        else
        {
            IAggregateFunction::parallelizeMergeMulti(places, thread_pool, is_cancelled, arena);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        if constexpr (is_uniques_hash_set)
            this->data(place).set.write(buf, version.value_or(getDefaultVersion()) < 1);
        else
            this->data(place).set.write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena *) const override
    {
        if constexpr (is_uniques_hash_set)
            this->data(place).set.read(buf, version.value_or(getDefaultVersion()) < 1);
        else
            this->data(place).set.read(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnUInt64 &>(to).getData().push_back(this->data(place).set.size());
    }

    /// `uniqExact` counts an exact set union: at least the largest and at most the sum of the
    /// partial counts. The bound is not declared for the estimating variants (`uniq`,
    /// `uniqHLL12`): their estimates are only approximately subadditive.
    [[nodiscard]] MergedValueBound getMergedValueBound() const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return MergedValueBound::Subadditive;
        else
            return MergedValueBound::Unknown;
    }
};


/** For multiple arguments. To compute, hashes them.
  * You can pass multiple arguments as is; You can also pass one argument - a tuple.
  * But (for the possibility of efficient implementation), you can not pass several arguments, among which there are tuples.
  */
template <typename Data>
class AggregateFunctionUniqVariadic final : public IAggregateFunctionDataHelper<Data, AggregateFunctionUniqVariadic<Data>>
{
private:
    using T = typename Data::Set::value_type;

    static constexpr size_t is_able_to_parallelize_merge = Data::is_able_to_parallelize_merge;
    static constexpr bool is_parallelize_merge_prepare_needed = Data::is_parallelize_merge_prepare_needed;
    static constexpr size_t argument_is_tuple = Data::argument_is_tuple;
    static constexpr bool is_uniques_hash_set = detail::IsUniquesHashSet<typename Data::Set>::value;
    static constexpr bool is_exact_set = detail::IsUniqExactSet<typename Data::Set>::value && Data::is_exact;
    static constexpr size_t key_chunk_size = 256;

    size_t num_args = 0;

    /// Inserts the same keys in the same order as `add`.
    template <SetLevelHint hint>
    void addManyExactImpl(
        Data & data, const IColumn ** columns, size_t row_begin, size_t row_end, const char8_t * flags, const UInt8 * null_map) const
    {
        std::array<T, key_chunk_size> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are read
        for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += key_chunk_size)
        {
            const size_t chunk_end = std::min(row_end, chunk_begin + key_chunk_size);
            size_t num_keys = 0;
            for (size_t row = chunk_begin; row < chunk_end; ++row)
                if ((!flags || flags[row]) && (!null_map || !null_map[row]))
                    keys[num_keys++] = UniqVariadicHash<true, argument_is_tuple>::apply(num_args, columns, row);
            data.set.template insertMany<hint>(keys.data(), num_keys);
        }
    }

    /// Same level handling as `Adder::addMany`.
    void addManyExact(
        Data & data, const IColumn ** columns, size_t row_begin, size_t row_end, const char8_t * flags, const UInt8 * null_map) const
    {
        bool use_single_level_hash_table = true;
        if constexpr (Data::is_able_to_parallelize_merge)
            use_single_level_hash_table = data.set.isSingleLevel();

        if (use_single_level_hash_table)
            addManyExactImpl<SetLevelHint::singleLevel>(data, columns, row_begin, row_end, flags, null_map);
        else
            addManyExactImpl<SetLevelHint::twoLevel>(data, columns, row_begin, row_end, flags, null_map);

        if constexpr (Data::is_able_to_parallelize_merge)
        {
            if (data.set.isSingleLevel() && data.set.worthConvertingToTwoLevel(data.set.size()))
                data.set.convertToTwoLevel();
        }
    }

    /// GROUP BY: inserts the same keys in the same order per set as `add`.
    template <bool check_places>
    void addBatchExact(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, const IColumn ** columns, ssize_t if_argument_pos) const
    {
        static constexpr auto hint = Data::is_able_to_parallelize_merge ? SetLevelHint::unknown : SetLevelHint::singleLevel;

        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        std::array<T, key_chunk_size> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `count` entries are read
        std::array<typename Data::Set *, key_chunk_size> sets; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += key_chunk_size)
        {
            const size_t chunk_end = std::min(row_end, chunk_begin + key_chunk_size);
            size_t count = 0;
            for (size_t row = chunk_begin; row < chunk_end; ++row)
            {
                if constexpr (check_places)
                {
                    if (!places[row])
                        continue;
                }
                if (flags && !flags[row])
                    continue;

                keys[count] = UniqVariadicHash<true, argument_is_tuple>::apply(num_args, columns, row);
                sets[count++] = &this->data(places[row] + place_offset).set;
            }

            for (size_t i = 0; i < count; ++i)
                sets[i]->template insert<const T &, hint>(keys[i]);
        }
    }

public:
    explicit AggregateFunctionUniqVariadic(const DataTypes & arguments)
        : IAggregateFunctionDataHelper<Data, AggregateFunctionUniqVariadic<Data>>(arguments, {}, make_intrusive<DataTypeUInt64>())
    {
        if (argument_is_tuple)
            num_args = typeid_cast<const DataTypeTuple &>(*arguments[0]).getElements().size();
        else
            num_args = arguments.size();
    }

    [[nodiscard]] String getName() const override { return Data::getName(); }

    [[nodiscard]] size_t getStateBytesPerDistinctInput() const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return Data::Set::getEstimatedBytesPerValue();
        return 0;
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// Version 1 of the `uniq` state carries an additional small sample of 64-bit hashes,
    /// which fixes the overflow of the estimate at cardinalities above ten billion (issue #6078).
    /// The versioning follows the same scheme as the single-argument `uniq` above, see the comments there.
    [[nodiscard]] bool isVersioned() const override { return is_uniques_hash_set; }

    [[nodiscard]] size_t getDefaultVersion() const override { return 0; }

    [[nodiscard]] DataTypePtr getStateType() const override
    {
        if constexpr (is_uniques_hash_set)
            return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), this->argument_types, this->parameters, 1);
        else
            return IAggregateFunction::getStateType();
    }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        if (is_uniques_hash_set && revision >= DBMS_MIN_REVISION_WITH_UNIQ_STATE_VERSION_1)
            return 1;
        return 0;
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        detail::Adder<T, ColumnTuple, Data>::add(this->data(place), columns, num_args, row_num);
    }

    ALWAYS_INLINE void addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena *, ssize_t if_argument_pos)
        const override
    {
        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        if constexpr (is_exact_set)
            addManyExact(this->data(place), columns, row_begin, row_end, flags, nullptr /* null_map */);
        else
            detail::Adder<T, ColumnTuple, Data>::addMany(this->data(place), columns, num_args, row_begin, row_end, flags, nullptr /* null_map */);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const char8_t * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        if constexpr (is_exact_set)
            addManyExact(this->data(place), columns, row_begin, row_end, flags, null_map);
        else
            detail::Adder<T, ColumnTuple, Data>::addMany(this->data(place), columns, num_args, row_begin, row_end, flags, null_map);
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if constexpr (is_exact_set)
            addBatchExact</* check_places = */ true>(row_begin, row_end, places, place_offset, columns, if_argument_pos);
        else
            IAggregateFunctionDataHelper<Data, AggregateFunctionUniqVariadic<Data>>::addBatch(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if constexpr (is_exact_set)
            addBatchExact</* check_places = */ false>(row_begin, row_end, places, place_offset, columns, if_argument_pos);
        else
            IAggregateFunctionDataHelper<Data, AggregateFunctionUniqVariadic<Data>>::addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).set.merge(this->data(rhs).set);
    }

    [[nodiscard]] bool canIntersect() const override { return detail::IntersectableSet<typename Data::Set>; }

    bool intersect(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if constexpr (detail::IntersectableSet<typename Data::Set>)
        {
            auto & set = this->data(place).set;
            set.intersect(this->data(rhs).set);
            return set.size() > 0;
        }
        else
            return IAggregateFunction::intersect(place, rhs, arena);
    }

    [[nodiscard]] bool isAbleToParallelizeMerge() const override { return is_able_to_parallelize_merge; }
    [[nodiscard]] size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return this->data(place).set.size();
        return 0;
    }
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override { return !is_able_to_parallelize_merge; }
    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    [[nodiscard]] bool isParallelizeMergePrepareNeeded() const override { return is_parallelize_merge_prepare_needed; }

    constexpr static bool parallelizeMergeWithKey() { return true; }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        if constexpr (is_parallelize_merge_prepare_needed)
        {
            using DataSet = typename Data::Set;
            DataSet::parallelizeMergePrepare(places, [this](AggregateDataPtr p) { return &this->data(p).set; }, thread_pool, is_cancelled);
        }
        else
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "parallelizeMergePrepare() is only implemented when is_parallelize_merge_prepare_needed is true for {} ", getName());
        }
    }

    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        if constexpr (is_able_to_parallelize_merge)
            return this->data(place).set.worthMergingInParallel(this->data(rhs).set);
        else
            return false;
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena *) const override
    {
        if constexpr (is_able_to_parallelize_merge)
            this->data(place).set.merge(this->data(rhs).set, &thread_pool, &is_cancelled);
        else
            this->data(place).set.merge(this->data(rhs).set);
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        if constexpr (is_able_to_parallelize_merge)
        {
            using DataSet = typename Data::Set;
            DataSet::parallelizeMergeMulti(places, [this](AggregateDataPtr p) { return &this->data(p).set; }, thread_pool, is_cancelled);
        }
        else
        {
            IAggregateFunction::parallelizeMergeMulti(places, thread_pool, is_cancelled, arena);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        if constexpr (is_uniques_hash_set)
            this->data(place).set.write(buf, version.value_or(getDefaultVersion()) < 1);
        else
            this->data(place).set.write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena *) const override
    {
        if constexpr (is_uniques_hash_set)
            this->data(place).set.read(buf, version.value_or(getDefaultVersion()) < 1);
        else
            this->data(place).set.read(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnUInt64 &>(to).getData().push_back(this->data(place).set.size());
    }

    /// See `AggregateFunctionUniq::getMergedValueBound`.
    [[nodiscard]] MergedValueBound getMergedValueBound() const override
    {
        if constexpr (detail::IsUniqExactSet<typename Data::Set>::value)
            return MergedValueBound::Subadditive;
        else
            return MergedValueBound::Unknown;
    }
};

}
