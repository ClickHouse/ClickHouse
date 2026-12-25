#pragma once
#include <vector>
#include <Common/ColumnsHashing.h>

#include <Columns/ColumnString.h>
#include <Interpreters/TopKAggregationHeap.h>

namespace DB
{
class IColumn;

/// The aggregation "data" is a map (real `mapped_type`, e.g. `AggregateDataPtr`) for normal `GROUP BY`,
/// and a set (cell reports `VoidMapped`) for `GROUP BY` without aggregate functions. Collapse `VoidMapped`
/// to `void` so that the shared `ColumnsHashing` `HashMethod`s run in set mode (`has_mapped == false`) over
/// the set data, while map data is unaffected. Mirrors `SetMethodMapped` in SetVariants.h.
template <typename TData>
using AggregationMethodMapped
    = std::conditional_t<std::is_same_v<typename TData::mapped_type, VoidMapped>, void, typename TData::mapped_type>;

/// A set method holds keys only - no `AggregateDataPtr` per cell - so it has no aggregate state to build,
/// merge or convert. The halves of `Aggregator` that maintain per-key state are constrained on
/// `MapAggregationMethod`/`MapAggregationState` and get a `SetAggregation*` overload instead, so that the
/// state-maintaining code is never instantiated for a set method. That is deliberate rather than incidental:
/// it will not compile for one (there is no mapped value to take), and it must not silently no-op either.
template <typename Method>
concept SetAggregationMethod = std::is_void_v<typename Method::Mapped>;
template <typename Method>
concept MapAggregationMethod = !SetAggregationMethod<Method>;

/// The same distinction seen through a `ColumnsHashing` `HashMethod` state, which spells it `has_mapped`.
template <typename State>
concept SetAggregationState = !State::has_mapped;
template <typename State>
concept MapAggregationState = State::has_mapped;

/// For the case where there is one numeric key.
/// FieldType is UInt8/16/32/64 for any type with corresponding bit width.
template <typename FieldType, typename TData,
        bool consecutive_keys_optimization = true, bool nullable = false>
struct AggregationMethodOneNumber
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodOneNumber() = default;

    explicit AggregationMethodOneNumber(size_t size_hint) : data(size_hint) { }

    template <typename Other>
    explicit AggregationMethodOneNumber(const Other & other) : data(other.data)
    {
    }

    /// To use one `Method` in different threads, use different `State`.
    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodOneNumber<
        typename Data::value_type,
        Mapped,
        FieldType,
        use_cache && consecutive_keys_optimization,
        /*need_offset=*/ false,
        nullable>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    /// Use optimization for low cardinality.
    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = nullable;

    /// Shuffle key columns before `insertKeyIntoColumns` call if needed.
    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    // Insert the key from the hash table into columns.
    static void insertKeyIntoColumns(const Key & key, std::vector<IColumn *> & key_columns, const Sizes & /*key_sizes*/);

    /// The hash table key can be wider than FieldType; returns the FieldType bytes of it.
    static std::string_view getKeyFieldData(const Key & key);
};

/// For the case where there is one string key.
template <typename TData>
struct AggregationMethodString
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodString() = default;

    template <typename Other>
    explicit AggregationMethodString(const Other & other) : data(other.data)
    {
    }

    explicit AggregationMethodString(size_t size_hint) : data(size_hint) { }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodString<typename Data::value_type, Mapped, /*place_string_to_arena=*/ true, use_cache>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &)
    {
        static_cast<ColumnString *>(key_columns[0])->insertData(key.data(), key.size());
    }
};

/// Same as above but without cache
template <typename TData, bool nullable = false>
struct AggregationMethodStringNoCache
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodStringNoCache() = default;

    explicit AggregationMethodStringNoCache(size_t size_hint) : data(size_hint) { }

    template <typename Other>
    explicit AggregationMethodStringNoCache(const Other & other) : data(other.data)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodString<typename Data::value_type, Mapped, true, false, false, nullable>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = nullable;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &);
};

/// For the case where there is one string key, stored as `PackedStringRef`.
template <typename TData>
struct AggregationMethodPackedString
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = typename Data::mapped_type;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodPackedString() = default;

    template <typename Other>
    explicit AggregationMethodPackedString(const Other & other) : data(other.data)
    {
    }

    explicit AggregationMethodPackedString(size_t size_hint) : data(size_hint) { }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodPackedString<typename Data::value_type, Mapped, use_cache>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &)
    {
        static_cast<ColumnString *>(key_columns[0])->insertData(key.data(), key.size());
    }
};

/// For the case of fixed-width keys and one `String` key, stored as `KeysAndPackedString`. Unlike `keys128`
/// and `nullable_keys128`, one method serves keys with and without nullable columns: a key without them is
/// the same key with every null flag clear, so the family needs no second set of instantiations. Where the
/// method alone does not tell, the caller passes whether a key is nullable (see
/// `AggregatedDataVariants::serializedMethodOfKeysAndPackedString` and `stagedFixedKeyBytes`).
template <typename TData>
struct AggregationMethodKeysAndPackedString
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodKeysAndPackedString() = default;

    /// Preallocates the table for `size_hint` keys, `size_hint_with_empty_string` of them with an empty string.
    AggregationMethodKeysAndPackedString(size_t size_hint, size_t size_hint_with_empty_string) : data(size_hint, size_hint_with_empty_string) { }

    template <typename Other>
    explicit AggregationMethodKeysAndPackedString(const Other & other) : data(other.data)
    {
    }

    /// The state keeps no consecutive-keys cache, so both states are the same.
    template <bool>
    using StateImpl = ColumnsHashing::HashMethodKeysAndPackedString<typename Data::value_type, Mapped, decltype(Key::keys)>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> & key_columns, const Sizes & key_sizes)
    {
        return State::shuffleKeyColumns(key_columns, key_sizes);
    }

    static void insertKeyIntoColumns(const Key & key, std::vector<IColumn *> & key_columns, const Sizes & key_sizes);
};

/// For the case where there is one fixed-length string key.
template <typename TData>
struct AggregationMethodFixedString
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodFixedString() = default;

    explicit AggregationMethodFixedString(size_t size_hint) : data(size_hint) { }

    template <typename Other>
    explicit AggregationMethodFixedString(const Other & other) : data(other.data)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodFixedString<typename Data::value_type, Mapped, /*place_string_to_arena=*/ true, use_cache>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &);
};

/// Same as above but without cache
template <typename TData, bool nullable = false>
struct AggregationMethodFixedStringNoCache
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodFixedStringNoCache() = default;

    explicit AggregationMethodFixedStringNoCache(size_t size_hint) : data(size_hint) { }

    template <typename Other>
    explicit AggregationMethodFixedStringNoCache(const Other & other) : data(other.data)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodFixedString<typename Data::value_type, Mapped, true, false, false, nullable>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = nullable;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &);
};

/// Single low cardinality column.
template <typename SingleColumnMethod>
struct AggregationMethodSingleLowCardinalityColumn : public SingleColumnMethod
{
    using Base = SingleColumnMethod;
    using Data = typename Base::Data;
    using Key = typename Base::Key;
    using Mapped = typename Base::Mapped;
    using Base::data;
    using Base::top_k_heap;

    template <bool use_cache>
    using BaseStateImpl = typename Base::template StateImpl<use_cache>;

    AggregationMethodSingleLowCardinalityColumn() = default;

    template <typename Other>
    explicit AggregationMethodSingleLowCardinalityColumn(const Other & other) : Base(other) {}

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodSingleLowCardinalityColumn<BaseStateImpl<use_cache>, Mapped, use_cache>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = true;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(
        const Key & key,
        std::vector<IColumn *> & key_columns_low_cardinality,
        const Sizes & /*key_sizes*/);
};

/// Aggregate by dictionary index when the `MergeTree` reader has verified one dictionary
/// for the entire part. The method owns that dictionary so result columns can reuse it.
template <typename TData>
struct AggregationMethodSingleLowCardinalityDictionaryIndex
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    static_assert(std::is_same_v<Key, UInt64>);

    Data data;
    TopKAggregationHeap<Key> top_k_heap;
    ColumnPtr dictionary;

    /// Marks of dictionary positions which are in `data`, kept by the aggregation without aggregate functions so that
    /// it does not look up the table for every row. They are valid while `data` has `table_size_for_marks` keys:
    /// the table can be emptied or receive keys elsewhere, and a mark which is not set only costs a lookup.
    /// A copy, made to convert the table to two-level, starts without marks.
    PaddedPODArray<UInt8> marks_of_keys_in_table;
    size_t table_size_for_marks = 0;

    AggregationMethodSingleLowCardinalityDictionaryIndex() = default;

    explicit AggregationMethodSingleLowCardinalityDictionaryIndex(size_t size_hint) : data(size_hint) {}

    template <typename Other>
    explicit AggregationMethodSingleLowCardinalityDictionaryIndex(const Other & other)
        : data(other.data)
        , dictionary(other.dictionary)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodSingleLowCardinalityDictionaryIndex<
        typename Data::value_type,
        Mapped,
        use_cache>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static constexpr bool low_cardinality_optimization = false;
    static constexpr bool one_key_nullable_optimization = false;

    bool bindDictionary(const ColumnLowCardinality & column)
    {
        if (!column.hasSingleDictionaryForPart())
            return false;

        const auto & current_dictionary = column.getDictionaryPtr();
        if (!dictionary)
        {
            dictionary = current_dictionary;
            return true;
        }

        return dictionary.get() == current_dictionary.get();
    }

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    void insertKeyIntoColumns(
        const Key & key,
        std::vector<IColumn *> & key_columns_low_cardinality,
        const Sizes & key_sizes) const;
};

/// For the case where all keys are of fixed length, and they fit in N (for example, 128) bits.
template <typename TData, bool has_nullable_keys_ = false, bool has_low_cardinality_ = false, bool consecutive_keys_optimization = false>
struct AggregationMethodKeysFixed
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;
    static constexpr bool has_nullable_keys = has_nullable_keys_;
    static constexpr bool has_low_cardinality = has_low_cardinality_;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodKeysFixed() = default;

    explicit AggregationMethodKeysFixed(size_t size_hint) : data(size_hint) { }

    template <typename Other>
    explicit AggregationMethodKeysFixed(const Other & other) : data(other.data)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodKeysFixed<
        typename Data::value_type,
        Key,
        Mapped,
        has_nullable_keys,
        has_low_cardinality,
        use_cache && consecutive_keys_optimization>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> & key_columns, const Sizes & key_sizes)
    {
        return State::shuffleKeyColumns(key_columns, key_sizes);
    }

    static void insertKeyIntoColumns(const Key & key, std::vector<IColumn *> & key_columns, const Sizes & key_sizes);
};

/** Aggregates by concatenating serialized key values.
  * The serialized value differs in that it uniquely allows to deserialize it, having only the position with which it starts.
  * That is, for example, for strings, it contains first the serialized length of the string, and then the bytes.
  * Therefore, when aggregating by several strings, there is no ambiguity.
  */
template <typename TData, bool nullable = false, bool prealloc = false>
struct AggregationMethodSerialized
{
    using Data = TData;
    using Key = typename Data::key_type;
    using Mapped = AggregationMethodMapped<Data>;

    Data data;
    TopKAggregationHeap<Key> top_k_heap;

    AggregationMethodSerialized() = default;

    explicit AggregationMethodSerialized(size_t size_hint) : data(size_hint)
    {
    }

    template <typename Other>
    explicit AggregationMethodSerialized(const Other & other) : data(other.data)
    {
    }

    template <bool use_cache>
    using StateImpl = ColumnsHashing::HashMethodSerialized<typename Data::value_type, Mapped, nullable, prealloc>;

    using State = StateImpl<true>;
    using StateNoCache = StateImpl<false>;

    static const bool low_cardinality_optimization = false;
    static const bool one_key_nullable_optimization = false;

    std::optional<Sizes> shuffleKeyColumns(std::vector<IColumn *> &, const Sizes &) { return {}; }

    static void insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &);
};

template <typename TData>
using AggregationMethodNullableSerialized = AggregationMethodSerialized<TData, true>;

template <typename TData>
using AggregationMethodPreallocSerialized = AggregationMethodSerialized<TData, false, true>;

template <typename TData>
using AggregationMethodNullablePreallocSerialized = AggregationMethodSerialized<TData, true, true>;

/// Whether the key columns of `Method` may come as `ColumnReplicated`. The lazy replication does not take a
/// `LowCardinality` column, or a column of values of a fixed width of up to 8 bytes (see `isLazyReplicationUseful`).
/// So the methods of such keys alone get no replicated keys from it: the methods of one number without NULLs, of
/// keys of fixed width without NULLs that are packed into 64 bits or less, and of `LowCardinality` keys. The kernels
/// that look a key up once for the rows of a block that share it (see `groupRowsOfReplicatedColumns`) are compiled
/// for every method that takes them, so they are not compiled for these methods: if a key of them comes
/// replicated all the same, the keys of its rows are looked up one by one.
template <typename Method>
constexpr bool aggregation_method_keys_may_be_replicated = true;
template <typename FieldType, typename TData, bool consecutive_keys_optimization>
constexpr bool aggregation_method_keys_may_be_replicated<
    AggregationMethodOneNumber<FieldType, TData, consecutive_keys_optimization, /*nullable=*/ false>> = false;
template <typename TData, bool has_nullable_keys, bool has_low_cardinality, bool consecutive_keys_optimization>
constexpr bool aggregation_method_keys_may_be_replicated<
    AggregationMethodKeysFixed<TData, has_nullable_keys, has_low_cardinality, consecutive_keys_optimization>>
    = !has_low_cardinality && (has_nullable_keys || sizeof(typename TData::key_type) > 8);
template <typename SingleColumnMethod>
constexpr bool aggregation_method_keys_may_be_replicated<AggregationMethodSingleLowCardinalityColumn<SingleColumnMethod>> = false;

}
