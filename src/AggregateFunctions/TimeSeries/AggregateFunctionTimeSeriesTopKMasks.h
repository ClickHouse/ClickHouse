#pragma once

#include <algorithm>
#include <cmath>
#include <limits>
#include <utility>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <base/sort.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

struct Settings;

/// The kind of selection performed by the `timeSeries{TopK,BottomK,LimitK}Masks` aggregate functions.
enum class TimeSeriesTopKMasksKind : UInt8
{
    TopK,    /// At each time step keep the series with the k greatest values.
    BottomK, /// At each time step keep the series with the k smallest values.
    LimitK,  /// At each time step keep the k series with the smallest sampling keys among those having a value.
};

/// A candidate series at one time step: `rank` is what candidates are compared by, `key` identifies the series,
/// and `sampling_key` breaks a tie between equal ranks; it is a field of its own only where it is not already `rank`.
/// If the key argument is UInt64 then `key` is the key itself, otherwise it is a row index in `keys` of the state.
template <typename RankType, bool store_sampling_key>
struct TimeSeriesTopKMasksEntry
{
    RankType rank{};
    UInt64 key{};
    UInt64 sampling_key{};
};

template <typename RankType>
struct TimeSeriesTopKMasksEntry<RankType, false>
{
    RankType rank{};
    UInt64 key{};
};

/// State of the `timeSeries{TopK,BottomK,LimitK}Masks` aggregate functions: one bounded heap per time step, O(number_of_time_steps * k) in total.
template <typename RankType, bool store_sampling_key>
struct AggregateFunctionTimeSeriesTopKMasksData
{
    using Entry = TimeSeriesTopKMasksEntry<RankType, store_sampling_key>;

    /// A binary heap of at most k entries with the worst kept entry at the front (see `isBetter` in the aggregate function).
    using Heap = VectorWithMemoryTracking<Entry>;

    /// `heaps[t]` keeps the best (at most `k_per_step[t]`) candidates seen so far at time step `t`.
    VectorWithMemoryTracking<Heap> heaps;

    /// Per-step capacity: either the same value at every step or per-step values if `k` was given as an array.
    VectorWithMemoryTracking<UInt64> k_per_step;

    /// The actual keys if their type isn't UInt64 (`Entry::key` is a row index here), otherwise null.
    /// New keys are appended, so the column can contain keys which are no longer referenced by any entry,
    /// they are removed by `compactKeys()` when the column grows too large.
    MutableColumnPtr keys;

    /// Becomes true when the first row is added, after the number of time steps and `k` are known.
    bool initialized = false;
};

/// Implements timeSeries{TopK,BottomK,LimitK}Masks(k, key[, sampling_key], values): bounded per-step selection of series for PromQL topk/bottomk/limitk (the semantics are documented with the factory registration in the .cpp file).
/// If `is_generic_key` is false then `key` is UInt64, otherwise it is a value of any comparable type (e.g. an array of tags)
/// which is kept in a column in the state and compared with `IColumn::compareAt`.
/// `store_sampling_key` is set only for the 4-argument `topk`/`bottomk`, the one variant whose entries need the sampling key as a field of their own.
template <TimeSeriesTopKMasksKind kind, typename ValueType, bool is_generic_key, bool store_sampling_key>
class AggregateFunctionTimeSeriesTopKMasks final :
    public IAggregateFunctionDataHelper<
        AggregateFunctionTimeSeriesTopKMasksData<std::conditional_t<kind == TimeSeriesTopKMasksKind::LimitK, UInt64, Float64>, store_sampling_key>,
        AggregateFunctionTimeSeriesTopKMasks<kind, ValueType, is_generic_key, store_sampling_key>>
{
public:
    /// For `topk` and `bottomk` candidates are ranked by their Float64 value, for `limitk` by their UInt64 sampling key.
    using RankType = std::conditional_t<kind == TimeSeriesTopKMasksKind::LimitK, UInt64, Float64>;

    using Data = AggregateFunctionTimeSeriesTopKMasksData<RankType, store_sampling_key>;
    using Entry = typename Data::Entry;
    using Heap = typename Data::Heap;
    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionTimeSeriesTopKMasks<kind, ValueType, is_generic_key, store_sampling_key>>;

    static_assert(!(store_sampling_key && kind == TimeSeriesTopKMasksKind::LimitK), "`limitk` ranks by the sampling key, so its `rank` already is it");
    /// The state is O(number_of_time_steps * k) entries, so only the variant which needs the sampling key may pay for it.
    static_assert(sizeof(Entry) == (store_sampling_key ? 24 : 16), "the entries of the bounded heaps must not grow");

    static constexpr UInt8 FORMAT_VERSION = 1;

    /// `sampling_key` is required for `limitk`, which ranks by it, and optional for `topk` and `bottomk`,
    /// which rank by value and use it only to break a tie.
    static constexpr bool has_sampling_key = store_sampling_key || kind == TimeSeriesTopKMasksKind::LimitK;
    static constexpr size_t sampling_key_argument_index = 2;
    static constexpr size_t values_argument_index = has_sampling_key ? 3 : 2;

    static constexpr const char * getNameImpl()
    {
        if constexpr (kind == TimeSeriesTopKMasksKind::TopK)
            return "timeSeriesTopKMasks";
        else if constexpr (kind == TimeSeriesTopKMasksKind::BottomK)
            return "timeSeriesBottomKMasks";
        else
            return "timeSeriesLimitKMasks";
    }

    [[nodiscard]] String getName() const override { return getNameImpl(); }

    static DataTypePtr createResultType(const DataTypePtr & key_type)
    {
        DataTypes element_types{key_type, std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt8>())};
        Names element_names{"key", "steps_mask"};
        return std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(std::move(element_types), std::move(element_names)));
    }

    explicit AggregateFunctionTimeSeriesTopKMasks(const DataTypes & argument_types_)
        : Base(argument_types_, {}, createResultType(argument_types_[1]))
        , k_is_per_step(argument_types_[0]->getTypeId() == TypeIndex::Array)
        , key_type(argument_types_[1])
    {
        if constexpr (is_generic_key)
            key_serialization = key_type->getDefaultSerialization();
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// Only `topk` and `bottomk` keep the sampling key of their own; see `serialize`.
    static constexpr bool writesSamplingKey() { return store_sampling_key; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const auto & values_column = assert_cast<const ColumnArray &>(*columns[values_argument_index]);
        const auto & values_offsets = values_column.getOffsets();
        const size_t values_begin = values_offsets[static_cast<ssize_t>(row_num) - 1];
        const size_t num_steps = values_offsets[row_num] - values_begin;

        const IColumn * values_nested = &values_column.getData();
        const NullMap * null_map = nullptr;
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(values_nested))
        {
            null_map = &nullable->getNullMapData();
            values_nested = &nullable->getNestedColumn();
        }
        [[maybe_unused]] const auto & values_data = assert_cast<const ColumnVector<ValueType> &>(*values_nested).getData();

        auto & state = this->data(place);
        if (!state.initialized)
            initializeState(state, num_steps, columns, row_num);
        else
            checkStateMatchesRow(state, num_steps, columns, row_num);

        /// A generic key is appended to `keys` and referred to by its row index, the key is removed again if no entry has kept it.
        UInt64 key = 0;
        if constexpr (is_generic_key)
        {
            key = state.keys->size();
            state.keys->insertFrom(*columns[1], row_num);
        }
        else
        {
            key = columns[1]->getUInt(row_num);
        }

        [[maybe_unused]] UInt64 sampling_key = 0;
        if constexpr (has_sampling_key)
            sampling_key = columns[sampling_key_argument_index]->getUInt(row_num);

        bool key_is_used = false;
        size_t num_entries = 0;
        for (size_t t = 0; t != num_steps; ++t)
        {
            /// A series with no value at this time step is not a candidate (this matches how `arrayTopK` skips NULLs).
            if (!(null_map && (*null_map)[values_begin + t]))
            {
                Entry entry;
                entry.key = key;
                if constexpr (store_sampling_key)
                    entry.sampling_key = sampling_key;
                if constexpr (kind == TimeSeriesTopKMasksKind::LimitK)
                    entry.rank = sampling_key;
                else
                    entry.rank = static_cast<Float64>(values_data[values_begin + t]);

                key_is_used |= insertToHeap(state.heaps[t], state.k_per_step[t], entry, state.keys.get());
            }
            num_entries += state.heaps[t].size();
        }

        if constexpr (is_generic_key)
        {
            if (!key_is_used)
                state.keys->popBack(1);
            else
                compactKeysIfNeeded(state, num_entries);
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        const auto & rhs_state = this->data(rhs);
        if (!rhs_state.initialized)
            return;

        auto & state = this->data(place);
        if (!state.initialized)
        {
            state.heaps = rhs_state.heaps;
            state.k_per_step = rhs_state.k_per_step;
            if (rhs_state.keys)
                state.keys = rhs_state.keys->cloneResized(rhs_state.keys->size());
            state.initialized = true;
            return;
        }

        if (state.heaps.size() != rhs_state.heaps.size() || state.k_per_step != rhs_state.k_per_step)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Cannot merge states of aggregate function {} created with different arguments: "
                            "the sizes of the `values` arrays and the values of `k` must be the same for all rows",
                            getName());

        /// Generic keys of `rhs_state` are copied into `state.keys` when they are first needed, `key_mapping` maps their row indices.
        VectorWithMemoryTracking<UInt64> key_mapping;
        if constexpr (is_generic_key)
            key_mapping.assign(rhs_state.keys->size(), NOT_MAPPED);

        /// The kept set is the k best entries of the union, so inserting one by one is order-independent.
        size_t num_entries = 0;
        for (size_t t = 0; t != state.heaps.size(); ++t)
        {
            for (Entry entry : rhs_state.heaps[t])
            {
                if constexpr (is_generic_key)
                {
                    UInt64 & mapped_key = key_mapping[entry.key];
                    if (mapped_key == NOT_MAPPED)
                    {
                        mapped_key = state.keys->size();
                        state.keys->insertFrom(*rhs_state.keys, entry.key);
                    }
                    entry.key = mapped_key;
                }
                insertToHeap(state.heaps[t], state.k_per_step[t], entry, state.keys.get());
            }
            num_entries += state.heaps[t].size();
        }

        if constexpr (is_generic_key)
            compactKeysIfNeeded(state, num_entries);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(FORMAT_VERSION, buf);

        const auto & state = this->data(place);
        writeBinaryLittleEndian(UInt8{state.initialized}, buf);
        if (!state.initialized)
            return;

        writeVarUInt(state.heaps.size(), buf);
        for (UInt64 k : state.k_per_step)
            writeBinaryLittleEndian(k, buf);

        /// Only the generic keys referenced by entries are written, once each, and entries refer to them by their position in this list.
        [[maybe_unused]] VectorWithMemoryTracking<UInt64> key_positions;
        [[maybe_unused]] VectorWithMemoryTracking<UInt64> used_keys;
        if constexpr (is_generic_key)
            used_keys = collectUsedKeys(*state.keys, state.heaps, key_positions);

        for (const Heap & heap : state.heaps)
        {
            writeVarUInt(heap.size(), buf);
            for (const Entry & entry : heap)
            {
                writeBinaryLittleEndian(entry.rank, buf);
                if constexpr (is_generic_key)
                    writeVarUInt(key_positions[entry.key], buf);
                else
                    writeBinaryLittleEndian(entry.key, buf);
                /// `limitk` ranks by the sampling key, so its state already carries it in `rank`.
                if constexpr (writesSamplingKey())
                    writeBinaryLittleEndian(entry.sampling_key, buf);
            }
        }

        /// The generic keys are written after the entries, so `deserialize` knows how many keys there can be before reading them.
        if constexpr (is_generic_key)
        {
            writeVarUInt(used_keys.size(), buf);
            for (UInt64 key : used_keys)
                key_serialization->serializeBinary(*state.keys, key, buf, FormatSettings{});
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt8 format_version = 0;
        readBinaryLittleEndian(format_version, buf);
        if (format_version != FORMAT_VERSION)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                            "Cannot deserialize state of aggregate function {}: expected format version {}, got {}",
                            getName(), UInt32{FORMAT_VERSION}, UInt32{format_version});

        auto & state = this->data(place);

        UInt8 initialized = 0;
        readBinaryLittleEndian(initialized, buf);
        if (!initialized)
            return;

        size_t num_steps = 0;
        readVarUInt(num_steps, buf);

        /// The number of time steps and the heap sizes have no upper bound known at this point (there is no
        /// fixed limit that `add` would enforce), so the state is grown incrementally while reading: the
        /// allocated memory stays proportional to the actual payload, and corrupted data claiming a huge size
        /// fails with an end-of-buffer error instead of attempting a huge upfront allocation.
        for (size_t t = 0; t != num_steps; ++t)
        {
            UInt64 k = 0;
            readBinaryLittleEndian(k, buf);
            state.k_per_step.push_back(k);
        }

        [[maybe_unused]] size_t num_entries = 0;
        for (size_t t = 0; t != num_steps; ++t)
        {
            size_t heap_size = 0;
            readVarUInt(heap_size, buf);
            if (heap_size > state.k_per_step[t])
                throw Exception(ErrorCodes::INCORRECT_DATA,
                                "Cannot deserialize state of aggregate function {}: {} entries at time step {} exceed k = {}",
                                getName(), heap_size, t, state.k_per_step[t]);

            state.heaps.emplace_back();
            Heap & heap = state.heaps.back();

            /// Entries are written in the order of the underlying array, so reading them back preserves the heap layout.
            for (size_t i = 0; i != heap_size; ++i)
            {
                Entry entry;
                readBinaryLittleEndian(entry.rank, buf);
                if constexpr (is_generic_key)
                    readVarUInt(entry.key, buf);
                else
                    readBinaryLittleEndian(entry.key, buf);
                if constexpr (writesSamplingKey())
                    readBinaryLittleEndian(entry.sampling_key, buf);
                heap.push_back(std::move(entry));
            }
            num_entries += heap_size;
        }

        /// Each written key is referenced by at least one entry, so the number of keys is bounded by the entries already read
        /// (this matters for keys which take no bytes, e.g. of type `Tuple()`, for which the input itself gives no bound).
        if constexpr (is_generic_key)
        {
            size_t num_keys = 0;
            readVarUInt(num_keys, buf);
            if (num_keys > num_entries)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                                "Cannot deserialize state of aggregate function {}: {} keys exceed the number of entries {}",
                                getName(), num_keys, num_entries);

            state.keys = key_type->createColumn();
            for (size_t i = 0; i != num_keys; ++i)
                key_serialization->deserializeBinary(*state.keys, buf, FormatSettings{});

            for (const Heap & heap : state.heaps)
                for (const Entry & entry : heap)
                    if (entry.key >= num_keys)
                        throw Exception(ErrorCodes::INCORRECT_DATA,
                                        "Cannot deserialize state of aggregate function {}: key index {} is out of range ({} keys)",
                                        getName(), entry.key, num_keys);
        }

        state.initialized = true;
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const auto & state = this->data(place);

        auto & result_column = assert_cast<ColumnArray &>(to);
        auto & result_tuple = assert_cast<ColumnTuple &>(result_column.getData());
        IColumn & key_column = result_tuple.getColumn(0);
        auto & mask_column = assert_cast<ColumnArray &>(result_tuple.getColumn(1));
        auto & mask_offsets = mask_column.getOffsets();
        auto & mask_data = assert_cast<ColumnUInt8 &>(mask_column.getData()).getData();

        const size_t num_steps = state.heaps.size();

        /// Invert the per-step heaps into (key, step) pairs sorted by key, i.e. one run of pairs per selected series.
        VectorWithMemoryTracking<std::pair<UInt64, UInt64>> selected;
        size_t num_selected = 0;
        for (const Heap & heap : state.heaps)
            num_selected += heap.size();
        selected.reserve(num_selected);
        for (size_t t = 0; t != num_steps; ++t)
            for (const Entry & entry : state.heaps[t])
                selected.emplace_back(entry.key, t);
        const IColumn * keys = state.keys.get();
        ::sort(selected.begin(), selected.end(), [keys](const auto & a, const auto & b)
        {
            return keyLess(a.first, b.first, keys) || (!keyLess(b.first, a.first, keys) && a.second < b.second);
        });

        for (size_t i = 0; i != selected.size();)
        {
            const UInt64 key = selected[i].first;
            if constexpr (is_generic_key)
                key_column.insertFrom(*keys, key);
            else
                assert_cast<ColumnUInt64 &>(key_column).insertValue(key);

            const size_t mask_begin = mask_data.size();
            mask_data.resize_fill(mask_begin + num_steps, 0);
            for (; i != selected.size() && !keyLess(key, selected[i].first, keys) && !keyLess(selected[i].first, key, keys); ++i)
                mask_data[mask_begin + selected[i].second] = 1;
            mask_offsets.push_back(mask_data.size());
        }

        result_column.getOffsets().push_back(key_column.size());
    }

private:
    /// Returns whether candidate `a` should be kept rather than candidate `b`, a strict total order (the ranking rules are documented in the .cpp file).
    static bool isBetter(const Entry & a, const Entry & b, const IColumn * keys)
    {
        if constexpr (kind == TimeSeriesTopKMasksKind::LimitK)
        {
            if (a.rank != b.rank)
                return a.rank < b.rank;
        }
        else
        {
            const bool a_nan = std::isnan(a.rank);
            const bool b_nan = std::isnan(b.rank);
            if (a_nan || b_nan)
            {
                /// Any non-NaN value beats NaN, both for `topk` and for `bottomk` (this matches how `arrayTopK` and `arrayBottomK` order NaNs).
                if (a_nan != b_nan)
                    return b_nan;
            }
            else if (a.rank != b.rank)
            {
                return (kind == TimeSeriesTopKMasksKind::TopK) ? (a.rank > b.rank) : (a.rank < b.rank);
            }
        }
        /// A tie is broken by the sampling key, a hash of the series' tags, so the winner does not depend
        /// on the order the rows were read in; a UInt64 `key` is the group number, which is assigned in that order.
        if constexpr (store_sampling_key)
        {
            if (a.sampling_key != b.sampling_key)
                return a.sampling_key < b.sampling_key;
        }
        return keyLess(a.key, b.key, keys);
    }

    /// Keys are ordered numerically if they are UInt64 and by `IColumn::compareAt` otherwise (`a` and `b` are row indices in `keys` then).
    static bool keyLess(UInt64 a, UInt64 b, [[maybe_unused]] const IColumn * keys)
    {
        if constexpr (is_generic_key)
            return keys->compareAt(a, b, *keys, /* nan_direction_hint= */ 1) < 0;
        else
            return a < b;
    }

    /// Keeps `heap` holding the (at most k) best entries seen so far, with the worst kept entry at the front (`isBetter` is the "less" comparator of the heap).
    /// Returns whether the entry was kept.
    static bool insertToHeap(Heap & heap, UInt64 k, const Entry & entry, const IColumn * keys)
    {
        auto better = [keys](const Entry & a, const Entry & b) { return isBetter(a, b, keys); };
        if (heap.size() < k)
        {
            heap.push_back(entry);
            std::push_heap(heap.begin(), heap.end(), better);
            return true;
        }
        if (k && better(entry, heap.front()))
        {
            std::pop_heap(heap.begin(), heap.end(), better);
            heap.back() = entry;
            std::push_heap(heap.begin(), heap.end(), better);
            return true;
        }
        return false;
    }

    /// Returns the row indices in `keys` of the keys referenced by the entries of `heaps`, each once, in the order of their first reference.
    /// `positions` is set to map a row index in `keys` to the position of that key in the returned list (or `NOT_MAPPED`).
    static VectorWithMemoryTracking<UInt64> collectUsedKeys(
        const IColumn & keys,
        const VectorWithMemoryTracking<Heap> & heaps,
        VectorWithMemoryTracking<UInt64> & positions)
    {
        positions.assign(keys.size(), NOT_MAPPED);
        VectorWithMemoryTracking<UInt64> used_keys;
        for (const Heap & heap : heaps)
        {
            for (const Entry & entry : heap)
            {
                UInt64 & position = positions[entry.key];
                if (position == NOT_MAPPED)
                {
                    position = used_keys.size();
                    used_keys.push_back(entry.key);
                }
            }
        }
        return used_keys;
    }

    /// Removes the keys which are no longer referenced by any entry if `keys` has grown to more than twice the number of entries.
    static void compactKeysIfNeeded(Data & state, size_t num_entries)
    {
        if (state.keys->size() > 2 * num_entries)
            compactKeys(state);
    }

    static void compactKeys(Data & state)
    {
        VectorWithMemoryTracking<UInt64> positions;
        const auto used_keys = collectUsedKeys(*state.keys, state.heaps, positions);

        MutableColumnPtr new_keys = state.keys->cloneEmpty();
        for (UInt64 key : used_keys)
            new_keys->insertFrom(*state.keys, key);

        for (Heap & heap : state.heaps)
            for (Entry & entry : heap)
                entry.key = positions[entry.key];
        state.keys = std::move(new_keys);
    }

    /// Reads the value of `k` for time step `step` from the first argument at row `row_num`.
    UInt64 readK(const IColumn ** columns, size_t row_num, size_t step) const
    {
        if (!k_is_per_step)
            return columns[0]->getUInt(row_num);

        const auto & k_column = assert_cast<const ColumnArray &>(*columns[0]);
        const auto & k_offsets = k_column.getOffsets();
        return k_column.getData().getUInt(k_offsets[static_cast<ssize_t>(row_num) - 1] + step);
    }

    /// Returns the size of the `k` array at row `row_num` if `k` is given as an array, otherwise the fallback.
    size_t getKArraySize(const IColumn ** columns, size_t row_num, size_t fallback) const
    {
        if (!k_is_per_step)
            return fallback;
        const auto & k_offsets = assert_cast<const ColumnArray &>(*columns[0]).getOffsets();
        return k_offsets[row_num] - k_offsets[static_cast<ssize_t>(row_num) - 1];
    }

    /// Initializes the state from the first added row: the number of time steps and the per-step capacities.
    void initializeState(Data & state, size_t num_steps, const IColumn ** columns, size_t row_num) const
    {
        if (getKArraySize(columns, row_num, num_steps) != num_steps)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Aggregate function {} requires the `k` array to have the same size as the `values` array, got {} and {}",
                            getName(), getKArraySize(columns, row_num, num_steps), num_steps);

        state.k_per_step.resize(num_steps);
        for (size_t t = 0; t != num_steps; ++t)
            state.k_per_step[t] = readK(columns, row_num, t);

        state.heaps.resize(num_steps);
        if constexpr (is_generic_key)
            state.keys = key_type->createColumn();
        state.initialized = true;
    }

    /// Checks that the row being added agrees with the first added row on the number of time steps and on `k`.
    void checkStateMatchesRow(const Data & state, size_t num_steps, const IColumn ** columns, size_t row_num) const
    {
        if (state.heaps.size() != num_steps)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Aggregate function {} requires all `values` arrays to have the same size, got {} and {}",
                            getName(), num_steps, state.heaps.size());

        if (getKArraySize(columns, row_num, num_steps) != num_steps)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Aggregate function {} requires the `k` array to have the same size as the `values` array, got {} and {}",
                            getName(), getKArraySize(columns, row_num, num_steps), num_steps);

        const size_t num_k_to_check = k_is_per_step ? num_steps : (num_steps ? 1 : 0);
        for (size_t t = 0; t != num_k_to_check; ++t)
            if (state.k_per_step[t] != readK(columns, row_num, t))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Aggregate function {} requires the same `k` for all rows, got {} and {}",
                                getName(), readK(columns, row_num, t), state.k_per_step[t]);
    }

    /// Whether the first argument (`k`) is an array with one value per time step rather than a single value.
    const bool k_is_per_step;

    /// The type of the `key` argument.
    const DataTypePtr key_type;

    /// How keys of a type other than UInt64 are written to and read from serialized states.
    SerializationPtr key_serialization;

    /// Marks a key index which has no counterpart yet in another column of keys.
    static constexpr UInt64 NOT_MAPPED = std::numeric_limits<UInt64>::max();
};

}
