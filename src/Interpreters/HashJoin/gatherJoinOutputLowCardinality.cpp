#include <Interpreters/HashJoin/gatherJoinOutputLowCardinality.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnUnique.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/Exception.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <base/getL2CacheSize.h>
#include <base/unaligned.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <optional>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

UInt64 readLowCardinalityIndex(const char * data, size_t width)
{
    switch (width)
    {
        case sizeof(UInt8): return unalignedLoad<UInt8>(data);
        case sizeof(UInt16): return unalignedLoad<UInt16>(data);
        case sizeof(UInt32): return unalignedLoad<UInt32>(data);
        default: return unalignedLoad<UInt64>(data);
    }
}

/// Calls `f` with a null pointer to the index type of `width` bytes.
template <typename F>
void withLowCardinalityIndexType(size_t width, F && f)
{
    switch (width)
    {
        case sizeof(UInt8): f(static_cast<UInt8 *>(nullptr)); break;
        case sizeof(UInt16): f(static_cast<UInt16 *>(nullptr)); break;
        case sizeof(UInt32): f(static_cast<UInt32 *>(nullptr)); break;
        default: f(static_cast<UInt64 *>(nullptr)); break;
    }
}

/// The distance in rows between two stages of `gatherLowCardinalityPipeline`.
constexpr size_t lc_stage_distance = 16;

/// The unit of work of the gather, in elements:
/// - The indexes are buffered as `UInt64` and inserted into `dst` this many at a time.
/// - Ranges shorter than this share a scope of up to this many elements. A longer range has a scope of its own.
/// - Deduplication is checked on windows of this many elements.
constexpr size_t lc_batch_elements = 8192;

/// Deduplication is disabled when more than this share of the elements of a window are unique.
constexpr double lc_unique_ratio_threshold_for_disabling_string = 0.75;
constexpr double lc_unique_ratio_threshold_for_disabling_fixed = 0.5;
constexpr UInt64 lc_elements_to_skip_before_reenabling = 8 * lc_batch_elements;

/// What the stages know about one row.
struct LowCardinalityRowState
{
    UInt32 block_no; /// `GatherRange::default_rows` for an unmatched row
    bool needs_insert; /// The last stage has to insert the value
    bool repeat; /// The row has the source index of the row before it
    UInt64 row;
    UInt64 source_index; /// The index in the dictionary of the stored block
    const char * value;
    size_t size;
    UInt64 hash;
};

struct LowCardinalityWordSource
{
    const UInt64 * word;

    ALWAYS_INLINE void next(LowCardinalityRowState & state)
    {
        const UInt64 current = *word;
        ++word;
        state.block_no = current ? refWordBlockNo(current) : GatherRange::default_rows;
        state.row = refWordRowNo(current);
    }
};

/// Gives the elements of the ranges one after another, from element `offset` of the first range.
struct LowCardinalityRangeSource
{
    const GatherRange * range = nullptr;
    UInt64 offset = 0;

    void advance(UInt64 elements)
    {
        offset += elements;
        if (offset == range->length)
        {
            ++range;
            offset = 0;
        }
    }

    ALWAYS_INLINE void next(LowCardinalityRowState & state)
    {
        state.block_no = range->block_no;
        state.row = range->begin + offset;
        advance(1);
    }
};

/// An index in the dictionary of a stored block.
struct LowCardinalitySourceIndex
{
    UInt64 index;
    UInt32 block_no;
};

struct LowCardinalityIndexListSource
{
    const LowCardinalitySourceIndex * current;

    ALWAYS_INLINE void next(LowCardinalityRowState & state)
    {
        state.block_no = current->block_no;
        state.source_index = current->index;
        ++current;
    }
};

/// Writes the output index of `count` rows of `source` to `out`, inserting the values into `dictionary`,
/// which no source shares. The rows go through stages, each `lc_stage_distance` rows behind the one before:
/// a stage reads what the stage before prefetched, and prefetches what the next stage reads.
/// With `source_indexes_known`, the source gives source indexes instead of rows, and stage 0 has no read.
/// With `dictionary_prefetch`, stages 3 and 4 prefetch the reverse index cell of the value and its row before the insert.
/// With `force_source_prefetch`, stages 1 and 2 prefetch the value, for source indexes whose values are in random places.
/// With `source_indexes_known` and without `dictionary_prefetch` or `force_source_prefetch`, nothing is prefetched and all
/// stages run on the same row.
template <bool source_indexes_known, bool dictionary_prefetch, bool force_source_prefetch, typename Column, typename Source>
void gatherLowCardinalityPipeline(ColumnUnique<Column> & dictionary, const GatherNode & node, Source & source, UInt64 * out, size_t count)
{
    constexpr bool string_values = std::is_same_v<Column, ColumnString>;
    const void * const * indexes_by_block = node.data_by_block.data();
    const UInt8 * index_width_by_block = node.index_width_by_block.data();
    const GatherNode & values = node.children[0];
    const void * const * values_by_block = values.data_by_block.data();
    const void * const * chars_by_block = values.aux_by_block.data();
    const size_t stride = values.stride;

    /// The reverse index holds neither NULL nor the default value, so their indexes map directly.
    const UInt64 unmatched_index = dictionary.getDefaultValueIndex();
    const UInt64 default_index = dictionary.getNestedTypeDefaultValueIndex();
    const UInt64 null_index = dictionary.nestedColumnIsNullable() ? dictionary.getNullValueIndex() : default_index;
    const UInt64 num_special_indexes = node.nullable_dictionary ? 2 : 1;
    const UInt64 special_index[2] = {node.nullable_dictionary ? null_index : default_index, default_index};

    constexpr bool source_prefetch = force_source_prefetch || !source_indexes_known || dictionary_prefetch;
    constexpr size_t stage_distance = source_prefetch ? lc_stage_distance : 0;
    constexpr size_t last_stage = dictionary_prefetch ? 5 : 3;
    constexpr size_t last_stage_lag = last_stage * stage_distance;
    constexpr size_t num_states = std::bit_ceil(last_stage_lag + 1);
    std::array<LowCardinalityRowState, num_states> states; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - stage 0 writes a state before the later stages read it

    /// A row with the source index of the row before it takes its output index.
    UInt32 previous_block_no = GatherRange::default_rows;
    UInt64 previous_source_index = 0;

    /// Stage 0: takes the next row of the source and prefetches its index.
    auto read_source = [&](LowCardinalityRowState & state, size_t)
    {
        source.next(state);
        if constexpr (!source_indexes_known)
        {
            if (state.block_no != GatherRange::default_rows)
                __builtin_prefetch(
                    static_cast<const char *>(indexes_by_block[state.block_no]) + state.row * index_width_by_block[state.block_no]);
        }
    };

    /// Stage 1: reads the source index, and prefetches the value, or the offsets of a string.
    auto read_source_index = [&](LowCardinalityRowState & state, size_t row)
    {
        state.needs_insert = false;
        state.repeat = false;
        if (state.block_no == GatherRange::default_rows)
        {
            out[row] = unmatched_index;
            previous_block_no = GatherRange::default_rows;
            return;
        }

        const size_t width = index_width_by_block[state.block_no];
        const UInt64 source_index = source_indexes_known
            ? state.source_index
            : readLowCardinalityIndex(static_cast<const char *>(indexes_by_block[state.block_no]) + state.row * width, width);
        const bool repeat = !source_indexes_known && state.block_no == previous_block_no && source_index == previous_source_index;
        previous_block_no = state.block_no;
        previous_source_index = source_index;
        if (source_index < num_special_indexes)
            out[row] = special_index[source_index];
        else if (repeat)
            state.repeat = true;
        else
        {
            state.needs_insert = true;
            state.source_index = source_index;
            if constexpr (string_values)
            {
                if constexpr (source_prefetch)
                {
                    const UInt64 * offsets = static_cast<const UInt64 *>(values_by_block[state.block_no]) + source_index;
                    __builtin_prefetch(offsets - 1);
                    __builtin_prefetch(offsets);
                }
            }
            else
            {
                state.value = static_cast<const char *>(values_by_block[state.block_no]) + source_index * stride;
                state.size = stride;
                if constexpr (source_prefetch)
                    __builtin_prefetch(state.value);
            }
        }
    };

    /// Stage 2, strings only: reads the offsets and prefetches the chars.
    auto read_string = [&](LowCardinalityRowState & state, size_t)
    {
        if (!state.needs_insert)
            return;
        const UInt64 * offsets = static_cast<const UInt64 *>(values_by_block[state.block_no]);
        const UInt64 from = offsets[static_cast<ssize_t>(state.source_index) - 1];
        state.value = static_cast<const char *>(chars_by_block[state.block_no]) + from;
        state.size = offsets[state.source_index] - from;
        if constexpr (source_prefetch)
            __builtin_prefetch(state.value);
    };

    /// Stage 3: hashes the value and prefetches its cell of the reverse index.
    auto hash_value = [&](LowCardinalityRowState & state, size_t)
    {
        if (!state.needs_insert)
            return;
        state.value = dictionary.valueForInsert(state.value, state.size).data();
        state.hash = dictionary.hashForInsert(state.value, state.size);
        dictionary.prefetchInsertCell(state.hash);
    };

    /// Stage 4: prefetches the saved hash and the value of the row in that cell.
    auto prefetch_cell_value = [&](const LowCardinalityRowState & state, size_t)
    {
        if (state.needs_insert)
            dictionary.prefetchInsertCellValue(state.hash);
    };

    /// Last stage: inserts the value, in row order.
    auto insert_value = [&](LowCardinalityRowState & state, size_t row)
    {
        if (state.needs_insert)
        {
            if constexpr (dictionary_prefetch)
                out[row] = dictionary.uniqueInsertDataWithHash(state.value, state.size, state.hash);
            else
            {
                state.value = dictionary.valueForInsert(state.value, state.size).data();
                out[row] = dictionary.uniqueInsertDataWithHash(state.value, state.size, dictionary.hashForInsert(state.value, state.size));
            }
        }
        else if (state.repeat)
            out[row] = out[row - 1];
    };

    for (size_t step = 0; step < count + last_stage_lag; ++step)
    {
        /// Stage `stage` works on row `step - stage * stage_distance`, if that row exists.
        auto run_stage = [&](size_t stage, auto && body)
        {
            if (step < stage * stage_distance)
                return;
            const size_t row = step - stage * stage_distance;
            if (row < count)
                body(states[row % num_states], row);
        };
        run_stage(0, read_source);
        run_stage(1, read_source_index);
        if constexpr (string_values)
            run_stage(2, read_string);
        if constexpr (dictionary_prefetch)
        {
            run_stage(3, hash_value);
            run_stage(4, prefetch_cell_value);
        }
        run_stage(last_stage, insert_value);
    }
}

template <bool source_indexes_known, bool force_source_prefetch, typename Column, typename Source>
void gatherLowCardinalityValues(ColumnUnique<Column> & dictionary, const GatherNode & node, Source & source, UInt64 * out, size_t count)
{
    /// The dictionary prefetch pays off once the output dictionary takes more than half of L2.
    if (dictionary.allocatedBytes() > getL2CacheSize() / 2)
        gatherLowCardinalityPipeline<source_indexes_known, true, force_source_prefetch>(dictionary, node, source, out, count);
    else
        gatherLowCardinalityPipeline<source_indexes_known, false, force_source_prefetch>(dictionary, node, source, out, count);
}

template <typename Source>
void gatherLowCardinalityRowByRow(ColumnLowCardinality & dst, const GatherNode & node, Source & source, size_t count)
{
    if (!count)
        return;

    auto output_indexes = ColumnUInt64::create();
    IColumnUnique & dictionary = dst.getDictionary();
    /// The inserts go to the concrete `ColumnUnique`, so that they are not virtual calls.
    DataTypeLowCardinality::callOnDictionaryColumnType(
        dictionary.getNestedNotNullableColumn()->getDataType(),
        [&]<typename Column>(Column *)
        {
            auto & typed_dictionary = assert_cast<ColumnUnique<Column> &>(dictionary);
            for (size_t done = 0; done < count;)
            {
                const size_t rows = std::min(count - done, lc_batch_elements);
                output_indexes->getData().resize(rows);
                gatherLowCardinalityValues<false, false>(typed_dictionary, node, source, output_indexes->getData().data(), rows);
                dst.insertIndexes(*output_indexes, typed_dictionary.size() - 1);
                done += rows;
            }
        });
}

/// Gathers elements into `dst` with one insert per distinct source index:
/// - Pass 1 gives each element the compact index of its source index: the source indexes are numbered in order of first appearance.
/// - A dense array holds the compact indexes of small source indexes of one dictionary, a map the others.
/// - Pass 2 inserts the value of each new compact index.
/// - Pass 3 replaces the compact indexes with output indexes.
class GatherLowCardinalityWithCompactIndexes
{
public:
    GatherLowCardinalityWithCompactIndexes(ColumnLowCardinality & dst_, const GatherNode & node_)
        : dst(dst_)
        , dictionary(dst_.getDictionary())
        , node(node_)
        , num_special_indexes(node_.nullable_dictionary ? 2 : 1)
    {
        const UInt64 default_index = dictionary.getNestedTypeDefaultValueIndex();
        const UInt64 null_index = dictionary.nestedColumnIsNullable() ? dictionary.getNullValueIndex() : default_index;
        compact_to_output_index.push_back(node.nullable_dictionary ? null_index : default_index);
        compact_to_output_index.push_back(default_index);
        compact_to_output_index.push_back(dictionary.getDefaultValueIndex());
    }

    /// `max_keys` bounds the distinct source indexes of the new scope. `dictionary_size` is 0 when the scope can span dictionaries.
    void startScope(size_t max_keys, size_t dictionary_size)
    {
        flush();
        compact_to_output_index.resize(fixed_compact_indexes);

        key_with_dictionary_id = !dictionary_size;
        map_keys = dictionary_size ? std::min(max_keys, dictionary_size) : max_keys;

        clearDenseCompactIndexes();
        /// An array holds the compact indexes while the source indexes are at most the number of elements.
        dense_limit = max_keys + 1;
        dense_dictionary_id.reset();
    }

    /// Adds `count` rows of any stored blocks from `source`. The scope must span dictionaries, and the elements of the
    /// buffer and the rows must fit in `lc_batch_elements`. Returns the number of new compact indexes.
    template <typename Source>
    size_t addRows(Source & source, size_t count)
    {
        const size_t compact_indexes_before = numCompactIndexes();
        const size_t offset = compact_indexes.size();
        compact_indexes.resize(offset + count);
        source_indexes_to_insert.reserve(source_indexes_to_insert.size() + count);
        UInt64 * out = compact_indexes.data() + offset;

        auto index_address = [&](const LowCardinalityRowState & row)
        {
            return static_cast<const char *>(node.data_by_block[row.block_no]) + row.row * node.index_width_by_block[row.block_no];
        };

        Source current = source;
        /// The index of the row `lc_stage_distance` rows ahead is prefetched.
        Source ahead = source;
        LowCardinalityRowState ahead_state{};
        for (size_t i = 0; i < std::min(count, lc_stage_distance); ++i)
            ahead.next(ahead_state);

        LowCardinalityRowState state{};
        for (size_t i = 0; i < count; ++i)
        {
            if (i + lc_stage_distance < count)
            {
                ahead.next(ahead_state);
                if (ahead_state.block_no != GatherRange::default_rows)
                    __builtin_prefetch(index_address(ahead_state));
            }
            current.next(state);
            if (state.block_no == GatherRange::default_rows)
            {
                out[i] = unmatched_compact_index;
                continue;
            }
            const UInt64 source_index = readLowCardinalityIndex(index_address(state), node.index_width_by_block[state.block_no]);
            if (source_index < num_special_indexes)
            {
                out[i] = source_index;
                continue;
            }
            /// The map serves all rows after a row the array cannot serve.
            const UInt32 dictionary_id = node.dictionary_id_by_block[state.block_no];
            if (isDenseDictionary(dictionary_id) && source_index < dense_limit)
            {
                if (source_index >= source_to_compact_index.size()) [[unlikely]]
                    growDenseCompactIndexes(source_index);
                out[i] = emplaceDense(state.block_no, source_index);
                continue;
            }
            if (dense_limit)
                convertToMap();
            out[i] = emplaceMap(static_cast<UInt64>(dictionary_id) << 32 | source_index, state.block_no, source_index);
        }
        source = current;
        prefetch_values = true;
        return numCompactIndexes() - compact_indexes_before;
    }

    /// Returns the number of new compact indexes.
    size_t addRange(const GatherRange & range)
    {
        const size_t compact_indexes_before = numCompactIndexes();
        compact_indexes.reserve(lc_batch_elements);
        const size_t width = node.index_width_by_block[range.block_no];
        const char * indexes = static_cast<const char *>(node.data_by_block[range.block_no]) + range.begin * width;
        for (size_t done = 0; done < range.length;)
        {
            const size_t offset = compact_indexes.size();
            const size_t rows = std::min<size_t>(range.length - done, lc_batch_elements - offset);
            compact_indexes.resize(offset + rows);
            const char * from = indexes + done * width;
            UInt64 * out = compact_indexes.data() + offset;
            switch (width)
            {
                case sizeof(UInt8): addIndexes(range.block_no, reinterpret_cast<const UInt8 *>(from), rows, out); break;
                case sizeof(UInt16): addIndexes(range.block_no, reinterpret_cast<const UInt16 *>(from), rows, out); break;
                case sizeof(UInt32): addIndexes(range.block_no, reinterpret_cast<const UInt32 *>(from), rows, out); break;
                default: addIndexes(range.block_no, reinterpret_cast<const UInt64 *>(from), rows, out); break;
            }
            done += rows;
            if (compact_indexes.size() == lc_batch_elements)
                flush();
        }
        return numCompactIndexes() - compact_indexes_before;
    }

    void flush()
    {
        if (compact_indexes.empty())
            return;

        /// Pass 2: inserts the values of the new compact indexes.
        if (!source_indexes_to_insert.empty())
        {
            const size_t first = compact_to_output_index.size();
            compact_to_output_index.resize(first + source_indexes_to_insert.size());
            UInt64 * out = compact_to_output_index.data() + first;
            DataTypeLowCardinality::callOnDictionaryColumnType(
                dictionary.getNestedNotNullableColumn()->getDataType(),
                [&]<typename Column>(Column *)
                {
                    LowCardinalityIndexListSource source{source_indexes_to_insert.data()};
                    auto & typed_dictionary = assert_cast<ColumnUnique<Column> &>(dictionary);
                    if (prefetch_values)
                        gatherLowCardinalityValues<true, true>(typed_dictionary, node, source, out, source_indexes_to_insert.size());
                    else
                        gatherLowCardinalityValues<true, false>(typed_dictionary, node, source, out, source_indexes_to_insert.size());
                });
            source_indexes_to_insert.clear();
        }

        /// Pass 3: writes the output index of each compact index to `dst`.
        const size_t count = compact_indexes.size();
        char * to_data = dst.insertIndexesUninitialized(count, dictionary.size() - 1).data();
        withLowCardinalityIndexType(
            dst.getSizeOfIndexType(),
            [&]<typename ToIndex>(ToIndex *)
            {
                const UInt64 * compact_indexes_data = compact_indexes.data();
                const UInt64 * table = compact_to_output_index.data();
                ToIndex * to = reinterpret_cast<ToIndex *>(to_data);
                for (size_t i = 0; i < count; ++i)
                    to[i] = static_cast<ToIndex>(table[compact_indexes_data[i]]);
            });
        compact_indexes.clear();
        prefetch_values = false;
    }

private:
    using Map = ClearableHashMap<UInt64, UInt64, HashCRC32<UInt64>>;
    /// The special source indexes, then the default value of `dst` for unmatched rows.
    static constexpr size_t fixed_compact_indexes = 3;
    static constexpr UInt64 unmatched_compact_index = 2;
    static constexpr UInt64 unseen = std::numeric_limits<UInt64>::max();

    [[nodiscard]] size_t numCompactIndexes() const { return compact_to_output_index.size() + source_indexes_to_insert.size(); }

    void clearDenseCompactIndexes()
    {
        for (const UInt64 source_index : dense_source_indexes)
            source_to_compact_index[source_index] = unseen;
        dense_source_indexes.clear();
    }

    /// The old map is replaced if it does not fit in cache and the new one might.
    [[nodiscard]] bool shouldReplaceMap(size_t keys) const
    {
        typename Map::grower_type new_grower;
        new_grower.set(keys);
        const size_t new_map_bytes = new_grower.bufSize() * sizeof(typename Map::cell_type);
        return map->getBufferSizeInBytes() > getL2CacheSize() / 2 && new_map_bytes <= getL2CacheSize() / 2;
    }

    /// The map takes the compact indexes of the array and the rest of the scope.
    void convertToMap()
    {
        const size_t reserved_keys = std::min<size_t>(map_keys, lc_batch_elements);
        if (!map || shouldReplaceMap(reserved_keys))
            map.emplace();
        else
            map->clear();
        map->reserve(reserved_keys);

        const UInt64 key_high = key_with_dictionary_id ? static_cast<UInt64>(*dense_dictionary_id) << 32 : 0;
        for (const UInt64 source_index : dense_source_indexes)
        {
            typename Map::LookupResult it = nullptr;
            bool inserted = false;
            map->emplace(key_high | source_index, it, inserted);
            it->getMapped() = source_to_compact_index[source_index];
            source_to_compact_index[source_index] = unseen;
        }
        dense_source_indexes.clear();
        dense_limit = 0;
    }

    void growDenseCompactIndexes(UInt64 source_index)
    {
        const size_t old_size = source_to_compact_index.size();
        const size_t new_size = std::min<size_t>(dense_limit, std::max<size_t>({source_index + 1, 2 * old_size, 256}));
        source_to_compact_index.resize(new_size);
        std::fill(source_to_compact_index.begin() + old_size, source_to_compact_index.end(), unseen);
        for (size_t special = old_size; special < std::min<size_t>(num_special_indexes, new_size); ++special)
            source_to_compact_index[special] = special;
    }

    ALWAYS_INLINE UInt64 newCompactIndex(UInt32 block_no, UInt64 source_index)
    {
        const UInt64 compact_index = numCompactIndexes();
        source_indexes_to_insert.push_back(LowCardinalitySourceIndex{source_index, block_no});
        return compact_index;
    }

    /// The array serves the dictionary of the first element of the scope.
    ALWAYS_INLINE bool isDenseDictionary(UInt32 dictionary_id)
    {
        if (!dense_limit)
            return false;
        if (!dense_dictionary_id)
            dense_dictionary_id = dictionary_id;
        return *dense_dictionary_id == dictionary_id;
    }

    ALWAYS_INLINE UInt64 emplaceDense(UInt32 block_no, UInt64 source_index)
    {
        UInt64 & compact_index = source_to_compact_index[source_index];
        if (compact_index == unseen) [[unlikely]]
        {
            compact_index = newCompactIndex(block_no, source_index);
            dense_source_indexes.push_back(source_index);
        }
        return compact_index;
    }

    ALWAYS_INLINE UInt64 emplaceMap(UInt64 key, UInt32 block_no, UInt64 source_index)
    {
        typename Map::LookupResult it = nullptr;
        bool inserted = false;
        map->emplace(key, it, inserted);
        if (inserted)
            it->getMapped() = newCompactIndex(block_no, source_index);
        return it->getMapped();
    }

    template <typename Index>
    void addIndexes(UInt32 block_no, const Index * indexes, size_t count, UInt64 * out)
    {
        source_indexes_to_insert.reserve(source_indexes_to_insert.size() + count);
        size_t i = 0;
        /// The array takes the elements up to the first source index not below `dense_limit`, the map the rest.
        if (isDenseDictionary(node.dictionary_id_by_block[block_no]))
        {
            size_t size = std::min<size_t>(source_to_compact_index.size(), dense_limit);
            for (; i < count; ++i)
            {
                const UInt64 source_index = indexes[i];
                if (source_index >= size) [[unlikely]]
                {
                    if (source_index >= dense_limit)
                        break;
                    growDenseCompactIndexes(source_index);
                    size = source_to_compact_index.size();
                }
                out[i] = emplaceDense(block_no, source_index);
            }
            if (i == count)
                return;
        }
        if (dense_limit)
            convertToMap();

        UInt64 key_high = 0;
        if (key_with_dictionary_id)
        {
            if constexpr (sizeof(Index) > sizeof(UInt32))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "LowCardinality indexes of 8 bytes cannot be keyed with their dictionary");
            key_high = static_cast<UInt64>(node.dictionary_id_by_block[block_no]) << 32;
        }
        for (; i < count; ++i)
        {
            const UInt64 source_index = indexes[i];
            if (source_index < num_special_indexes)
            {
                out[i] = source_index;
                continue;
            }
            out[i] = emplaceMap(key_high | source_index, block_no, source_index);
        }
    }

    ColumnLowCardinality & dst;
    IColumnUnique & dictionary;
    const GatherNode & node;
    /// NULL and default with a nullable dictionary, otherwise default.
    const UInt64 num_special_indexes;
    /// The buffer holds rows, whose values are in random places, so the values are prefetched before the inserts into `dst`.
    bool prefetch_values = false;
    /// The compact indexes of the elements not inserted into `dst` yet.
    PaddedPODArray<UInt64> compact_indexes;
    /// The output index of each compact index whose value is inserted.
    PaddedPODArray<UInt64> compact_to_output_index;
    /// The source index of each compact index after `compact_to_output_index`, whose value is not inserted yet.
    PaddedPODArray<LowCardinalitySourceIndex> source_indexes_to_insert;
    std::optional<Map> map;
    /// A bound on the distinct keys of the scope, to size the map.
    size_t map_keys = 0;
    /// The keys hold the dictionary id in the upper 32 bits, because the scope can span dictionaries.
    bool key_with_dictionary_id = false;
    /// The compact index of each source index of one dictionary below `dense_limit`, or `unseen`; no array when it is 0.
    PaddedPODArray<UInt64> source_to_compact_index;
    /// The source indexes set in `source_to_compact_index` in this scope.
    PaddedPODArray<UInt64> dense_source_indexes;
    size_t dense_limit = 0;
    std::optional<UInt32> dense_dictionary_id;
};

/// An empty `dst` takes the dictionary of block `block_no` when that dictionary is shared already.
void adoptSharedLowCardinalityDictionary(ColumnLowCardinality & dst, const GatherNode & node, UInt32 block_no)
{
    if (!dst.empty() || !node.shared_dictionary_by_block[block_no])
        return;
    const auto & src_dictionary = *static_cast<const IColumnUnique *>(node.aux_by_block[block_no]);
    const IColumnUnique & dst_dictionary = std::as_const(dst).getDictionary();
    if (dst_dictionary.nestedColumnIsNullable() == src_dictionary.nestedColumnIsNullable() && dst_dictionary.structureEquals(src_dictionary))
        dst.setSharedDictionary(src_dictionary.getPtr());
}

/// While `dst` holds a stored block's dictionary, the rows from that dictionary copy only their index.
/// The first row of another dictionary makes `dst` compact its dictionary. Returns the number of rows copied.
size_t gatherLowCardinalitySharedPrefix(ColumnLowCardinality & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    if (!dst.isSharedDictionary())
        return 0;

    const IColumnUnique * shared = &std::as_const(dst).getDictionary();
    size_t rows = 0;
    while (rows < count && (!words[rows] || node.aux_by_block[refWordBlockNo(words[rows])] == shared))
        ++rows;

    const UInt64 unmatched_index = shared->getDefaultValueIndex();
    char * out = dst.insertIndexesUninitialized(rows, shared->size() - 1).data();
    withLowCardinalityIndexType(
        dst.getSizeOfIndexType(),
        [&]<typename ToIndex>(ToIndex *)
        {
            ToIndex * to = reinterpret_cast<ToIndex *>(out);
            for (size_t row = 0; row < rows; ++row)
            {
                const UInt64 word = words[row];
                if (!word)
                {
                    to[row] = static_cast<ToIndex>(unmatched_index);
                    continue;
                }
                const UInt32 block_no = refWordBlockNo(word);
                const size_t width = node.index_width_by_block[block_no];
                to[row] = static_cast<ToIndex>(
                    readLowCardinalityIndex(static_cast<const char *>(node.data_by_block[block_no]) + refWordRowNo(word) * width, width));
            }
        });

    if (rows < count)
        dst.compactDictionaryInplace();
    return rows;
}

[[nodiscard]] bool isLongRange(const GatherRange & range)
{
    return !range.isDefault() && range.length > ColumnLowCardinality::max_rows_to_translate_individually;
}

/// Gathers rows, short ranges and long ranges with deduplication: the value of each distinct source index is inserted once.
/// - A long range uses a source index table when the table is not longer than the range.
/// - Otherwise it uses a map (`GatherLowCardinalityWithCompactIndexes`).
/// - Rows and ranges are accumulated up to `lc_batch_elements` and deduplicated together.
/// - Deduplication is checked on windows of `lc_batch_elements` elements, one window for rows and one for long ranges,
///   because one kind can deduplicate well and the other not. After a window with too many unique elements, the
///   next `lc_elements_to_skip_before_reenabling` elements of its kind are gathered as rows, inserting their elements
///   one by one.
class LowCardinalityGather
{
public:
    LowCardinalityGather(ColumnLowCardinality & dst_, const GatherNode & node_)
        : dst(dst_)
        , node(node_)
        , compact_index_gather(dst_, node_)
        , narrow_indexes(std::ranges::all_of(node_.index_width_by_block, [](UInt8 width) { return width <= sizeof(UInt32); }))
        , unique_ratio_threshold_for_disabling(
              node_.children[0].kind == GatherNode::Kind::String ? lc_unique_ratio_threshold_for_disabling_string
                                                                 : lc_unique_ratio_threshold_for_disabling_fixed)
    {
    }

    void gatherRanges(const GatherRange * begin, const GatherRange * const end)
    {
        LowCardinalityRangeSource source{begin};
        while (source.range != end)
        {
            if (const UInt64 rows = takeRowsToSkip(source, end))
            {
                endScope();
                gatherLowCardinalityRowByRow(dst, node, source, rows);
            }
            if (source.range != end)
                gatherRangesWithDeduplication(source, end);
        }
        endScope();
    }

    void gatherRows(const UInt64 * words, size_t count)
    {
        LowCardinalityWordSource source{words};
        for (size_t done = 0; done < count;)
        {
            if (const UInt64 rows = takeRowsToSkip(count - done))
            {
                endScope();
                gatherLowCardinalityRowByRow(dst, node, source, rows);
                done += rows;
            }
            if (done < count)
                done += gatherRowsWithDeduplication(source, count - done);
        }
        endScope();
    }

private:
    struct DeduplicationWindow
    {
        UInt64 elements_checked = 0;
        UInt64 unique_elements = 0;
        /// The elements to gather as rows before deduplication is enabled again.
        UInt64 elements_to_skip = 0;
    };

    enum class OpenScope : uint8_t
    {
        None,
        Shared,
        Own,
    };

    /// Returns the number of elements from `source` to gather as rows, up to the first element to deduplicate.
    UInt64 takeRowsToSkip(LowCardinalityRangeSource source, const GatherRange * const end)
    {
        UInt64 rows = 0;
        while (source.range != end)
        {
            const GatherRange & range = *source.range;
            UInt64 elements = range.length - source.offset;
            if (!isLongRange(range))
                elements = takeRowsToSkip(elements);
            else if (usesSourceIndexTable(range, source.offset) || !range_window.elements_to_skip)
                elements = 0;
            else
            {
                /// A range shorter than `lc_batch_elements` is not cut, so it can take more than `elements_to_skip`.
                if (range.length >= lc_batch_elements)
                    elements = std::min(elements, range_window.elements_to_skip);
                range_window.elements_to_skip -= std::min(elements, range_window.elements_to_skip);
            }
            if (!elements)
                break;
            rows += elements;
            source.advance(elements);
            /// The rest of a cut range is deduplicated.
            if (source.offset)
                break;
        }
        return rows;
    }

    /// Returns how many of `count` rows to gather as rows: all of them with wide indexes, otherwise the rows to skip.
    UInt64 takeRowsToSkip(UInt64 count)
    {
        if (!narrow_indexes)
            return count;
        const UInt64 rows = std::min(count, row_window.elements_to_skip);
        row_window.elements_to_skip -= rows;
        return rows;
    }

    bool usesSourceIndexTable(const GatherRange & range, UInt64 offset)
    {
        table_size = 0;
        if (offset)
            return false;
        const size_t dictionary_size = static_cast<const IColumnUnique *>(node.aux_by_block[range.block_no])->size();
        /// The dictionary has at most as many entries as the range has elements.
        if (dictionary_size <= range.length)
            table_size = dictionary_size;
        else if (hasOwnScope(range))
        {
            /// The largest source index is at most the range length.
            const size_t width = node.index_width_by_block[range.block_no];
            const char * indexes = static_cast<const char *>(node.data_by_block[range.block_no]) + range.begin * width;
            UInt64 max_source_index = 0;
            withLowCardinalityIndexType(
                width,
                [&]<typename Index>(Index *)
                {
                    const Index * from = reinterpret_cast<const Index *>(indexes);
                    Index max = 0;
                    for (size_t i = 0; i < range.length; ++i)
                        max = std::max(max, from[i]);
                    max_source_index = max;
                });
            if (max_source_index <= range.length)
                table_size = std::max<size_t>(max_source_index + 1, node.nullable_dictionary ? 2 : 1);
        }
        return table_size;
    }

    /// Gathers short ranges together, up to the next long range.
    /// Gathers a long range whole with a table, otherwise up to `lc_batch_elements` elements of the rest of the range.
    void gatherRangesWithDeduplication(LowCardinalityRangeSource & source, const GatherRange * const end)
    {
        if (!isLongRange(*source.range))
        {
            UInt64 elements = 0;
            for (const GatherRange * range = source.range; range != end && !isLongRange(*range); ++range)
                elements += range->length;
            gatherRowsWithDeduplication(source, elements - source.offset);
            return;
        }

        const GatherRange & range = *source.range;
        /// The range has a source index table: it is gathered whole, outside any scope.
        if (table_size)
        {
            endScope();
            gatherRangeWithSourceIndexTable(range);
            source.advance(range.length);
            return;
        }

        /// A long range is gathered in slices of `lc_batch_elements`, so that deduplication can be disabled inside it.
        GatherRange range_slice = range;
        range_slice.begin += source.offset;
        range_slice.length = std::min<UInt64>(range.length - source.offset, lc_batch_elements);

        if (hasOwnScope(range))
        {
            const bool first_slice = !source.offset;
            const bool own_scope_open = open_scope == OpenScope::Own;
            if (first_slice || !own_scope_open)
            {
                const size_t dictionary_size = static_cast<const IColumnUnique *>(node.aux_by_block[range.block_no])->size();
                compact_index_gather.startScope(range.length - source.offset, dictionary_size);
                open_scope = OpenScope::Own;
            }
        }
        else
        {
            const bool fits_in_shared_scope
                = open_scope == OpenScope::Shared && scope_elements + range_slice.length <= lc_batch_elements;
            if (!fits_in_shared_scope)
            {
                compact_index_gather.startScope(lc_batch_elements, 0);
                open_scope = OpenScope::Shared;
                scope_elements = 0;
            }
            scope_elements += range_slice.length;
        }

        size_t unique_elements = compact_index_gather.addRange(range_slice);
        updateStats(range_window, range_slice.length, unique_elements);
        source.advance(range_slice.length);
    }

    /// Gathers `count` rows from `source` in shared scopes, or fewer when a window of rows disables deduplication.
    /// Returns the number of rows gathered.
    template <typename Source>
    size_t gatherRowsWithDeduplication(Source & source, size_t count)
    {
        size_t done = 0;
        while (done < count && deduplicatesRows())
        {
            if (open_scope != OpenScope::Shared || scope_elements == lc_batch_elements)
            {
                compact_index_gather.startScope(lc_batch_elements, 0);
                open_scope = OpenScope::Shared;
                scope_elements = 0;
            }
            const size_t rows = std::min(count - done, lc_batch_elements - scope_elements);
            const size_t unique_rows = compact_index_gather.addRows(source, rows);
            scope_elements += rows;
            updateStats(row_window, rows, unique_rows);
            done += rows;
        }
        return done;
    }

    void gatherRangeWithSourceIndexTable(const GatherRange & range)
    {
        const IColumnUnique & dictionary = std::as_const(dst).getDictionary();
        const UInt64 default_index = dictionary.getNestedTypeDefaultValueIndex();
        const UInt64 null_index = dictionary.nestedColumnIsNullable() ? dictionary.getNullValueIndex() : default_index;
        constexpr UInt64 unseen = std::numeric_limits<UInt64>::max();
        source_index_table.resize(table_size);
        std::fill(source_index_table.begin(), source_index_table.end(), unseen);
        source_index_table[0] = node.nullable_dictionary ? null_index : default_index;
        if (node.nullable_dictionary)
            source_index_table[1] = default_index;

        const size_t width = node.index_width_by_block[range.block_no];
        const char * indexes = static_cast<const char *>(node.data_by_block[range.block_no]) + range.begin * width;
        const size_t num_values = table_size - (node.nullable_dictionary ? 2 : 1);
        distinct_source_indexes.clear();

        /// Numbers the distinct source indexes in order of first occurrence.
        withLowCardinalityIndexType(
            width,
            [&]<typename FromIndex>(FromIndex *)
            {
                const FromIndex * from = reinterpret_cast<const FromIndex *>(indexes);
                UInt64 * table = source_index_table.data();
                for (size_t i = 0; i < range.length; ++i)
                {
                    const UInt64 source_index = from[i];
                    if (table[source_index] == unseen) [[unlikely]]
                    {
                        table[source_index] = distinct_source_indexes.size();
                        distinct_source_indexes.push_back(LowCardinalitySourceIndex{source_index, range.block_no});
                        if (distinct_source_indexes.size() == num_values)
                            break;
                    }
                }
            });

        /// insert values.
        if (!distinct_source_indexes.empty())
        {
            table_inserted.resize(distinct_source_indexes.size());
            UInt64 * out = table_inserted.data();
            DataTypeLowCardinality::callOnDictionaryColumnType(
                dictionary.getNestedNotNullableColumn()->getDataType(),
                [&]<typename Column>(Column *)
                {
                    LowCardinalityIndexListSource source{distinct_source_indexes.data()};
                    auto & typed_dictionary = assert_cast<ColumnUnique<Column> &>(dst.getDictionary());
                    gatherLowCardinalityValues<true, false>(typed_dictionary, node, source, out, distinct_source_indexes.size());
                });
            for (size_t i = 0; i < distinct_source_indexes.size(); ++i)
                source_index_table[distinct_source_indexes[i].index] = out[i];
        }

        /// Writes the output index of each element.
        char * to_data = dst.insertIndexesUninitialized(range.length, dictionary.size() - 1).data();
        withLowCardinalityIndexType(
            dst.getSizeOfIndexType(),
            [&]<typename ToIndex>(ToIndex *)
            {
                withLowCardinalityIndexType(
                    width,
                    [&]<typename FromIndex>(FromIndex *)
                    {
                        const FromIndex * from = reinterpret_cast<const FromIndex *>(indexes);
                        ToIndex * to = reinterpret_cast<ToIndex *>(to_data);
                        const UInt64 * table = source_index_table.data();
                        for (size_t i = 0; i < range.length; ++i)
                            to[i] = static_cast<ToIndex>(table[from[i]]);
                    });
            });
    }

    /// A range shares a scope when it is shorter than `lc_batch_elements`. A shared scope keys the source indexes with
    /// their dictionary in the upper 32 bits, so any wider index gives every range a scope of its own.
    [[nodiscard]] bool hasOwnScope(const GatherRange & range) const { return !narrow_indexes || range.length >= lc_batch_elements; }

    /// The keys of rows hold their dictionary in the upper 32 bits, so rows with wider indexes are never deduplicated.
    [[nodiscard]] bool deduplicatesRows() const { return narrow_indexes && !row_window.elements_to_skip; }

    /// A window ends after the slice that takes it to `lc_batch_elements` elements.
    void updateStats(DeduplicationWindow & window, UInt64 elements_checked, UInt64 unique_elements) const
    {
        window.elements_checked += elements_checked;
        window.unique_elements += unique_elements;
        if (window.elements_checked < lc_batch_elements)
            return;

        const double unique_elements_threshold = unique_ratio_threshold_for_disabling * static_cast<double>(window.elements_checked);
        if (static_cast<double>(window.unique_elements) > unique_elements_threshold)
            window.elements_to_skip = lc_elements_to_skip_before_reenabling;
        window.elements_checked = 0;
        window.unique_elements = 0;
    }

    void endScope()
    {
        compact_index_gather.flush();
        open_scope = OpenScope::None;
    }

    ColumnLowCardinality & dst;
    const GatherNode & node;
    GatherLowCardinalityWithCompactIndexes compact_index_gather;
    PaddedPODArray<UInt64> source_index_table;
    PaddedPODArray<LowCardinalitySourceIndex> distinct_source_indexes;
    PaddedPODArray<UInt64> table_inserted;
    const bool narrow_indexes;
    const double unique_ratio_threshold_for_disabling;
    /// The table size of the range of the last `usesSourceIndexTable` call, 0 without a table.
    size_t table_size = 0;
    OpenScope open_scope = OpenScope::None;
    /// The elements of the open shared scope.
    size_t scope_elements = 0;
    DeduplicationWindow row_window;
    DeduplicationWindow range_window;
};

}

/// While `dst` holds a stored block's dictionary, the ranges from that dictionary copy only their indexes.
void gatherLowCardinalityRanges(ColumnLowCardinality & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows)
{
    if (ranges.empty())
        return;
    dst.reserve(dst.size() + total_rows);

    const GatherRange * range = ranges.begin();
    const GatherRange * const ranges_end = ranges.end();

    if (!range->isDefault() && range->length > 1)
        adoptSharedLowCardinalityDictionary(dst, node, range->block_no);

    if (dst.isSharedDictionary())
    {
        const IColumnUnique * shared = &std::as_const(dst).getDictionary();
        const GatherRange * shared_end = range;
        size_t rows = 0;
        for (; shared_end != ranges_end && (shared_end->isDefault() || node.aux_by_block[shared_end->block_no] == shared); ++shared_end)
            rows += shared_end->length;

        const UInt64 unmatched_index = shared->getDefaultValueIndex();
        char * out = dst.insertIndexesUninitialized(rows, shared->size() - 1).data();
        withLowCardinalityIndexType(
            dst.getSizeOfIndexType(),
            [&]<typename ToIndex>(ToIndex *)
            {
                ToIndex * to = reinterpret_cast<ToIndex *>(out);
                for (; range != shared_end; ++range)
                {
                    if (range->isDefault())
                        std::fill_n(to, range->length, static_cast<ToIndex>(unmatched_index));
                    else
                    {
                        const size_t width = node.index_width_by_block[range->block_no];
                        const char * from = static_cast<const char *>(node.data_by_block[range->block_no]) + range->begin * width;
                        const size_t count = range->length;
                        withLowCardinalityIndexType(
                            width,
                            [&]<typename FromIndex>(FromIndex *)
                            {
                                const FromIndex * source = reinterpret_cast<const FromIndex *>(from);
                                for (size_t i = 0; i < count; ++i)
                                    to[i] = static_cast<ToIndex>(source[i]);
                            });
                    }
                    to += range->length;
                }
            });

        if (range == ranges_end)
            return;
        dst.compactDictionaryInplace();
    }

    LowCardinalityGather(dst, node).gatherRanges(range, ranges_end);
}

/// A run of more than `max_rows_to_translate_individually` consecutive rows of a block goes as a range.
/// The other rows go one by one, at most `lc_batch_elements` at a time.
void gatherLowCardinalityRows(ColumnLowCardinality & dst, const GatherNode & node, const UInt64 * words, size_t count)
{
    dst.reserve(dst.size() + count);
    if (count > 1 && words[0] && words[1] == words[0] + 1)
        adoptSharedLowCardinalityDictionary(dst, node, refWordBlockNo(words[0]));
    const size_t first = gatherLowCardinalitySharedPrefix(dst, node, words, count);

    std::optional<LowCardinalityGather> lc_gather;
    /// Adjacent long runs go in one call.
    GatherRanges runs;
    size_t rows_begin = first;
    /// Gathers the pending long runs, then the rows after them up to `end`.
    auto gather_until = [&](size_t end)
    {
        if (runs.empty() && end == rows_begin)
            return;
        if (!lc_gather)
            lc_gather.emplace(dst, node);
        if (!runs.empty())
        {
            lc_gather->gatherRanges(runs.begin(), runs.end());
            runs.clear();
        }
        if (end > rows_begin)
            lc_gather->gatherRows(words + rows_begin, end - rows_begin);
        rows_begin = end;
    };

    /// `run_begin` is where the current run of consecutive rows starts. An unmatched row (word 0) is a run
    /// of its own, because no row has word 1.
    size_t run_begin = first;
    for (size_t i = first + 1; i <= count; ++i)
    {
        if (i < count && words[i] == words[i - 1] + 1)
            continue;
        if (i - run_begin > ColumnLowCardinality::max_rows_to_translate_individually)
        {
            if (run_begin > rows_begin)
                gather_until(run_begin);
            runs.push_back(GatherRange{.block_no = refWordBlockNo(words[run_begin]), .begin = refWordRowNo(words[run_begin]), .length = i - run_begin});
            rows_begin = i;
        }
        else if (i - rows_begin >= lc_batch_elements)
            gather_until(i);
        run_begin = i;
    }
    gather_until(count);
}

}
