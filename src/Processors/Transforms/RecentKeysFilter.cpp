#include <Processors/Transforms/RecentKeysFilter.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AggregationCommon.h>
#include <base/defines.h>
#include <Common/Arena.h>
#include <Common/ColumnsHashing.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>

namespace ProfileEvents
{
    extern const Event RecentKeysFilterDroppedRows;
}

namespace DB
{

namespace
{

/// The size of the value of a fixed-size key that `HashMethodKeysFixed` packs, or 0 for a type whose values
/// are serialized instead. The caller passes the type inside `Nullable`.
size_t fixedKeySize(const IDataType & type)
{
    if (type.lowCardinality() || !type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return 0;

    const size_t size = type.getSizeOfValueInMemory();
    return size == 1 || size == 2 || size == 4 || size == 8 || size == 16 ? size : 0;
}

/// Decides for every row whether it passes, with `passes(row)`, and writes the answer to `keep`. The rows go
/// in chunks of `RecentKeysFilterGate::CHUNK_ROWS`, after each of which `gate` takes the chunk's lookups.
/// When the filter pauses, the rest of the rows pass without a lookup. Returns the number of dropped rows.
template <typename Passes>
size_t filterInChunks(size_t num_rows, UInt8 * keep, RecentKeysFilterGate & gate, Passes && passes)
{
    size_t dropped = 0;
    for (size_t begin = 0; begin < num_rows; begin += RecentKeysFilterGate::CHUNK_ROWS)
    {
        const size_t end = std::min(num_rows, begin + RecentKeysFilterGate::CHUNK_ROWS);
        size_t chunk_dropped = 0;
        for (size_t row = begin; row < end; ++row)
        {
            const bool row_passes = passes(row);
            keep[row] = row_passes;
            chunk_dropped += !row_passes;
        }
        dropped += chunk_dropped;
        if (!gate.addLookups({.lookups = end - begin, .drops = chunk_dropped}))
        {
            std::fill(keep + end, keep + num_rows, UInt8{1});
            break;
        }
    }
    return dropped;
}

/// Expands a constant column and the special representations (sparse, replicated), so that every row holds
/// its value in place.
ColumnPtr materialize(const ColumnPtr & column)
{
    return removeSpecialRepresentations(column->convertToFullColumnIfConst());
}

}

size_t RecentKeysFilter::numSets(const Window & window)
{
    if (window.order.empty() || window.rows == 1)
        return MAX_SETS;

    /// Every set holds two heaps of `rows` values. Example: a window of 10 rows takes 224 bytes per set, so
    /// 1 MiB fits 4681 sets, and the filter uses 4096 of them.
    if (window.rows > MAX_BYTES / (2 * sizeof(UInt64)))
        return 0;
    const size_t set_bytes = sizeof(EntrySet) + 2 * window.rows * sizeof(UInt64);
    return std::bit_floor(std::min(MAX_SETS, MAX_BYTES / set_bytes));
}

size_t RecentKeysFilter::fillLookups(size_t num_entries, UInt64 window_rows)
{
    return window_rows >= MAX_FILL_LOOKUPS / num_entries ? MAX_FILL_LOOKUPS : num_entries * window_rows;
}

RecentKeysFilter::KeyLayout RecentKeysFilter::chooseLayout(const Block & header, const ColumnNumbers & key_columns)
{
    if (key_columns.size() == 1 && isString(removeLowCardinality(header.getByPosition(key_columns.front()).type)))
        return {.kind = KeyLayout::Kind::String};

    KeyLayout fixed;
    size_t values_size = 0;
    for (const auto position : key_columns)
    {
        const auto & type = header.getByPosition(position).type;
        const size_t size = fixedKeySize(*removeNullable(type));
        if (!size)
            return {.kind = KeyLayout::Kind::Serialized};
        fixed.sizes.push_back(size);
        fixed.nullable |= type->isNullable();
        values_size += size;
    }

    /// With `Nullable` keys, the packed key starts with a bitmap of a bit for every key. Every key takes a
    /// byte at least, so the bitmap of a key that fits has a bit for every key.
    const auto fits = [&]<typename Key>(Key) { return values_size + (fixed.nullable ? getBitmapSize<Key>() : 0) <= sizeof(Key); };
    if (fits(UInt64{}))
        fixed.kind = KeyLayout::Kind::Fixed64;
    else if (fits(UInt128{}))
        fixed.kind = KeyLayout::Kind::Fixed128;
    else
        return {.kind = KeyLayout::Kind::Serialized};
    return fixed;
}

bool RecentKeysFilter::supports(const Block & header, const ColumnNumbers & key_columns, const Window & window)
{
    if (key_columns.empty() || window.rows == 0 || numSets(window) < MIN_SETS)
        return false;

    const auto & order = window.order;
    return order.empty() || OrderValueMapping::tryCreate(*header.getByName(order.front().column_name).type, order.front()).has_value();
}

RecentKeysFilter::RecentKeysFilter(const Block & header, ColumnNumbers key_columns_, const Window & window)
    : key_columns(std::move(key_columns_))
    , layout(chooseLayout(header, key_columns))
    , window_rows(window.rows)
    , max_sets(numSets(window))
{
    chassert(supports(header, key_columns, window));
    if (!window.order.empty())
    {
        const auto & sort_column = window.order.front();
        order_column = header.getPositionByName(sort_column.column_name);
        order_mapping = OrderValueMapping::tryCreate(*header.getByPosition(order_column).type, sort_column);
        order_ties_can_pass = window.order.size() > 1 || order_mapping->isLossy();
    }
}

void RecentKeysFilter::allocate(size_t num_sets_)
{
    num_sets = num_sets_;
    set_mask = num_sets - 1;
    watch_mask = std::min(WATCH_STRIDE, num_sets / MIN_WATCHED_SETS) - 1;
    sets.assign(num_sets, EntrySet{});
    if (order_mapping && window_rows > 1)
    {
        order_heaps.assign(2 * num_sets * window_rows, 0);
        /// The second entry of every set starts with the second heap of the set.
        for (auto & set : sets)
            set.entries[1].heap_slot = 1;
    }
    key_bytes.clear();
    live_key_bytes = 0;
    gate.emplace(fillLookups(2 * num_sets, window_rows));
}

Columns RecentKeysFilter::prepareRows(const Columns & columns, size_t first_row, size_t num_rows, ColumnRawPtrs & keys)
{
    const size_t rows = num_rows - first_row;
    const auto rows_of = [&](const ColumnPtr & column)
    {
        return materialize(first_row ? column->cut(first_row, rows) : column);
    };

    Columns holders;
    holders.reserve(key_columns.size());
    keys.clear();
    keys.reserve(key_columns.size());
    for (const auto position : key_columns)
    {
        holders.push_back(rows_of(columns[position]));
        keys.push_back(holders.back().get());
    }
    if (order_mapping)
    {
        order_values.resize(rows);
        order_mapping->map(*rows_of(columns[order_column]), rows, order_values.data());
    }
    return holders;
}

size_t RecentKeysFilter::filter(const Columns & columns, size_t num_rows, HashRows hash_rows, IColumn::Filter & keep)
{
    if (num_rows == 0)
        return 0;

    /// The entries cannot hold more keys than the rows that the filter has received, so a stream with few rows
    /// keeps a small table: 1000 rows take 512 sets instead of 8192.
    input_rows += num_rows;
    if (const size_t sets_for_rows = std::clamp(std::bit_ceil(input_rows) / 2, MIN_SETS, max_sets); sets_for_rows > num_sets)
        allocate(sets_for_rows);

    size_t dropped = 0;
    if (gate->startBlock(num_rows))
    {
        ColumnRawPtrs keys;
        const Columns key_holders = prepareRows(columns, 0, num_rows, keys);
        const UInt32 * hashes = hash_rows(0);
        keep.resize(num_rows);
        dropped = order_mapping ? filterKeys<true>(keys, hashes, keep.data(), num_rows)
                                : filterKeys<false>(keys, hashes, keep.data(), num_rows);
        ProfileEvents::increment(ProfileEvents::RecentKeysFilterDroppedRows, dropped);
    }
    else
    {
        watch(columns, num_rows, hash_rows);
    }

    return dropped;
}

void RecentKeysFilter::watch(const Columns & columns, size_t num_rows, HashRows hash_rows)
{
    const size_t first_row = num_rows - std::min(num_rows, RecentKeysFilterGate::WATCH_WINDOW * (watch_mask + 1));
    ColumnRawPtrs keys;
    const Columns key_holders = prepareRows(columns, first_row, num_rows, keys);
    const UInt32 * hashes = hash_rows(first_row);
    const size_t rows = num_rows - first_row;
    gate->addWatched(order_mapping ? watchKeys<true>(keys, hashes, rows) : watchKeys<false>(keys, hashes, rows));
}

template <typename Key, typename F>
auto RecentKeysFilter::withPackedKeyOfRow(const ColumnRawPtrs & keys, F && f) const
{
    const auto with_state = [&]<bool nullable>()
    {
        const ColumnsHashing::HashMethodKeysFixed<Key, Key, void, nullable, false, false> state(keys, layout.sizes, nullptr);
        /// The packing of fixed-size keys does not use the pool.
        Arena pool;
        return f([&](size_t row) ALWAYS_INLINE { return state.getKeyHolder(row, pool); });
    };
    return layout.nullable ? with_state.template operator()<true>() : with_state.template operator()<false>();
}

template <typename F>
auto RecentKeysFilter::withKeyOfRow(const ColumnRawPtrs & keys, F && f) const
{
    switch (layout.kind)
    {
        case KeyLayout::Kind::Fixed64:
            return withPackedKeyOfRow<UInt64>(keys, f);
        case KeyLayout::Kind::Fixed128:
            return withPackedKeyOfRow<UInt128>(keys, f);
        case KeyLayout::Kind::String:
        {
            /// A `LowCardinality(String)` key is read through its dictionary, by the index of every row.
            if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(keys.front()))
            {
                const auto & dictionary = assert_cast<const ColumnString &>(*low_cardinality->getDictionary().getNestedNotNullableColumn());
                return low_cardinality->callWithIndexes([&](const auto & indexes)
                {
                    return f([&](size_t row) { return dictionary.getDataAt(indexes[row]); });
                });
            }
            const auto & strings = assert_cast<const ColumnString &>(*keys.front());
            return f([&](size_t row) { return strings.getDataAt(row); });
        }
        case KeyLayout::Kind::Serialized:
        {
            /// The bytes of a key only need to live through its lookup, which copies them when the key takes
            /// an entry. So every key gives its bytes back before the next one is serialized, as a hash method
            /// discards a key that it does not keep (see `keyHolderDiscardKey`), and the keys of a block do not
            /// pile up.
            Arena pool;
            std::string_view key;
            return f([&](size_t row)
            {
                if (key.data())
                {
                    [[maybe_unused]] void * new_head = pool.rollback(key.size());
                    chassert(new_head == key.data());
                }
                key = serializeKeysToPoolContiguous(row, keys.size(), keys, pool, nullptr);
                return key;
            });
        }
    }
    UNREACHABLE();
}

template <bool by_sort_order>
size_t RecentKeysFilter::filterKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows)
{
    return withKeyOfRow(keys, [&](auto && key_of_row)
    {
        return filterInChunks(num_rows, keep, *gate, [&](size_t row) ALWAYS_INLINE
        {
            return lookUp<by_sort_order>(hashes[row], key_of_row(row), by_sort_order ? order_values[row] : 0);
        });
    });
}

template <bool by_sort_order>
RecentKeysFilter::Lookups RecentKeysFilter::watchKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, size_t num_rows)
{
    return withKeyOfRow(keys, [&](auto && key_of_row)
    {
        Lookups watched;
        for (size_t row = 0; row < num_rows; ++row)
        {
            if (hashes[row] & watch_mask)
                continue;
            const bool passes = lookUp<by_sort_order>(hashes[row], key_of_row(row), by_sort_order ? order_values[row] : 0);
            ++watched.lookups;
            watched.drops += !passes;
        }
        return watched;
    });
}

template <bool by_sort_order>
bool RecentKeysFilter::lookUp(UInt32 hash, UInt128 key, UInt64 order_value)
{
    const size_t set_index = hash & set_mask;
    auto & entries = sets[set_index].entries;
    if (entries[0].used && entries[0].hash == hash && entries[0].key == key)
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    if (entries[1].used && entries[1].hash == hash && entries[1].key == key)
    {
        std::swap(entries[0], entries[1]);
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    }
    takeFirstEntry<by_sort_order>(set_index, hash, order_value).key = key;
    return true;
}

template <bool by_sort_order>
bool RecentKeysFilter::lookUp(UInt32 hash, std::string_view key, UInt64 order_value)
{
    if (key.size() > MAX_KEY_BYTES)
        return true;

    const size_t set_index = hash & set_mask;
    auto & entries = sets[set_index].entries;
    const auto holds_key = [&](const Entry & entry)
    {
        return entry.used && entry.hash == hash && entry.key_size == key.size()
            && std::memcmp(key_bytes.data() + static_cast<UInt64>(entry.key), key.data(), key.size()) == 0;
    };

    if (holds_key(entries[0]))
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    if (holds_key(entries[1]))
    {
        std::swap(entries[0], entries[1]);
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    }

    /// The bytes of a replaced key stay in the store until a compaction. The store is checked before every
    /// append, because a block can replace many keys: 65536 rows of 256-byte keys would add 16 MiB.
    if (key_bytes.size() > 2 * live_key_bytes + MIN_COMPACTION_BYTES)
        compactKeyBytes();
    if (entries[1].used)
        live_key_bytes -= entries[1].key_size;
    const UInt64 offset = key_bytes.size();
    key_bytes.insert(key.data(), key.data() + key.size());
    live_key_bytes += key.size();
    Entry & entry = takeFirstEntry<by_sort_order>(set_index, hash, order_value);
    entry.key_size = static_cast<UInt16>(key.size());
    entry.key = offset;
    return true;
}

template <bool by_sort_order>
bool RecentKeysFilter::passesHeldKey(Entry & entry, size_t set_index, UInt64 order_value)
{
    if constexpr (by_sort_order)
    {
        /// A full entry compares the row with the worst of its best values, which it keeps in place, so that
        /// a dropped row reads nothing beyond the entry. A row that ties with it changes no best value.
        if (entry.full)
        {
            if (order_value > entry.state)
                return false;
            if (order_value == entry.state)
                return order_ties_can_pass;
        }
        keepOrderValue(entry, set_index, order_value);
        return true;
    }
    else
    {
        if (entry.state < window_rows)
        {
            ++entry.state;
            return true;
        }
        return false;
    }
}

template <bool by_sort_order>
RecentKeysFilter::Entry & RecentKeysFilter::takeFirstEntry(size_t set_index, UInt32 hash, UInt64 order_value)
{
    /// The new key takes the heap of the key that it replaces.
    auto & entries = sets[set_index].entries;
    const UInt8 heap_slot = entries[1].heap_slot;
    entries[1] = entries[0];
    entries[0] = Entry{.hash = hash, .used = true, .heap_slot = heap_slot};
    if constexpr (by_sort_order)
        keepOrderValue(entries[0], set_index, order_value);
    else
        entries[0].state = 1;
    return entries[0];
}

void RecentKeysFilter::keepOrderValue(Entry & entry, size_t set_index, UInt64 order_value)
{
    if (window_rows == 1)
    {
        entry.full = true;
        entry.state = order_value;
        return;
    }

    /// A max-heap, so that its first value is the worst of the best values.
    UInt64 * heap = order_heaps.data() + (2 * set_index + entry.heap_slot) * window_rows;
    if (!entry.full)
    {
        heap[entry.state] = order_value;
        ++entry.state;
        if (entry.state < window_rows)
            return;
        std::make_heap(heap, heap + window_rows);
        entry.full = true;
    }
    else
    {
        std::pop_heap(heap, heap + window_rows);
        heap[window_rows - 1] = order_value;
        std::push_heap(heap, heap + window_rows);
    }
    entry.state = heap[0];
}

void RecentKeysFilter::compactKeyBytes()
{
    PaddedPODArray<char> compacted;
    compacted.reserve(live_key_bytes);
    for (auto & set : sets)
    {
        for (auto & entry : set.entries)
        {
            if (!entry.used)
                continue;

            const char * begin = key_bytes.data() + static_cast<UInt64>(entry.key);
            const UInt64 offset = compacted.size();
            compacted.insert(begin, begin + entry.key_size);
            entry.key = offset;
        }
    }
    key_bytes.swap(compacted);
}

}
