#include <Interpreters/RecentKeysFilter.h>

#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AggregationCommon.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>
#include <utility>

namespace ProfileEvents
{
    extern const Event RecentKeysFilterDroppedRows;
}

namespace DB
{

namespace
{

/// The size of a value of a fixed-size key that the filter supports, or 0 for an unsupported type.
/// `packFixedBatch` packs the values of 1, 2, 4, 8 and 16 bytes from the plain columns of these types.
size_t fixedKeySize(const IDataType & type)
{
    if (type.isNullable() || type.lowCardinality() || !type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return 0;

    const size_t size = type.getSizeOfValueInMemory();
    return size == 1 || size == 2 || size == 4 || size == 8 || size == 16 ? size : 0;
}

/// The size of a value of the first sort column that the filter supports, or 0 for an unsupported type. The
/// values of integers, dates, times, enums and decimals sort as the integers that represent them.
size_t orderValueSize(const IDataType & type)
{
    const WhichDataType which(type);
    if (type.lowCardinality() || !(type.isValueRepresentedByInteger() || which.isDecimal() || which.isDateTime64() || which.isTime64()))
        return 0;

    const size_t size = type.getSizeOfValueInMemory();
    return size == 1 || size == 2 || size == 4 || size == 8 ? size : 0;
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

/// Maps the values of type `T` at `data` to unsigned values in the sort order. Sign extension keeps the
/// order of signed values, and `mask` flips the sign bit for signed values and all bits for a descending
/// order. Example: the ascending `Int8` values -1 and 1 become 0x7FFF'FFFF'FFFF'FFFF and
/// 0x8000'0000'0000'0001.
template <typename T>
void mapOrderValuesOfType(const char * data, size_t num_rows, UInt64 mask, UInt64 * out)
{
    using Extended = std::conditional_t<std::is_signed_v<T>, Int64, UInt64>;
    for (size_t row = 0; row < num_rows; ++row)
        out[row] = static_cast<UInt64>(static_cast<Extended>(unalignedLoad<T>(data + row * sizeof(T)))) ^ mask;
}

template <typename Signed, typename Unsigned>
void mapOrderValuesOfSize(bool is_signed, const char * data, size_t num_rows, UInt64 mask, UInt64 * out)
{
    if (is_signed)
        mapOrderValuesOfType<Signed>(data, num_rows, mask, out);
    else
        mapOrderValuesOfType<Unsigned>(data, num_rows, mask, out);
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

std::optional<RecentKeysFilter::KeyLayout>
RecentKeysFilter::chooseLayout(const Block & header, const ColumnNumbers & key_columns, Sizes & key_sizes_)
{
    if (key_columns.size() == 1 && isString(header.getByPosition(key_columns.front()).type))
        return KeyLayout::String;

    size_t total_size = 0;
    for (const auto position : key_columns)
    {
        const size_t size = fixedKeySize(*header.getByPosition(position).type);
        if (!size)
            return {};
        key_sizes_.push_back(size);
        total_size += size;
    }
    if (total_size > sizeof(UInt128))
        return {};
    return total_size <= sizeof(UInt64) ? KeyLayout::Fixed64 : KeyLayout::Fixed128;
}

bool RecentKeysFilter::supports(const Block & header, const ColumnNumbers & key_columns, const Window & window)
{
    if (key_columns.empty() || window.rows == 0 || numSets(window) < MIN_SETS)
        return false;

    if (!window.order.empty() && !orderValueSize(*header.getByName(window.order.front().column_name).type))
        return false;

    Sizes sizes;
    return chooseLayout(header, key_columns, sizes).has_value();
}

RecentKeysFilter::RecentKeysFilter(const Block & header, ColumnNumbers key_columns_, const Window & window)
    : key_columns(std::move(key_columns_))
    , window_rows(window.rows)
    , num_sets(numSets(window))
    , set_mask(num_sets - 1)
    , watch_mask(std::min(WATCH_STRIDE, num_sets / MIN_WATCHED_SETS) - 1)
    , gate(fillLookups(2 * num_sets, window_rows))
{
    chassert(supports(header, key_columns, window));
    layout = *chooseLayout(header, key_columns, key_sizes);

    if (!window.order.empty())
    {
        const auto & sort_column = window.order.front();
        const auto & type = *header.getByName(sort_column.column_name).type;
        in_sort_order = true;
        order_column = header.getPositionByName(sort_column.column_name);
        order_value_size = orderValueSize(type);
        order_value_is_signed = !type.isValueRepresentedByUnsignedInteger();
        order_value_mask = (order_value_is_signed ? 1ULL << 63 : 0) ^ (sort_column.direction < 0 ? ~0ULL : 0);
        order_ties_can_pass = window.order.size() > 1;
    }
}

void RecentKeysFilter::allocate()
{
    sets.resize(num_sets);
    if (in_sort_order && window_rows > 1)
    {
        order_heaps.resize(2 * num_sets * window_rows);
        /// The second entry of every set starts with the second heap of the set.
        for (auto & set : sets)
            set.entries[1].heap_slot = 1;
    }
}

Columns RecentKeysFilter::materializeKeys(const Columns & columns, ColumnRawPtrs & keys) const
{
    Columns holders;
    holders.reserve(key_columns.size());
    keys.clear();
    keys.reserve(key_columns.size());
    for (const auto position : key_columns)
    {
        holders.push_back(materialize(columns[position]));
        keys.push_back(holders.back().get());
    }
    return holders;
}

size_t RecentKeysFilter::filter(const Columns & columns, size_t num_rows, const UInt32 * hashes, IColumn::Filter & keep)
{
    if (sets.empty())
        allocate();

    if (!gate.startBlock(num_rows))
    {
        gate.addWatched(watch(columns, num_rows, hashes));
        return 0;
    }

    keep.resize(num_rows);

    ColumnRawPtrs keys;
    const Columns key_holders = materializeKeys(columns, keys);
    if (in_sort_order)
    {
        order_values.resize(num_rows);
        mapOrderValues(*materialize(columns[order_column]), 0, num_rows, order_values.data());
    }

    const size_t dropped
        = in_sort_order ? filterKeys<true>(keys, hashes, keep.data(), num_rows) : filterKeys<false>(keys, hashes, keep.data(), num_rows);
    compactStringBytesIfNeeded();

    ProfileEvents::increment(ProfileEvents::RecentKeysFilterDroppedRows, dropped);
    return dropped;
}

RecentKeysFilter::Lookups RecentKeysFilter::watch(const Columns & columns, size_t num_rows, const UInt32 * hashes)
{
    ColumnRawPtrs keys;
    const Columns key_holders = materializeKeys(columns, keys);
    const ColumnPtr order_holder = in_sort_order ? materialize(columns[order_column]) : nullptr;

    const Lookups watched = in_sort_order ? watchKeys<true>(keys, order_holder.get(), hashes, num_rows)
                                          : watchKeys<false>(keys, nullptr, hashes, num_rows);
    compactStringBytesIfNeeded();
    return watched;
}

template <bool by_sort_order>
RecentKeysFilter::Lookups
RecentKeysFilter::watchKeys(const ColumnRawPtrs & keys, const IColumn * order, const UInt32 * hashes, size_t num_rows)
{
    Lookups watched;
    for (size_t row = 0; row < num_rows; ++row)
    {
        const UInt32 hash = hashes[row];
        if (hash & watch_mask)
            continue;

        UInt64 order_value = 0;
        if constexpr (by_sort_order)
            mapOrderValues(*order, row, 1, &order_value);
        const size_t set_index = hash & set_mask;

        /// `packFixedLongestFirst` packs a row as `packFixedBatch` packs it for `filter`, so the watch and
        /// the active filter find each other's keys in the entries.
        bool passes = true;
        switch (layout)
        {
            case KeyLayout::Fixed64:
                passes = lookUpFixed<by_sort_order>(
                    set_index, hash, packFixedLongestFirst<UInt64>(row, keys.size(), keys, key_sizes), order_value);
                break;
            case KeyLayout::Fixed128:
                passes = lookUpFixed<by_sort_order>(
                    set_index, hash, packFixedLongestFirst<UInt128>(row, keys.size(), keys, key_sizes), order_value);
                break;
            case KeyLayout::String:
                passes = lookUpString<by_sort_order>(
                    set_index, hash, assert_cast<const ColumnString &>(*keys.front()).getDataAt(row), order_value);
                break;
        }
        ++watched.lookups;
        watched.drops += !passes;
    }
    return watched;
}

void RecentKeysFilter::compactStringBytesIfNeeded()
{
    if (layout == KeyLayout::String && string_bytes.size() > 2 * live_string_bytes + MIN_COMPACTION_BYTES)
        compactStringBytes();
}

template <bool by_sort_order>
bool RecentKeysFilter::lookUpFixed(size_t set_index, UInt32 hash, UInt128 key, UInt64 order_value)
{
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
bool RecentKeysFilter::lookUpString(size_t set_index, UInt32 hash, std::string_view value, UInt64 order_value)
{
    if (value.size() > MAX_STRING_KEY_BYTES)
        return true;

    auto & entries = sets[set_index].entries;
    const auto holds_value = [&](const Entry & entry)
    {
        return entry.used && entry.hash == hash && entry.string_size == value.size()
            && std::memcmp(string_bytes.data() + static_cast<UInt64>(entry.key), value.data(), value.size()) == 0;
    };

    if (holds_value(entries[0]))
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    if (holds_value(entries[1]))
    {
        std::swap(entries[0], entries[1]);
        return passesHeldKey<by_sort_order>(entries[0], set_index, order_value);
    }

    /// The bytes of the replaced key stay in the store until the next compaction.
    if (entries[1].used)
        live_string_bytes -= entries[1].string_size;
    const UInt64 offset = string_bytes.size();
    string_bytes.insert(value.data(), value.data() + value.size());
    live_string_bytes += value.size();
    Entry & entry = takeFirstEntry<by_sort_order>(set_index, hash, order_value);
    entry.string_size = static_cast<UInt16>(value.size());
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

template <bool by_sort_order>
size_t RecentKeysFilter::filterKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows)
{
    switch (layout)
    {
        case KeyLayout::Fixed64:
            /// The packing does not write the bytes that no key fills, so it starts from zeros.
            packed_keys64.clear();
            packFixedBatch(keys.size(), keys, key_sizes, packed_keys64);
            return filterFixed<by_sort_order>(packed_keys64, hashes, keep, num_rows);
        case KeyLayout::Fixed128:
            packed_keys128.clear();
            packFixedBatch(keys.size(), keys, key_sizes, packed_keys128);
            return filterFixed<by_sort_order>(packed_keys128, hashes, keep, num_rows);
        case KeyLayout::String:
            return filterStrings<by_sort_order>(*keys.front(), hashes, keep, num_rows);
    }
    UNREACHABLE();
}

template <bool by_sort_order, typename Key>
size_t RecentKeysFilter::filterFixed(const PaddedPODArray<Key> & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows)
{
    return filterInChunks(num_rows, keep, gate, [&](size_t row) ALWAYS_INLINE
    {
        UInt64 order_value = 0;
        if constexpr (by_sort_order)
            order_value = order_values[row];
        const UInt32 hash = hashes[row];
        return lookUpFixed<by_sort_order>(hash & set_mask, hash, keys[row], order_value);
    });
}

template <bool by_sort_order>
size_t RecentKeysFilter::filterStrings(const IColumn & column, const UInt32 * hashes, UInt8 * keep, size_t num_rows)
{
    const auto & strings = assert_cast<const ColumnString &>(column);
    return filterInChunks(num_rows, keep, gate, [&](size_t row) ALWAYS_INLINE
    {
        UInt64 order_value = 0;
        if constexpr (by_sort_order)
            order_value = order_values[row];
        const UInt32 hash = hashes[row];
        return lookUpString<by_sort_order>(hash & set_mask, hash, strings.getDataAt(row), order_value);
    });
}

void RecentKeysFilter::mapOrderValues(const IColumn & column, size_t begin, size_t num_rows, UInt64 * out) const
{
    const char * data = column.getRawData().data() + begin * order_value_size;
    switch (order_value_size)
    {
        case 1:
            mapOrderValuesOfSize<Int8, UInt8>(order_value_is_signed, data, num_rows, order_value_mask, out);
            return;
        case 2:
            mapOrderValuesOfSize<Int16, UInt16>(order_value_is_signed, data, num_rows, order_value_mask, out);
            return;
        case 4:
            mapOrderValuesOfSize<Int32, UInt32>(order_value_is_signed, data, num_rows, order_value_mask, out);
            return;
        case 8:
            mapOrderValuesOfSize<Int64, UInt64>(order_value_is_signed, data, num_rows, order_value_mask, out);
            return;
        default:
            UNREACHABLE();
    }
}

void RecentKeysFilter::compactStringBytes()
{
    PaddedPODArray<char> compacted;
    compacted.reserve(live_string_bytes);
    for (auto & set : sets)
    {
        for (auto & entry : set.entries)
        {
            if (!entry.used)
                continue;

            const char * begin = string_bytes.data() + static_cast<UInt64>(entry.key);
            const UInt64 offset = compacted.size();
            compacted.insert(begin, begin + entry.string_size);
            entry.key = offset;
        }
    }
    string_bytes.swap(compacted);
}

}
