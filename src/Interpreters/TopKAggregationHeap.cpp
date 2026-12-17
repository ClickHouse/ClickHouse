#include <Interpreters/TopKAggregationHeap.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <utility>

#include <base/StringViewHash.h>
#include <base/memcmpSmall.h>
#include <base/unaligned.h>
#include <Columns/Collator.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/HashTable/Hash.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>
#include <Processors/TopKThresholdTracker.h>

namespace DB
{

/// Exact keys the collated boundary rejected. The effective boundary only tightens while the heap is active, so a
/// rejected key stays rejected and its repeats need no locale comparison. Holds at most `slot_count` keys and
/// `pool_capacity` bytes. A window of lookups with few hits empties the cache and bypasses it for a while.
struct TopKRejectedKeyCache
{
    static constexpr size_t slot_count = 2048;
    static constexpr size_t max_probes = 8;
    static constexpr size_t pool_capacity = 8192;
    static constexpr size_t max_key_size = 255;
    static constexpr UInt32 window_size = 4096;
    static constexpr UInt64 min_bypass_rows = 1 << 16;
    static constexpr UInt64 max_bypass_rows = 1 << 24;

    /// A used slot holds the upper half of the key hash and 1 + the offset of the key in `pool`; 0 marks a free one.
    std::array<UInt32, slot_count> slots{};
    /// Per key: its size byte, then its bytes. Padded for `memequalSmallAllowOverflow15`.
    std::array<char, pool_capacity + 15> pool{};
    size_t pool_used = 0;

    bool active = true;
    UInt32 window_lookups = 0;
    UInt32 window_hits = 0;
    UInt64 bypass_rows = 0;
    UInt64 next_bypass_rows = min_bypass_rows;

    /// `ColumnString` pads its chars, so the 8 bytes from the start of any of its keys are readable.
    [[nodiscard]] static ALWAYS_INLINE UInt32 hashKey(std::string_view key)
    {
        if (key.size() > 8)
            return static_cast<UInt32>(StringViewHash{}(key));
        UInt64 word = unalignedLoadLittleEndian<UInt64>(key.data());
        if (key.size() < 8)
            word &= (1ULL << (key.size() * 8)) - 1;
        return static_cast<UInt32>(intHashCRC32(word, key.size()));
    }

    [[nodiscard]] ALWAYS_INLINE bool contains(std::string_view key, UInt32 hash) const
    {
        const UInt32 tag = hash & 0xFFFF0000;
        for (size_t i = 0; i < max_probes; ++i)
        {
            const UInt32 slot = slots[(hash + i) % slot_count];
            if (slot == 0)
                return false;
            if ((slot & 0xFFFF0000) != tag)
                continue;
            const char * entry = pool.data() + (slot & 0xFFFF) - 1;
            if (memequalSmallAllowOverflow15(entry + 1, static_cast<UInt8>(entry[0]), key.data(), key.size()))
                return true;
        }
        return false;
    }

    void insert(std::string_view key, UInt32 hash)
    {
        if (pool_used + 1 + key.size() > pool_capacity)
            return;
        for (size_t i = 0; i < max_probes; ++i)
        {
            UInt32 & slot = slots[(hash + i) % slot_count];
            if (slot != 0)
                continue;
            slot = (hash & 0xFFFF0000) | static_cast<UInt32>(pool_used + 1);
            pool[pool_used] = static_cast<char>(key.size());
            memcpy(pool.data() + pool_used + 1, key.data(), key.size());
            pool_used += 1 + key.size();
            return;
        }
    }

    /// Probe only when the ranked prefix could not decide the order.
    template <typename Above>
    ALWAYS_INLINE bool rejects(std::string_view key, Above && above)
    {
        if (!active || key.size() > max_key_size)
            return above();
        const UInt32 hash = hashKey(key);
        if (contains(key, hash))
        {
            chassert(above());
            recordLookup(true);
            return true;
        }
        const bool rejected = above();
        if (rejected)
            insert(key, hash);
        recordLookup(false);
        return rejected;
    }

    ALWAYS_INLINE void recordLookup(bool hit)
    {
        ++window_lookups;
        window_hits += hit;
        if (window_lookups < window_size)
            return;
        if (window_hits * 4 < window_lookups)
        {
            slots = {};
            pool_used = 0;
            active = false;
            bypass_rows = next_bypass_rows;
            next_bypass_rows = std::min(next_bypass_rows * 2, max_bypass_rows);
        }
        else
            next_bypass_rows = min_bypass_rows;
        window_lookups = 0;
        window_hits = 0;
    }

    void advance(UInt64 rows)
    {
        if (active)
            return;
        if (rows < bypass_rows)
        {
            bypass_rows -= rows;
            return;
        }
        bypass_rows = 0;
        active = true;
    }
};

namespace
{

/// The `String` column of a `String` or `Nullable(String)` key, or null.
const ColumnString * typeidCastToStringKey(const IColumn & column)
{
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return typeid_cast<const ColumnString *>(&nullable->getNestedColumn());
    return typeid_cast<const ColumnString *>(&column);
}

/// Decides `direction * collator.compare(key, boundary) > 0` for keys against one boundary.
class RankedBoundary
{
public:
    RankedBoundary(const Collator & collator_, std::string_view boundary_, int direction_)
        : collator(collator_), ranks(collator_.getPrefixRanks()), boundary(boundary_), direction(direction_)
    {
        /// `д1` and `д2` agree on the Cyrillic bytes and the digits decide. For a long leading
        /// non-ASCII prefix, leave the whole word available for the following ranked bytes.
        if (boundary.size() > sizeof(prefix))
        {
            while (offset < boundary.size())
            {
                const auto byte = static_cast<unsigned char>(boundary[offset]);
                if (byte < 0x80 || ranks.starts_context[byte])
                    break;
                ++offset;
            }
        }
        for (size_t i = 0; i < std::min(boundary.size() - offset, sizeof(prefix)); ++i)
        {
            const auto byte = static_cast<unsigned char>(boundary[i + offset]);
            const auto rank = ranks.primary[byte];
            if (ranks.starts_context[byte] || (!rank && byte < 0x80))
                break;
            boundary_ranks[i] = rank;
            prefix |= UInt64{byte} << (8 * i);
            /// Unranked bytes have to match exactly. Ignore case only where it preserves a nonzero rank.
            mask |= (rank && rank == ranks.primary[byte ^ 0x20] && !ranks.starts_context[byte ^ 0x20] ? 0xDFULL : 0xFFULL) << (8 * i);
        }
    }

    /// `key` is a key of a `ColumnString`, which pads its chars, so its first 8 bytes are readable.
    [[nodiscard]] ALWAYS_INLINE bool rejects(std::string_view key, TopKRejectedKeyCache * cache = nullptr) const
    {
        /// Ignore bytes past the end of a shorter key and let `Collator::compare` enforce the ICU length
        /// limit for either oversized string.
        if (key.size() > offset && std::max(key.size(), boundary.size()) <= std::numeric_limits<Int32>::max()
            && (!offset || memcmp(key.data(), boundary.data(), offset) == 0))
        {
            const auto diff = (unalignedLoadLittleEndian<UInt64>(key.data() + offset) ^ prefix) & mask;
            const size_t pos = static_cast<size_t>(std::countr_zero(diff)) / 8;
            if (diff && pos + offset < key.size())
            {
                const auto byte = static_cast<unsigned char>(key[pos + offset]);
                const auto rank = ranks.primary[byte];
                if (rank && boundary_ranks[pos] && rank != boundary_ranks[pos])
                {
                    const bool rejected = direction > 0 ? rank > boundary_ranks[pos] : rank < boundary_ranks[pos];
                    chassert(rejected == (direction * collator.compare(key.data(), key.size(), boundary.data(), boundary.size()) > 0));
                    return rejected;
                }
            }
            else if (key == boundary)
                return false;
        }
        auto above = [&] { return direction * collator.compare(key.data(), key.size(), boundary.data(), boundary.size()) > 0; };
        return cache ? cache->rejects(key, above) : above();
    }

private:
    const Collator & collator;
    const Collator::PrefixRanks & ranks;
    std::string_view boundary;
    int direction;
    size_t offset = 0;
    UInt64 prefix = 0;
    UInt64 mask = 0;
    std::array<unsigned char, sizeof(UInt64)> boundary_ranks{};
};

/// The key of a row of a `LowCardinality(String)` or `LowCardinality(Nullable(String))` column; the row is not NULL.
std::string_view lowCardinalityStringAt(const IColumn & column, size_t row)
{
    const auto & low_cardinality = assert_cast<const ColumnLowCardinality &>(column);
    const auto & strings = assert_cast<const ColumnString &>(*low_cardinality.getDictionary().getNestedNotNullableColumn());
    return strings.getDataAt(low_cardinality.getIndexAt(row));
}

/// `RankedBoundary` for the dictionary entries of a `LowCardinality` key with `String` values. The NULL entry is
/// decided by the null direction alone.
class RankedEntries
{
public:
    RankedEntries(const ColumnLowCardinality & column, const ColumnString & strings_, const RankedBoundary & ranked_, UInt8 null_rejected_)
        : strings(strings_)
        , ranked(ranked_)
        , has_null(column.nestedIsNullable())
        , null_index(has_null ? column.getDictionary().getNullValueIndex() : 0)
        , null_rejected(null_rejected_)
    {
    }

    [[nodiscard]] UInt8 rejects(size_t entry) const
    {
        return has_null && entry == null_index ? null_rejected : ranked.rejects(strings.getDataAt(entry));
    }

private:
    const ColumnString & strings;
    const RankedBoundary & ranked;
    bool has_null;
    size_t null_index;
    UInt8 null_rejected;
};

}

TopKAggregationHeapBase::TopKAggregationHeapBase() = default;
TopKAggregationHeapBase::~TopKAggregationHeapBase() = default;
TopKAggregationHeapBase::TopKAggregationHeapBase(TopKAggregationHeapBase &&) noexcept = default;
TopKAggregationHeapBase & TopKAggregationHeapBase::operator=(TopKAggregationHeapBase &&) noexcept = default;

size_t TopKAggregationHeapBase::initBase(
    const ColumnRawPtrs & key_columns,
    size_t heap_key_count,
    size_t total_group_by_keys,
    size_t query_k,
    const VectorWithMemoryTracking<int> & dirs,
    const VectorWithMemoryTracking<int> & null_dirs,
    const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols,
    UInt64 observation_rows)
{
    is_prefix_mode = heap_key_count < total_group_by_keys;

    if (heap_key_count == 1)
    {
        init(
            *key_columns[0],
            query_k,
            dirs.empty() ? 1 : dirs[0],
            null_dirs.empty() ? 1 : null_dirs[0],
            cols);
    }
    else
    {
        ColumnRawPtrs heap_cols(key_columns.begin(), key_columns.begin() + heap_key_count);
        init(heap_cols, query_k, dirs, null_dirs, cols);
    }

    /// The window must cover at least one full fill of the set plus as
    /// much again, so the skip rate is judged on a set that had a chance
    /// to establish its boundary.
    profitability_window = observation_rows == 0 ? 0 : std::max<UInt64>(observation_rows, 2 * next_trim_size);

    return next_trim_size + 1;
}

void TopKAggregationHeapBase::setK(size_t query_k)
{
    k = query_k;
    trim_slack = std::max<size_t>(1, k / 2);
    next_trim_size = k + trim_slack;
    tie_overflow_limit = k + max_tie_rows;
}

void TopKAggregationHeapBase::init(
    const IColumn & source_column,
    size_t query_k,
    int direction,
    int nulls_direction,
    const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols)
{
    directions = {direction};
    nulls_directions = {nulls_direction};
    collators = {cols.empty() ? nullptr : cols[0]};
    has_collators = collators[0] != nullptr;
    is_composite = false;
    setK(query_k);
    heap_column = source_column.cloneEmpty();
    const size_t reserve_hint = next_trim_size + 1;
    heap_column->reserve(reserve_hint);
    heap_indices.clear();
    heap_indices.reserve(reserve_hint);
    boundary_row = invalid_row;
    boundary_is_shared = shared_cache_column != nullptr;
    key_arena.reset();
    findLowCardinalityColumns();

    const TypeIndex type = heap_column->getDataType();
    typed_key_type = !has_collators && dispatchNumericKeyType(type, []<typename>() {}) ? type : TypeIndex::Nothing;

    if (has_collators && typeidCastToStringKey(*heap_column))
        rejected_keys = std::make_unique<TopKRejectedKeyCache>();
    else
        rejected_keys.reset();
}

void TopKAggregationHeapBase::init(
    const ColumnRawPtrs & source_columns,
    size_t query_k,
    const VectorWithMemoryTracking<int> & dirs,
    const VectorWithMemoryTracking<int> & null_dirs,
    const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols)
{
    const size_t n = source_columns.size();
    is_composite = true;
    setK(query_k);

    directions.assign(n, 1);
    for (size_t i = 0; i < dirs.size() && i < n; ++i)
        directions[i] = dirs[i];

    nulls_directions.assign(n, 1);
    for (size_t i = 0; i < null_dirs.size() && i < n; ++i)
        nulls_directions[i] = null_dirs[i];

    collators.assign(n, nullptr);
    for (size_t i = 0; i < cols.size() && i < n; ++i)
        collators[i] = cols[i];
    has_collators = std::ranges::any_of(collators, [](const auto & collator) { return collator != nullptr; });

    MutableColumns sub_columns;
    sub_columns.reserve(n);
    for (const auto * col : source_columns)
        sub_columns.emplace_back(col->cloneEmpty());
    heap_column = ColumnTuple::create(std::move(sub_columns));
    const size_t reserve_hint = next_trim_size + 1;
    heap_column->reserve(reserve_hint);

    heap_indices.clear();
    heap_indices.reserve(reserve_hint);
    boundary_row = invalid_row;
    boundary_is_shared = shared_cache_column != nullptr;
    key_arena.reset();
    findLowCardinalityColumns();
    typed_key_type = TypeIndex::Nothing;
    rejected_keys.reset();
}

bool TopKAggregationHeapBase::shouldFreeze() const
{
    if (frozen || !heap_column)
        return false;

    const UInt64 window_observed = observed_rows - window_start_observed_rows;
    const UInt64 window_skipped = skipped_rows - window_start_skipped_rows;
    if (profitability_window && window_observed >= profitability_window
        && static_cast<Float64>(window_skipped) / static_cast<Float64>(window_observed) < 0.1 && evicted_keys < k
        && heap_indices.size() >= k)
        return true;

    return tie_overflow;
}

void TopKAggregationHeapBase::freezeBase()
{
    frozen = true;
    heap_column = nullptr;
    heap_indices = {};
    boundary_row = invalid_row;
    boundary_is_shared = false;
    shared_cache_column = nullptr;
    publish_pending = false;
    key_arena.reset();
    rejected_keys.reset();
    skip_bitmap = {};
    entry_rejected = {};
    entries_reusable = false;
    entries_boundary = {};
    skip_compare_rows = {};
    skip_compare_results = {};
    batch_columns = {};
    batch_typed_data = nullptr;
    evicted_rows = {};
    trim_filter = {};
    trim_old_to_new = {};
}

const UInt8 * TopKAggregationHeapBase::startBatch(const ColumnRawPtrs & key_columns, size_t begin, size_t end)
{
    chassert(!frozen);
    batch_columns.assign(key_columns.begin(), key_columns.begin() + directions.size());
    batch_typed_data = nullptr;
    dispatchNumericKeyType(typed_key_type, [&]<typename T>()
    {
        batch_typed_data = assert_cast<const ColumnVector<T> &>(*batch_columns[0]).getData().data();
    });
    batch_end = end;
    /// Sized to the whole batch once, so that a later `fillSkipBitmap` keeps the pointer valid.
    skip_bitmap.resize(end);

    skip_bitmap_filled = hasBoundary();
    skip_bitmap_stale = !skip_bitmap_filled;
    if (skip_bitmap_filled)
        fillSkipBitmap(begin, end);
    else
        std::fill(skip_bitmap.data() + begin, skip_bitmap.data() + end, 0);
    return skip_bitmap.data();
}

const UInt8 * TopKAggregationHeapBase::startBatchByEntry(const ColumnRawPtrs & key_columns, size_t begin, size_t end)
{
    chassert(!frozen);
    if (!has_collators || is_composite || !hasBoundary() || boundaryColumn().isNullAt(boundaryRow()))
        return nullptr;

    const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(key_columns[0]);
    if (!low_cardinality || end - begin < low_cardinality->getDictionary().size())
        return nullptr;
    const auto * strings = typeid_cast<const ColumnString *>(low_cardinality->getDictionary().getNestedNotNullableColumn().get());
    if (!strings)
        return nullptr;

    batch_columns.assign(key_columns.begin(), key_columns.begin() + directions.size());
    batch_typed_data = nullptr;
    batch_end = end;
    /// After the boundary moves, `recheckRow` compares the kept entries again, without the bitmap.
    skip_bitmap_filled = true;
    skip_bitmap_stale = false;
    return decideEntries(*low_cardinality, *strings);
}

const UInt8 * TopKAggregationHeapBase::decideEntries(const ColumnLowCardinality & column, const ColumnString & strings)
{
    const auto & dictionary = column.getDictionary();
    const std::string_view boundary = lowCardinalityStringAt(boundaryColumn(), boundaryRow());
    const bool shared = column.isSharedDictionary();
    const UInt128 dictionary_hash = shared ? dictionary.getHash() : UInt128{};
    if (shared && entries_reusable && entries_dictionary_hash == dictionary_hash && entry_rejected.size() == dictionary.size()
        && std::string_view(entries_boundary) == boundary)
        return entry_rejected.data();

    entries_reusable = false;
    const RankedBoundary ranked(*collators[0], boundary, directions[0]);
    const RankedEntries entries(column, strings, ranked, directions[0] * nulls_directions[0] > 0);
    entry_rejected.resize(dictionary.size());
    for (size_t entry = 0; entry < dictionary.size(); ++entry)
        entry_rejected[entry] = entries.rejects(entry);

    if (shared)
    {
        entries_boundary.assign(boundary);
        entries_dictionary_hash = dictionary_hash;
        entries_reusable = true;
    }
    return entry_rejected.data();
}

bool TopKAggregationHeapBase::recheckRow(size_t row)
{
    if (!skip_bitmap_filled)
    {
        fillSkipBitmap(row, batch_end);
        skip_bitmap_filled = true;
        skip_bitmap_stale = false;
        return skip_bitmap[row];
    }
    return aboveBoundary(row);
}

void TopKAggregationHeapBase::fillSkipBitmap(size_t begin, size_t end)
{
    chassert(hasBoundary());
    UInt8 * bitmap = skip_bitmap.data();

    const bool typed = dispatchNumericKeyType(typed_key_type, [&]<typename T>()
    {
        const T * src = static_cast<const T *>(batch_typed_data);
        const T boundary = assert_cast<const ColumnVector<T> &>(boundaryColumn()).getData()[boundaryRow()];
        const int nulls_direction = nulls_directions[0];
        /// A row is skipped when `direction * compare(row, boundary) > 0`. The direction is 1 or -1, so this is
        /// `greater` or `less`, chosen once outside of the loop. clang 23 turns the three-way compare into a
        /// `ucmp`/`scmp` intrinsic, which the x86 backend expands to a scalar `cmp`/`sbb` per row instead of
        /// a vector compare (see `compareColumnImpl` in `ColumnVector.cpp`).
        if (directions[0] > 0)
        {
            for (size_t i = begin; i < end; ++i)
                bitmap[i] = CompareHelper<T>::greater(src[i], boundary, nulls_direction);
        }
        else
        {
            for (size_t i = begin; i < end; ++i)
                bitmap[i] = CompareHelper<T>::less(src[i], boundary, nulls_direction);
        }
    });
    if (typed)
        return;

    /// `compareColumn` has no collation.
    if (has_collators)
    {
        if (!fillSkipBitmapRanked(begin, end))
        {
            for (size_t i = begin; i < end; ++i)
                bitmap[i] = aboveBoundaryImpl<true>(i);
        }
        return;
    }

    /// One virtual `compareColumn` per key column for the whole range. Each column compares only the rows tied with
    /// the boundary on the previous ones; the rows tied on all of them are left at 0, so they are kept.
    skip_compare_rows.resize(end - begin);
    iota(skip_compare_rows.data(), skip_compare_rows.size(), UInt64(begin));
    skip_compare_results.resize(batch_columns[0]->size());
    const IColumn & boundary = boundaryColumn();
    for (size_t i = 0; i < batch_columns.size() && !skip_compare_rows.empty(); ++i)
    {
        const IColumn & boundary_column = is_composite ? assert_cast<const ColumnTuple &>(boundary).getColumn(i) : boundary;
        batch_columns[i]->compareColumn(
            boundary_column, boundaryRow(), &skip_compare_rows, skip_compare_results, directions[i], nulls_directions[i]);
    }
    for (size_t i = begin; i < end; ++i)
        bitmap[i] = skip_compare_results[i] > 0;
}

bool TopKAggregationHeapBase::fillSkipBitmapRanked(size_t begin, size_t end)
{
    if (is_composite)
    {
        /// A repeated leading key can decide the entire batch. If it ties with the boundary,
        /// the remaining keys still decide row by row.
        if (end - begin > 1 && collators[0] && batch_columns[0]->hasEqualValues())
        {
            const auto & boundary = assert_cast<const ColumnTuple &>(boundaryColumn()).getColumn(0);
            const int cmp = compareColumns(*batch_columns[0], begin, boundary, boundaryRow(), 0);
            if (cmp != 0)
            {
                std::fill(skip_bitmap.data() + begin, skip_bitmap.data() + end, directions[0] * cmp > 0);
                return true;
            }
        }
        return false;
    }

    const IColumn & column = *batch_columns[0];
    const IColumn & boundary_column = boundaryColumn();
    const size_t boundary_index = boundaryRow();
    /// Against a NULL boundary, the null map alone orders the rows.
    if (boundary_column.isNullAt(boundary_index))
        return false;

    const auto & collator = *collators[0];
    const int direction = directions[0];
    const UInt8 null_rejected = direction * nulls_directions[0] > 0;
    UInt8 * bitmap = skip_bitmap.data();

    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
    {
        const auto * strings = typeid_cast<const ColumnString *>(low_cardinality->getDictionary().getNestedNotNullableColumn().get());
        if (!strings)
            return false;

        /// A row ranks as its dictionary entry, so with at least as many rows as entries, decide each entry once.
        if (end - begin < low_cardinality->getDictionary().size())
        {
            const RankedBoundary ranked(collator, lowCardinalityStringAt(boundary_column, boundary_index), direction);
            const RankedEntries entries(*low_cardinality, *strings, ranked, null_rejected);
            for (size_t row = begin; row < end; ++row)
                bitmap[row] = entries.rejects(low_cardinality->getIndexAt(row));
            return true;
        }

        const UInt8 * rejected = decideEntries(*low_cardinality, *strings);
        auto fill = [&]<typename Index>()
        {
            const Index * indexes = assert_cast<const ColumnVector<Index> &>(low_cardinality->getIndexes()).getData().data();
            for (size_t row = begin; row < end; ++row)
                bitmap[row] = rejected[indexes[row]];
        };
        switch (low_cardinality->getSizeOfIndexType())
        {
            case sizeof(UInt8): fill.template operator()<UInt8>(); break;
            case sizeof(UInt16): fill.template operator()<UInt16>(); break;
            case sizeof(UInt32): fill.template operator()<UInt32>(); break;
            default: fill.template operator()<UInt64>(); break;
        }
        return true;
    }

    const auto * strings = typeidCastToStringKey(column);
    if (!strings)
        return false;

    const UInt8 * null_map = nullptr;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        if (const auto * null_map_column = nullable->tryGetNullMapColumn())
            null_map = null_map_column->getData().data();
    }
    const RankedBoundary ranked(collator, typeidCastToStringKey(boundary_column)->getDataAt(boundary_index), direction);
    for (size_t row = begin; row < end; ++row)
        bitmap[row] = null_map && null_map[row] ? null_rejected : ranked.rejects(strings->getDataAt(row), rejected_keys.get());
    return true;
}

bool TopKAggregationHeapBase::aboveBoundary(size_t row) const
{
    /// A numeric key is compared directly, without the virtual `compareAt`.
    bool above = false;
    const bool typed = dispatchNumericKeyType(typed_key_type, [&]<typename T>()
    {
        const T value = static_cast<const T *>(batch_typed_data)[row];
        const T boundary_value = assert_cast<const ColumnVector<T> &>(boundaryColumn()).getData()[boundaryRow()];
        above = directions[0] * CompareHelper<T>::compare(value, boundary_value, nulls_directions[0]) > 0;
    });
    if (typed)
        return above;
    return aboveBoundaryGeneric(row);
}

bool TopKAggregationHeapBase::aboveBoundaryGeneric(size_t row) const
{
    if (has_collators)
        return aboveBoundaryCollated(row);
    return aboveBoundaryImpl<false>(row);
}

template <bool with_collation>
bool TopKAggregationHeapBase::aboveBoundaryImpl(size_t row) const
{
    const IColumn & boundary = boundaryColumn();
    const size_t boundary_row_index = boundaryRow();

    if (!is_composite)
        return directions[0] * compareColumns<with_collation>(*batch_columns[0], row, boundary, boundary_row_index, 0) > 0;

    const auto & tuple = assert_cast<const ColumnTuple &>(boundary);
    for (size_t i = 0; i < batch_columns.size(); ++i)
    {
        const int cmp = compareColumns<with_collation>(*batch_columns[i], row, tuple.getColumn(i), boundary_row_index, i);
        if (cmp != 0)
            return directions[i] * cmp > 0;
    }
    return false;
}

bool TopKAggregationHeapBase::aboveBoundaryCollated(size_t row) const
{
    if (!rejected_keys || batch_columns[0]->isNullAt(row))
        return aboveBoundaryImpl<true>(row);

    const std::string_view key = typeidCastToStringKey(*batch_columns[0])->getDataAt(row);
    return rejected_keys->rejects(key, [this, row] { return aboveBoundaryImpl<true>(row); });
}

void TopKAggregationHeapBase::initBoundary()
{
    withComparator([&](auto cmp) { boundary_row = *std::max_element(heap_indices.begin(), heap_indices.end(), cmp); });
    boundary_changed = true;
    publish_pending = true;
    updateBoundaryChoice();
}

void TopKAggregationHeapBase::advanceRejectedKeys(UInt64 rows)
{
    rejected_keys->advance(rows);
}

int TopKAggregationHeapBase::compareRanked(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const
{
    if (!is_composite)
        return directions[0] * compareColumns(lhs, lhs_row, rhs, rhs_row, 0);

    const auto & lhs_tuple = assert_cast<const ColumnTuple &>(lhs);
    const auto & rhs_tuple = assert_cast<const ColumnTuple &>(rhs);
    for (size_t i = 0; i < directions.size(); ++i)
    {
        const int cmp = compareColumns(lhs_tuple.getColumn(i), lhs_row, rhs_tuple.getColumn(i), rhs_row, i);
        if (cmp != 0)
            return directions[i] * cmp;
    }
    return 0;
}

void TopKAggregationHeapBase::exchangeSharedBoundary()
{
    if (!shared_boundary || frozen)
        return;

    const bool publish = std::exchange(publish_pending, false);

    if (!publish && shared_boundary->version.load(std::memory_order_acquire) == shared_version_seen)
        return;

    {
        std::lock_guard lock(shared_boundary->mutex);

        if (publish && (!shared_boundary->key || compareRanked(*heap_column, boundary_row, *shared_boundary->key, 0) < 0))
        {
            auto key = heap_column->cloneEmpty();
            key->insertFrom(*heap_column, boundary_row);
            /// An aggregate state column copies a row by referencing the source column. The heap appends to its column in
            /// place, which needs it unshared, so the key takes its own copy of the row.
            key->ensureOwnership();
            shared_boundary->key = std::move(key);
            shared_boundary->version.fetch_add(1, std::memory_order_release);
        }

        const UInt64 version = shared_boundary->version.load(std::memory_order_relaxed);
        if (version != shared_version_seen)
        {
            chassert(shared_boundary->key);
            shared_cache_column = shared_boundary->key->cloneResized(1);
            shared_version_seen = version;
        }
    }

    updateBoundaryChoice();

    /// A window judged entirely on the local boundary says nothing about the shared one, which
    /// is what lets a thread whose local keys rank poorly skip. Restart it once, when the shared
    /// boundary first takes effect, so such a thread is not frozen right before it would pay
    /// off. Only once: a shared boundary that keeps tightening without producing skips must not
    /// postpone the freeze forever.
    if (boundary_is_shared && !window_restarted_for_shared)
    {
        window_restarted_for_shared = true;
        window_start_observed_rows = observed_rows;
        window_start_skipped_rows = skipped_rows;
    }
}

void TopKAggregationHeapBase::updateBoundaryChoice()
{
    skip_bitmap_stale = true;

    if (!shared_cache_column)
    {
        boundary_is_shared = false;
        return;
    }

    if (boundary_row == invalid_row)
    {
        boundary_is_shared = true;
        return;
    }

    boundary_is_shared = compareRanked(*shared_cache_column, 0, *heap_column, boundary_row) < 0;
}

void TopKAggregationHeapBase::publishBoundary()
{
    boundary_changed = false;

    if (!threshold_tracker || !heap_column || boundary_row == invalid_row)
        return;

    const IColumn & first_column = is_composite ? assert_cast<const ColumnTuple &>(*heap_column).getColumn(0) : *heap_column;

    Field boundary_value;
    first_column.get(boundary_row, boundary_value);
    threshold_tracker->testAndSet(boundary_value);
}

void TopKAggregationHeapBase::trimToK()
{
    evicted_rows.clear();

    if (heap_indices.size() <= k)
        return;

    /// A full integer key occurs only once in the hash table. A ranked prefix can
    /// belong to several groups, and distinct collated strings can have the same rank.
    const bool unique_rank = !is_prefix_mode && WhichDataType(typed_key_type).isNativeInteger();
    withComparator([&](auto cmp)
    {
        /// When every new key improves the rank, the best `k` keys are already the suffix.
        /// Preserve their order so the next trim can take the same path.
        if (unique_rank && std::is_sorted(heap_indices.rbegin(), heap_indices.rend(), cmp))
        {
            const auto keep_begin = heap_indices.end() - k;
            evicted_rows.assign(heap_indices.begin(), keep_begin);
            heap_indices.erase(heap_indices.begin(), keep_begin);
            boundary_row = heap_indices.front();
            return;
        }

        std::nth_element(heap_indices.begin(), heap_indices.begin() + k - 1, heap_indices.end(), cmp);
        boundary_row = heap_indices[k - 1];

        auto evict_begin = heap_indices.begin() + k;
        if (!unique_rank)
        {
            const auto tied_with_boundary
                = [&](size_t idx) { return !cmp(idx, boundary_row) && !cmp(boundary_row, idx); };
            evict_begin = std::partition(evict_begin, heap_indices.end(), tied_with_boundary);
        }

        evicted_rows.assign(evict_begin, heap_indices.end());
        heap_indices.erase(evict_begin, heap_indices.end());
    });

    boundary_changed = true;
    evicted_keys += evicted_rows.size();

    publish_pending = true;
    updateBoundaryChoice();

    if (heap_indices.size() > next_trim_size)   /// a boundary tie-set blocked the trim
    {
        next_trim_size = heap_indices.size() + std::max(trim_slack, heap_indices.size() / 2);
        if (heap_indices.size() > tie_overflow_limit)
            tie_overflow = true;
    }
}

bool TopKAggregationHeapBase::startCompaction()
{
    const size_t col_size = heap_column->size();
    if (col_size <= heap_indices.size())
        return false;

    trim_filter.clear();
    trim_filter.resize_fill(col_size, 0);

    for (size_t idx : heap_indices)
        trim_filter[idx] = 1;

    trim_old_to_new.resize(col_size);
    size_t new_idx = 0;
    for (size_t i = 0; i < col_size; ++i)
    {
        if (!trim_filter[i])
            continue;
        trim_old_to_new[i] = new_idx;
        ++new_idx;
    }

    return true;
}

void TopKAggregationHeapBase::finishCompaction()
{
    heap_column->filter(trim_filter);
    compactDictionaries();

    for (auto & idx : heap_indices)
        idx = trim_old_to_new[idx];
    boundary_row = trim_old_to_new[boundary_row];
}

void TopKAggregationHeapBase::compactDictionaries()
{
    if (low_cardinality_columns.empty())
        return;

    if (is_composite)
    {
        auto & tuple = assert_cast<ColumnTuple &>(*heap_column);
        for (size_t i : low_cardinality_columns)
            assert_cast<ColumnLowCardinality &>(tuple.getColumn(i)).compactDictionaryInplace();
    }
    else
        assert_cast<ColumnLowCardinality &>(*heap_column).compactDictionaryInplace();
}

void TopKAggregationHeapBase::findLowCardinalityColumns()
{
    low_cardinality_columns.clear();

    if (is_composite)
    {
        const auto & tuple = assert_cast<const ColumnTuple &>(*heap_column);
        for (size_t i = 0; i < tuple.tupleSize(); ++i)
            if (typeid_cast<const ColumnLowCardinality *>(&tuple.getColumn(i)))
                low_cardinality_columns.push_back(i);
    }
    else if (typeid_cast<const ColumnLowCardinality *>(heap_column.get()))
        low_cardinality_columns.push_back(0);
}

int TopKAggregationHeapBase::compareHeapRowsComposite(size_t a, size_t b) const
{
    const auto & tuple = assert_cast<const ColumnTuple &>(*heap_column);
    for (size_t i = 0; i < directions.size(); ++i)
    {
        const auto & col = tuple.getColumn(i);
        const int cmp = compareColumns(col, a, col, b, i);
        if (cmp != 0)
            return directions[i] * cmp;
    }
    return 0;
}

bool TopKAggregationHeapBase::GenericComparator::operator()(size_t a, size_t b) const
{
    if (owner->is_composite)
        return owner->compareHeapRowsComposite(a, b) < 0;

    const int cmp = owner->compareColumns(*owner->heap_column, a, *owner->heap_column, b, 0);
    return owner->directions[0] * cmp < 0;
}

}
