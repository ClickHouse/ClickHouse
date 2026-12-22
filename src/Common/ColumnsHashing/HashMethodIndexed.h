#pragma once

#include <Columns/ColumnIndex.h>
#include <Columns/ColumnsCommon.h>
#include <Common/ColumnsHashing/HashMethod.h>
#include <Common/ColumnsHashingImpl.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/PODArray.h>
#include <base/defines.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <type_traits>
#include <utility>


namespace DB::ColumnsHashing
{

/// Per-position lookup results for one block. For indexes `[2, 0, 2]`, row 2 can reuse
/// the lookup made by row 0. A later block can have a different value at position 2,
/// so `prepare` clears the results but reuses the allocated storage.
/// When a block touches only a small part of a dictionary, `filled` lets us clear
/// just those entries.
template <typename Mapped>
struct IndexedKeyMemo
{
    enum class Visit : UInt8
    {
        Empty = 0,
        Found = 1,
        NotFound = 2,
    };

    PaddedPODArray<Visit> visits;
    columns_hashing_impl::MappedCache<Mapped> mapped;

    /// Positions with a cached hit or miss.
    static constexpr size_t initial_filled_bytes = 4096;
    PaddedPODArray<UInt64, initial_filled_bytes> filled;

    /// For `forEachPositionCount`, keep a count and the first row relative to the range
    /// for each position. Only positions listed in `counted_positions` need resetting.
    PaddedPODArray<UInt32> position_counts;
    PaddedPODArray<UInt32> position_first_rows;
    PaddedPODArray<UInt32> counted_positions;

    /// Counts positions independently of the hash method and the action taken for each key.
    template <bool skip_marked_rows>
    void countPositions(const ColumnIndex & index, size_t positions, size_t row_begin, size_t row_end, const UInt8 * skip_rows)
    {
        if (position_first_rows.size() < positions)
            position_first_rows.resize(positions);
        if (position_counts.size() < positions)
            position_counts.resize_fill(positions, 0);

        index.visitIndexes([&](const auto & indexes)
        {
            const auto count_row = [&](size_t row) ALWAYS_INLINE
            {
                const auto position = indexes[row];
                if (position_counts[position] == 0)
                {
                    counted_positions.push_back(static_cast<UInt32>(position));
                    position_first_rows[position] = static_cast<UInt32>(row - row_begin);
                }
                ++position_counts[position];
            };

            size_t row = row_begin;
            if constexpr (skip_marked_rows)
            {
                for (; row + 64 <= row_end; row += 64)
                    for (UInt64 kept = ~bytes64MaskToBits64Mask(skip_rows + row); kept; kept &= kept - 1)
                        count_row(row + std::countr_zero(kept));
            }
            for (; row < row_end; ++row)
            {
                if constexpr (skip_marked_rows)
                {
                    if (skip_rows[row])
                        continue;
                }
                count_row(row);
            }
        });
    }

    [[nodiscard]] size_t allocatedBytes() const
    {
        /// An empty, never allocated `PaddedPODArray` points at static padding.
        const auto bytes = [](const auto & buffer) { return buffer.capacity() ? buffer.allocated_bytes() : 0; };
        size_t total = bytes(visits) + bytes(filled) + bytes(position_counts) + bytes(position_first_rows) + bytes(counted_positions);
        if constexpr (!std::is_void_v<Mapped>)
            total += bytes(mapped);
        return total;
    }

    /// Budget the buffers a bulk lookup can allocate if every position is visited.
    /// A resize needs the new buffer while the old one is still live. Counting rows
    /// by position uses separate scratch and does not run in the `LIMIT BY` lookup.
    [[nodiscard]] size_t estimateLookupGrowth(size_t positions) const
    {
        const auto growth = [positions]<typename Buffer>(const Buffer & buffer, size_t initial_bytes = 0) -> size_t
        {
            if (positions <= buffer.capacity())
                return 0;
            const auto bytes = PODArrayDetails::minimum_memory_for_elements(
                positions, sizeof(typename Buffer::value_type), Buffer::pad_left, Buffer::pad_right);
            return std::max(initial_bytes, roundUpToPowerOfTwoOrZero(bytes));
        };
        size_t total = growth(visits) + growth(filled, initial_filled_bytes);
        if constexpr (!std::is_void_v<Mapped>)
            total += growth(mapped);
        return total;
    }

    /// Clear previous lookups. The inline count updates the table directly and needs no lookup buffers.
    void prepare(size_t positions, bool memoize)
    {
        clear();
        if (!memoize)
            return;
        if (visits.size() < positions)
            visits.resize_fill(positions, Visit::Empty);
        if constexpr (!std::is_void_v<Mapped>)
        {
            if (mapped.size() < positions)
                mapped.resize(positions);
        }
    }

    /// Sets every visit to `Empty`, touching only the filled entries when they are few.
    void clear()
    {
        if (filled.size() > visits.size() / 4)
            std::fill(visits.begin(), visits.end(), Visit::Empty);
        else
            for (UInt64 position : filled)
                visits[position] = Visit::Empty;
        filled.clear();
    }
};

/// Look up the key at a row's stored position. `Source` supplies the mapping and hashes
/// the stored keys. `ReplicatedKeySource` handles one or more `ColumnReplicated` columns
/// with matching indexes. `LowCardinalityKeySource` handles one `LowCardinality` key.
///
///     stored keys = [Paris, Rome]
///     indexes     = [1, 0, 1, 1]
///     row keys    = [Rome, Paris, Rome, Rome]
///
/// With memoization, the first two rows probe the hash table. The last two reuse
/// the result for position 1. Equal keys at different positions still go through
/// the hash table, which resolves them to the same group.
///
/// A set remembers whether the key was found. A map also caches a handle such as
/// an aggregate state pointer that stays valid if the table grows or splits into
/// two levels. `findKey` caches misses too, so the table must stay fixed during
/// a read-only probe. After erasing keys, call `resetCache` before reusing the state.
///
/// A lone `count` may store its counter directly in the hash table cell. Updating
/// a cached copy would lose increments. In that case `forEachPositionCount` counts
/// rows per position and the caller updates the actual cell once per position.
///
/// `Source` owns the indexes. Its hash method receives stored positions, while this
/// wrapper translates logical rows with a `ColumnIndexView` or a typed loop over the indexes.
/// `has_null_position` indicates whether `isNullAt` handles a special `NULL` slot.
/// When `may_skip_memo` is false the compiler can eliminate the memoization check.
template <typename Source, typename Mapped>
class HashMethodIndexed
{
    using Memo = IndexedKeyMemo<Mapped>;
    using Visit = typename Memo::Visit;

public:
    using EmplaceResult = typename Source::EmplaceResult;
    using FindResult = typename Source::FindResult;
    static constexpr bool has_mapped = !std::is_void_v<Mapped>;
    static constexpr bool has_cheap_key_calculation = Source::has_cheap_key_calculation;
    static constexpr bool has_cheap_key_holder = Source::has_cheap_key_holder;
    static constexpr bool has_pre_computed_hashes = Source::has_pre_computed_hashes;

    static_assert(!FindResult::has_offset, "The memo does not keep the offsets of found cells");

    static HashMethodContextPtr createContext(const HashMethodContextSettings & settings) { return Source::createContext(settings); }

    /// Build the source from the key columns, using storage owned by this state.
    HashMethodIndexed(const ColumnRawPtrs & key_columns, const Sizes & key_sizes, const HashMethodContextPtr & context, RowRange /*rows*/ = {})
        requires std::constructible_from<Source, const ColumnRawPtrs &, const Sizes &, const HashMethodContextPtr &>
        : source(key_columns, key_sizes, context)
        , memoizes_flag(source.memoizes())
        , memo(&own_memo)
    {
        prepareMemo();
    }

    /// An external memo lets successive blocks reuse the same buffers. Construction
    /// clears its previous results, so only one live state may use it at a time.
    template <typename... SourceArguments>
    HashMethodIndexed(Memo * external_memo, bool memoizes_, SourceArguments &&... source_arguments)
        : source(std::forward<SourceArguments>(source_arguments)...)
        , memoizes_flag(memoizes_)
        , memo(external_memo ? external_memo : &own_memo)
    {
        prepareMemo();
    }

    HashMethodIndexed(const HashMethodIndexed &) = delete;
    HashMethodIndexed & operator=(const HashMethodIndexed &) = delete;

    /// Return the stored position for a logical row. Several rows can share one position.
    [[nodiscard]] ALWAYS_INLINE size_t getPositionAt(size_t row) const { return position_of[row]; }

    template <typename Data>
    ALWAYS_INLINE EmplaceResult emplaceKey(Data & data, size_t row, Arena & pool)
    {
        const size_t position = position_of[row];

        if constexpr (Source::has_null_position)
        {
            if (source.isNullAt(position))
            {
                if (memoizes())
                    addFilledVisitIndex(position);
                const bool has_null_key = data.hasNullKeyData();
                data.hasNullKeyData() = true;
                if constexpr (has_mapped)
                {
                    if (!memoizes())
                        return EmplaceResult(data.getNullKeyData(), data.getNullKeyData(), !has_null_key);
                    visits[position] = Visit::Found;
                    return EmplaceResult(data.getNullKeyData(), mapped_values[position], !has_null_key);
                }
                else
                {
                    if (memoizes())
                        visits[position] = Visit::Found;
                    return EmplaceResult(!has_null_key);
                }
            }
        }

        if (!memoizes())
            return source.emplaceKey(data, position, pool);

        if constexpr (has_mapped)
        {
            if (visits[position] == Visit::Found)
            {
                ++rows_without_lookup;
                return EmplaceResult(mapped_values[position], mapped_values[position], false);
            }

            addFilledVisitIndex(position);
            auto result = source.emplaceKey(data, position, pool);
            visits[position] = Visit::Found;
            mapped_values[position] = result.getMapped();

            /// The aggregation sets the mapped value of a new key through the result, which writes it to the table's cell
            /// and to the memo.
            return EmplaceResult(result.getMapped(), mapped_values[position], result.isInserted(), result.getKey());
        }
        else
        {
            if (visits[position] == Visit::Found)
            {
                ++rows_without_lookup;
                return EmplaceResult(false);
            }

            addFilledVisitIndex(position);
            auto result = source.emplaceKey(data, position, pool);
            visits[position] = Visit::Found;
            return result;
        }
    }

    template <typename Data>
    ALWAYS_INLINE FindResult findKey(Data & data, size_t row, Arena & pool)
    {
        const size_t position = position_of[row];

        if constexpr (Source::has_null_position)
        {
            if (source.isNullAt(position))
            {
                if constexpr (has_mapped)
                    return FindResult(data.hasNullKeyData() ? &data.getNullKeyData() : nullptr, data.hasNullKeyData(), 0);
                else
                    return FindResult(data.hasNullKeyData(), 0);
            }
        }

        if (!memoizes())
            return source.findKey(data, position, pool);

        if (visits[position] != Visit::Empty)
        {
            ++rows_without_lookup;
            const bool found = visits[position] == Visit::Found;
            if constexpr (has_mapped)
                return FindResult(&mapped_values[position], found, 0);
            else
                return FindResult(found, 0);
        }

        auto result = source.findKey(data, position, pool);
        addFilledVisitIndex(position);
        visits[position] = result.isFound() ? Visit::Found : Visit::NotFound;
        if constexpr (has_mapped)
        {
            if (result.isFound())
                mapped_values[position] = result.getMapped();
            return FindResult(&mapped_values[position], result.isFound(), 0);
        }
        else
            return result;
    }

    template <typename Data>
    ALWAYS_INLINE size_t getHash(const Data & data, size_t row, Arena & pool)
    {
        return source.getHash(data, position_of[row], pool);
    }

    /// Prefetch a hash table cell only if the position still needs a lookup.
    template <typename Data>
    ALWAYS_INLINE void prefetchKey(Data & data, size_t row, Arena & pool)
    {
        const size_t position = position_of[row];
        if constexpr (Source::has_null_position)
        {
            if (source.isNullAt(position))
                return;
        }
        if (!memoizes() || visits[position] == Visit::Empty)
            data.prefetch(source.getKeyHolder(position, pool));
    }

    ALWAYS_INLINE auto getKeyHolder(this auto & self, size_t row, Arena & pool)
    {
        return self.source.getKeyHolder(self.position_of[row], pool);
    }

    /// Check `isNullAt` first, as for `getKeyHolder`. A special `NULL` position has no key bytes.
    [[nodiscard]] std::string_view getKeyBytes(size_t row) const
        requires requires(const Source & key_source) { key_source.getKeyBytes(size_t{}); }
    {
        return source.getKeyBytes(position_of[row]);
    }

    [[nodiscard]] ALWAYS_INLINE auto getKeyParts(size_t row) const
        requires requires(const Source & key_source) { key_source.getKeyParts(size_t{}); }
    {
        return source.getKeyParts(static_cast<ssize_t>(position_of[row]));
    }

    /// Not const: some sources answer it through a non-const method of their base state.
    [[nodiscard]] ALWAYS_INLINE bool isNullAt(size_t row)
        requires requires(Source & key_source) { key_source.isNullAt(size_t{}); }
    {
        return source.isNullAt(position_of[row]);
    }

    /// A true result means the caller must check individual rows with `isNullAt`.
    [[nodiscard]] ALWAYS_INLINE bool mayHaveNullRows() const
        requires requires(const Source & key_source) { key_source.mayHaveNullRows(); }
    {
        return source.mayHaveNullRows();
    }

    [[nodiscard]] bool keyViewsAreBlockStable() const { return source.keyViewsAreBlockStable(); }

    /// A range can follow a table change that invalidates previous hits or misses.
    /// Clear the results before processing that range.
    ALWAYS_INLINE void resetCache()
    {
        source.resetCache();
        memo->clear();
    }

    /// One found position means every row updates the same aggregate state. A miss
    /// can have a null destination. For `LowCardinality`, `findKey` also handles
    /// the `NULL` slot outside the memo, so the visited positions alone cannot tell.
    [[nodiscard]] bool hasOnlyOneValueSinceLastReset() const
    {
        if constexpr (Source::has_null_position)
            return false;
        return memoizes() && memo->filled.size() == 1 && visits[memo->filled.front()] == Visit::Found;
    }

    [[nodiscard]] size_t getCacheMissesSinceLastReset() const { return 0; }

    /// Whether `forEachPositionCount` can count the rows [row_begin, row_end) in its 32-bit scratch.
    [[nodiscard]] bool canCountPositions(size_t row_begin, size_t row_end) const
    {
        return source.positionsCount() <= std::numeric_limits<UInt32>::max() && row_end - row_begin <= std::numeric_limits<UInt32>::max();
    }

    /// Calls `f(row)` for the rows of [row_begin, row_end) whose position `emplaceKey` has not found since `resetCache`.
    /// Later rows at a cached position can skip the callback because they cannot insert
    /// a new key. With memoization disabled every row reaches `f`.
    template <typename F>
    ALWAYS_INLINE void forEachRowOfNewPosition(size_t row_begin, size_t row_end, F && f)
    {
        if (!memoizes())
        {
            for (size_t row = row_begin; row < row_end; ++row)
                f(row);
            return;
        }

        size_t new_rows = 0;
        source.getIndexes().visitIndexes([&](const auto & indexes)
        {
            const auto * index_data = indexes.data();
            for (size_t row = row_begin; row < row_end; ++row)
            {
                if (visits[index_data[row]] != Visit::Found) [[unlikely]]
                {
                    f(row);
                    ++new_rows;
                }
            }
        });
        rows_without_lookup += row_end - row_begin - new_rows;
    }

    /// Count rows per position in `[row_begin, row_end)`, in order of first use.
    /// For indexes `[1, 0, 1, 1]` starting at row 0, call `f(0, 3)` and `f(1, 1)`.
    /// The first argument is a logical row where the caller can look up the key.
    /// Requires `canCountPositions`. With `skip_marked_rows`, ignore rows marked in `skip_rows`.
    template <bool skip_marked_rows = false, typename F>
    void forEachPositionCount(size_t row_begin, size_t row_end, F && f, const UInt8 * skip_rows = nullptr)
    {
        auto & counts = memo->position_counts;
        auto & first_rows = memo->position_first_rows;
        auto & counted = memo->counted_positions;

        /// An external memo can outlive a failed insertion. Record each position before
        /// changing its count so allocation failures also leave the scratch reusable.
        counted.clear();
        SCOPE_FAIL({
            for (const UInt32 position : counted)
                counts[position] = 0;
        });
        memo->template countPositions<skip_marked_rows>(source.getIndexes(), source.positionsCount(), row_begin, row_end, skip_rows);

        size_t counted_rows = 0;
        for (const UInt32 position : counted)
        {
            const UInt32 count = counts[position];
            counts[position] = 0;
            counted_rows += count;
            f(row_begin + first_rows[position], count);
        }
        rows_without_lookup += counted_rows - counted.size();
    }

    /// Rows that avoided a lookup, either through a cached result or by processing
    /// a position once for several rows. Report this counter once per state.
    [[nodiscard]] size_t getRowsWithoutLookup() const { return rows_without_lookup; }

private:
    /// Compile-time true for a source whose states always memoize, so its loops carry no check.
    [[nodiscard]] ALWAYS_INLINE bool memoizes() const
    {
        if constexpr (Source::may_skip_memo)
            return memoizes_flag;
        else
            return true;
    }

    void prepareMemo()
    {
        memo->prepare(source.positionsCount(), memoizes());
        visits = memo->visits.data();
        if constexpr (has_mapped)
            mapped_values = memo->mapped.data();
    }

    /// Record the position before changing the table so allocation failure cannot hide an inserted key
    /// from the caller. If insertion throws, clearing a position that is still empty is harmless.
    ALWAYS_INLINE void addFilledVisitIndex(size_t position)
    {
        if (visits[position] == Visit::Empty)
            memo->filled.push_back(position);
    }

    Source source;
    ColumnIndexView position_of{source.getIndexes()};
    const bool memoizes_flag;
    Memo own_memo;
    Memo * memo;
    size_t rows_without_lookup = 0;

    /// The arrays of the memo, which keep their size while the state lives.
    Visit * visits = nullptr;
    std::conditional_t<has_mapped, Mapped *, std::nullptr_t> mapped_values = nullptr;
};

/// Adapt the usual hash method to `ColumnReplicated` keys with matching indexes.
/// `KeyMethod` sees only the stored keys. It handles nullable values itself, so there is
/// no reserved dictionary position for `NULL`.
template <typename KeyMethod>
class ReplicatedKeySource : public KeyMethod
{
public:
    static constexpr bool has_null_position = false;

    /// A lone `count` and the frozen kernel of the adaptive aggregator skip the memo.
    static constexpr bool may_skip_memo = true;

    /// Logical rows can visit stored positions in any order, even when a base method
    /// supports precomputing hashes for sequential access.
    static constexpr bool has_pre_computed_hashes = false;

    ReplicatedKeySource(
        const ColumnRawPtrs & values_, const ColumnIndex & indexes_, const Sizes & key_sizes_, const HashMethodContextPtr & context_)
        : KeyMethod(values_, key_sizes_, context_, {.skips_rows = true, .asks_few_rows = true})
        , key_indexes(indexes_)
        , positions_count(values_.front()->size())
    {
    }

    [[nodiscard]] const ColumnIndex & getIndexes() const { return key_indexes; }
    [[nodiscard]] size_t positionsCount() const { return positions_count; }

private:
    ColumnIndex key_indexes;
    size_t positions_count;
};

/// Use `Base` to hash stored keys and `HashMethodIndexed` to translate logical rows.
template <typename Base, typename Mapped>
using HashMethodReplicated = HashMethodIndexed<ReplicatedKeySource<Base>, Mapped>;

template <typename State>
inline constexpr bool is_key_state_over_positions = false;

template <typename Source, typename Mapped>
inline constexpr bool is_key_state_over_positions<HashMethodIndexed<Source, Mapped>> = true;

/// Identify `HashMethodIndexed` specializations so the aggregation loops can count
/// rows by position and let the state skip redundant prefetches. Match the type
/// explicitly so renaming a member cannot silently disable these optimizations.
template <typename State>
concept KeyStateOverPositions = is_key_state_over_positions<std::remove_cvref_t<State>>;

}
