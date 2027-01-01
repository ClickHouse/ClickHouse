#pragma once

#include <Common/ColumnsHashing/HashMethod.h>
#include <Common/PODArray.h>

#include <span>
#include <type_traits>

namespace DB::ColumnsHashing
{

/// The rows of a block by their keys, for two or more integer keys whose values fall in narrow ranges within the block,
/// such as a date and a small code. Every combination of values between the smallest and the largest ones is a cell of an
/// array, so the rows of one key are found without a hash table.
class DirectIndex
{
public:
    /// Indexes the rows [row_begin, row_end) of `key_columns`, which are full columns. Returns false if the block does not
    /// qualify: a key is not an integer, the keys span over `max_cells` combinations, or they repeat too rarely.
    /// The rows of a key are counted only with `count_rows`.
    bool build(
        const ColumnRawPtrs & key_columns, size_t row_begin_, size_t row_end, UInt64 max_cells, bool count_rows, DirectIndexStats & stats);

    [[nodiscard]] size_t numCells() const { return first_rows.size(); }
    [[nodiscard]] ALWAYS_INLINE UInt32 cellOfRow(size_t row) const { return row_cells[row - row_begin]; }

    /// The cells that have rows, in the order of their first rows.
    [[nodiscard]] std::span<const UInt32> usedCells() const { return {used_cells.data(), num_used_cells}; }
    [[nodiscard]] size_t firstRowOfCell(UInt32 cell) const { return row_begin + first_rows[cell]; }

    [[nodiscard]] bool countsRows() const { return counts_rows; }
    [[nodiscard]] UInt32 rowsOfCell(UInt32 cell) const { return counts[cell]; }

private:
    bool findCells(const ColumnRawPtrs & key_columns, size_t rows, UInt64 max_cells);

    size_t row_begin = 0;
    bool counts_rows = false;
    PaddedPODArray<UInt32> row_cells;
    PaddedPODArray<UInt32> used_cells;
    size_t num_used_cells = 0;
    /// By cell. Without `counts_rows`, a count only tells whether the cell has rows.
    PaddedPODArray<UInt32> counts;
    PaddedPODArray<UInt32> first_rows;
};

/// `HashMethodKeysFixed` over the rows of a `DirectIndex`: the hash table is looked up once per key of the block.
template <typename Value, typename Key, typename Mapped>
struct HashMethodDirectIndex : public HashMethodKeysFixed<
    Value, Key, Mapped, /*has_nullable_keys_=*/false, /*has_low_cardinality_=*/false, /*use_cache=*/false, /*need_offset=*/false,
    /*for_sub_range=*/false, /*in_chunks=*/true>
{
    using Base = HashMethodKeysFixed<Value, Key, Mapped, false, false, false, false, false, true>;
    using EmplaceResult = typename Base::EmplaceResult;

    /// The keys are packed one by one, and there are too few of them to prefetch.
    static constexpr bool has_cheap_key_holder = false;

    HashMethodDirectIndex(
        const ColumnRawPtrs & key_columns, const Sizes & key_sizes_, const HashMethodContextPtr & context, const DirectIndex & index_)
        : Base(key_columns, key_sizes_, context, RowRange{.asks_few_rows = true}), index(index_)
    {
        if (!index.countsRows())
            mapped_cache.resize(index.numCells());
        resetCache();
    }

    void resetCache()
    {
        if (!index.countsRows())
            for (const UInt32 cell : index.usedCells())
                mapped_cache[cell] = nullptr;
    }

    template <typename Data>
    ALWAYS_INLINE EmplaceResult emplaceKey(Data & data, size_t row, Arena & pool)
    {
        /// The mapped value is then the count itself, so no copy of it may be handed out.
        if (index.countsRows())
            return Base::emplaceKey(data, row, pool);

        Mapped & cached = mapped_cache[index.cellOfRow(row)];
        if (cached) [[likely]]
            return EmplaceResult(cached, cached, false);

        auto result = Base::emplaceKey(data, row, pool);
        cached = result.getMapped();
        return EmplaceResult(result.getMapped(), cached, result.isInserted());
    }

    [[nodiscard]] bool hasOnlyOneValueSinceLastReset() const { return index.usedCells().size() == 1; }

    /// As in `HashMethodSingleLowCardinalityColumn`, with the cells in place of the dictionary positions.
    [[nodiscard]] bool canCountPositions(size_t /*row_begin*/, size_t /*row_end*/) const { return index.countsRows(); }

    template <typename F>
    void forEachPositionCount(size_t /*row_begin*/, size_t /*row_end*/, F && f)
    {
        for (const UInt32 cell : index.usedCells())
            f(index.firstRowOfCell(cell), UInt64{index.rowsOfCell(cell)});
    }

private:
    const DirectIndex & index;
    PaddedPODArray<Mapped> mapped_cache;
};

/// The `HashMethodDirectIndex` of a state, or void if the state has none.
template <typename State>
struct DirectIndexStateOf
{
    using Type = void;
};

template <typename Value, typename Key, typename Mapped, bool use_cache>
    requires(sizeof(Key) >= 4 && sizeof(Key) <= 16 && !std::is_void_v<Mapped>)
struct DirectIndexStateOf<HashMethodKeysFixed<Value, Key, Mapped, false, false, use_cache, false, false, false>>
{
    using Type = HashMethodDirectIndex<Value, Key, Mapped>;
};

template <typename State>
using DirectIndexState = typename DirectIndexStateOf<State>::Type;

}
