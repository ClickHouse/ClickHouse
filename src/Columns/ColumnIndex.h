#pragma once

#include <cstring>
#include <limits>
#include <optional>
#include <utility>

#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Concepts.h>
#include <Common/assert_cast.h>
#include <base/defines.h>

namespace DB
{

/// Wrapper around ColumnVector to store indexes.
/// Supports dynamic change of underlying index type (UInt8 -> UInt16 -> UInt32 -> UInt64).
class ColumnIndex
{
public:
    ColumnIndex();
    ColumnIndex(const ColumnIndex & other) = default;
    ColumnIndex(ColumnIndex && other) = default;
    ColumnIndex & operator=(const ColumnIndex & other) = default;
    ColumnIndex & operator=(ColumnIndex && other) = default;
    explicit ColumnIndex(MutableColumnPtr && indexes_);
    explicit ColumnIndex(ColumnPtr indexes_);

    /// Each offset is the cumulative number of output rows through that source row.
    /// Offsets `[2, 2, 5]` repeat row 0 twice, skip row 1 and repeat row 2 three times,
    /// producing indexes `[0, 0, 2, 2, 2]`.
    [[nodiscard]] static ColumnPtr createFromOffsets(IColumn::OffsetsView offsets);

    /// Compares the stored positions, including the width of the index type.
    [[nodiscard]] bool equals(const ColumnIndex & other) const;
    [[nodiscard]] bool isIdentity() const;

    [[nodiscard]] const ColumnPtr & getIndexes() const { return indexes; }
    [[nodiscard]] const IColumn::WrappedPtr & getIndexesPtr() const { return indexes; }
    IColumn::WrappedPtr & getIndexesPtr() { return indexes; }
    [[nodiscard]] size_t getIndexAt(size_t row) const;
    void insertIndex(size_t index);
    void insertManyIndexes(size_t index, size_t length);
    void insertIndexesRange(const IColumn & column, size_t offset, size_t limit);
    void insertIndexesRangeWithShift(const IColumn & column, size_t offset, size_t limit, size_t shift, size_t max_result_index);
    void insertIndexesRange(size_t start, size_t length);

    void popBack(size_t n) { indexes->popBack(n); }
    void reserve(size_t n) { indexes->reserve(n); }
    void resizeAssumeReserve(size_t n);
    [[nodiscard]] size_t size() const { return indexes->size(); }
    [[nodiscard]] size_t capacity() const { return indexes->capacity(); }
    void shrinkToFit() { indexes->shrinkToFit(); }

    static size_t getSizeOfIndexType(const IColumn & column, size_t hint);
    [[nodiscard]] size_t getSizeOfIndexType() const { return size_of_type; }

    MutableColumnPtr detachIndexes() { return IColumn::mutate(std::move(indexes)); }
    void attachIndexes(MutableColumnPtr indexes_);

    [[nodiscard]] bool containsDefault() const;

    /// The number of runs of equal consecutive indexes, counted up to `max_runs`.
    [[nodiscard]] size_t countRuns(size_t max_runs) const;

    /// Per-row hash of indexed data: gathers the precomputed per-dictionary-row hashes
    /// `dict_hash` by index and writes (or combines, when initial == false) into `hash_out`.
    /// `hash_out[i]` corresponds to row `row_begin + i`.
    void computeHashInto(
        PaddedSpan<const UInt32> dict_hash, size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const;

    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, PaddedSpan<const UInt64> dict_sizes) const;

    /// Dispatch once on the index width and pass the entire typed array to `callback`.
    /// Put the loop inside the callback to avoid checking the width for every row.
    template <typename Callback>
    decltype(auto) visitIndexes(Callback && callback) const
    {
        switch (size_of_type)
        {
            case sizeof(UInt8):
                return callback(assert_cast<const ColumnUInt8 &>(*indexes).getData());
            case sizeof(UInt16):
                return callback(assert_cast<const ColumnUInt16 &>(*indexes).getData());
            case sizeof(UInt32):
                return callback(assert_cast<const ColumnUInt32 &>(*indexes).getData());
            case sizeof(UInt64):
                return callback(assert_cast<const ColumnUInt64 &>(*indexes).getData());
            default:
                UNREACHABLE();
        }
    }

    /// Counts references to each stored row. The caller provides one zeroed counter per row
    /// and chooses a type wide enough to count all indexes.
    template <is_any_of<UInt32, UInt64> Count>
    void countRowsInIndexedData(PaddedPODArray<Count> & counts) const
    {
        chassert(size() <= std::numeric_limits<Count>::max());
        visitIndexes([&](const auto & data)
        {
            for (auto position : data)
                ++counts[position];
        });
    }

    struct UsedRows
    {
        size_t count;
        std::optional<IColumn::Filter> filter;
    };

    /// For indexes `[2, 0, 2]` and four stored values, two positions are used. The filter is
    /// `[1, 0, 1, 0]`, or `[0, 1, 0, 1]` when the caller needs a mask of positions to skip.
    /// If all positions are used, the count is `indexed_data_size` and the filter is absent.
    [[nodiscard]] UsedRows getUsedRows(size_t indexed_data_size, bool inverted = false) const;

    /// Removes unreferenced rows and remaps the indexes to the remaining rows.
    /// Returns filtered indexed data where all rows are referenced in the indexes.
    ColumnPtr removeUnusedRowsInIndexedData(const ColumnPtr & indexed_data);

    /// `Selection` chooses which values to keep, in their original order.
    /// `Compaction` also maps each logical row to its position in the remaining values.
    ///
    /// In this example, `values` stores four city names. `indexes` stores one zero-based
    /// position in `values` per logical row, so row `i` reads `values[indexes[i]]`.
    ///
    ///     values          = [Paris, London, Rome, Berlin]
    ///     indexes         = [2, 0, 2, 0, 0, 2]
    ///     logical rows    = [Rome, Paris, Rome, Paris, Paris, Rome]
    ///
    /// The 4 in `buildCompaction(4)` is the size of `values`. The six rows use only
    /// positions 0 and 2, so `compact_size` is 2.
    ///
    ///     selection       = [0, 2]
    ///     apply(values)   = [Paris, Rome]
    ///     compact_indexes = [1, 0, 1, 0, 0, 1]
    ///
    /// `Rome` moves from position 2 to position 1, so every index 2 becomes 1.
    struct Selection
    {
        size_t compact_size = 0;

        /// A null selection keeps all values. Otherwise gather these positions with `index` so
        /// strings allocate exactly the bytes they need, even when the omitted strings are long.
        ColumnPtr selection;

        [[nodiscard]] bool keepsAllRows() const { return !selection; }
        [[nodiscard]] ColumnPtr apply(const ColumnPtr & indexed_data) const;
    };

    /// A set or an extremum only needs the referenced values. It can discard the
    /// original row order, so it does not need an index for every input row.
    [[nodiscard]] Selection buildSelection(size_t indexed_data_size) const;

    struct Compaction : Selection
    {
        ColumnPtr compact_indexes;
    };

    /// Plan compaction without reading the values. `indexed_data_size` is the original
    /// number of stored values. Call `Compaction::apply` on each column sharing these indexes.
    [[nodiscard]] Compaction buildCompaction(size_t indexed_data_size) const;

    /// Reuse the indexes unchanged, including when some stored values are unreferenced.
    [[nodiscard]] Compaction keepAllValues(size_t indexed_data_size) const
    {
        return {Selection{.compact_size = indexed_data_size, .selection = nullptr}, getIndexes()};
    }

    /// Visit each stored position at its first use in `[row_begin, row_end)`. The `seen` array
    /// needs one flag per stored value (`indexed_data_size`). In the example above,
    /// `forEachFirstReference(4, 0, 6, callback)` calls `callback(0, 2)` for `Rome`, then
    /// `callback(1, 0)` for `Paris`. This preserves input order for `any` and gives `DISTINCT`
    /// the row to keep. Two positions holding equal values still get separate calls.
    template <typename Callback>
    void forEachFirstReference(size_t indexed_data_size, size_t row_begin, size_t row_end, Callback && callback) const
    {
        chassert(row_begin <= row_end && row_end <= size());
        PaddedPODArray<UInt8> seen(indexed_data_size, 0);
        size_t num_seen = 0;
        visitIndexes([&](const auto & indexes_data)
        {
            /// A join can repeat a position thousands of times. Sample the middle of the range to
            /// keep the ordinary loop for short runs. Every skipped window is checked in full.
            constexpr size_t window = 32;
            auto all_equal = [&](size_t row)
            {
                const auto * first = indexes_data.data() + row;
                return std::memcmp(first, first + 1, (window - 1) * sizeof(*first)) == 0;
            };
            auto visit = [&]<bool skip_runs>()
            {
                for (size_t row = row_begin; row < row_end && num_seen < indexed_data_size; ++row)
                {
                    const size_t position = indexes_data[row];
                    if (!seen[position])
                    {
                        seen[position] = 1;
                        ++num_seen;
                        callback(row, position);
                    }
                    if constexpr (skip_runs)
                    {
                        if (row % window == 0 && row_end - row >= window && all_equal(row))
                            row += window - 1;
                    }
                }
            };
            if (row_end - row_begin >= 2 * window && all_equal(row_begin + (row_end - row_begin) / 2))
                visit.template operator()<true>();
            else
                visit.template operator()<false>();
        });
    }

    /// Collect rows where mask[index] is 1.
    void getIndexesByMask(IColumn::Offsets & result_indexes, PaddedSpan<const UInt8> mask, size_t start, size_t end) const;

    void expand(IColumn::FilterView mask, bool inverted);

    /// Set the stored index to `value` for every row where `mask` is zero.
    /// When `offset` is given, only the rows in `[offset, offset + mask.size())` are affected and `mask`
    /// covers just that range; otherwise it must cover the whole column.
    void setIndexesWhereMaskZero(IColumn::FilterView mask, UInt64 value, size_t offset = 0);

private:
    [[nodiscard]] size_t getMaxIndexForCurrentType() const;

    void checkSizeOfType();

    template <typename Callback>
    static void callForType(Callback && callback, size_t size_of_type);

    template <typename IndexType>
    typename ColumnVector<IndexType>::Container & getIndexesData();

    template <typename IndexType>
    typename ColumnVector<IndexType>::ContainerView getIndexesData() const;

    /// `indexes` may be shared with the source column when called from
    /// `ColumnLowCardinality::create(const ColumnPtr &, const ColumnPtr &, bool)`,
    /// so the non-const `WrappedPtr::operator*` would go through `assumeMutableRef`
    /// and trip `chassert(use_count() == 1)`. Use the const overload — read access
    /// is enough to inspect the index type.
    void updateSizeOfType() { size_of_type = getSizeOfIndexType(*std::as_const(indexes), size_of_type); }
    void expandType();

    template <typename IndexType>
    void convertIndexes();

    [[nodiscard]] Selection buildSelectionImpl(size_t indexed_data_size, ColumnPtr * compact_indexes) const;
    [[nodiscard]] ColumnPtr buildUsedRowsSelector(const IColumn::Filter & filter, size_t used_rows) const;
    void compactIndexes(IColumn::FilterView filter);

    IColumn::WrappedPtr indexes;
    size_t size_of_type = 0;
};

/// Use `view[row]` when the caller controls the row loop and needs one position at a time.
/// Caching the data pointer and width avoids a call to `ColumnIndex::getIndexAt` per row.
/// The index buffer must stay alive and must not move while the view is in use.
///
/// A local benchmark summed 1,000,000 random reads from 65,536 `UInt16` indexes using
/// precomputed row numbers. The median over 120 runs was 0.445 ms with `view[row]` and
/// 1.305 ms with `getIndexAt`.
class ColumnIndexView
{
public:
    explicit ColumnIndexView(const ColumnIndex & indexes)
    {
        indexes.visitIndexes([&](const auto & indexes_data)
        {
            data = reinterpret_cast<const char *>(indexes_data.data());
            width = sizeof(indexes_data[0]);
        });
    }

    [[nodiscard]] ALWAYS_INLINE size_t operator[](size_t row) const
    {
        switch (width)
        {
            case sizeof(UInt8):
                return reinterpret_cast<const UInt8 *>(data)[row];
            case sizeof(UInt16):
                return reinterpret_cast<const UInt16 *>(data)[row];
            case sizeof(UInt32):
                return reinterpret_cast<const UInt32 *>(data)[row];
            case sizeof(UInt64):
                return reinterpret_cast<const UInt64 *>(data)[row];
            default:
                UNREACHABLE();
        }
    }

    /// Checks whether every row in `[begin, end)` refers to the same position.
    [[nodiscard]] bool isConstantOnRange(size_t begin, size_t end) const
    {
        if (end - begin < 2)
            return true;
        const char * first = data + begin * width;
        return memcmp(first, first + width, (end - begin - 1) * width) == 0;
    }

    /// Visits consecutive stored positions in a nonempty range of logical rows. For indexes
    /// `[2, 3, 4, 2]`, the callback receives (start, length) pairs `(2, 3)` and `(2, 1)`.
    template <typename Callback>
    void forEachRange(size_t begin, size_t length, Callback && callback) const
    {
        chassert(length);
        size_t start = (*this)[begin];
        size_t range_length = 1;
        for (size_t row = begin + 1; row < begin + length; ++row)
        {
            const size_t position = (*this)[row];
            if (position == start + range_length)
                ++range_length;
            else
            {
                callback(start, range_length);
                start = position;
                range_length = 1;
            }
        }
        callback(start, range_length);
    }

private:
    const char * data = nullptr;
    size_t width = 0;
};

}
