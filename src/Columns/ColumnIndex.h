#pragma once

#include <optional>
#include <utility>

#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>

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
    explicit ColumnIndex(MutableColumnPtr && indexes_);
    explicit ColumnIndex(ColumnPtr indexes_);

    [[nodiscard]] const ColumnPtr & getIndexes() const { return indexes; }
    [[nodiscard]] const IColumn::WrappedPtr & getIndexesPtr() const { return indexes; }
    IColumn::WrappedPtr & getIndexesPtr() { return indexes; }
    [[nodiscard]] size_t getIndexAt(size_t row) const;
    void insertIndex(size_t index);
    void insertManyIndexes(size_t index, size_t length);
    void insertIndexesRange(const IColumn & column, size_t offset, size_t limit);
    void insertIndexesRangeWithShift(const IColumn & column, size_t offset, size_t limit, size_t shift, size_t max_result_index);
    void insertIndexesRange(size_t start, size_t length);
    /// Appends `length` indexes, none of which is greater than `max_index`. The type of the indexes is
    /// expanded only as far as `max_index` requires, whatever the type of the source is.
    void insertIndexes(const UInt32 * new_indexes, size_t length, size_t max_index);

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

    /// Count the number of occurrences of each row in indexed data.
    void countRowsInIndexedData(ColumnUInt64::Container & counts) const;

    [[nodiscard]] bool containsDefault() const;

    /// The number of runs of equal consecutive indexes, counted up to `max_runs`.
    [[nodiscard]] size_t countRuns(size_t max_runs) const;

    /// Per-row hash of indexed data: gathers the precomputed per-dictionary-row hashes
    /// `dict_hash` by index and writes (or combines, when initial == false) into `hash_out`.
    /// `hash_out[i]` corresponds to row `row_begin + i`.
    void computeHashInto(
        PaddedSpan<const UInt32> dict_hash, size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const;

    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, PaddedSpan<const UInt64> dict_sizes) const;

    /// The rows of the indexed data that a range of rows refers to.
    struct UsedRows
    {
        /// Every such row of the indexed data once, in the order of the first reference to it.
        MutableColumnPtr rows;
        /// These are all the rows of the indexed data in their own order, so the indexed data can be taken as it is.
        bool is_identity = false;
    };

    /// Finds the rows of the indexed data that the rows `[start, end)` refer to.
    /// If `positions` is given, it gets, for every row of the range, the position of its row of the indexed data in the result:
    /// the rows with equal positions refer to the same row of the indexed data.
    [[nodiscard]] UsedRows getUsedRows(size_t start, size_t end, size_t indexed_data_size, PaddedPODArray<UInt32> * positions = nullptr) const;

    /// Estimates whether at least about a third of the rows `[start, end)` refer to rows of the indexed data that other rows
    /// of the range refer to as well. Finding the used rows takes a pass over the range, which pays off only when it lets
    /// a consumer skip that many rows, so a consumer asks this first. It looks at a few hundred rows whatever the range is,
    /// so it can miss rows that repeat far from each other, and then the consumer processes every row, as it would without it.
    [[nodiscard]] bool hasManyRepeatedRows(size_t start, size_t end, size_t indexed_data_size) const;

    /// Call specified callback on each pair (row, index) in the specified range.
    void callForIndexes(std::function<void(size_t, size_t)> && callback, size_t start, size_t end) const;

    /// Remove all rows in the indexed data that are not reverenced in the indexes and adjust remaining indexes after it.
    /// Returns filtered indexed data where all rows are referenced in the indexes.
    ColumnPtr removeUnusedRowsInIndexedData(const ColumnPtr & indexed_data);

    void removeUnusedRowsInIndexedData(MutableColumnPtr & indexed_data);

    struct CompactIndexedColumnsResult
    {
        ColumnPtr compact_indexes;
        Columns compact_indexed_columns;
    };

    [[nodiscard]] CompactIndexedColumnsResult buildCompactIndexedColumns(const Columns & indexed_columns) const;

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

    [[nodiscard]] std::optional<IColumn::Filter> buildUsedRowsFilter(size_t indexed_data_size) const;
    [[nodiscard]] ColumnPtr buildUsedRowsSelector(const IColumn::Filter & filter, size_t used_rows) const;
    size_t compactIndexes(IColumn::FilterView filter, size_t indexed_data_size);

    IColumn::WrappedPtr indexes;
    size_t size_of_type = 0;
};

}
