#pragma once

#include <Storages/MergeTree/BernoulliGranuleFilter_fwd.h>
#include <Storages/MergeTree/IMergeTreeReader.h>

namespace DB
{

struct MergeTreeIndexReadResult;
using MergeTreeIndexReadResultPtr = std::shared_ptr<MergeTreeIndexReadResult>;

struct LazyMaterializingRows;
using LazyMaterializingRowsPtr = std::shared_ptr<LazyMaterializingRows>;

class DeleteBitmap;
using ConstDeleteBitmapPtr = std::shared_ptr<const DeleteBitmap>;

/// A reader used in the initial stage of reading to apply index-based filtering. Currently, both skip indexes and
/// projection indexes are used to identify which granules are relevant to the query, and only those are passed to
/// subsequent readers. In addition, the projection index constructs a row-level filter to further reduce I/O within
/// selected granules. A UNIQUE KEY part's delete bitmap drops its dead rows here, before PREWHERE sees them.
class MergeTreeReaderIndex : public IMergeTreeReader
{
public:
    using MatchingMarks = std::vector<bool>;

    MergeTreeReaderIndex(
        const IMergeTreeReader * main_reader_,
        MergeTreeIndexReadResultPtr index_read_result_,
        const PaddedPODArray<UInt64> * lazy_materializing_rows_,
        ConstDeleteBitmapPtr delete_bitmap_,
        BernoulliGranuleFilterPtr bernoulli_filter_ = nullptr);

    size_t readRows(
        size_t from_mark,
        size_t current_range_last_mark,
        bool continue_reading,
        size_t max_rows_to_read,
        MutableColumns & res_columns, Columns & shared_columns) override;

    [[nodiscard]] bool canReadIncompleteGranules() const override { return main_reader->canReadIncompleteGranules(); }

    /// Reading the rows only applies the result of the index analysis: it loads nothing from the part.
    void registerReadRanges() override {}

    bool canSkipMark(size_t mark) override;

    [[nodiscard]] bool canSkipAnyMark() const override;

    [[nodiscard]] bool canSkipAnyMarkBesidesTopKPrimaryKey() const override;

    [[nodiscard]] size_t getResultColumnCount() const override { return 1; }

    [[nodiscard]] bool producesFilterOnly() const override { return true; }
    [[nodiscard]] bool mustApplyFilter() const override
    {
        /// Bernoulli filter is the only filter for rows that pass PREWHERE;
        /// deferring it would emit unsampled rows to downstream steps.
        return lazy_materializing_rows != nullptr || delete_bitmap != nullptr || bernoulli_filter != nullptr;
    }

private:
    void appendDeleteBitmapFilter(MutableColumnPtr & filter_column, size_t filter_rows_before, size_t starting_row, size_t num_rows) const;

    /// Used to filter data during merge tree reading.
    MergeTreeIndexReadResultPtr index_read_result;

    const PaddedPODArray<UInt64> * lazy_materializing_rows = nullptr;

    /// Non-empty, or null
    ConstDeleteBitmapPtr delete_bitmap;

    const IMergeTreeReader * main_reader;

    BernoulliGranuleFilterPtr bernoulli_filter;

    /// Current row position used when continuing reads across multiple calls.
    size_t current_row = 0;
    const UInt64 * next_lazy_row_it = nullptr;
};

}
