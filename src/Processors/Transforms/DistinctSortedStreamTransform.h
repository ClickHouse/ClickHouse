#pragma once

#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Interpreters/SetVariants.h>
#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/SizeLimits.h>

#include <optional>

namespace DB
{

using IColumnFilter = PaddedPODArray<UInt8>;

///
/// DISTINCT optimization for sorted chunks
///
/// (1) distinct columns are split into two groups - sorted i.e. belong to sorting prefix,
/// and non-sorted (other columns w/o sorting guarantees).
///
/// (2) Rows are split into ranges. Range is a set of rows where the sorting prefix value is the same.
/// If there are no non-sorted columns, then we just skip all rows in range except one.
/// If there are non-sorted columns, then for each range, we use a hash table to find unique rows in a range.
///
/// (3) The implementation also checks if current chunks is continuation of previous one,
/// i.e. sorting prefix value of last row in previous chunk is the same as of first row in current one,
/// so it can correctly process sorted stream as well.
/// For this, we don't clear sorting prefix value and hash table after a range is processed,
/// only right before a new range processing
///
class DistinctSortedStreamTransform final : public ISimpleTransform
{
public:
    DistinctSortedStreamTransform(
        SharedHeader header_,
        const SizeLimits & output_size_limits_,
        UInt64 limit_hint_,
        const SortDescription & sorted_columns_descr_,
        const Names & source_columns_);

    String getName() const override { return "DistinctSortedStreamTransform"; }

protected:
    void transform(Chunk & chunk) override;

private:
    void initChunkProcessing(const Columns & input_columns);
    inline void saveLatestKey(size_t row_pos);
    inline bool isLatestKeyFromPrevChunk(size_t row_pos) const;

    /// Returns the number of rows the filter keeps, or nothing if the query was cancelled.
    /// `distinct_on_range` deduplicates a range by the non-sorted columns; without them it is `nullptr`.
    /// These are inlined so that the hashing state stays in registers in the row loop.
    template <typename DistinctOnRange>
    ALWAYS_INLINE std::optional<size_t> buildFilter(IColumnFilter & filter, size_t chunk_rows, DistinctOnRange && distinct_on_range);
    template <typename DistinctOnRange>
    ALWAYS_INLINE std::pair<size_t, size_t> continueWithPrevRange(size_t chunk_rows, IColumnFilter & filter, DistinctOnRange & distinct_on_range);
    template <typename Method, typename State>
    ALWAYS_INLINE size_t buildFilterForRange(Method & method, State & state, IColumnFilter & filter, size_t range_begin, size_t range_end);

    bool fillFilterRangeWithPolling(IColumnFilter & filter, size_t begin, size_t end);


    ClearableSetVariants data;
    const size_t limit_hint;
    size_t total_output_rows = 0;

    /// Restrictions on the maximum size of the output data.
    const SizeLimits output_size_limits;

    const SortDescription sorted_columns_descr;
    ColumnNumbers sorted_columns_pos;
    ColumnRawPtrs sorted_columns; // used during processing
    SortedKeyRuns key_runs; // runs of the sorting prefix in the current chunk

    ColumnNumbers other_columns_pos;
    Sizes other_columns_sizes;
    ColumnRawPtrs other_columns; // used during processing
    Columns other_columns_holder; // owns the columns in `other_columns` with negative zeros replaced
    ColumnNumbers materialized_columns_pos;

    MutableColumns prev_chunk_latest_key;
};

}
