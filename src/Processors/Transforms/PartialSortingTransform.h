#pragma once
#include <Core/SortDescription.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/TopKThresholdTracker.h>
#include <Common/PODArray.h>

#include <mutex>

namespace DB
{

/** One per sort, shared by the PartialSortingTransforms of all its streams. Publishes to the tracker the
  * `limit`-th best first sort column value among the rows that the streams add. Every row passes exactly one
  * partial sort, so the published value is backed by `limit` distinct rows.
  */
class TopKThresholdCollector
{
public:
    TopKThresholdCollector(TopKThresholdTrackerPtr tracker_, const SortColumnDescription & description_, size_t limit_);

    static bool isSupportedType(const IDataType & type);

    /// The collector keeps up to twice `limit` values.
    static constexpr size_t max_limit = 1 << 30;

    /// `sorted` is the first sort column of a sorted block. Adds the values of its rows before `last_boundary`,
    /// which is a value that `getBoundary` returned, or null.
    ///
    /// We don't want streams to wait for each other here, so with a `last_boundary` this does nothing if
    /// another stream is adding values. The threshold is then valid but not as close to the `limit`-th value.
    /// Without a `last_boundary` the stream waits, because a short query may publish only one value.
    void add(const IColumn & sorted, const IColumn * last_boundary);

    /// `add` does nothing for a block whose first row is not before the boundary. A stream checks that against
    /// its own copy of the boundary, which it copies again when the version has changed, so the check of most
    /// blocks reads one atomic and writes no shared memory.
    UInt64 getBoundaryVersion() const { return boundary_version.load(std::memory_order_relaxed); }
    /// One row: the last published value, null before it.
    ColumnPtr getBoundary();
    /// Whether row 0 of `sorted` is before `boundary_` in the sort order.
    bool isBefore(const IColumn & sorted, const IColumn & boundary_) const { return compare(sorted, 0, boundary_, 0) < 0; }

private:
    int compare(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const;

    const TopKThresholdTrackerPtr tracker;
    const SortColumnDescription description;
    const size_t limit;

    /// Not on the cache line of `mutex`, which every `add` writes.
    alignas(64) std::atomic<UInt64> boundary_version{0};

    alignas(64) std::mutex mutex;
    /// Removes the values after the first `limit` in sort order and publishes the last value. Leaves the
    /// values unsorted. `add` calls it once per `limit` new values.
    void removeValues() TSA_REQUIRES(mutex);

    /// Unsorted.
    MutableColumnPtr values TSA_GUARDED_BY(mutex);
    /// One row: the last published value, null before it.
    ColumnPtr boundary TSA_GUARDED_BY(mutex);
};

using TopKThresholdCollectorPtr = std::shared_ptr<TopKThresholdCollector>;

/** Sorts each block individually by the values of the specified columns.
  */
class PartialSortingTransform final : public ISimpleTransform
{
public:
    /// limit - if not 0, then you can sort each block not completely, but only `limit` first rows by order.
    PartialSortingTransform(
        SharedHeader header_,
        const SortDescription & description_,
        UInt64 limit_ = 0,
        TopKThresholdTrackerPtr threshold_tracker_ = nullptr,
        TopKThresholdCollectorPtr threshold_collector_ = nullptr);

    String getName() const override { return "PartialSortingTransform"; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { read_rows.swap(counter); }

    [[nodiscard]] UInt64 getLimit() const { return limit; }

    /// If limit < min_limit_for_partial_sort_optimization, skip optimization with threshold_block.
    /// Because for small LIMIT partial sorting may be very faster then additional work
    /// which is made if optimization is enabled (comparison with threshold, filtering).
    static constexpr size_t min_limit_for_partial_sort_optimization = 1500;

protected:
    void transform(Chunk & chunk) override;

private:
    const SortDescription description;
    SortDescriptionWithPositions description_with_positions;
    const UInt64 limit;
    RowsBeforeStepCounterPtr read_rows;

    Columns sort_description_threshold_columns;

    /// This are just buffers which reserve memory to reduce the number of allocations.
    PaddedPODArray<UInt64> rows_to_compare;
    PaddedPODArray<Int8> compare_results;
    IColumn::Filter filter;

    TopKThresholdTrackerPtr threshold_tracker;
    TopKThresholdCollectorPtr threshold_collector;
    /// See `TopKThresholdCollector::getBoundaryVersion`.
    ColumnPtr collector_boundary;
    UInt64 collector_boundary_version = 0;
};

}
