#pragma once
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/TopKThresholdTracker.h>
#include <Common/HashTable/HashMap.h>
#include <Common/PODArray.h>

#include <mutex>

namespace DB
{

/** One per sort, shared by the PartialSortingTransforms of all its streams. Publishes to the tracker the
  * `limit`-th best first sort column value among the rows that the streams add. Every row passes exactly one
  * partial sort, so the published value is backed by `limit` distinct rows.
  *
  * With `group_length`, the sort is below `LIMIT group_length BY group_columns LIMIT limit`. The collector then
  * publishes the least value `v` such that the `LIMIT BY` keeps `limit` of the added rows with values up to `v`.
  * Of the rows with values up to `v`, the `LIMIT BY` keeps min(group_length, rows of the group) for each group,
  * in any order of equal values. Adding rows only raises that count, so the result of the query has no row
  * after `v`. The collector can also drop rows and compare groups by a 32-bit hash, because both only lower
  * the count.
  */
class TopKThresholdCollector
{
public:
    TopKThresholdCollector(
        TopKThresholdTrackerPtr tracker_,
        const SortColumnOrder & description_,
        size_t limit_,
        ColumnNumbers group_columns_ = {},
        UInt64 group_length_ = 0);

    static bool isSupportedType(const IDataType & type);

    /// Leave room in the 32-bit row numbers for another batch of values before compaction.
    static constexpr size_t max_limit = 1 << 30;
    /// The collector keeps this many row numbers for each group.
    static constexpr UInt64 max_group_length = 16;

    /// `sorted` is the first sort column of `sorted_block`. Adds the values of its rows before `last_boundary`,
    /// which is a value that `getBoundary` returned, or null.
    ///
    /// We don't want streams to wait for each other here, so with a `last_boundary` this does nothing if
    /// another stream is adding values. The threshold is then valid but not as close to the `limit`-th value.
    /// Without a `last_boundary` the stream waits, because a short query may publish only one value.
    void add(const IColumn & sorted, const Block & sorted_block, const IColumn * last_boundary);

    /// `add` does nothing for a block whose first row is not before the boundary. A stream checks that against
    /// its own copy of the boundary, which it copies again when the version has changed, so the check of most
    /// blocks reads one atomic and writes no shared memory.
    [[nodiscard]] UInt64 getBoundaryVersion() const { return boundary_version.load(std::memory_order_relaxed); }
    /// One row: the last published value, null before it.
    [[nodiscard]] ColumnPtr getBoundary();
    /// Whether row 0 of `sorted` is before `boundary_` in the sort order.
    [[nodiscard]] bool isBefore(const IColumn & sorted, const IColumn & boundary_) const { return compare(sorted, 0, boundary_, 0) < 0; }

private:
    [[nodiscard]] int compare(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const;

    const TopKThresholdTrackerPtr tracker;
    const SortColumnOrder description;
    const size_t limit;

    /// Not on the cache line of `mutex`, which every `add` writes.
    alignas(64) std::atomic<UInt64> boundary_version{0};

    alignas(64) std::mutex mutex;
    /// Discard replaced rows and keep the best `limit` values. Publish the boundary only if enough rows remain.
    void compactAndPublish() TSA_REQUIRES(mutex);

    /// Values added since the last compaction need not be sorted.
    MutableColumnPtr values TSA_GUARDED_BY(mutex);
    size_t rows_after_compaction TSA_GUARDED_BY(mutex) = 0;
    /// One row: the last published value, null before it.
    ColumnPtr boundary TSA_GUARDED_BY(mutex);

    /// The rest is for `LIMIT BY`. `values` then has the first `group_length` values of each group in sort
    /// order, and the values they replaced, until the next compaction.
    const ColumnNumbers group_columns;
    /// 0 without `LIMIT BY`.
    const UInt64 group_length;

    /// Appends the value to `values` if it is one of the first `group_length` values of its group. It then
    /// replaces the last of those values if the group had `group_length` values.
    void addToGroup(const IColumn & source, size_t source_row, UInt32 group) TSA_REQUIRES(mutex);
    /// Returns `values` without the replaced values, and the group hash of each row. Forgets the groups.
    [[nodiscard]] ColumnPtr takeGroupValues(PaddedPODArray<UInt32> & groups) TSA_REQUIRES(mutex);

    /// The group hash of each row of `values`.
    PaddedPODArray<UInt32> value_groups TSA_GUARDED_BY(mutex);
    /// Group hash to the number of the group. Group `i` has `slot_counts[i]` values, in the rows of `values`
    /// at `slot_rows[i * group_length]` onwards.
    using GroupSlots = HashMap<UInt32, UInt32>;
    GroupSlots group_slots TSA_GUARDED_BY(mutex);
    PaddedPODArray<UInt32> slot_rows TSA_GUARDED_BY(mutex);
    PaddedPODArray<UInt32> slot_counts TSA_GUARDED_BY(mutex);
    size_t replaced_rows TSA_GUARDED_BY(mutex) = 0;
    /// An `add` threw an exception.
    bool failed TSA_GUARDED_BY(mutex) = false;
};

using TopKThresholdCollectorPtr = std::shared_ptr<TopKThresholdCollector>;

/** Sorts each block individually by the values of the specified columns.
  */
class PartialSortingTransform final : public ISimpleTransform
{
public:
    /// limit - if not 0, then you can sort each block not completely, but only `limit` first rows by order.
    /// sorted_prefix_size - the input is already sorted by this many leading columns of the description.
    PartialSortingTransform(
        SharedHeader header_,
        const PositionalSortDescription & description_,
        UInt64 limit_ = 0,
        TopKThresholdTrackerPtr threshold_tracker_ = nullptr,
        TopKThresholdCollectorPtr threshold_collector_ = nullptr,
        bool with_ties_ = false,
        size_t sorted_prefix_size_ = 0);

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
    const PositionalSortDescription description;
    const UInt64 limit;
    /// also keep the rows equal to the last of the first limit rows
    const bool with_ties;
    /// the threshold filter compares bytes, which is not the order of a collation
    const bool has_collation;
    const size_t sorted_prefix_size;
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
