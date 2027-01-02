#pragma once

#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Common/Logger.h>
#include <Core/SortDescription.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/TopKThresholdTracker.h>
#include <Common/ProfileEvents.h>


namespace ProfileEvents
{
    extern const Event ExternalSortMerge;
}

namespace DB
{

class BufferingToFileSink;

/// Combines individually sorted chunks into a globally sorted stream. Buffered chunks can spill to
/// temporary files, which `ExternalMergeSource` merges with a bounded number of file readers.
class MergeSortingTransform final : public SortingTransform
{
public:
    /// A nonzero `limit_` allows returning only that many rows from the beginning of the sorted result.
    /// `merge_mode_` is the mode of the merges that form each spilled run and the output. With
    /// `LimitGroupRows`, which keeps one row per key here, the sort description has no collators, every input
    /// chunk must be unique on it, and the output keeps one row per key; a merge step that consumes only
    /// duplicates yields a chunk without rows. `limit_` must be 0 in this mode, because the merge of spilled
    /// runs takes no limit.
    /// `external_merge_event_` counts the final merges of spilled runs for the operator that the sort serves.
    MergeSortingTransform(
        SharedHeader header,
        const PositionalSortDescription & description_,
        size_t max_merged_block_size_,
        size_t max_block_bytes,
        UInt64 limit_,
        bool increase_sort_description_compile_attempts,
        size_t max_bytes_before_remerge_,
        double remerge_lowered_memory_bytes_ratio_,
        size_t max_bytes_in_block_before_external_sort_,
        size_t max_bytes_in_query_before_external_sort_,
        size_t min_bytes_in_block_before_external_sort_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t min_free_disk_space_,
        size_t max_external_merge_fan_in_,
        TopKThresholdTrackerPtr threshold_tracker_ = nullptr,
        MergeSorter::Mode merge_mode_ = MergeSorter::Mode::PreserveRows,
        ProfileEvents::Event external_merge_event_ = ProfileEvents::ExternalSortMerge);

    String getName() const override { return "MergeSortingTransform"; }

    std::span<ISpillable * const> getSpillables() override { return {&spillable_ptr, 1}; }
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);
    const TemporaryDataOnDiskScope * getSpillScope() const { return tmp_data.get(); }

protected:
    void consume(Chunk chunk) override;
    void serialize() override;
    Status prepareSerialize() override;
    void generate() override;

    void updatePipeline(PipelineUpdate & update) override;

private:
    SpillableAdapter<MergeSortingTransform> spillable{*this};
    ISpillable * const spillable_ptr = &spillable;
    size_t max_bytes_before_remerge;
    /// Whether `MergeSorter::canCountRowBytes` accepted the header; otherwise the threshold is not lowered.
    bool row_bytes_countable = true;
    /// Rows of the chunks accumulated since the previous re-merge or spill: before and after the partial sort.
    size_t sort_input_rows = 0;
    size_t rows_after_partial_sort = 0;
    /// What the sort would hold without the lowering: the chunk kept by its last re-merge, unshrunk, and the rest.
    size_t full_threshold_kept_bytes = 0;
    size_t full_threshold_new_bytes = 0;
    /// The bytes of the rows a lowered re-merge would keep, as far as measured at the last lookup; a lower bound
    /// while no result that pays off and fits could hold them.
    size_t lowered_result_bytes = 0;
    bool lowered_result_understated = false;
    bool lowered_result_known = false;
    /// Chunk bytes since the last lookup: added to the bytes found, which can only overstate them.
    size_t lowered_bytes_since_lookup = 0;
    double remerge_lowered_memory_bytes_ratio;
    size_t max_bytes_in_block_before_external_sort;
    size_t max_bytes_in_query_before_external_sort;
    size_t min_bytes_in_block_before_external_sort;
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t min_free_disk_space;
    size_t max_block_bytes;

    size_t sum_rows_in_blocks = 0;
    size_t sum_bytes_in_blocks = 0;
    size_t bytes_kept_by_remerge = 0;

    LoggerPtr log = getLogger("MergeSortingTransform");

    /// Disables further remerging when it fails to achieve the configured memory reduction ratio.
    bool remerge_is_useful = true;

    /// Merges accumulated chunks and retains at most `limit` rows to release discarded rows' memory.
    /// `at_full_threshold`: a re-merge the sort makes without the lowering.
    void remerge(bool at_full_threshold);

    size_t remergeThreshold() const;

    /// A lowered re-merge holds its input and its result at once: only when the result is known to pay off and to fit.
    bool loweredThresholdRemergeDue(size_t bytes_for_remerge);

    /// Forgets the rows a re-merge at the lowered threshold would keep: the chunks they were found in are gone.
    void forgetLoweredResult();

    bool isSpillDue() const;

    /// What the sort holds as the spill judges it: the bytes kept by the last full-threshold re-merge and those of the
    /// chunks since, the same as without the lowering. Held less, the spill would come later, under a block costly to sort.
    [[nodiscard]] size_t heldWithoutLowering() const { return full_threshold_kept_bytes + full_threshold_new_bytes; }

    /// Prepare the same sorted run for pipeline-driven or synchronous spilling.
    std::shared_ptr<BufferingToFileSink> prepareSpill();

    /// Merges the spilled runs and the chunks that remain in memory (see `ExternalMergeSource`).
    ProcessorPtr createExternalMerge();

    /// The number of files that a merge of the spilled runs reads at once; zero leaves it unbounded.
    const size_t max_external_merge_fan_in;
    /// The row limit of the blocks that the merges of the spilled runs produce. The merge that forms the first run
    /// derives it from the average row of its chunks, and every later merge keeps it.
    size_t external_merge_block_size = 0;
    /// The finished files of the spilled runs.
    VectorWithMemoryTracking<TemporaryBlockStreamHolder> runs;
    /// The writer of the run that the pipeline spills, until it has finished the file; null otherwise.
    std::shared_ptr<BufferingToFileSink> write_sink;

    TopKThresholdTrackerPtr threshold_tracker;
    /// Rows of the sorted result generated so far, until the one at `limit` is published to `threshold_tracker`.
    UInt64 rows_generated = 0;
    bool generated_threshold_published = false;

    const MergeSorter::Mode merge_mode;
    const ProfileEvents::Event external_merge_event;
};

}
