#pragma once

#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Common/Logger.h>
#include <Core/SortDescription.h>
#include <Common/filesystemHelpers.h>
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
class IVolume;
using VolumePtr = std::shared_ptr<IVolume>;
class IMergingTransformBase;
using MergingTransformPtr = std::shared_ptr<IMergingTransformBase>;

/// Takes sorted separate chunks of data. Sorts them.
/// Returns stream with globally sorted data.
class MergeSortingTransform final : public SortingTransform
{
public:
    /// limit - if not 0, allowed to return just first 'limit' rows in sorted order.
    /// merge_mode - the mode of the merges that form each spilled run and the output. With
    /// `MergeUniqueChunks` the sort description has no collators, every input chunk must be unique on it, and
    /// the output keeps one row per key; a merge step that consumes only duplicates yields a chunk without
    /// rows. `limit` must be 0 in this mode, because the merge of spilled runs takes no limit.
    /// external_merge_event - counts the final merges of spilled runs, for the operator that the sort serves.
    MergeSortingTransform(
        SharedHeader header,
        const SortDescription & description_,
        size_t max_merged_block_size_,
        size_t max_block_bytes,
        UInt64 limit_,
        bool increase_sort_description_compile_attempts,
        size_t max_bytes_before_remerge_,
        double remerge_lowered_memory_bytes_ratio_,
        size_t max_bytes_in_block_before_external_sort_,
        size_t max_bytes_in_query_before_external_sort_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t min_free_disk_space_,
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
    void generate() override;

    void updatePipeline(PipelineUpdate & update) override;

private:
    SpillableAdapter<MergeSortingTransform> spillable{*this};
    ISpillable * const spillable_ptr = &spillable;
    size_t max_bytes_before_remerge;
    /// Rows of the chunks accumulated since the previous re-merge or spill: before and after the partial sort.
    size_t sort_input_rows = 0;
    size_t rows_after_partial_sort = 0;
    /// What the sort would hold without the lowering: the chunk its last re-merge kept, unshrunk, and the chunks
    /// since. Left alone by a re-merge at the lowered threshold.
    size_t full_threshold_kept_bytes = 0;
    size_t full_threshold_new_bytes = 0;
    /// The rows of the same window: a spill merges them in blocks of at most `max_merged_block_size` rows.
    size_t full_threshold_kept_rows = 0;
    size_t full_threshold_new_rows = 0;
    /// What the columns of a merged block reserve per row, whatever rows the merge keeps.
    size_t merged_reserve_bytes_per_row = 0;
    /// The rows a re-merge at the lowered threshold would keep, found without copying: their bytes and the last
    /// of them. They only change when a chunk brings a row that ranks before that last one.
    size_t lowered_result_bytes = 0;
    Columns lowered_last_kept_row;
    bool lowered_result_known = false;
    double remerge_lowered_memory_bytes_ratio;
    size_t max_bytes_in_block_before_external_sort;
    size_t max_bytes_in_query_before_external_sort;
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t temporary_files_num = 0;
    size_t min_free_disk_space;
    size_t max_block_bytes;

    size_t sum_rows_in_blocks = 0;
    size_t sum_bytes_in_blocks = 0;
    size_t bytes_kept_by_remerge = 0;

    LoggerPtr log = getLogger("MergeSortingTransform");

    /// If remerge doesn't save memory at least several times, mark it as useless and don't do it anymore.
    bool remerge_is_useful = true;

    /// Merge all accumulated blocks to keep no more than limit rows. `at_full_threshold`: a re-merge the sort makes
    /// without the lowering; only that one is judged by the ratio.
    void remerge(bool at_full_threshold);

    size_t remergeThreshold() const;

    /// A re-merge at the lowered threshold holds its input and its result at once: made only when the result is
    /// known to pay off and to fit.
    bool loweredThresholdRemergeDue(size_t bytes_for_remerge);

    /// What a spill without the lowering holds besides its chunks: the block it merges.
    double spillBlockBytes() const;

    bool isSpillDue() const;

    /// Prepare the same sorted run for pipeline-driven or synchronous spilling.
    std::shared_ptr<BufferingToFileSink> prepareSpill();

    MergingTransformPtr external_merging_sorted;
    /// Readers of synchronously written runs, attached at the next pipeline update.
    Processors spilled_sources;

    TopKThresholdTrackerPtr threshold_tracker;
    /// Rows of the sorted result generated so far, until the one at `limit` is published to `threshold_tracker`.
    UInt64 rows_generated = 0;
    bool generated_threshold_published = false;

    const MergeSorter::Mode merge_mode;
    const ProfileEvents::Event external_merge_event;
};

}
