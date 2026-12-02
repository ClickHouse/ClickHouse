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
    /// The largest chunk held since the last spill: the rows a re-merge keeps may be its rows.
    size_t largest_chunk_bytes = 0;
    /// Set when a re-merge at the lowered threshold did not pay off; the full threshold is used from then on.
    bool use_full_remerge_threshold = false;
    /// Set together with it until the next re-merge: that one waits for this many bytes in total, kept chunk counted.
    size_t fallback_window_bytes = 0;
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

    /// Merge all accumulated blocks to keep no more than limit rows.
    void remerge();

    size_t remergeThreshold() const;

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
