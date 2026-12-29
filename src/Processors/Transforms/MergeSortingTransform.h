#pragma once

#include <Processors/QueryResultPreview.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Common/Logger.h>
#include <Core/SortDescription.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/TopKThresholdTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>


namespace ProfileEvents
{
    extern const Event ExternalSortMerge;
}

namespace DB
{

class BufferingToFileSink;

class MergeSortingTransform;

/// Shared state of the query result previews of one sorting (see `QueryResultPreview.h`).
struct SortingQueryResultPreviews
{
    QueryResultPreviewsControl control;

    /// The transforms of one sorting, registered at construction (pipeline building is
    /// single-threaded). The emitter of a round reads the accumulated chunks of every participant
    /// under `control.participantMutex` to merge them into one top-N preview.
    VectorWithMemoryTracking<MergeSortingTransform *> participants;

    SortingQueryResultPreviews(const QueryResultPreviewsSettings & settings_, size_t num_participants)
        : control(settings_, num_participants)
    {
        participants.reserve(num_participants);
    }
};

using SortingQueryResultPreviewsPtr = std::shared_ptr<SortingQueryResultPreviews>;

/// Combines individually sorted chunks into a globally sorted stream. Buffered chunks can spill to
/// temporary files, which `ExternalMergeSource` merges with a bounded number of file readers.
class MergeSortingTransform final : public SortingTransform, public IQueryResultPreviewEmitter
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
        ProfileEvents::Event external_merge_event_ = ProfileEvents::ExternalSortMerge,
        SortingQueryResultPreviewsPtr query_result_previews_ = nullptr);

    String getName() const override { return "MergeSortingTransform"; }

    /// Preview chunks arriving from upstream (already sorted and cut by `PartialSortingTransform`)
    /// are passed along without touching the accumulated state.
    bool supportsQueryResultPreviews() const override { return true; }

    QueryResultPreviewsControl * getQueryResultPreviewsControl() override;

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
    void remerge();

    bool isSpillDue() const;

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

    /// Query result previews (see `QueryResultPreview.h`); nullptr when this sorting cannot emit
    /// them. Emission additionally requires activation by `QueryPipeline::complete`.
    SortingQueryResultPreviewsPtr query_result_previews;
    size_t preview_participant_index = 0;
    /// Set (under the participant mutex) when the accumulated chunks are moved into a merge sorter,
    /// for a spill or for the final merge, after which no consistent snapshot is possible anymore.
    bool preview_state_moved = false;

    void tryEmitQueryResultPreview(UInt64 num_rows, UInt64 num_bytes);

    /// Rows of the sorted result generated so far, until the one at `limit` is published to `threshold_tracker`.
    UInt64 rows_generated = 0;
    bool generated_threshold_published = false;

    const MergeSorter::Mode merge_mode;
    const ProfileEvents::Event external_merge_event;
};

}
