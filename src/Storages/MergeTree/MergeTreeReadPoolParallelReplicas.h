#pragma once
#include <Storages/MergeTree/MergeTreeReadPoolBase.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>

#include <array>

namespace DB
{

class MergeTreeReadPoolParallelReplicas : public MergeTreeReadPoolBase
{
public:
    /// The only automatically chosen sizes of a segment, the unit in which the coordinator distributes marks between replicas.
    static constexpr std::array<size_t, 3> mark_segment_size_borders{128, 1024, 16384};

    MergeTreeReadPoolParallelReplicas(
        ParallelReadingExtension extension_,
        RangesInDataParts && parts_,
        MutationsSnapshotPtr mutations_snapshot_,
        VirtualFields shared_virtual_fields_,
        const IndexReadTasks & index_read_tasks_,
        const StorageSnapshotPtr & storage_snapshot_,
        const FilterDAGInfoPtr & row_level_filter_,
        const PrewhereInfoPtr & prewhere_info_,
        const ExpressionActionsSettings & actions_settings_,
        const MergeTreeReaderSettings & reader_settings_,
        const Names & column_names_,
        const PoolSettings & settings_,
        const MergeTreeReadTask::BlockSizeParams & params_,
        const ContextPtr & context_);

    ~MergeTreeReadPoolParallelReplicas() override = default;

    String getName() const override { return "ReadPoolParallelReplicas"; }
    bool preservesOrderOfRanges() const override { return false; }
    void profileFeedback(ReadBufferFromFileBase::ProfileInfo) override {}
    MergeTreeReadTaskPtr getTask(size_t task_idx, MergeTreeReadTask * previous_task) override;

    size_t getMinMarksPerRequest() const { return min_marks_per_request; }
    size_t getMarkSegmentSize() const { return mark_segment_size; }

private:
    /// Cuts the next portion of marks assigned by the coordinator (requesting a new assignment
    /// when the buffer is empty). Returns false if there is no more work.
    /// Outputs the part's assignment as the map of the task, and the response it came from.
    bool cutRangesToRead(
        size_t & part_idx, size_t & need_marks, MarkRanges & ranges_to_read, MarkRangesPtr & read_request_map, size_t & response_number);

    /// Cuts up to need_marks more marks, or returns false if the assignment buffer
    /// does not continue with the same part of the same response. Never requests more from the coordinator.
    bool cutMoreRangesToRead(size_t part_idx, size_t need_marks, size_t response_number, MarkRanges & ranges_to_read);

    /// Must be called under the mutex.
    void cutFromCurrentTask(size_t need_marks, MarkRanges & ranges_to_read);

    mutable std::mutex mutex;

    LoggerPtr log = getLogger("MergeTreeReadPoolParallelReplicas");
    const ParallelReadingExtension extension;
    const CoordinationMode coordination_mode;

    /// Retained for backward compatibility with old initiators that read it from each read request.
    /// New initiators (protocol >= DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK)
    /// use the value from the initial announcement instead.
    size_t min_marks_per_request{0};
    size_t mark_segment_size{0};

    /// The rest of the last response of the coordinator, and the number of that response.
    RangesInDataPartsDescription buffered_ranges;
    size_t buffered_response_number{0};
    /// `buffered_ranges.front()` as assigned, before any cut.
    MarkRangesPtr front_read_request_map;
    bool no_more_tasks_available{false};

    /// See the comment in getTask method.
    bool failed_to_get_task{false};
};

}
