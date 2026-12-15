#pragma once

#include <list>
#include <memory>

#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/filesystemHelpers.h>
#include <Storages/Statistics/Statistics.h>
#include <Formats/MarkInCompressedFile.h>

#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>

#include <Interpreters/Squashing.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <Processors/Executors/PullingPipelineExecutor.h>

#include <QueryPipeline/QueryPipeline.h>

#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/ColumnSizeEstimator.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeCheckpoint.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>
#include <Storages/MergeTree/MergedColumnOnlyOutputStream.h>
#include <Storages/MergeTree/MergeProgress.h>
#include <Storages/MergeTree/StreamBaseManifest.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/PartitionActionBlocker.h>
#include <Storages/MergeTree/TextIndexSegment.h>

namespace ProfileEvents
{
    extern const Event MergeHorizontalStageTotalMilliseconds;
    extern const Event MergeVerticalStageTotalMilliseconds;
    extern const Event MergeTextIndexStageTotalMilliseconds;
    extern const Event MergeProjectionStageTotalMilliseconds;
}

namespace DB
{

class MergeTask;
using MergeTaskPtr = std::shared_ptr<MergeTask>;
class RowsSourcesTemporaryFile;

class IMergedPartOffsets;
class MergedPartOffsets;
using MergedPartOffsetsPtr = std::shared_ptr<IMergedPartOffsets>;

class MergeTextIndexesTask;
using MergeTextIndexesTaskPtr = std::unique_ptr<MergeTextIndexesTask>;

class BuildTextIndexTransform;
using BuildTextIndexTransformPtr = std::shared_ptr<BuildTextIndexTransform>;

class BuildStatisticsTransform;
using BuildStatisticsTransformPtr = std::shared_ptr<BuildStatisticsTransform>;
using BuildStatisticsTransformMap = std::unordered_map<String, BuildStatisticsTransformPtr>;

/**
 * Overview of the merge algorithm
 *
 * Each merge is executed sequentially block by block.
 * The main idea is to make a merge not a subroutine which is executed
 * in a thread pool and may occupy a thread for a period of time,
 * but to make a merge a coroutine which can suspend the execution
 * in some points and then resume the execution from this point.
 *
 * A perfect point where to suspend the execution is after the work over a block is finished.
 * The task itself will be executed via BackgroundJobExecutor.
 *
 * The interface of the task is simple.
 * The main method is `execute()` which will return true, if the task wants to be executed again and false otherwise.
 *
 * With this kind of task we can give a merge a priority.
 * A priority is simple - the lower the size of the merge, the higher priority.
 * So, if ClickHouse wants to merge some really big parts into a bigger part,
 * then it will be executed for a long time, because the result of the merge is not really needed immediately.
 * It is better to merge small parts as soon as possible.
*/
class MergeTask
{
public:
    static constexpr auto TEMP_DIRECTORY_PREFIX = "tmp_merge_";
    /// Marks the suffix of the throwaway temporary part of `OPTIMIZE ... DRY RUN`. Kept short:
    /// it replaces the part name in the temporary directory name, so it is paid on every dry run.
    static constexpr auto DRY_RUN_TEMP_INFIX = "dr_";

    /// Assembles the temporary directory name of a merge.
    static String buildTempPartBasename(const String & prefix, const String & part_name, const String & suffix);

    /// Whether `part` has a calculated rows TTL that has expired at `time` for all its rows.
    static bool isRowsTTLExpired(const IMergeTreeDataPart & part, time_t time);

    MergeTask(
        FutureMergedMutatedPartPtr future_part_,
        StorageMetadataPtr metadata_snapshot_,
        MergeList::Entry * merge_entry_,
        std::unique_ptr<MergeListElement> projection_merge_list_element_,
        time_t time_of_merge_,
        ContextPtr context_,
        TableLockHolder & holder,
        ReservationSharedPtr space_reservation_,
        bool deduplicate_,
        Names deduplicate_by_columns_,
        bool cleanup_,
        MergeTreeData::MergingParams merging_params_,
        ProjectionDescriptionRawPtr projection_,
        IMergeTreeDataPart * parent_part_,
        MergedPartOffsetsPtr merged_part_offsets_,
        String suffix_,
        MergeTreeTransactionPtr txn,
        MergeTreeData * data_,
        MergeTreeDataMergerMutator * mutator_,
        PartitionActionBlocker * merges_blocker_,
        ActionBlocker * ttl_merges_blocker_,
        MergeTreeSettingsPtr base_data_settings_,
        MergeTreeData::MutationsSnapshotPtr frozen_mutations_snapshot_ = nullptr)
        {
            global_ctx = std::make_shared<GlobalRuntimeContext>();

            global_ctx->future_part = std::move(future_part_);
            global_ctx->metadata_snapshot = std::move(metadata_snapshot_);
            global_ctx->merge_entry = std::move(merge_entry_);
            global_ctx->projection_merge_list_element = std::move(projection_merge_list_element_);
            global_ctx->merge_list_element_ptr
                = global_ctx->projection_merge_list_element ? global_ctx->projection_merge_list_element.get() : (*global_ctx->merge_entry)->ptr();
            global_ctx->time_of_merge = std::move(time_of_merge_);
            global_ctx->context = std::move(context_);
            global_ctx->holder = &holder;
            global_ctx->space_reservation = std::move(space_reservation_);
            global_ctx->disk = global_ctx->space_reservation->getDisk();
            global_ctx->deduplicate = std::move(deduplicate_);
            global_ctx->deduplicate_by_columns = std::move(deduplicate_by_columns_);
            global_ctx->cleanup = std::move(cleanup_);
            global_ctx->projection = projection_;
            global_ctx->parent_part = std::move(parent_part_);
            global_ctx->merged_part_offsets = std::move(merged_part_offsets_);
            global_ctx->data = std::move(data_);
            global_ctx->mutator = std::move(mutator_);
            global_ctx->merges_blocker = std::move(merges_blocker_);
            global_ctx->ttl_merges_blocker = std::move(ttl_merges_blocker_);
            global_ctx->txn = std::move(txn);
            global_ctx->suffix = std::move(suffix_);
            global_ctx->merging_params = std::move(merging_params_);

            /// The MergeTree settings snapshot the caller froze when it priced this merge's memory
            /// reservation (see MergeMutateSelectedEntry::data_settings / MergeFromLogEntryTask). Re-reading
            /// the live settings here would let a concurrent ALTER ... MODIFY SETTING change
            /// max_compress_block_size, the projection decisions or the vertical-merge rules after the
            /// admission gate already accepted the merge at the old price. A projection's own
            /// WITH SETTINGS are applied on top of that same frozen snapshot, exactly as
            /// MergeTreeData::getSettings would apply them to the live one; the snapshot itself is
            /// carried unchanged to the nested projection merges.
            global_ctx->base_data_settings = std::move(base_data_settings_);
            global_ctx->frozen_mutations_snapshot = std::move(frozen_mutations_snapshot_);
            global_ctx->data_settings = global_ctx->data->applySettingsChanges(
                global_ctx->base_data_settings, global_ctx->projection ? &global_ctx->projection->settings_changes : nullptr);

            auto prepare_stage_ctx = std::make_shared<ExecuteAndFinalizeHorizontalPartRuntimeContext>();
            (*stages.begin())->setRuntimeContext(std::move(prepare_stage_ctx), global_ctx);
        }

    MergeTreeData::MutableDataPartPtr takeResultPart() { return std::exchange(global_ctx->result_part, nullptr); }

    MergeTreeData::MutableDataPartPtr getUnfinishedPart()
    {
        if (global_ctx)
            return global_ctx->new_data_part;
        return nullptr;
    }

    [[nodiscard]] PlainMarksByName releaseCachedMarks() const
    {
        PlainMarksByName res;
        std::swap(global_ctx->cached_marks, res);
        return res;
    }

    [[nodiscard]] PlainMarksByName releaseCachedIndexMarks() const
    {
        PlainMarksByName res;
        std::swap(global_ctx->cached_index_marks, res);
        return res;
    }

    std::map<String, UInt64> grabProjectionsMergeTime()
    {
        return std::move(global_ctx->projections_merge_time);
    }

    bool execute();

    void setMergeCheckpoint(MergeCheckpointPtr checkpoint) { global_ctx->checkpoint = std::move(checkpoint); }

    void cancel() noexcept;

    /// The snapshot the merge read its sources' delete bitmaps at.
    [[nodiscard]] const DeleteBitmapSnapshot & getDeleteBitmapSnapshot() const
    {
        chassert(global_ctx->delete_bitmap_snapshot);
        return *global_ctx->delete_bitmap_snapshot;
    }
    /// Where each source row landed in the merged part; built for every unique-key merge.
    [[nodiscard]] const MergedPartOffsets & getUniqueKeyMergedPartOffsets() const;

private:
    struct IStage;
    using StagePtr = std::shared_ptr<IStage>;

    struct IStageRuntimeContext {};
    using StageRuntimeContextPtr = std::shared_ptr<IStageRuntimeContext>;

    struct IStage
    {
        virtual void setRuntimeContext(StageRuntimeContextPtr local, StageRuntimeContextPtr global) = 0;
        virtual StageRuntimeContextPtr getContextForNextStage() = 0;
        [[nodiscard]] virtual ProfileEvents::Event getTotalTimeProfileEvent() const = 0;
        virtual bool execute() = 0;
        virtual void cancel() noexcept = 0;
        virtual ~IStage() = default;
    };

    /// How the merge may reduce the number of rows.
    enum class RowsReduction : uint8_t
    {
        /// The merge keeps all source rows.
        None,
        /// The merge may drop source rows, but never changes values of the surviving rows or their relative order within one part.
        /// Text indexes and projections with `_parent_part_offset` can be merged, with `MergedPartOffsetsWithDrops` recording the dropped rows.
        OnlyDrops,
        /// The merge may drop, aggregate or rewrite rows.
        Any,
    };

    /// By default this context is uninitialized, but some variables has to be set after construction,
    /// some variables are used in a process of execution
    /// Proper initialization is responsibility of the author
    struct GlobalRuntimeContext : public IStageRuntimeContext
    {
        TableLockHolder * holder{};
        MergeList::Entry * merge_entry{nullptr};
        /// If not null, use this instead of the global MergeList::Entry. This is for merging projections.
        std::unique_ptr<MergeListElement> projection_merge_list_element;
        MergeListElement * merge_list_element_ptr{nullptr};
        MergeTreeData * data{nullptr};
        MergeTreeSettingsPtr data_settings;
        /// The table-level settings snapshot `data_settings` is derived from (without any projection's
        /// WITH SETTINGS applied), passed on to the nested merges of the projections.
        MergeTreeSettingsPtr base_data_settings;
        /// If not null, the snapshot of pending mutations the caller priced this merge's memory reservation
        /// against; the merge applies exactly these mutations instead of taking a fresh snapshot.
        MergeTreeData::MutationsSnapshotPtr frozen_mutations_snapshot;
        MergeTreeDataMergerMutator * mutator{nullptr};
        PartitionActionBlocker * merges_blocker{nullptr};
        ActionBlocker * ttl_merges_blocker{nullptr};
        StorageSnapshotPtr storage_snapshot{nullptr};
        StorageMetadataPtr metadata_snapshot{nullptr};
        FutureMergedMutatedPartPtr future_part{nullptr};
        std::vector<AlterConversionsPtr> alter_conversions;
        ProjectionDescriptionRawPtr projection{nullptr};
        /// This will be either nullptr or new_data_part, so raw pointer is ok.
        IMergeTreeDataPart * parent_part{nullptr};
        MergedPartOffsetsPtr merged_part_offsets;
        ContextPtr context{nullptr};
        time_t time_of_merge{0};
        ReservationSharedPtr space_reservation{nullptr};
        DiskPtr disk{nullptr};
        bool deduplicate{false};
        Names deduplicate_by_columns{};
        bool cleanup{false};
        bool vertical_lightweight_delete{false};
        /// When true, all source parts are fully expired (MergeType::TTLDrop).
        /// The data pipeline is skipped entirely — no readers are opened,
        /// no buffers allocated, and the result is an empty part.
        bool ttl_drop_short_circuit{false};
        CompressionCodecPtr compression_codec{nullptr};
        /// T when `compression_codec` came from an explicit (non-`Default`) `RECOMPRESS` TTL. Adaptive codec selection must not override it.
        bool is_explicit_recompression{false};

        NamesAndTypesList gathering_columns{};
        NameSet merge_required_columns{};
        NamesAndTypesList merging_columns{};
        /// Subcolumns used by the merging algorithm, read in addition to `merging_columns`.
        Names merging_subcolumns{};
        NamesAndTypesList merging_columns_expired_by_ttl{};
        NamesAndTypesList storage_columns{};
        NamesAndTypesList virtual_columns{};
        NamesAndTypesList storage_columns_expired_by_ttl{};
        NamesAndTypesList minmax_idx_columns{};

        MergedBlockOutputStream::GatheredData gathered_data{};
        std::unordered_map<String, ColumnsStatistics> statistics_to_build_by_part;

        IndicesDescription merging_skip_indexes;
        std::unordered_map<String, IndicesDescription> skip_indexes_by_column;

        IndicesDescription text_indexes_to_merge;
        MutableDataPartStoragePtr temporary_text_index_storage;
        std::unordered_map<String, std::vector<BuildTextIndexTransformPtr>> build_text_index_transforms;

        MergeAlgorithm chosen_merge_algorithm{MergeAlgorithm::Undecided};

        std::vector<ProjectionDescriptionRawPtr> projections_to_rebuild{};
        std::vector<ProjectionDescriptionRawPtr> projections_to_merge{};
        std::map<String, MergeTreeData::DataPartsVector> projections_to_merge_parts{};

        /// Whether any projection to rebuild needs _block_number / _block_offset in the horizontal phase.
        bool need_block_number_in_merge{false};
        bool need_block_offset_in_merge{false};

        std::unique_ptr<MergeStageProgress> horizontal_stage_progress{nullptr};
        std::unique_ptr<MergeStageProgress> column_progress{nullptr};

        std::shared_ptr<MergedBlockOutputStream> to{nullptr};
        QueryPipeline merged_pipeline;
        std::unique_ptr<PullingPipelineExecutor> merging_executor;

        MergeTreeData::MutableDataPartPtr new_data_part{nullptr};

        /// If lightweight delete mask is present then some input rows are filtered out right after reading.
        std::shared_ptr<std::atomic<size_t>> input_rows_filtered{std::make_shared<std::atomic<size_t>>(0)};
        size_t rows_written{0};
        UInt64 watch_prev_elapsed{0};

        std::map<String, UInt64> projections_merge_time;

        /// The finished part until the owner takes it. `cancel` rolls back a part that is still here.
        MergeTreeData::MutableDataPartPtr result_part;

        WrittenOffsetSubstreams written_offset_substreams{};
        /// One per merge, i.e. per part directory: shared by the horizontal writer, every vertical
        /// per-column writer and MergeTextIndexesTask.
        StreamBaseManifestPtr stream_base_manifest{std::make_shared<StreamBaseManifest>()};
        PlainMarksByName cached_marks;
        PlainMarksByName cached_index_marks;

        MergeCheckpointPtr checkpoint;
        MergeCheckpointIdentity checkpoint_identity;
        std::optional<size_t> resumed_columns;

        MergeTreeTransactionPtr txn;
        String suffix;
        MergeTreeData::MergingParams merging_params{};

        scope_guard temporary_directory_lock;

        UInt64 prev_elapsed_ms{0};

        /// Whether the merge actually reduces rows is not known until the horizontal stage is finished.
        RowsReduction rows_reduction{RowsReduction::None};

        /// Text indexes are rebuilt for the resulting part instead of being merged.
        bool rebuild_text_indexes{false};

        bool is_unique_key_merge{false};
        DeleteBitmapSnapshotPtr delete_bitmap_snapshot;

        // will throw an exception if merge was cancelled in any way.
        void checkOperationIsNotCanceled() const;
        bool isCancelled() const;
    };

    using GlobalRuntimeContextPtr = std::shared_ptr<GlobalRuntimeContext>;

    /// By default this context is uninitialized, but some variables has to be set after construction,
    /// some variables are used in a process of execution
    /// Proper initialization is responsibility of the author
    struct ExecuteAndFinalizeHorizontalPartRuntimeContext : public IStageRuntimeContext
    {
        bool need_remove_expired_values{false};
        bool force_ttl{false};
        std::shared_ptr<RowsSourcesTemporaryFile> rows_sources_temporary_file;
        /// Set if `finalizeRowsSources` rewrites `rows_sources`: the merging algorithm writes here instead of `rows_sources_temporary_file`.
        std::shared_ptr<RowsSourcesTemporaryFile> merged_rows_sources;
        /// For a vertical merge with TTL: which of the rows the merging algorithm emits `TTLTransform` drops.
        std::shared_ptr<TemporaryDataBuffer> ttl_skip_flags;
        std::optional<ColumnSizeEstimator> column_sizes{};

        /// For projections to rebuild
        using ProjectionNameToItsBlocks = std::map<String, MergeTreeData::MutableDataPartsVector>;
        ProjectionNameToItsBlocks projection_parts;
        std::move_iterator<ProjectionNameToItsBlocks::iterator> projection_parts_iterator;

        /// Pre-calculate squash: accumulates raw source blocks before calling calculate().
        /// Shared across all projections since they all consume the same source blocks.
        /// Only the columns required by at least one projection are squashed, so wide
        /// source columns no projection reads are not retained in memory until the
        /// squash boundary.
        std::optional<Squashing> pre_calculate_squash;
        NameSet pre_calculate_required_columns;
        UInt64 pre_calculate_starting_offset{0};

        /// Post-calculate squash: accumulates calculated projection blocks before writing.
        std::vector<Squashing> projection_squashes;
        size_t projection_block_num = 0;
        std::map<String, UInt64> projections_rebuild_elapsed_ns;
        ExecutableTaskPtr merge_projection_parts_task_ptr;
        BuildStatisticsTransformMap build_statistics_transforms;

        size_t initial_reservation{0};
        bool read_with_direct_io{false};

        std::function<bool()> merge_cancelled{};

        /// Local variables for this stage
        size_t sum_input_rows_upper_bound{0};
        size_t sum_compressed_bytes_upper_bound{0};
        size_t sum_uncompressed_bytes_upper_bound{0};
        bool blocks_are_granules_size{false};

        LoggerPtr log{getLogger("MergeTask::PrepareStage")};

        /// Dependencies for next stages
        std::list<DB::NameAndTypePair>::const_iterator it_name_and_type;
        bool need_sync{false};
        UInt64 elapsed_execute_ns{0};
    };

    using ExecuteAndFinalizeHorizontalPartRuntimeContextPtr = std::shared_ptr<ExecuteAndFinalizeHorizontalPartRuntimeContext>;

    struct ExecuteAndFinalizeHorizontalPart : public IStage
    {
        bool execute() override;
        void cancel() noexcept override;

        [[nodiscard]] bool prepare() const;
        [[nodiscard]] bool executeImpl() const;
        void finalize() const;
        /// Checks the `rows_sources` of a vertical merge; if the merging algorithm wrote `merged_rows_sources`, rewrites it into the final one.
        [[nodiscard]] bool finalizeRowsSources() const;
        /// Each part's `_row_exists` without the mask, for `rewriteRowsSources`; empty unless `vertical_lightweight_delete`.
        [[nodiscard]] std::vector<QueryPipeline> createPipelinesForReadingRowExists() const;

        /// NOTE: Using pointer-to-member instead of std::function and lambda makes stacktraces much more concise and readable
        using ExecuteAndFinalizeHorizontalPartSubtasks = std::array<bool(ExecuteAndFinalizeHorizontalPart::*)()const, 4>;

        const ExecuteAndFinalizeHorizontalPartSubtasks subtasks
        {
            &ExecuteAndFinalizeHorizontalPart::prepare,
            &ExecuteAndFinalizeHorizontalPart::executeImpl,
            &ExecuteAndFinalizeHorizontalPart::finalizeRowsSources,
            &ExecuteAndFinalizeHorizontalPart::executeMergeProjections
        };

        ExecuteAndFinalizeHorizontalPartSubtasks::const_iterator subtasks_iterator = subtasks.begin();

        void prepareProjectionsToMergeAndRebuild() const;
        void calculateProjections(const Block & block, UInt64 starting_offset) const;
        void calculateProjectionForBlock(size_t projection_idx, const Block & block, UInt64 starting_offset) const;
        void finalizeProjections() const;
        void constructTaskForProjectionPartsMerge() const;
        [[nodiscard]] bool executeMergeProjections() const;

        [[nodiscard]] MergeAlgorithm chooseMergeAlgorithm() const;
        [[nodiscard]] bool canCheckpointVerticalMerge() const;
        /// Whether `TTLTransform` writes `ttl_skip_flags` for the rewrite of `rows_sources`.
        [[nodiscard]] bool recordsTTLSkipFlags() const;

        struct SavedCheckpointLoadResult
        {
            MergeCheckpointState state;
            MergedBlockOutputStream::FinishedColumns finished_columns;
        };
        /// Read and check the saved checkpoint, or discard it and throw.
        [[nodiscard]] SavedCheckpointLoadResult readSavedCheckpoint() const;

        void createMergedStream() const;
        void extractMergingAndGatheringColumns(const std::unordered_set<String> & exclude_index_names) const;

        void setRuntimeContext(StageRuntimeContextPtr local, StageRuntimeContextPtr global) override
        {
            ctx = static_pointer_cast<ExecuteAndFinalizeHorizontalPartRuntimeContext>(local);
            global_ctx = static_pointer_cast<GlobalRuntimeContext>(global);
        }

        StageRuntimeContextPtr getContextForNextStage() override;
        [[nodiscard]] ProfileEvents::Event getTotalTimeProfileEvent() const override { return ProfileEvents::MergeHorizontalStageTotalMilliseconds; }

        ExecuteAndFinalizeHorizontalPartRuntimeContextPtr ctx;
        GlobalRuntimeContextPtr global_ctx;
    };

    /// By default this context is uninitialized, but some variables has to be set after construction,
    /// some variables are used in a process of execution
    /// Proper initialization is responsibility of the author
    struct VerticalMergeRuntimeContext : public IStageRuntimeContext
    {
        /// Begin dependencies from previous stage
        std::shared_ptr<RowsSourcesTemporaryFile> rows_sources_temporary_file;
        std::optional<ColumnSizeEstimator> column_sizes;
        std::list<DB::NameAndTypePair>::const_iterator it_name_and_type;
        bool read_with_direct_io{false};
        bool need_sync{false};
        /// End dependencies from previous stages

        enum class State : uint8_t
        {
            NEED_PREPARE,
            NEED_EXECUTE,
            NEED_FINISH
        };
        State vertical_merge_one_column_state{State::NEED_PREPARE};

        Float64 progress_before = 0;
        std::unique_ptr<MergedColumnOnlyOutputStream> column_to{nullptr};

        /// Used for prefetching. Right before starting merge of a column we create a pipeline for the next column
        /// and it initiates prefetching of the first range of that column.
        struct PreparedColumnPipeline
        {
            QueryPipeline pipeline;
            MergeTreeIndices indexes_to_recalc;
            BuildStatisticsTransformMap build_statistics_transforms;
        };

        std::optional<PreparedColumnPipeline> prepared_pipeline;
        size_t max_delayed_streams = 0;
        bool use_prefetch = false;
        std::list<std::unique_ptr<MergedColumnOnlyOutputStream>> delayed_streams;
        size_t column_elems_written{0};
        QueryPipeline column_parts_pipeline;
        std::unique_ptr<PullingPipelineExecutor> executor;
        BuildStatisticsTransformMap build_statistics_transforms;
        UInt64 elapsed_execute_ns{0};
        Stopwatch since_checkpoint;
    };

    using VerticalMergeRuntimeContextPtr = std::shared_ptr<VerticalMergeRuntimeContext>;

    struct VerticalMergeStage : public IStage
    {
        bool execute() override;
        void cancel() noexcept override;

        void setRuntimeContext(StageRuntimeContextPtr local, StageRuntimeContextPtr global) override
        {
            ctx = static_pointer_cast<VerticalMergeRuntimeContext>(local);
            global_ctx = static_pointer_cast<GlobalRuntimeContext>(global);
        }
        StageRuntimeContextPtr getContextForNextStage() override;
        [[nodiscard]] ProfileEvents::Event getTotalTimeProfileEvent() const override { return ProfileEvents::MergeVerticalStageTotalMilliseconds; }

        [[nodiscard]] bool prepareVerticalMergeForAllColumns() const;
        [[nodiscard]] bool executeVerticalMergeForAllColumns() const;
        [[nodiscard]] bool finalizeVerticalMergeForAllColumns() const;

        /// NOTE: Using pointer-to-member instead of std::function and lambda makes stacktraces much more concise and readable
        using VerticalMergeStageSubtasks = std::array<bool(VerticalMergeStage::*)()const, 3>;

        const VerticalMergeStageSubtasks subtasks
        {
            &VerticalMergeStage::prepareVerticalMergeForAllColumns,
            &VerticalMergeStage::executeVerticalMergeForAllColumns,
            &VerticalMergeStage::finalizeVerticalMergeForAllColumns
        };

        VerticalMergeStageSubtasks::const_iterator subtasks_iterator = subtasks.begin();

        void prepareVerticalMergeForOneColumn() const;
        [[nodiscard]] bool executeVerticalMergeForOneColumn() const;
        void finalizeVerticalMergeForOneColumn() const;
        void saveCheckpoint() const;

        [[nodiscard]] VerticalMergeRuntimeContext::PreparedColumnPipeline createPipelineForReadingOneColumn(const String & column_name) const;

        VerticalMergeRuntimeContextPtr ctx;
        GlobalRuntimeContextPtr global_ctx;
    };

    struct MergeTextIndexRuntimeContext : IStageRuntimeContext
    {
        bool need_sync{false};
        UInt64 elapsed_execute_ns{0};
        std::vector<MergeTextIndexesTaskPtr> merge_tasks;
    };

    using MergeTextIndexRuntimeContextPtr = std::shared_ptr<MergeTextIndexRuntimeContext>;

    struct MergeTextIndexStage : IStage
    {
        bool execute() override;
        void cancel() noexcept override;

        void setRuntimeContext(StageRuntimeContextPtr local, StageRuntimeContextPtr global) override
        {
            ctx = static_pointer_cast<MergeTextIndexRuntimeContext>(local);
            global_ctx = static_pointer_cast<GlobalRuntimeContext>(global);
        }

        StageRuntimeContextPtr getContextForNextStage() override;
        [[nodiscard]] ProfileEvents::Event getTotalTimeProfileEvent() const override { return ProfileEvents::MergeTextIndexStageTotalMilliseconds; }

        [[nodiscard]] bool prepare() const;
        [[nodiscard]] bool execute() const;
        [[nodiscard]] bool finalize() const;

        /// NOTE: Using pointer-to-member instead of std::function and lambda makes stacktraces much more concise and readable
        using MergeTextIndexStageSubtasks = std::array<bool(MergeTextIndexStage::*)()const, 3>;

        const MergeTextIndexStageSubtasks subtasks
        {
            &MergeTextIndexStage::prepare,
            &MergeTextIndexStage::execute,
            &MergeTextIndexStage::finalize,
        };

        MergeTextIndexStageSubtasks::const_iterator subtasks_iterator = subtasks.begin();
        MergeTextIndexRuntimeContextPtr ctx;
        GlobalRuntimeContextPtr global_ctx;

        [[nodiscard]] std::vector<TextIndexSegment> getTextIndexSegments(const String & part_name, const String & index_name, size_t part_idx) const;
    };

    /// By default this context is uninitialized, but some variables has to be set after construction,
    /// some variables are used in a process of execution
    /// Proper initialization is responsibility of the author
    struct MergeProjectionsRuntimeContext : public IStageRuntimeContext
    {
        /// Only one dependency
        bool need_sync{false};

        using MergeTasks = std::deque<MergeTaskPtr>;
        MergeTasks tasks_for_projections;
        MergeTasks::iterator projections_iterator;
        /// The parts of the projections merged so far. A finished projection task is released right away
        /// (its slot in `tasks_for_projections` is reset), so the buffers its writer still holds are freed
        /// before the next projection runs.
        std::vector<MergeTreeData::MutableDataPartPtr> merged_projection_parts;

        LoggerPtr log{getLogger("MergeTask::MergeProjectionsStage")};
        UInt64 elapsed_execute_ns{0};

        /// Accumulate per-projection merge time in nanoseconds to avoid truncation
        /// when individual execute() steps take less than 1ms.
        /// Converted to milliseconds only when a projection finishes.
        std::map<String, UInt64> projections_merge_elapsed_ns;
    };

    using MergeProjectionsRuntimeContextPtr = std::shared_ptr<MergeProjectionsRuntimeContext>;

    struct MergeProjectionsStage : public IStage
    {
        bool execute() override;

        void cancel() noexcept override;

        void setRuntimeContext(StageRuntimeContextPtr local, StageRuntimeContextPtr global) override
        {
            ctx = static_pointer_cast<MergeProjectionsRuntimeContext>(local);
            global_ctx = static_pointer_cast<GlobalRuntimeContext>(global);
        }

        StageRuntimeContextPtr getContextForNextStage() override;
        [[nodiscard]] ProfileEvents::Event getTotalTimeProfileEvent() const override { return ProfileEvents::MergeProjectionStageTotalMilliseconds; }

        [[nodiscard]] bool prepareProjections() const;
        [[nodiscard]] bool executeProjections() const;
        [[nodiscard]] bool finalizeProjectionsAndWholeMerge() const;

        /// NOTE: Using pointer-to-member instead of std::function and lambda makes stacktraces much more concise and readable
        using MergeProjectionsStageSubtasks = std::array<bool(MergeProjectionsStage::*)()const, 3>;

        const MergeProjectionsStageSubtasks subtasks
        {
            &MergeProjectionsStage::prepareProjections,
            &MergeProjectionsStage::executeProjections,
            &MergeProjectionsStage::finalizeProjectionsAndWholeMerge
        };

        MergeProjectionsStageSubtasks::const_iterator subtasks_iterator = subtasks.begin();

        MergeProjectionsRuntimeContextPtr ctx;
        GlobalRuntimeContextPtr global_ctx;
    };

    GlobalRuntimeContextPtr global_ctx;

    using Stages = std::array<StagePtr, 4>;

    const Stages stages
    {
        std::make_shared<ExecuteAndFinalizeHorizontalPart>(),
        std::make_shared<VerticalMergeStage>(),
        std::make_shared<MergeTextIndexStage>(),
        std::make_shared<MergeProjectionsStage>()
    };

    Stages::const_iterator stages_iterator = stages.begin();

    static bool enabledBlockNumberColumn(GlobalRuntimeContextPtr global_ctx);
    static bool enabledBlockOffsetColumn(GlobalRuntimeContextPtr global_ctx);
    static void addGatheringColumn(GlobalRuntimeContextPtr global_ctx, const String & name, const DataTypePtr & type);
    static void addMergingColumn(GlobalRuntimeContextPtr global_ctx, const String & name, const DataTypePtr & type);
    static bool hasLightweightDelete(const FutureMergedMutatedPartPtr & future_part);
    static bool isVerticalLightweightDelete(const GlobalRuntimeContext & global_ctx);
    static RowsReduction getRowsReduction(const GlobalRuntimeContext & global_ctx, const ExecuteAndFinalizeHorizontalPartRuntimeContext & ctx);
    static bool needRebuildTextIndexes(const GlobalRuntimeContext & global_ctx);
    static bool canVerticalTTLDelete(const GlobalRuntimeContext & global_ctx);
    static MergeCheckpointIdentity makeMergeCheckpointIdentity(const GlobalRuntimeContext & global_ctx);
    /// Copies `rows_sources` from `in` to `out`, skipping the rows dropped outside the merging algorithm; returns the kept row count.
    static size_t rewriteRowsSources(
        ReadBuffer & in,
        WriteBuffer & out,
        std::vector<QueryPipeline> row_exists_per_part,
        std::unique_ptr<ReadBuffer> ttl_skip_flags,
        const GlobalRuntimeContext & global_ctx);
    static void addSkipIndexesExpressionSteps(QueryPlan & plan, const IndicesDescription & indices_description, const GlobalRuntimeContextPtr & global_ctx);
    static void addBuildTextIndexesStep(QueryPlan & plan, const IMergeTreeDataPart & data_part, const GlobalRuntimeContextPtr & global_ctx);
    static void mergeBuiltStatistics(BuildStatisticsTransformMap && build_statistics_transforms, const GlobalRuntimeContextPtr & global_ctx);
    static BuildStatisticsTransformPtr addBuildStatisticsStep(QueryPlan & plan, const IMergeTreeDataPart & data_part, const GlobalRuntimeContextPtr & global_ctx);
};

/// Rolls back the uncommitted transaction of `storage`, removing the blobs it has uploaded; logs a failure.
void tryUndoTransaction(IDataPartStorage & storage) noexcept;

/// FIXME
[[ maybe_unused]] static MergeTreeData::MutableDataPartPtr executeHere(MergeTaskPtr task)
{
    try
    {
        while (task->execute()) {}
    }
    catch (...)
    {
        task->cancel();
        throw;
    }
    return task->takeResultPart();
}

}
