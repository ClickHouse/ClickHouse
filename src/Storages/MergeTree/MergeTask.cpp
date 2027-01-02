#include <base/pathToString.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterWide.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/NestedDefaultsReconciliation.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/SubcolumnCodecs.h>

#include <memory>
#include <fmt/format.h>

#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <Disks/SingleDiskVolume.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Merges/AggregatingSortedTransform.h>
#include <Processors/Merges/CoalescingSortedTransform.h>
#include <Processors/Merges/CollapsingSortedTransform.h>
#include <Processors/Merges/GraphiteRollupSortedTransform.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Processors/Merges/ReplacingSortedTransform.h>
#include <Processors/Merges/SummingSortedTransform.h>
#include <Processors/Merges/VersionedCollapsingTransform.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtractColumnsStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Transforms/NestedElementsValidationTransform.h>
#include <Processors/Transforms/TTLTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeProjectionPartsTask.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RowsSourcesTemporaryFile.h>
#include <Storages/MergeTree/TextIndexUtils.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyMergedIndex.h>
#include <fmt/ranges.h>
#include <Common/DimensionalMetrics.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Jemalloc.h>
#include <Common/SipHash.h>
#include <Common/ThreadStatus.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/Logger.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include "config.h"

#ifndef NDEBUG
    #include <Processors/Transforms/CheckSortedTransform.h>
#endif

#if CLICKHOUSE_CLOUD
    #include <Interpreters/FileCache/FileCacheFactory.h>
    #include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#endif
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Common/VectorWithMemoryTracking.h>


namespace ProfileEvents
{
    extern const Event Merge;
    extern const Event MergeSourceParts;
    extern const Event MergeWrittenRows;
    extern const Event MergedColumns;
    extern const Event GatheredColumns;
    extern const Event MergeTotalMilliseconds;
    extern const Event MergeExecuteMilliseconds;
    extern const Event MergeHorizontalStageExecuteMilliseconds;
    extern const Event MergeVerticalStageExecuteMilliseconds;
    extern const Event MergeTextIndexStageExecuteMilliseconds;
    extern const Event MergeProjectionStageExecuteMilliseconds;
    extern const Event MergeTreeDataWriterStatisticsCalculationMicroseconds;
    extern const Event MergedProjections;
    extern const Event RebuiltProjections;
    extern const Event MergedTextIndexes;
    extern const Event RebuiltTextIndexes;
    extern const Event MergeCheckpointsResumed;
    extern const Event MergeCheckpointable;
    extern const Event MergeNonCheckpointable;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForMerge;
}

namespace DimensionalMetrics
{
    extern MetricFamily & MergeFailures;
}

namespace DB
{

namespace FailPoints
{
    extern const char merge_checkpoint_abort_before_last_column[];
    extern const char merge_checkpoint_pause_after_column[];
    extern const char merge_checkpoint_pause_before_column_commit[];
    extern const char merge_task_projection_stage_pause[];
    extern const char merge_task_pause_after_temporary_directory_created[];
    extern const char merge_task_pause_after_reserving_tmp_dir[];
    extern const char merge_mutate_task_pause_after_part_handoff[];
    extern const char merge_task_throw_while_preparing_next_column[];
    extern const char merge_task_cancel_before_finalize_part[];
}

namespace Setting
{
    extern const SettingsBool compile_sort_description;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsUInt64 min_count_to_compile_sort_description;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsBool allow_vertical_merges_from_compact_to_wide_parts;
    extern const MergeTreeSettingsMilliseconds background_task_preferred_step_execution_time_ms;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsUInt64 enable_vertical_merge_algorithm;
    extern const MergeTreeSettingsBool materialize_projections_on_merge;
    extern const MergeTreeSettingsUInt64 merge_max_block_size_bytes;
    extern const MergeTreeSettingsNonZeroUInt64 merge_max_block_size;
    extern const MergeTreeSettingsBool merge_use_batch_sorting_queue;
    extern const MergeTreeSettingsUInt64 min_merge_bytes_to_use_direct_io;
    extern const MergeTreeSettingsBool persist_ttl_merge_times;
    extern const MergeTreeSettingsBool compute_exact_num_defaults_for_sparse_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_bytes_to_activate;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_columns_to_activate;
    extern const MergeTreeSettingsUInt64 vertical_merge_algorithm_min_rows_to_activate;
    extern const MergeTreeSettingsBool vertical_merge_remote_filesystem_prefetch;
    extern const MergeTreeSettingsBool materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsString exclude_materialize_skip_indexes_on_merge;
    extern const MergeTreeSettingsBool prewarm_mark_cache;
    extern const MergeTreeSettingsBool use_const_adaptive_granularity;
    extern const MergeTreeSettingsUInt64 max_merge_delayed_streams_for_parallel_write;
    extern const MergeTreeSettingsSeconds merge_checkpoints_min_interval_seconds;
    extern const MergeTreeSettingsBool ttl_only_drop_parts;
    extern const MergeTreeSettingsBool vertical_merge_optimize_lightweight_delete;
    extern const MergeTreeSettingsBool vertical_merge_optimize_ttl_delete;
    extern const MergeTreeSettingsUInt64Auto merge_max_dynamic_subcolumns_in_wide_part;
    extern const MergeTreeSettingsUInt64Auto merge_max_dynamic_subcolumns_in_compact_part;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
    extern const MergeTreeSettingsMergeTreeStringSerializationVersion string_serialization_version;
    extern const MergeTreeSettingsMergeTreeNullableSerializationVersion nullable_serialization_version;
    extern const MergeTreeSettingsBool materialize_statistics_on_merge;
    extern const MergeTreeSettingsString exclude_materialize_statistics_on_merge;
    extern const MergeTreeSettingsBool propagate_types_serialization_versions_to_nested_types;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version;
    extern const MergeTreeSettingsBool merge_text_indexes_and_projections_on_delete_only_merges;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int FAULT_INJECTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

/** Metadata of a merged patch part: the structure of its sources at their lowest metadata version, with the codecs
  * of the table columns they store.
  *
  * The synthetic metadata of a patch part describes only the patch's own structure and is shared by every
  * patch of that structure, so it carries no metadata version, and the merged patch would be written at
  * version 0: behind every metadata mutation there has ever been. `ReplicatedMergeTree` applies a pending
  * `RENAME COLUMN` on read to every part whose metadata version predates it, so the merged patch would be
  * looked up under the column's old name and the updates it carries would become invisible again until the
  * rename materialized, which is the bug `updateLightweightImpl` avoids for a freshly written patch by
  * stamping it with the table's version.
  *
  * The merged patch keeps the structure of its sources: a rename of a column that the patch stores puts
  * patches written before and after it in different partitions, so all the sources are on the same side of
  * every such rename, and so is any version between theirs. The lowest one is what the mutations snapshot
  * of this merge takes for `min_part_metadata_version`, so the result carries exactly what its sources did.
  *
  * The exception is a name reused by `RENAME COLUMN a TO b, ADD COLUMN a`: patches of the old and of the new
  * `a` of the same type share a partition. That case is already wrong for ordinary parts, because a pending
  * rename does not fence its source name the way `DROP COLUMN` does in `AlterConversions`, and it is no worse
  * here than with the version 0 the merged patch had before.
  */
StorageMetadataPtr getMergedPatchMetadata(
    const FutureMergedMutatedPart & future_part, const StorageMetadataPtr & table_metadata, const MergeTreeData & data, const ContextPtr & context,
    size_t total_size_bytes_compressed, time_t time_of_merge)
{
    int32_t metadata_version = std::numeric_limits<int32_t>::max();
    for (const auto & part : future_part.parts)
        metadata_version = std::min(metadata_version, part->getMetadataVersion());

    auto patch_metadata = std::make_shared<StorageInMemoryMetadata>(*future_part.parts.front()->getMetadataSnapshot());
    patch_metadata->setMetadataVersion(metadata_version);

    /// The sources keep the names of the table at their metadata version.
    auto table_mutations_snapshot = data.getMutationsSnapshot(
        {.metadata_version = table_metadata->getMetadataVersion(), .min_part_metadata_version = metadata_version});
    AlterConversions renames(
        table_mutations_snapshot->getOnFlyMutationCommandsForPart(future_part.parts.front()), PatchPartsForReader{}, context);
    /// A patch part has no TTL, so its default codec depends only on its size and the settings.
    const auto default_codec = data.getCompressionCodecForPart(patch_metadata, total_size_bytes_compressed, {}, time_of_merge).codec;
    const auto & table_columns = table_metadata->getColumns();
    for (const auto & name : patch_metadata->columns.getAll().getNames())
    {
        const auto * table_column = table_columns.tryGet(renames.columnHasNewName(name) ? renames.getColumnNewName(name) : name);
        if (table_column)
            patch_metadata->columns.modify(name, [&](ColumnDescription & column) { setPartColumnCodecs(column, *table_column, default_codec); });
    }

    return patch_metadata;
}

}

/// Transform that builds statistics for columns and doesn't change the chunk.
class BuildStatisticsTransform final : public ISimpleTransform
{
public:
    BuildStatisticsTransform(
        SharedHeader header,
        ColumnsStatistics statistics_to_build_)
        : ISimpleTransform(header, header, false)
        , statistics_to_build(std::move(statistics_to_build_))
    {
    }

    String getName() const override { return "BuildStatisticsTransform"; }

    void transform(Chunk & chunk) override
    {
        auto block = getInputPort().getHeader().cloneWithColumns(chunk.getColumns());
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergeTreeDataWriterStatisticsCalculationMicroseconds);
        statistics_to_build.buildIfExists(block);
    }

    const ColumnsStatistics & getStatistics() const { return statistics_to_build; }

private:
    ColumnsStatistics statistics_to_build;
};

class BuildStatisticsStep : public ITransformingStep
{
public:
    BuildStatisticsStep(SharedHeader input_header_, std::shared_ptr<BuildStatisticsTransform> transform_)
        : ITransformingStep(input_header_, input_header_, getTraits())
        , transform(std::move(transform_))
    {
    }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        pipeline.addTransform(transform);
    }

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    [[nodiscard]] String getName() const override { return "BuildStatistics"; }

private:
    static Traits getTraits()
    {
        return Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = true,
            }
        };
    }

    std::shared_ptr<BuildStatisticsTransform> transform;
};

class ValidateNestedArraySizesStep : public ITransformingStep
{
public:
    explicit ValidateNestedArraySizesStep(SharedHeader input_header_)
        : ITransformingStep(input_header_, input_header_, getTraits())
    {
    }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        pipeline.addSimpleTransform([](const SharedHeader & header) { return std::make_shared<NestedElementsValidationTransform>(header); });
    }

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    [[nodiscard]] String getName() const override { return "ValidateNestedArraySizes"; }

private:
    static Traits getTraits()
    {
        return Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = true,
            }
        };
    }
};

static void throwIfPipelineCancelled(const QueryPipeline & pipeline)
{
    const auto process_list_element = pipeline.getProcessListElement();
    if (!process_list_element || process_list_element->checkTimeLimitSoft())
        return;

    if (process_list_element->isKilled() && process_list_element->getCancelReason() != CancelReason::TIMEOUT)
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");

    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded");
}

static void addMissedColumnsToSerializationInfos(
    size_t num_rows_in_parts,
    const Names & part_columns,
    const ColumnsDescription & storage_columns,
    const SerializationInfo::Settings & info_settings,
    SerializationInfoByName & new_infos)
{
    NameSet part_columns_set(part_columns.begin(), part_columns.end());

    for (const auto & column : storage_columns)
    {
        if (part_columns_set.contains(column.name))
            continue;

        if (column.default_desc.kind != ColumnDefaultKind::Default)
            continue;

        if (column.default_desc.expression)
            continue;

        auto new_info = column.type->createSerializationInfo(info_settings);
        new_info->addDefaults(num_rows_in_parts);
        new_infos.emplace(column.name, std::move(new_info));
    }
}

/// Whether `part`, or a patch applied to it, stores a `Nested` array member as another type: its sizes after the conversion
/// on read are then not the sizes stored for the other members, which share one sizes stream with it in the merged part.
static bool storesNestedMemberAsNonArray(
    const MergeTreeDataPartPtr & part, const AlterConversions & conversions, const NamesAndTypesList & storage_columns)
{
    const auto & columns_in_part = part->getColumnsDescription();
    const auto patches = conversions.getAllPatches();
    for (const auto & column : storage_columns)
    {
        if (!isArray(column.type) || Nested::splitName(column.name).second.empty())
            continue;

        String name_in_part = conversions.isColumnRenamed(column.name) ? conversions.getColumnOldName(column.name) : column.name;
        if (conversions.isColumnDropped(name_in_part, /*share_nested_offsets=*/ true))
            continue;

        auto column_in_part = columns_in_part.tryGetPhysical(name_in_part);
        if (column_in_part && !isArray(column_in_part->type))
            return true;

        for (const auto & patch : patches)
        {
            const auto & patch_conversions = patch.part->getAlterConversions();
            String name_in_patch = patch_conversions && patch_conversions->isColumnRenamed(column.name)
                ? patch_conversions->getColumnOldName(column.name)
                : column.name;

            auto column_in_patch = patch.part->getColumnsDescription().tryGetPhysical(name_in_patch);
            if (column_in_patch && !isArray(column_in_patch->type))
                return true;
        }
    }
    return false;
}

bool MergeTask::GlobalRuntimeContext::isCancelled() const
{
    /// Once cancellation is detected, persist it so that subsequent checks still see it
    /// even if the merge blocker is released in between (e.g. rapid SYSTEM STOP/START MERGES toggling).
    if (merge_list_element_ptr->is_cancelled.load(std::memory_order_relaxed))
        return true;

    bool cancelled = future_part
        ? merges_blocker->isCancelledForPartition(future_part->part_info.getPartitionId())
        : merges_blocker->isCancelled();

    if (cancelled)
    {
        merge_list_element_ptr->is_cancelled.store(true, std::memory_order_relaxed);
        return true;
    }

    return false;
}

void MergeTask::GlobalRuntimeContext::checkOperationIsNotCanceled() const
{
    if (isCancelled())
    {
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");
    }
}

static String getColumnNameInStorage(
    const String & column_name, const NameSet & storage_columns, const NameSet & virtual_columns, const ColumnsDescription & table_columns)
{
    if (storage_columns.contains(column_name))
        return column_name;

    if (virtual_columns.contains(column_name))
        return column_name;

    /// A subcolumn belongs to the column that the table gives the name: next to a `JSON` column `a` and a `Tuple`
    /// column `a.x`, the subcolumn `a.x.y` is the element of `a.x`, not the path `x.y` of `a`.
    if (auto column_in_table = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
        column_in_table && column_in_table->isSubcolumn() && storage_columns.contains(column_in_table->getNameInStorage()))
        return column_in_table->getNameInStorage();

    /// If we don't have this column in storage columns, it must be a subcolumn of one of the storage columns.
    return String(Nested::getColumnFromSubcolumn(column_name, storage_columns));
}

/// PK columns are sorted and merged, ordinary columns are gathered using info from merge step
void MergeTask::ExecuteAndFinalizeHorizontalPart::extractMergingAndGatheringColumns(const std::unordered_set<String> & exclude_index_names) const
{
    const auto & sorting_key_expr = global_ctx->metadata_snapshot->getSortingKey().expression;
    Names sort_key_columns_vec = sorting_key_expr->getRequiredColumns();

    /// Collect columns used in the sorting key expressions.
    NameSet key_columns;
    const auto storage_columns = global_ctx->storage_columns.getNameSet();
    const auto virtual_columns = global_ctx->virtual_columns.getNameSet();
    for (const auto & name : sort_key_columns_vec)
        key_columns.insert(getColumnNameInStorage(name, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));

    /// Force the sign, is_deleted and version columns. A subcolumn is read on its own,
    /// so that its column can still be gathered in a vertical merge.
    const auto & merging_params = global_ctx->merging_params;
    for (const auto * column_name : {&merging_params.sign_column, &merging_params.is_deleted_column, &merging_params.version_column})
    {
        if (column_name->empty())
            continue;

        if (storage_columns.contains(*column_name))
            key_columns.emplace(*column_name);
        else
            global_ctx->merging_subcolumns.push_back(*column_name);
    }

    /// Force configured `GraphiteMergeTree` rollup columns.
    /// Generic key/minmax/dedup columns are collected separately.
    if (global_ctx->merging_params.mode == MergeTreeData::MergingParams::Graphite)
    {
        key_columns.emplace(global_ctx->merging_params.graphite_params.path_column_name);
        key_columns.emplace(global_ctx->merging_params.graphite_params.time_column_name);
        key_columns.emplace(global_ctx->merging_params.graphite_params.value_column_name);
        key_columns.emplace(global_ctx->merging_params.graphite_params.version_column_name);
    }

    /// Force to merge at least one column in case of empty key
    if (key_columns.empty())
        key_columns.emplace(global_ctx->storage_columns.front().name);

    /// Recalculate the min-max index for partition columns if the merge might reduce rows.
    /// The partition key may be calculated from a subcolumn (`PARTITION BY t.y`), which is taken from its column.
    if (global_ctx->rows_reduction != RowsReduction::None)
        for (const auto & name : global_ctx->minmax_idx_columns.getNames())
            key_columns.insert(getColumnNameInStorage(name, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));

    key_columns.insert(global_ctx->deduplicate_by_columns.begin(), global_ctx->deduplicate_by_columns.end());

    switch (global_ctx->merging_params.mode)
    {
        case MergeTreeData::MergingParams::Summing:
        case MergeTreeData::MergingParams::Aggregating:
        case MergeTreeData::MergingParams::Coalescing:
            for (const auto & column : global_ctx->storage_columns)
                key_columns.emplace(column.name);
            break;
        default:
            /// Other modes either need only key/sign/version columns already collected above,
            /// or, for `GraphiteMergeTree`, only configured rollup columns beyond
            /// the generic columns collected above.
            break;
    }

    /// Snapshot columns required by merge semantics before adding columns used only
    /// to rebuild skip indexes, projections, or TTL filters. This covers defaults
    /// for `SummingMergeTree`, `CoalescingMergeTree`, and `AggregatingMergeTree`,
    /// and configured rollup columns for `GraphiteMergeTree`.
    /// Expired required columns may later be removed from Wide parts; Compact
    /// parts keep them because per-column file removal is not applicable.
    global_ctx->merge_required_columns = key_columns;
    const auto & skip_indexes = global_ctx->metadata_snapshot->getSecondaryIndices();

    for (const auto & index : skip_indexes)
    {
        if (exclude_index_names.contains(index.name)) /// user requested to skip this index during merge
            continue;

        /// Inert indices (a removed index type kept only for attach compatibility) hold no data and
        /// cannot be recomputed. Skip them so the merge does not try to aggregate them and wedge.
        if (MergeTreeIndexFactory::instance().get(global_ctx->metadata_snapshot, index, *global_ctx->data_settings)->isInert())
            continue;

        auto index_columns = index.expression->getRequiredColumns();

        /// Calculate indexes that depend only on one column on vertical
        /// stage and other indexes on horizonatal stage of merge.
        if (index.type == "text")
        {
            global_ctx->text_indexes_to_merge.push_back(index);

            for (const auto & index_column : index_columns)
            {
                auto column_name = getColumnNameInStorage(index_column, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns());
                /// Expired inputs must be handled in the horizontal stage because they are not gathered vertically.
                /// They are needed to build the index, but must not become required physical output columns.
                if (index_columns.size() > 1 || global_ctx->new_data_part->expired_columns.contains(column_name))
                    key_columns.insert(std::move(column_name));
            }
        }
        else if (index_columns.size() == 1)
        {
            auto column_name = getColumnNameInStorage(index_columns.front(), storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns());
            global_ctx->skip_indexes_by_column[column_name].push_back(index);
        }
        else
        {
            global_ctx->merging_skip_indexes.push_back(index);

            for (const auto & index_column : index_columns)
                key_columns.insert(getColumnNameInStorage(index_column, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));
        }
    }

    for (const auto * projection : global_ctx->projections_to_rebuild)
        for (const auto & column : projection->getRequiredColumns())
            key_columns.insert(getColumnNameInStorage(column, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));

    /// The TTL step runs over the merged stream, so every TTL expression it evaluates must read
    /// from a merged column - a gathered one is missing from the block and the expression throws.
    /// Place the inputs of every TTL the step builds an algorithm for, not just the deleting ones.
    if (ctx->need_remove_expired_values && canVerticalTTLDelete(*global_ctx))
    {
        auto add_ttl_expression_columns = [&](const TTLDescription & ttl_descr)
        {
            for (const auto & col : ttl_descr.expression_columns)
                key_columns.insert(getColumnNameInStorage(col.name, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));
            for (const auto & col : ttl_descr.where_expression_columns)
                key_columns.insert(getColumnNameInStorage(col.name, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));
        };

        if (global_ctx->metadata_snapshot->hasRowsTTL())
            add_ttl_expression_columns(global_ctx->metadata_snapshot->getRowsTTL());

        for (const auto & where_ttl : global_ctx->metadata_snapshot->getRowsWhereTTLs())
            add_ttl_expression_columns(where_ttl);

        for (const auto & move_ttl : global_ctx->metadata_snapshot->getMoveTTLs())
            add_ttl_expression_columns(move_ttl);

        for (const auto & recompression_ttl : global_ctx->metadata_snapshot->getRecompressionTTLs())
            add_ttl_expression_columns(recompression_ttl);
    }

    /// A missing column recomputed from its `DEFAULT` that reads a missing array subcolumn of a `Nested`
    /// structure with shared offsets (e.g. `b_length MATERIALIZED length(n.b)`) must be computed from the
    /// value of that subcolumn reconciled with the shared offsets (see `IMergeTreeReader::evaluateMissingDefaults`).
    /// The reconciliation only happens for a requested column, so read both columns in the same step:
    /// the vertical algorithm reads every gathered column separately.
    if ((*global_ctx->data_settings)[MergeTreeSetting::share_nested_offsets])
    {
        std::unordered_map<String, size_t> array_subcolumns_by_nested_name;
        for (const auto & storage_column : global_ctx->storage_columns)
        {
            auto split = Nested::splitName(storage_column.name);
            if (!split.second.empty() && isArray(storage_column.type))
                ++array_subcolumns_by_nested_name[split.first];
        }

        auto has_shared_offsets = [&](const String & name)
        {
            auto column = global_ctx->storage_columns.tryGetByName(name);
            if (!column || !isArray(column->type))
                return false;
            auto split = Nested::splitName(name);
            if (split.second.empty())
                return false;
            auto nested_it = array_subcolumns_by_nested_name.find(split.first);
            return nested_it != array_subcolumns_by_nested_name.end() && nested_it->second >= 2;
        };

        std::vector<NameSet> part_column_names;
        part_column_names.reserve(global_ctx->future_part->parts.size());
        for (const auto & part : global_ctx->future_part->parts)
            part_column_names.emplace_back(part->getColumns().getNameSet());

        auto missing_together_in_some_part = [&](const String & lhs, const String & rhs)
        {
            return std::ranges::any_of(part_column_names, [&](const NameSet & names) { return !names.contains(lhs) && !names.contains(rhs); });
        };

        /// The stored values of a deterministic `MATERIALIZED` column are computed again from the
        /// reconciled value of its dependency, so it is read in the same step even where it is stored.
        const auto reconciled_in_some_part = getNestedColumnsReconciledInSomePart(global_ctx->storage_columns, global_ctx->future_part->parts);

        const auto & columns_desc = global_ctx->metadata_snapshot->getColumns();
        for (const auto & storage_column : global_ctx->storage_columns)
        {
            auto column_default = columns_desc.getDefault(storage_column.name);
            if (!column_default || !column_default->expression)
                continue;

            std::optional<bool> recomputed_where_stored;
            auto is_recomputed_where_stored = [&]
            {
                if (!recomputed_where_stored)
                    recomputed_where_stored = isStoredMaterializedColumnRecomputable(
                        storage_column.name, columns_desc, *global_ctx->metadata_snapshot, global_ctx->merging_params, global_ctx->context);
                return *recomputed_where_stored;
            };

            const auto dependencies = collectDefaultStorageDependencies(column_default->expression, columns_desc, storage_columns);

            bool recomputed_from_stored_values = false;
            for (const auto & dependency : dependencies)
            {
                if (dependency == storage_column.name || !has_shared_offsets(dependency))
                    continue;

                const bool recomputed = reconciled_in_some_part.contains(dependency) && is_recomputed_where_stored();
                if (recomputed || missing_together_in_some_part(storage_column.name, dependency))
                {
                    key_columns.insert(storage_column.name);
                    key_columns.insert(dependency);
                }
                recomputed_from_stored_values |= recomputed;
            }

            /// Recomputing a stored column evaluates its whole expression again, so every column the
            /// expression reads has to be in the same step, not only the reconciled one: the reader
            /// does not inject the inputs of a column the part stores. The closure is transitive
            /// through the defaults of the intermediate columns.
            if (recomputed_from_stored_values)
            {
                for (const auto & dependency : dependencies)
                    if (storage_columns.contains(dependency))
                        key_columns.insert(dependency);
            }
        }
    }

    for (auto it = global_ctx->skip_indexes_by_column.begin(); it != global_ctx->skip_indexes_by_column.end();)
    {
        auto & [column_name, indexes] = *it;

        if (!key_columns.contains(column_name))
        {
            ++it;
            continue;
        }

        for (auto & index : indexes)
            global_ctx->merging_skip_indexes.push_back(std::move(index));

        it = global_ctx->skip_indexes_by_column.erase(it);
    }

    for (const auto & column : global_ctx->storage_columns)
    {
        if (key_columns.contains(column.name))
            global_ctx->merging_columns.emplace_back(column);
        else
            global_ctx->gathering_columns.emplace_back(column);
    }

    /// Track whether any projection or index needs _block_number/_block_offset in the horizontal phase.
    global_ctx->need_block_number_in_merge |= key_columns.contains(BlockNumberColumn::name);
    global_ctx->need_block_offset_in_merge |= key_columns.contains(BlockOffsetColumn::name);
}

String MergeTask::buildTempPartBasename(const String & prefix, const String & part_name, const String & suffix)
{
    if (suffix.empty() || !suffix.starts_with(DRY_RUN_TEMP_INFIX))
        return prefix + part_name + suffix;

    /// `OPTIMIZE ... DRY RUN` leaves the result part name out: the name must not collide with the
    /// merge of those parts, and its length must not follow the part name, which is not capped. What
    /// is left is a fixed-size name, kept as short as uniqueness allows so that a dry run runs out of
    /// filename budget as late as possible - no earlier than the corresponding real merge for any
    /// part whose name is 15 characters or longer. Keeps `prefix`, which the temporary directory cleaner and the
    /// startup skip logic select by, and is never parsed back into a part name.
    return prefix + suffix;
}

bool MergeTask::isRowsTTLExpired(const IMergeTreeDataPart & part, time_t time)
{
    return part.ttl_infos.table_ttl.min != 0 && part.ttl_infos.table_ttl.max <= time;
}

bool MergeTask::ExecuteAndFinalizeHorizontalPart::prepare() const
{
    ProfileEvents::increment(ProfileEvents::Merge);
    ProfileEvents::increment(ProfileEvents::MergeSourceParts, global_ctx->future_part->parts.size());

    // projection parts have different prefix and suffix compared to normal parts.
    // E.g. `proj_a.proj` for a normal projection merge and `proj_a.tmp_proj` for a projection materialization merge.
    String local_tmp_prefix = global_ctx->parent_part ? "" : TEMP_DIRECTORY_PREFIX;

    /// Scope the temporary directory name to this server process: under `leader_election`,
    /// several processes share the data path, and the merged part name is deterministic, so
    /// after a failover the new leader could otherwise collide with a leftover temporary
    /// directory of the previous leader's in-flight merge of the same parts. Projection merges
    /// are exempt: their directories live inside the parent part's (already scoped) directory.
    /// The token goes after the prefix so that temporary-directory cleanup and the part-loading
    /// skip of `tmp*` directories keep matching by prefix. See `getPostfixForTempPartName`.
    if (!global_ctx->parent_part)
        if (const auto temp_postfix = global_ctx->data->getPostfixForTempPartName(); !temp_postfix.empty())
            local_tmp_prefix += temp_postfix + "_";

    /// Honor an explicitly supplied suffix for top-level merges too, not only projections.
    /// Real top-level merges pass an empty suffix; `OPTIMIZE ... DRY RUN` passes a unique one.
    const String local_tmp_suffix = global_ctx->suffix;

    global_ctx->checkOperationIsNotCanceled();

    /// We don't want to perform merge assigned with TTL as normal merge, so
    /// throw exception
    if (isTTLMergeType(global_ctx->future_part->merge_type) && global_ctx->ttl_merges_blocker->isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts with TTL");

    LOG_DEBUG(ctx->log, "Merging {} parts: from {} to {} into {} with storage {}",
        global_ctx->future_part->parts.size(),
        global_ctx->future_part->parts.front()->name,
        global_ctx->future_part->parts.back()->name,
        global_ctx->future_part->part_format.part_type.toString(),
        global_ctx->future_part->part_format.storage_type.toString());

    if (global_ctx->deduplicate)
    {
        if (global_ctx->deduplicate_by_columns.empty())
            LOG_DEBUG(ctx->log, "DEDUPLICATE BY all columns");
        else
            LOG_DEBUG(ctx->log, "DEDUPLICATE BY ('{}')", fmt::join(global_ctx->deduplicate_by_columns, "', '"));
    }

    global_ctx->disk = global_ctx->space_reservation->getDisk();
    auto local_tmp_part_basename = buildTempPartBasename(local_tmp_prefix, global_ctx->future_part->name, local_tmp_suffix);

    /// The `SingleDiskVolume`, `DataPartStorageOnDiskFull`, and `IMergeTreeDataPart` constructed
    /// here are stored on the merged part and live for its whole lifetime, so route them into the
    /// dedicated arena (same as `MergeTreeData::loadDataPart` / `DataPartsExchange`). The rest of
    /// `prepare` (storage snapshot, column extraction, pipeline/transform setup) is merge-lifetime
    /// scratch and is deliberately left in the default per-CPU arenas.
    /// The name is deterministic (`tmp_merge_<part>`), so claim it and reclaim a leftover of an
    /// interrupted merge. Projection merges write nested inside the parent's directory, which has no claim.
    /// A resumed merge continues in the checkpoint directory instead.
    const bool resumes_checkpoint = global_ctx->checkpoint && global_ctx->checkpoint->isSaved();
    if (!global_ctx->parent_part && !resumes_checkpoint)
        global_ctx->temporary_directory_lock = global_ctx->data->claimTemporaryPartDirectory(global_ctx->disk, local_tmp_part_basename);

    LOG_TRACE(ctx->log, "Reserved temporary directory {} for the merge", local_tmp_part_basename);

    /// Test-only: widen the window between reserving the temporary merge directory and the rest
    /// of the merge, to deterministically race two `OPTIMIZE ... DRY RUN` over the same parts.
    /// Scoped to dry-run merges so an unrelated background merge cannot consume the pause.
    if (local_tmp_suffix.starts_with(DRY_RUN_TEMP_INFIX))
        FailPointInjection::pauseFailPoint(FailPoints::merge_task_pause_after_reserving_tmp_dir);

    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

        std::optional<MergeTreeDataPartBuilder> builder;
        if (global_ctx->parent_part)
        {
            /// Non-initializing, so nothing is seeded from an existing directory.
            auto data_part_storage = global_ctx->parent_part->getDataPartStorage().getProjectionNoInitialize(local_tmp_part_basename,  /* use parent transaction */ false);
            builder.emplace(*global_ctx->data, global_ctx->future_part->name, data_part_storage, getReadSettings(), PartDirIntent::CreateFresh);
            builder->withParentPart(global_ctx->parent_part);
        }
        else if (resumes_checkpoint)
        {
            const fs::path directory = global_ctx->checkpoint->getDirectory();
            auto local_single_disk_volume
                = std::make_shared<SingleDiskVolume>("volume_" + global_ctx->future_part->name, global_ctx->disk, 0);
            builder.emplace(
                *global_ctx->data,
                global_ctx->future_part->name,
                local_single_disk_volume,
                pathToGenericString(directory.parent_path()),
                pathToGenericString(directory.filename()),
                getReadSettings(),
                PartDirIntent::OpenExisting);
            builder->withPartStorageType(global_ctx->future_part->part_format.storage_type);
            /// The checkpoint directory has no `tmp_` prefix, but the part is not committed yet.
            builder->withoutPersistedVersionMetadata();
        }
        else
        {
            auto local_single_disk_volume = std::make_shared<SingleDiskVolume>("volume_" + global_ctx->future_part->name, global_ctx->disk, 0);
            builder.emplace(global_ctx->data->getDataPartBuilder(global_ctx->future_part->name, local_single_disk_volume, local_tmp_part_basename, getReadSettings(), PartDirIntent::CreateFresh));
            builder->withPartStorageType(global_ctx->future_part->part_format.storage_type);
        }

        builder->withPartInfo(global_ctx->future_part->part_info);
        builder->withPartType(global_ctx->future_part->part_format.part_type);

        global_ctx->new_data_part = std::move(*builder).build();
    }

    {
        size_t bytes_uncompressed = 0;
        for (const auto & part : global_ctx->future_part->parts)
            bytes_uncompressed += part->getTotalColumnsSize().data_uncompressed;

        global_ctx->new_data_part->object_shared_data_serialization_version = global_ctx->data->chooseObjectSharedDataSerializationVersion(
            bytes_uncompressed, /*is_insert =*/false, global_ctx->projection);
    }
    auto data_part_storage = global_ctx->new_data_part->getDataPartStoragePtr();

    /// Top-level merges are covered by the claim above. A projection merge writes into a directory this
    /// same operation just created, so finding one means a logic bug.
    if (global_ctx->parent_part && data_part_storage->exists())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection merge directory {} already exists", data_part_storage->getFullPath());

    data_part_storage->beginTransaction();
    if (auto max_bytes_to_buffer = (*global_ctx->data_settings)[MergeTreeSetting::max_bytes_to_buffer_for_packed_part])
        data_part_storage->setTemporaryDataForTransaction(global_ctx->context->getTempDataOnDisk(), max_bytes_to_buffer);

    if (global_ctx->future_part->isResultPatch())
        global_ctx->metadata_snapshot = getMergedPatchMetadata(
            *global_ctx->future_part, global_ctx->metadata_snapshot, *global_ctx->data, global_ctx->context,
            global_ctx->merge_list_element_ptr->total_size_bytes_compressed, global_ctx->time_of_merge);

    global_ctx->storage_snapshot = std::make_shared<StorageSnapshot>(*global_ctx->data, global_ctx->metadata_snapshot);
    global_ctx->storage_columns = global_ctx->metadata_snapshot->getColumns().getAllPhysical();
    global_ctx->virtual_columns = global_ctx->metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList();

    /// The input filter, the row map and the commit's late-kill diff read the sources' bitmaps at
    /// the merge transaction's snapshot, so a kill committed after it began is a late kill. A projection
    /// sub-merge's metadata has no unique key.
    global_ctx->is_unique_key_merge = global_ctx->metadata_snapshot->hasUniqueKey();

    if (global_ctx->is_unique_key_merge)
    {
        if (!global_ctx->txn)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "UNIQUE KEY merge into {} has no transaction", global_ctx->future_part->name);
        global_ctx->delete_bitmap_snapshot = global_ctx->data->makeDeleteBitmapSnapshot(global_ctx->txn);
    }

    ctx->need_remove_expired_values = false;
    ctx->force_ttl = false;

    /// The TTL bound of a column is unknown for a part that stores it without TTL info,
    /// so the merged part must not take the bound of the other parts for that column.
    NameSet columns_without_ttl_info;
    if (global_ctx->metadata_snapshot->hasAnyColumnTTL())
    {
        for (const auto & [column, _] : global_ctx->metadata_snapshot->getColumnTTLs())
        {
            if (std::ranges::any_of(global_ctx->future_part->parts, [&](const auto & part)
                { return !part->isEmpty() && !part->ttl_infos.columns_ttl.contains(column) && part->getColumns().contains(column); }))
                columns_without_ttl_info.insert(column);
        }
    }

    for (const auto & part : global_ctx->future_part->parts)
    {
        if (columns_without_ttl_info.empty())
        {
            global_ctx->new_data_part->ttl_infos.update(part->ttl_infos);
        }
        else
        {
            auto part_ttl_infos = part->ttl_infos;
            for (const auto & column : columns_without_ttl_info)
                part_ttl_infos.columns_ttl.erase(column);
            global_ctx->new_data_part->ttl_infos.update(part_ttl_infos);
        }

        if (global_ctx->metadata_snapshot->hasAnyTTL() && !part->checkAllTTLCalculated(global_ctx->metadata_snapshot))
        {
            LOG_INFO(ctx->log, "Some TTL values were not calculated for part {}. Will calculate them forcefully during merge.", part->name);
            ctx->need_remove_expired_values = true;
            ctx->force_ttl = true;
        }
    }

    /// The merge may reconcile a `Nested` default with the shared offsets of a source part (see
    /// `reconcileEvaluatedDefaultWithSharedOffsets`), and the TTL bounds of the source parts were
    /// computed from the values before the reconciliation. If a TTL expression reads such a column,
    /// the bounds are calculated again from the values the merged part stores.
    bool ttl_reads_reconciled_column = false;
    if (global_ctx->metadata_snapshot->hasAnyTTL() && (*global_ctx->data_settings)[MergeTreeSetting::share_nested_offsets])
    {
        ttl_reads_reconciled_column = mayTTLReadReconciledNestedDefault(
            *global_ctx->metadata_snapshot,
            getNestedColumnsReconciledInSomePart(global_ctx->storage_columns, global_ctx->future_part->parts),
            global_ctx->storage_columns.getNameSet());

        if (ttl_reads_reconciled_column)
        {
            LOG_INFO(ctx->log,
                "TTL values will be calculated forcefully during merge because a TTL expression reads a `Nested` column the merge may reconcile with the shared offsets");
            ctx->need_remove_expired_values = true;
            ctx->force_ttl = true;

            /// The bounds aggregated from the source parts above are stale as well. `TTLTransform`
            /// trusts them for shortcuts that skip the evaluation of the rows (a whole part dropped
            /// by an expired rows TTL, a whole column reset by an expired column TTL), so they are
            /// discarded here and calculated from the rows the merged part stores.
            global_ctx->new_data_part->ttl_infos.resetBounds();
        }
    }

    /// A part with rows but without a calculated rows TTL adds nothing to the aggregated bound,
    /// so that bound must not decide that all merged rows have expired.
    if (global_ctx->metadata_snapshot->hasRowsTTL()
        && std::ranges::any_of(global_ctx->future_part->parts, [](const auto & part)
            { return !part->isEmpty() && part->ttl_infos.table_ttl.min == 0; }))
        global_ctx->new_data_part->ttl_infos.table_ttl = {};

    const auto & local_part_min_ttl = global_ctx->new_data_part->ttl_infos.part_min_ttl;
    if (global_ctx->metadata_snapshot->hasAnyTTL() && local_part_min_ttl && local_part_min_ttl <= global_ctx->time_of_merge)
        ctx->need_remove_expired_values = true;

    const bool has_due_ttl = ctx->need_remove_expired_values;

    if (ctx->need_remove_expired_values && global_ctx->ttl_merges_blocker->isCancelled())
    {
        LOG_INFO(ctx->log, "Part {} has values with expired TTL, but merges with TTL are cancelled.", global_ctx->new_data_part->name);
        ctx->need_remove_expired_values = false;

        /// The TTL step will not calculate the bounds, and the ones taken from the source parts may
        /// not describe the reconciled values. Leave the TTL of the merged part not calculated, so
        /// that a later merge calculates it (see `IMergeTreeDataPart::checkAllTTLCalculated`).
        if (ttl_reads_reconciled_column)
            global_ctx->new_data_part->ttl_infos = {};
    }

    /// `time_of_merge` is the same on all replicas; without the setting, drop the times to match older versions byte by byte.
    auto & new_part_ttl_infos = global_ctx->new_data_part->ttl_infos;
    if (!(*global_ctx->data_settings)[MergeTreeSetting::persist_ttl_merge_times])
    {
        new_part_ttl_infos.delete_ttl_applied_at = 0;
        new_part_ttl_infos.group_by_ttl_applied_at = 0;
        new_part_ttl_infos.recompression_ttl_applied_at = 0;
    }
    else if (global_ctx->future_part->merge_type == MergeType::TTLDelete && ctx->need_remove_expired_values)
        new_part_ttl_infos.delete_ttl_applied_at = std::max(new_part_ttl_infos.delete_ttl_applied_at, global_ctx->time_of_merge);
    else if (global_ctx->future_part->merge_type == MergeType::TTLGroupBy && ctx->need_remove_expired_values)
        new_part_ttl_infos.group_by_ttl_applied_at = std::max(new_part_ttl_infos.group_by_ttl_applied_at, global_ctx->time_of_merge);
    else if (global_ctx->future_part->merge_type == MergeType::TTLRecompress)
        new_part_ttl_infos.recompression_ttl_applied_at = std::max(new_part_ttl_infos.recompression_ttl_applied_at, global_ctx->time_of_merge);

    global_ctx->merge_list_element_ptr->is_removing_expired_values.store(
        ctx->need_remove_expired_values, std::memory_order_relaxed);

    const auto & patch_parts = global_ctx->future_part->patch_parts;

    /// Snapshot of pending mutations for the source parts, fetched once and reused for
    /// `alter_conversions` below, so the expired-columns check observes the same mutations.
    auto parts_info = MergeTreeData::getPartsSnapshotInfo(global_ctx->future_part->parts);

    Int64 min_patch_metadata_version = std::numeric_limits<Int64>::max();
    for (const auto & patch : patch_parts)
        min_patch_metadata_version = std::min<Int64>(min_patch_metadata_version, patch->getMetadataVersion());

    MergeTreeData::IMutationsSnapshot::Params params
    {
        .metadata_version = global_ctx->metadata_snapshot->getMetadataVersion(),
        .min_part_metadata_version = parts_info.min_metadata_version,
        .min_patch_metadata_version = min_patch_metadata_version,
        .min_part_data_versions = nullptr,
        .max_mutation_versions = nullptr,
        .need_data_mutations = false,
        .need_alter_mutations = !patch_parts.empty(),
        .need_patch_parts = false,
        .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
    };

    auto mutations_snapshot = global_ctx->data->getMutationsSnapshot(params);
    const auto & merge_tree_settings = global_ctx->data_settings;

    /// Alter conversions must include patch parts before they are cached below. Patch application
    /// uses these per-part conversions later in both horizontal and vertical merge readers.
    if (!patch_parts.empty())
    {
        LOG_DEBUG(ctx->log, "Will apply {} patches up to version {}", patch_parts.size(), global_ctx->future_part->part_info.getMutationVersion());

        for (const auto & patch : patch_parts)
            LOG_TRACE(ctx->log, "Applying patch part {} with max data version {}", patch->name, patch->getPatchPartIndex().getMaxDataVersion());

        auto & mutable_snapshot = const_cast<MergeTreeData::IMutationsSnapshot &>(*mutations_snapshot);
        mutable_snapshot.addPatches(patch_parts);
    }

    struct MissingColumnMergeState
    {
        SerializationInfoByName::MissingColumnInfo marker;
        size_t parts_with_marker = 0;
        bool has_different_types = false;
    };

    std::map<String, MissingColumnMergeState> missing_column_states;
    NameSet missing_columns_to_materialize;
    /// Current names of the columns each source part omits with a marker, aligned with `parts`.
    std::vector<NameSet> marker_columns_by_part(global_ctx->future_part->parts.size());
    size_t non_empty_parts = 0;
    global_ctx->alter_conversions.reserve(global_ctx->future_part->parts.size());

    for (size_t part_index = 0; part_index < global_ctx->future_part->parts.size(); ++part_index)
    {
        const auto & part = global_ctx->future_part->parts[part_index];
        auto conversions = MergeTreeData::getAlterConversionsForPart(part, mutations_snapshot, global_ctx->context
#if CLICKHOUSE_CLOUD
            , nullptr
#endif
            );

        global_ctx->alter_conversions.push_back(conversions);
        if (part->rows_count == 0)
            continue;

        ++non_empty_parts;
        for (const auto & marker : part->getSerializationInfos().getMissingColumns())
        {
            String current_name = marker.name;
            if (conversions->columnHasNewName(marker.name))
                current_name = conversions->getColumnNewName(marker.name);

            bool share_nested = (*merge_tree_settings)[MergeTreeSetting::share_nested_offsets];
            if (conversions->isColumnDropped(marker.name, share_nested)
                || conversions->isColumnDropped(current_name, share_nested))
                continue;

            marker_columns_by_part[part_index].emplace(current_name);

            auto [it, inserted] = missing_column_states.try_emplace(current_name);
            auto & state = it->second;
            if (inserted)
            {
                state.marker = marker;
                state.marker.name = current_name;
            }
            else if (state.marker.type_name != marker.type_name)
                state.has_different_types = true;
            ++state.parts_with_marker;
        }
    }

    /// A merged part has only one marker per column, so it can preserve omission only when every
    /// source part that contributes rows represents the column with the same frozen type. If a
    /// source part has a physical column, no marker, a dropped marker, or a marker of another type,
    /// the merge must read each part with its own missing-column semantics and write the column.
    for (const auto & [name, state] : missing_column_states)
    {
        if (state.has_different_types || state.parts_with_marker != non_empty_parts)
            missing_columns_to_materialize.insert(name);
    }

    /// Determine columns that are absent in all source parts—either fully expired or never written—and mark them as
    /// expired to avoid unnecessary reads or writes during merges.
    ///
    /// NOTE:
    /// Handling missing columns that have default expressions is non-trivial and currently unresolved
    /// (see https://github.com/ClickHouse/ClickHouse/issues/91127).
    /// For now, we conservatively avoid expiring such columns.
    ///
    /// The main challenges include:
    /// 1. A default expression may depend on other columns, which themselves may be missing or expired,
    ///    making it unclear whether the default should be materialized or recomputed.
    /// 2. Default expressions may introduce semantic changes if re-evaluated during merges, leading to
    ///    non-deterministic results across parts.
    {
        NameSet columns_present_in_parts;
        columns_present_in_parts.reserve(global_ctx->storage_columns.size());

        /// A source part without rows contributes no values to the merged part, so the columns it
        /// stores must not change the materialize-vs-expire decision for the parts that do (for
        /// example, a part whose rows were all deleted by a mutation after `MATERIALIZE COLUMN`).
        /// When every source part is empty, all of them are taken into account as before.
        auto contributes_rows = [&](const auto & part)
        {
            return non_empty_parts == 0 || part->rows_count != 0;
        };
        const size_t contributing_parts = non_empty_parts == 0 ? global_ctx->future_part->parts.size() : non_empty_parts;

        /// Collect all column names that actually exist in the source parts
        for (const auto & part : global_ctx->future_part->parts)
        {
            if (!contributes_rows(part))
                continue;

            for (const auto & col : part->getColumns())
                columns_present_in_parts.emplace(col.name);
        }

        /// The merge reads a column with a `DEFAULT` expression from a source part in one of three
        /// ways, decided per part (see `IMergeTreeReader::fillMissingColumns`): stored in the part,
        /// it is read as stored; omitted with a `MissingColumnInfo` marker, it is filled with the
        /// type default frozen when the part was written; absent without a marker, it is recomputed
        /// from its current expression. Only the last one evaluates the expression, so only it can
        /// produce values inconsistent with the shared `Nested` offsets, and only it lets the
        /// expression's dependencies reach the column. Count the parts in which each storage column
        /// takes that path.
        ///
        /// A pending `RENAME COLUMN old -> new` is applied on-fly at read time, so a part that still
        /// physically stores `old` stores the values of `new` (unless `old` is itself a live storage
        /// column again, see `renamed_column_targets` below).
        NameSet storage_column_names;
        storage_column_names.reserve(global_ctx->storage_columns.size());
        for (const auto & storage_column : global_ctx->storage_columns)
            storage_column_names.emplace(storage_column.name);

        std::unordered_map<String, size_t> recomputed_from_default_part_counts;
        for (size_t part_index = 0; part_index < global_ctx->future_part->parts.size(); ++part_index)
        {
            if (!contributes_rows(global_ctx->future_part->parts[part_index]))
                continue;

            NameSet part_column_names;
            for (const auto & col : global_ctx->future_part->parts[part_index]->getColumns())
                part_column_names.emplace(col.name);

            for (const auto & rename : global_ctx->alter_conversions[part_index]->getRenameMap())
            {
                if (part_column_names.contains(rename.rename_from) && !storage_column_names.contains(rename.rename_from))
                    part_column_names.emplace(rename.rename_to);
            }

            for (const auto & storage_column : global_ctx->storage_columns)
            {
                if (!part_column_names.contains(storage_column.name)
                    && !marker_columns_by_part[part_index].contains(storage_column.name))
                    ++recomputed_from_default_part_counts[storage_column.name];
            }
        }

        /// A column recomputed for the rows of every part is the only kind the merge may leave out
        /// entirely: a column stored in some part, or omitted with a marker in some part, has live or
        /// frozen values there that the merged part must carry, and a marker cannot be re-emitted when
        /// another part lacks it or freezes a different type (see `missing_columns_to_materialize`),
        /// so such a column is written by the merge instead.
        NameSet columns_recomputed_from_default_in_all_parts;
        for (const auto & [column_name, part_count] : recomputed_from_default_part_counts)
        {
            if (part_count == contributing_parts)
                columns_recomputed_from_default_in_all_parts.emplace(column_name);
        }

        /// The only live values of a column may sit in the patch parts selected for this merge: a
        /// column added by `ADD COLUMN` and then filled by a lightweight `UPDATE` is physically
        /// absent from all base parts. Such a column is not expired - expiring it would drop the
        /// column from the read set, so the patch would never be requested and its values lost.
        NameSet columns_present_in_patch_parts;
        for (const auto & patch_part : patch_parts)
        {
            for (const auto & col : patch_part->getColumns())
                columns_present_in_patch_parts.emplace(col.name);
        }

        /// A pending `RENAME COLUMN old -> new` is applied on-fly at read time: `storage_columns`
        /// already carries `new`, while the source parts still physically store `old`. Treat `new`
        /// as present whenever a base or patch part holds the matching `old` name, so the merge does not wrongly
        /// expire and drop a not-yet-materialized rename target of a column with no default
        /// expression (see #80648). If `old` is itself a live storage column (re-added while the
        /// rename is pending), the physical data will belong to `new` only after the rename
        /// materializes, so fall back to expiring `new` and let the rename mutation re-derive it.
        NameSet renamed_column_targets;
        for (const auto & part : global_ctx->future_part->parts)
        {
            auto conversions = MergeTreeData::getAlterConversionsForPart(part, mutations_snapshot, global_ctx->context
#if CLICKHOUSE_CLOUD
                , nullptr
#endif
                );
            for (const auto & rename : conversions->getRenameMap())
            {
                if ((columns_present_in_parts.contains(rename.rename_from)
                     || columns_present_in_patch_parts.contains(rename.rename_from))
                    && !storage_column_names.contains(rename.rename_from))
                    renamed_column_targets.emplace(rename.rename_to);
            }

            /// A patch may still need a rename that every base part has already passed.
            for (const auto & patch : conversions->getAllPatches())
            {
                for (const auto & rename : patch.part->getAlterConversions()->getRenameMap())
                {
                    if (columns_present_in_patch_parts.contains(rename.rename_from) && !storage_column_names.contains(rename.rename_from))
                        renamed_column_targets.emplace(rename.rename_to);
                }
            }
        }

        /// The intermediates the dependency closure follows (see `collectDefaultStorageDependencies`):
        /// the columns without values in any source. A column with values in a patch part, or a pending
        /// rename target, has live values and is never expired (see the guard below), so the merged
        /// part stores it and reads never recompute it. Following its expression would drag an
        /// unrelated `Nested` subcolumn onto the `expired_columns` path, turning it from materialized
        /// at merge time into recomputed at read time from the stored intermediate.
        NameSet default_dependencies_to_follow;
        for (const auto & column_name : columns_recomputed_from_default_in_all_parts)
        {
            if (!columns_present_in_patch_parts.contains(column_name) && !renamed_column_targets.contains(column_name))
                default_dependencies_to_follow.emplace(column_name);
        }

        const auto & columns_desc = global_ctx->metadata_snapshot->getColumns();

        /// A due `TTL ... GROUP BY ... SET` assignment can give such a column non-default values. `has_due_ttl` is
        /// captured before the TTL merges blocker, so a stopped merge does not turn such a column into an expired one.
        NameSet group_by_ttl_set_columns;
        if (has_due_ttl)
            for (const auto & group_by_ttl : global_ctx->metadata_snapshot->getGroupByTTLs())
                for (const auto & set_part : group_by_ttl.set_parts)
                    group_by_ttl_set_columns.insert(set_part.column_name);

        /// Any storage column not present in any part and without a default expression is considered expired
        for (const auto & storage_column : global_ctx->storage_columns)
        {
            if (!columns_present_in_parts.contains(storage_column.name)
                && !columns_present_in_patch_parts.contains(storage_column.name)
                && !renamed_column_targets.contains(storage_column.name)
                && !missing_columns_to_materialize.contains(storage_column.name)
                && !group_by_ttl_set_columns.contains(storage_column.name)
                && !columns_desc.getDefault(storage_column.name))
                global_ctx->new_data_part->expired_columns.emplace(storage_column.name);
        }

        /// Partial fix for (1) above: for Nested subcolumns whose DEFAULT transitively depends on
        /// an already-expired column, also expire them — vertical merge cannot materialize them
        /// correctly, and the wrong array dimensions corrupt shared Nested offsets.
        /// See https://github.com/ClickHouse/ClickHouse/issues/86123
        {
            auto & expired_columns = global_ctx->new_data_part->expired_columns;

            /// Only an array subcolumn of a `Nested` structure whose outermost offsets are shared with a
            /// sibling array subcolumn can corrupt those offsets. A dotted scalar (`x.y UInt64`), an array
            /// without array siblings, or any column of a table with `share_nested_offsets = 0` writes
            /// its own offsets, so its default is materialized by the merge as for any other column.
            const bool share_nested_offsets = (*merge_tree_settings)[MergeTreeSetting::share_nested_offsets];
            std::unordered_map<String, size_t> array_subcolumns_by_nested_name;
            if (share_nested_offsets)
            {
                for (const auto & storage_column : global_ctx->storage_columns)
                {
                    auto split = Nested::splitName(storage_column.name);
                    if (!split.second.empty() && isArray(storage_column.type))
                        ++array_subcolumns_by_nested_name[split.first];
                }
            }

            bool changed = true;
            while (changed)
            {
                changed = false;
                for (const auto & storage_column : global_ctx->storage_columns)
                {
                    if (expired_columns.contains(storage_column.name))
                        continue;

                    /// A column stored in a base part, omitted from a base part with a
                    /// `MissingColumnInfo` marker, stored in a patch part, or being a pending rename
                    /// target cannot be expired: that would drop its live values, or its frozen
                    /// write-time default in the marker case. Such a column is materialized during the
                    /// merge, and for the parts where it is recomputed from its DEFAULT the values are
                    /// reconciled with the shared Nested offsets those parts store (see
                    /// `reconcileEvaluatedDefaultWithSharedOffsets`), so the mixed case does not
                    /// corrupt the shared offsets either.
                    if (!columns_recomputed_from_default_in_all_parts.contains(storage_column.name)
                        || columns_present_in_patch_parts.contains(storage_column.name)
                        || renamed_column_targets.contains(storage_column.name))
                        continue;

                    auto split = Nested::splitName(storage_column.name);
                    if (split.second.empty() || !isArray(storage_column.type))
                        continue;

                    auto nested_it = array_subcolumns_by_nested_name.find(split.first);
                    if (nested_it == array_subcolumns_by_nested_name.end() || nested_it->second < 2)
                        continue;

                    auto col_default = columns_desc.getDefault(storage_column.name);
                    if (!col_default || !col_default->expression)
                        continue;

                    /// Determine the physical storage columns the DEFAULT expression actually reads.
                    /// This uses scope-aware dependency analysis (lambda parameters excluded) and
                    /// expands `ALIAS` columns, so both false positives (a lambda parameter that
                    /// happens to share a name with an expired column) and false negatives (a
                    /// dependency reached through an alias) are avoided.
                    for (const auto & dependency : collectDefaultStorageDependencies(col_default->expression, columns_desc, default_dependencies_to_follow))
                    {
                        if (expired_columns.contains(dependency))
                        {
                            expired_columns.emplace(storage_column.name);
                            global_ctx->columns_expired_by_unmaterializable_default.emplace(storage_column.name);
                            changed = true;
                            break;
                        }
                    }
                }
            }
        }
    }

    global_ctx->rows_reduction = getRowsReduction(*global_ctx, *ctx);

    /// If every source part of a TTLDrop merge has a calculated rows TTL that has expired, all rows are dropped.
    /// Skip creating the read pipeline to avoid opening source parts
    /// and allocating read/prefetch buffers.
    ///
    /// Move and recompression TTLs only record the bounds of the rows they see. Column, GROUP BY and WHERE-clause TTLs
    /// do more than that, so such tables take the pipeline. The pipeline also writes empty projection parts, which this
    /// path does not, so with projections only a table with just a rows TTL skips it, as older versions do.
    ///
    /// A merge cancelled after selection has `need_remove_expired_values` cleared above and must
    /// not drop rows, so it falls through to the normal pipeline, which runs no TTL algorithm.
    const bool can_short_circuit_ttl_drop =
        global_ctx->future_part->merge_type == MergeType::TTLDrop
        && global_ctx->metadata_snapshot->hasRowsTTL()
        && !global_ctx->metadata_snapshot->hasAnyRowsWhereTTL()
        && !global_ctx->metadata_snapshot->hasAnyGroupByTTL()
        && !global_ctx->metadata_snapshot->hasAnyColumnTTL()
        && (global_ctx->metadata_snapshot->hasOnlyRowsTTL() || !global_ctx->metadata_snapshot->hasProjections())
        && ctx->need_remove_expired_values
        /// The bounds of the source parts do not describe the reconciled values.
        && !ttl_reads_reconciled_column
        && std::ranges::all_of(global_ctx->future_part->parts, [&](const auto & part) { return isRowsTTLExpired(*part, global_ctx->time_of_merge); });

    /// The short-circuit below commits a 0-row part without ever running a pipeline, so nothing
    /// would retire these projections. Decide before the bookkeeping rather than undoing it
    /// after: `prepareProjectionsToMergeAndRebuild` increments `MergedProjections` and
    /// `RebuiltProjections` and pushes the names into `MergeListElement::projections_pending`,
    /// which only the rebuild and merge paths erase from. Clearing the worklists afterwards left
    /// those names in `system.merges.projections_remaining` for the lifetime of the merge entry.
    if (!can_short_circuit_ttl_drop)
        prepareProjectionsToMergeAndRebuild();

    /// Get list of skip indexes to exclude from merge
    std::unordered_set<String> exclude_index_names;
    if ((*merge_tree_settings)[MergeTreeSetting::materialize_skip_indexes_on_merge])
    {
        auto exclude_indexes_string = (*merge_tree_settings)[MergeTreeSetting::exclude_materialize_skip_indexes_on_merge].toString();
        if (!exclude_indexes_string.empty())
            exclude_index_names = parseIdentifiersOrStringLiteralsToSet(exclude_indexes_string, global_ctx->context->getSettingsRef());
    }

    const bool has_block_columns = enabledBlockNumberColumn(global_ctx) && enabledBlockOffsetColumn(global_ctx);
    global_ctx->minmax_idx_columns = MergeTreeData::getMinMaxColumns(*global_ctx->metadata_snapshot, global_ctx->data_settings, has_block_columns ? MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET : MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
    extractMergingAndGatheringColumns(exclude_index_names);

    const auto & expired_columns = global_ctx->new_data_part->expired_columns;
    if (!expired_columns.empty())
    {
        /// Columns read out of the merged block during this merge: the ones the merge algorithm itself
        /// consumes (`merge_required_columns`, e.g. the columns summed by `SummingMergeTree`), the
        /// inputs of the TTL expressions, and the inputs of the consumers rebuilt during this merge -
        /// projections and skip indexes (`merge_required_columns` does not cover the latter, it is
        /// snapshotted before their inputs are added to the merged column set).
        NameSet columns_required_during_merge = global_ctx->merge_required_columns;
        {
            const auto all_storage_columns = global_ctx->storage_columns.getNameSet();
            const auto all_virtual_columns = global_ctx->virtual_columns.getNameSet();

            auto add_required_column = [&](const String & name)
            {
                columns_required_during_merge.emplace(getColumnNameInStorage(
                    name, all_storage_columns, all_virtual_columns, global_ctx->metadata_snapshot->getColumns()));
            };

            auto add_required_columns = [&](const Names & names)
            {
                for (const auto & name : names)
                    add_required_column(name);
            };

            for (const auto * projection : global_ctx->projections_to_rebuild)
                add_required_columns(projection->getRequiredColumns());

            for (const auto & index : global_ctx->merging_skip_indexes)
                add_required_columns(index.expression->getRequiredColumns());

            for (const auto & index : global_ctx->text_indexes_to_merge)
                add_required_columns(index.expression->getRequiredColumns());

            /// Single-column skip indexes are built in the vertical stage from the gathered column.
            for (const auto & [column_name, _] : global_ctx->skip_indexes_by_column)
                columns_required_during_merge.emplace(column_name);

            /// The TTL step evaluates its expressions over the merged block, so their inputs must be
            /// produced by the merge.
            auto add_ttl_columns = [&](const TTLDescription & ttl)
            {
                for (const auto & column : ttl.expression_columns)
                    add_required_column(column.name);
                for (const auto & column : ttl.where_expression_columns)
                    add_required_column(column.name);
            };

            const auto & metadata = *global_ctx->metadata_snapshot;
            if (metadata.hasRowsTTL())
                add_ttl_columns(metadata.getRowsTTL());
            for (const auto & ttl : metadata.getRowsWhereTTLs())
                add_ttl_columns(ttl);
            for (const auto & ttl : metadata.getMoveTTLs())
                add_ttl_columns(ttl);
            for (const auto & ttl : metadata.getRecompressionTTLs())
                add_ttl_columns(ttl);
            /// `TTL GROUP BY` aggregates every column of the merged block: the `SET` targets with their
            /// aggregate functions and all the other columns with an implicit `any` (see
            /// `TTLAggregationAlgorithm`). Its keys and aggregate arguments may be computed expressions,
            /// and the `SET` expressions read aggregate results, neither of which names a storage column.
            /// So all storage columns are inputs of that step.
            if (metadata.hasAnyGroupByTTL())
                columns_required_during_merge.insert(all_storage_columns.begin(), all_storage_columns.end());
            for (const auto & ttl : metadata.getGroupByTTLs())
                add_ttl_columns(ttl);
            for (const auto & [column_name, ttl] : metadata.getColumnTTLs())
            {
                add_required_column(column_name);
                add_ttl_columns(ttl);
            }
        }

        /// A column expired because its `DEFAULT` cannot be materialized here is not expired after all
        /// when the merge needs it: nothing else would produce it, and the TTL step must not (see
        /// below). It is merged and written like any other column instead. Reading it goes through
        /// `reconcileEvaluatedDefaultWithSharedOffsets`, which makes the values consistent with the
        /// offsets the source parts store, so the written `Nested` offsets are not corrupted.
        /// Writing it is what keeps the merged part consistent: if the column were still dropped from
        /// the written part, ordinary reads would recompute it from its `DEFAULT` without that
        /// reconciliation, and could return a value different from the one the projection or skip
        /// index was built from, or lose the result of the merge algorithm (e.g. summed values).
        NameSet columns_kept_for_merge;
        NameSet columns_to_drop_from_merge;
        for (const auto & name : expired_columns)
        {
            if (global_ctx->columns_expired_by_unmaterializable_default.contains(name)
                && columns_required_during_merge.contains(name))
                columns_kept_for_merge.emplace(name);
            else
                columns_to_drop_from_merge.emplace(name);
        }

        for (const auto & name : columns_kept_for_merge)
        {
            global_ctx->new_data_part->expired_columns.erase(name);
            global_ctx->columns_expired_by_unmaterializable_default.erase(name);
        }

        global_ctx->gathering_columns = global_ctx->gathering_columns.eraseNames(columns_to_drop_from_merge);

        auto filter_columns = [&](const NamesAndTypesList & input, NamesAndTypesList & expired_out)
        {
            NamesAndTypesList result;
            for (const auto & column : input)
            {
                bool is_dropped = columns_to_drop_from_merge.contains(column.name);
                bool is_required_for_merge = global_ctx->merge_required_columns.contains(column.name);

                /// The TTL step fills expired columns with the value of their `DEFAULT`, so that
                /// skip indexes and projections rebuilt during the merge see the value the table
                /// logically reads. A column expired because its `DEFAULT` cannot be materialized
                /// here must be left out of that: evaluating it is what writes array sizes that
                /// disagree with the shared `Nested` offsets, and the expression is not even
                /// resolvable there when it reads an `ALIAS` column. Such a column is either written
                /// by the merge (see above), or recomputed on read, where the full context is available.
                if (is_dropped && !global_ctx->columns_expired_by_unmaterializable_default.contains(column.name))
                    expired_out.push_back(column);

                if (!is_dropped || is_required_for_merge)
                    result.push_back(column);
            }

            return result;
        };

        global_ctx->merging_columns = filter_columns(global_ctx->merging_columns, global_ctx->merging_columns_expired_by_ttl);
        global_ctx->storage_columns = filter_columns(global_ctx->storage_columns, global_ctx->storage_columns_expired_by_ttl);
    }

    global_ctx->new_data_part->uuid = global_ctx->future_part->uuid;
    global_ctx->new_data_part->partition.assign(global_ctx->future_part->getPartition());
    global_ctx->new_data_part->is_temp = global_ctx->parent_part == nullptr;

    /// In case of replicated merge tree with zero copy replication
    /// Here ClickHouse claims that this new part can be deleted in temporary state without unlocking the blobs
    /// The blobs have to be removed along with the part, this temporary part owns them and does not share them yet.
    global_ctx->new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;

    if (enabledBlockNumberColumn(global_ctx))
    {
        if (global_ctx->need_block_number_in_merge)
            addMergingColumn(global_ctx, BlockNumberColumn::name, BlockNumberColumn::type);
        else
            addGatheringColumn(global_ctx, BlockNumberColumn::name, BlockNumberColumn::type);
    }

    if (enabledBlockOffsetColumn(global_ctx))
    {
        if (global_ctx->need_block_offset_in_merge)
            addMergingColumn(global_ctx, BlockOffsetColumn::name, BlockOffsetColumn::type);
        else
            addGatheringColumn(global_ctx, BlockOffsetColumn::name, BlockOffsetColumn::type);
    }

    if ((*merge_tree_settings)[MergeTreeSetting::materialize_statistics_on_merge] && global_ctx->metadata_snapshot->hasStatistics())
    {
        NameSet exclude_column_names;
        const auto & exclude_columns_string = (*merge_tree_settings)[MergeTreeSetting::exclude_materialize_statistics_on_merge].value;
        if (!exclude_columns_string.empty())
            exclude_column_names = parseIdentifiersOrStringLiteralsToSet(exclude_columns_string, global_ctx->context->getSettingsRef());

        global_ctx->gathered_data.statistics = ColumnsStatistics(global_ctx->metadata_snapshot->getColumns(), exclude_column_names);
    }

    if (global_ctx->rows_reduction != RowsReduction::None)
    {
        /// If merge may reduce rows, we need to build statistics for the new part
        /// at the end of the merge pipeline. See usage of addBuildStatisticsStep.
        global_ctx->statistics_to_build_by_part[global_ctx->new_data_part->name] = global_ctx->gathered_data.statistics.cloneEmpty();
    }
    else
    {
        NameSet statistics_to_load;
        for (const auto & [column_name, _] : global_ctx->gathered_data.statistics)
            statistics_to_load.insert(column_name);

        for (size_t part_num = 0; part_num < global_ctx->future_part->parts.size(); ++part_num)
        {
            const auto & part = global_ctx->future_part->parts[part_num];

            /// Skip empty parts,
            /// (that can be created in StorageReplicatedMergeTree::createEmptyPartInsteadOfLost())
            /// since they can incorrectly set min,
            /// that will be changed after one more merge/OPTIMIZE.
            if (part->isEmpty())
                continue;

            {
                /// Populate the merged part's minmax index in the parts arena (the object and the
                /// hyperrectangle/Field allocations of `merge` both land there).
                ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

                /// The source part may carry an index that has lost the block column ranges: it was loaded
                /// before `part_minmax_index_columns` was widened (no block column slots at all), or it was
                /// mutated before the index started to be materialized for mutated parts (whole-universe
                /// ranges). `merge` truncates to the shorter of the two indices, so an unrepaired narrow
                /// source would strip the block columns from the merged index too, and the merged part
                /// would be stored without the block column files. Repair a copy of the source index -
                /// the source part itself must keep what its on-disk state says.
                IMergeTreeDataPart::MinMaxIndex repaired_minmax_idx = *part->getMinMaxIndex();
                repaired_minmax_idx.repairInheritedBlockColumns(*part, global_ctx->metadata_snapshot);
                global_ctx->new_data_part->getMinMaxIndex()->merge(repaired_minmax_idx);
            }
            const auto & result_statistics = global_ctx->gathered_data.statistics;

            if (result_statistics.empty())
                continue;

            auto part_statistics = part->loadStatistics(statistics_to_load);
            /// A pending DROP or RENAME COLUMN can give a name of the part to another column.
            const auto & part_alter_conversions = global_ctx->alter_conversions[part_num];
            const auto columns_with_replaced_data = part_alter_conversions->getColumnsInvalidatingIndexes();
            const bool share_nested = (*merge_tree_settings)[MergeTreeSetting::share_nested_offsets];

            for (const auto & [column_name, column_stats] : result_statistics)
            {
                auto it = part_statistics.find(column_name);

                if (it == part_statistics.end() || !column_stats->structureEquals(*it->second)
                    || (column_stats->hasSum() && !it->second->hasSum())
                    || columns_with_replaced_data.contains(column_name)
                    || part_alter_conversions->isColumnDropped(column_name, share_nested))
                    global_ctx->statistics_to_build_by_part[part->name].emplace(column_name, column_stats->cloneEmpty());
                else
                    column_stats->merge(it->second);
            }
        }
    }

    MergeTreeSerializationInfoVersion output_serialization_version
        = (*merge_tree_settings)[MergeTreeSetting::serialization_info_version];
    if (std::ranges::any_of(global_ctx->future_part->parts, [](const auto & part)
        { return !part->getSerializationInfos().getMissingColumns().empty(); }))
    {
        output_serialization_version = std::max(
            output_serialization_version,
            MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);
    }

    SerializationInfo::Settings info_settings
    {
        static_cast<double>((*merge_tree_settings)[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        true,
        (*merge_tree_settings)[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        output_serialization_version,
        (*merge_tree_settings)[MergeTreeSetting::string_serialization_version],
        (*merge_tree_settings)[MergeTreeSetting::nullable_serialization_version],
        (*merge_tree_settings)[MergeTreeSetting::map_serialization_version],
        (*merge_tree_settings)[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };

    SerializationInfoByName infos(global_ctx->storage_columns, info_settings);
    for (const auto & part : global_ctx->future_part->parts)
    {
        if (!info_settings.isAlwaysDefault())
        {
            auto part_infos = part->getSerializationInfos();

            addMissedColumnsToSerializationInfos(
                part->rows_count,
                part->getColumns().getNames(),
                global_ctx->metadata_snapshot->getColumns(),
                info_settings,
                part_infos);

            infos.add(part_infos);
        }
    }

    if (!missing_column_states.empty())
    {
        NameSet final_columns;
        for (const auto & column : global_ctx->storage_columns)
            final_columns.insert(column.name);

        SerializationInfoByName::MissingColumns merged_missing;
        for (const auto & [name, state] : missing_column_states)
        {
            if (!missing_columns_to_materialize.contains(name) && !final_columns.contains(name))
                merged_missing.push_back(state.marker);
        }

        if (!merged_missing.empty())
        {
            infos.setMissingColumns(std::move(merged_missing));
        }
    }

    if (global_ctx->new_data_part->info.isPatch())
    {
        auto set = PatchPartIndex::merge(global_ctx->future_part->parts);
        global_ctx->new_data_part->setPatchPartIndex(std::move(set));
    }

    global_ctx->new_data_part->setColumns(global_ctx->storage_columns, infos, global_ctx->metadata_snapshot->getMetadataVersion());

    /// partition / ttl_infos / minmax / expired_columns (and patch source parts) are populated
    /// above interleaved with merge-only scratch, so they were allocated in the default arenas.
    /// Re-home them into the dedicated arena; the interleaved scratch stays out.
    global_ctx->new_data_part->moveMetadataToDedicatedArena();

    ctx->sum_input_rows_upper_bound = global_ctx->merge_list_element_ptr->total_rows_count;
    ctx->sum_compressed_bytes_upper_bound = global_ctx->merge_list_element_ptr->total_size_bytes_compressed;
    ctx->sum_uncompressed_bytes_upper_bound = global_ctx->merge_list_element_ptr->total_size_bytes_uncompressed;

    global_ctx->chosen_merge_algorithm = chooseMergeAlgorithm();
    if (global_ctx->checkpoint)
    {
        if (global_ctx->chosen_merge_algorithm == MergeAlgorithm::Vertical && canCheckpointVerticalMerge())
        {
            ProfileEvents::increment(ProfileEvents::MergeCheckpointable);
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::MergeNonCheckpointable);
            if (global_ctx->checkpoint->isSaved())
            {
                global_ctx->checkpoint->discard("can not checkpoint merge");
                /// The part is opened in the removed checkpoint directory.
                throw Exception(ErrorCodes::ABORTED, "Discarded the merge checkpoint of {}, the merge starts again", global_ctx->future_part->name);
            }
            global_ctx->checkpoint.reset();
        }
    }
    global_ctx->merge_list_element_ptr->merge_algorithm.store(global_ctx->chosen_merge_algorithm, std::memory_order_relaxed);

    LOG_DEBUG(ctx->log, "Selected MergeAlgorithm: {}", toString(global_ctx->chosen_merge_algorithm));

    /// Note: this is done before creating input streams, because otherwise data.data_parts_mutex
    /// (which is locked in data.getTotalActiveSizeInBytes())
    /// (which is locked in shared mode when input streams are created) and when inserting new data
    /// the order is reverse. This annoys TSan even though one lock is locked in shared mode and thus
    /// deadlock is impossible.
    /// The parent's default codec is worth inheriting only when it is a fact. When the parent part
    /// lost its `default_compression_codec.txt` and the codec was merely recovered from
    /// `checksums.txt` (`IMergeTreeDataPart::default_codec_is_approximate`), inheriting it would
    /// compress this freshly written projection with a guess and record that guess as authoritative
    /// in the projection's own codec file. Choose the codec for the projection independently in that
    /// case - nothing of the parent is reused here, the projection data is written from scratch.
    const bool inherit_parent_codec = global_ctx->projection && !global_ctx->parent_part->default_codec_is_approximate;

    if (inherit_parent_codec)
    {
        /// When merging existing projection parts, inherit the default codec of the parent part
        /// they belong to. Choosing it from the projection's own (much smaller) combined size would
        /// leave a projection of a large (`ZSTD`) parent part on the size-aware `LZ4` - and would
        /// even downgrade a projection that was already written as `ZSTD` back to `LZ4`. The parent
        /// resolves its codec before its projections are merged. Preserve whether the parent codec
        /// came from an explicit `RECOMPRESS` TTL: adaptive codec selection must not replace that
        /// codec while rewriting the projection data.
        chassert(global_ctx->parent_part->default_codec);
        global_ctx->compression_codec = global_ctx->parent_part->default_codec;
        global_ctx->is_explicit_recompression = global_ctx->parent_part->default_codec_is_explicit_recompression;
    }
    else
    {
        auto part_compression_codec = global_ctx->data->getCompressionCodecForPart(
            global_ctx->metadata_snapshot,
            global_ctx->merge_list_element_ptr->total_size_bytes_compressed,
            global_ctx->new_data_part->ttl_infos,
            global_ctx->time_of_merge);
        global_ctx->compression_codec = std::move(part_compression_codec.codec);
        global_ctx->is_explicit_recompression = part_compression_codec.is_explicit_recompression;
    }

    /// Record the chosen codec on the part so that its projections (merged by the sub-merge above,
    /// or rebuilt via `writeTempProjectionPart`) inherit the same codec, together with whether it
    /// was asked for by an explicit `RECOMPRESS` TTL.
    global_ctx->new_data_part->default_codec = global_ctx->compression_codec;
    global_ctx->new_data_part->default_codec_is_explicit_recompression = global_ctx->is_explicit_recompression;

    std::optional<MergedBlockOutputStream::FinishedColumns> finished_columns;

    switch (global_ctx->chosen_merge_algorithm)
    {
        case MergeAlgorithm::Horizontal:
        {
            global_ctx->merging_columns = global_ctx->storage_columns;
            global_ctx->merging_columns_expired_by_ttl = global_ctx->storage_columns_expired_by_ttl;

            global_ctx->gathering_columns.clear();
            global_ctx->merging_skip_indexes.clear();
            global_ctx->skip_indexes_by_column.clear();
            global_ctx->text_indexes_to_merge.clear();

            auto all_skip_indexes = global_ctx->metadata_snapshot->getSecondaryIndices();

            for (const auto & index : all_skip_indexes)
            {
                if (!exclude_index_names.contains(index.name))
                {
                    /// Inert indices (a removed index type kept only for attach compatibility) hold no
                    /// data and cannot be recomputed. Skip them so the merge does not wedge trying to
                    /// aggregate them.
                    if (MergeTreeIndexFactory::instance().get(global_ctx->metadata_snapshot, index, *global_ctx->data_settings)->isInert())
                        continue;

                    if (index.type == "text")
                        global_ctx->text_indexes_to_merge.push_back(index);
                    else
                        global_ctx->merging_skip_indexes.push_back(index);
                }
            }
            break;
        }
        case MergeAlgorithm::Vertical:
        {
            global_ctx->vertical_lightweight_delete = isVerticalLightweightDelete(*global_ctx);

            if (!global_ctx->checkpoint)
                ctx->rows_sources_temporary_file = std::make_shared<RowsSourcesOnTemporaryDisk>(global_ctx->context->getTempDataOnDisk());
            else
            {
                global_ctx->checkpoint_identity = makeMergeCheckpointIdentity(*global_ctx);

                auto rows_sources_temporary_file = std::make_shared<RowsSourcesInPart>(
                    global_ctx->new_data_part->getDataPartStoragePtr(),
                    MergeCheckpoint::ROWS_SOURCES_FILE_NAME,
                    global_ctx->context->getReadSettings());

                if (global_ctx->checkpoint->isSaved())
                {
                    auto [state, saved_finished_columns] = readSavedCheckpoint();
                    finished_columns = std::move(saved_finished_columns);

                    rows_sources_temporary_file->restore(state.rows_sources_size);

                    global_ctx->new_data_part->setColumns(
                        global_ctx->storage_columns,
                        finished_columns->serialization_infos,
                        state.identity.metadata_version
                    );

                    if (state.minmax_index)
                    {
                        /// The part keeps its indexes in the merge tree arena.
                        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                        auto & minmax_index = *global_ctx->new_data_part->getMinMaxIndex();
                        minmax_index.initialized = true;
                        minmax_index.hyperrectangle = *state.minmax_index;
                    }

                    /// As the horizontal stage that wrote `rows_sources`.
                    global_ctx->vertical_lightweight_delete = state.identity.vertical_lightweight_delete;
                    /// The streams of the finished columns, including the shared offsets, are not written again.
                    for (const auto & [file_name, _] : state.checksums.files)
                        if (fs::path(file_name).extension() == IMergeTreeDataPart::DATA_FILE_EXTENSION)
                            global_ctx->written_offset_substreams.insert(pathToGenericString(fs::path(file_name).stem()));
                    for (const auto & [column_name, statistics] : state.statistics)
                        global_ctx->gathered_data.statistics[column_name] = statistics;
                    global_ctx->resumed_columns = state.completed_columns;
                }

                ctx->rows_sources_temporary_file = std::move(rows_sources_temporary_file);
            }

            /// A resumed merge skips the horizontal stage and reads the final `rows_sources` that an earlier attempt wrote.
            if (!global_ctx->resumed_columns)
            {
                if (recordsTTLSkipFlags())
                    ctx->ttl_skip_flags = std::make_shared<TemporaryDataBuffer>(
                        global_ctx->context->getTempDataOnDisk()->childScope({CurrentMetrics::TemporaryFilesForMerge}));

                const bool has_bitmap_dead_rows = global_ctx->is_unique_key_merge
                    && std::ranges::any_of(global_ctx->future_part->parts,
                        [&](const auto & part) { return !global_ctx->delete_bitmap_snapshot->bitmapAt(part->info)->empty(); });

                /// The merging algorithm writes `merged_rows_sources`; `finalizeRowsSources` rewrites it into the final file.
                if (global_ctx->vertical_lightweight_delete || ctx->ttl_skip_flags || has_bitmap_dead_rows)
                    ctx->merged_rows_sources = std::make_shared<RowsSourcesOnTemporaryDisk>(global_ctx->context->getTempDataOnDisk());
            }

            std::map<String, UInt64> local_merged_column_to_size;
            for (const auto & part : global_ctx->future_part->parts)
                part->accumulateColumnSizes(local_merged_column_to_size);

            ctx->column_sizes = ColumnSizeEstimator(
                std::move(local_merged_column_to_size),
                global_ctx->merging_columns,
                global_ctx->gathering_columns);

            break;
        }
        default :
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Merge algorithm must be chosen");
    }

    /// If setting 'materialize_skip_indexes_on_merge' is false, forget about skip indexes.
    if (!(*merge_tree_settings)[MergeTreeSetting::materialize_skip_indexes_on_merge])
    {
        global_ctx->merging_skip_indexes.clear();
        global_ctx->skip_indexes_by_column.clear();
        global_ctx->text_indexes_to_merge.clear();
    }

    bool use_adaptive_granularity = global_ctx->new_data_part->index_granularity_info.mark_type.adaptive;
    bool use_const_adaptive_granularity = (*merge_tree_settings)[MergeTreeSetting::use_const_adaptive_granularity];

    /// If merge is vertical we cannot calculate it.
    /// If granularity is constant we don't need to calculate it.
    ctx->blocks_are_granules_size = use_adaptive_granularity
        && !use_const_adaptive_granularity
        && global_ctx->chosen_merge_algorithm == MergeAlgorithm::Vertical;

    if (can_short_circuit_ttl_drop)
    {
        LOG_DEBUG(ctx->log, "TTLDrop merge: skipping data pipeline, "
            "all {} source parts are fully expired", global_ctx->future_part->parts.size());

        global_ctx->ttl_drop_short_circuit = true;

        /// The TTL infos of the empty part are what `TTLTransform` writes when it drops every row.
        TTLTransform(
            global_ctx->context,
            std::make_shared<const Block>(),
            *global_ctx->data,
            global_ctx->metadata_snapshot,
            global_ctx->new_data_part,
            /*expired_columns_=*/ {},
            global_ctx->time_of_merge,
            /*apply_ttl_=*/ true,
            ctx->force_ttl)
            .finalize();

        /// No rows means no projection data to merge or rebuild, and the bookkeeping that would
        /// have announced some was skipped above, so there is nothing to undo here.
        chassert(global_ctx->projections_to_rebuild.empty());
        chassert(global_ctx->projections_to_merge.empty());
        chassert(global_ctx->projections_to_merge_parts.empty());

        /// Force Horizontal algorithm. This prevents the Vertical stage from trying
        /// to finalize an empty rows_sources file, and ensures finalizePart takes
        /// the correct code path. Reinitialize the column/index state to match the
        /// Horizontal branch of the switch above — if chooseMergeAlgorithm picked
        /// Vertical, merging_columns would be key-only and gathering_columns non-empty,
        /// which would leave MergedBlockOutputStream with incomplete column metadata.
        global_ctx->chosen_merge_algorithm = MergeAlgorithm::Horizontal;
        global_ctx->merge_list_element_ptr->merge_algorithm.store(global_ctx->chosen_merge_algorithm, std::memory_order_relaxed);

        global_ctx->merging_columns = global_ctx->storage_columns;
        global_ctx->merging_columns_expired_by_ttl = global_ctx->storage_columns_expired_by_ttl;
        global_ctx->gathering_columns.clear();

        /// Reinitialize skip indexes to match the Horizontal branch setup.
        /// We must NOT simply clear them: MergedBlockOutputStream writes empty
        /// skip-index files (with checksums) even for 0-row parts. Clearing
        /// would produce different checksums than the normal TTLDrop path,
        /// causing divergence during rolling upgrades on replicated tables.
        global_ctx->merging_skip_indexes.clear();
        global_ctx->skip_indexes_by_column.clear();
        global_ctx->text_indexes_to_merge.clear();

        /// Repopulate only when the setting asks for it: the clear above this branch already
        /// honoured `materialize_skip_indexes_on_merge = 0`, and putting the indexes back would
        /// override the user's choice on a TTLDrop merge only.
        if ((*merge_tree_settings)[MergeTreeSetting::materialize_skip_indexes_on_merge])
        {
            auto all_skip_indexes = global_ctx->metadata_snapshot->getSecondaryIndices();
            for (const auto & index : all_skip_indexes)
            {
                if (!exclude_index_names.contains(index.name))
                {
                    /// Inert indices (a removed index type kept only for attach compatibility) hold
                    /// no data and cannot be recomputed. Skip them so the merge does not wedge
                    /// trying to aggregate them.
                    if (MergeTreeIndexFactory::instance().get(global_ctx->metadata_snapshot, index, *global_ctx->data_settings)->isInert())
                        continue;

                    if (index.type == "text")
                        global_ctx->text_indexes_to_merge.push_back(index);
                    else
                        global_ctx->merging_skip_indexes.push_back(index);
                }
            }
        }
    }
    else if (!global_ctx->resumed_columns)
    {
        /// Merged stream will be created and available as merged_stream variable
        createMergedStream();
    }

    /// Sized by the data a read of the source parts decompresses rather than by their files, which may hold
    /// a second representation of the same data, such as the copy of the shared data of Object. A fully expired
    /// TTLDrop merge writes no rows and skips the read pipeline, so it keeps the cheap on-disk size and does not
    /// read the source prefixes for a granularity its empty output will not use.
    auto index_granularity_ptr = createMergeTreeIndexGranularity(
        ctx->sum_input_rows_upper_bound,
        [&]
        {
            size_t bytes = 0;
            for (const auto & part : global_ctx->future_part->parts)
                bytes += global_ctx->ttl_drop_short_circuit
                    ? part->getBytesUncompressedOnDisk()
                    : part->getTotalColumnsReadSize().data_uncompressed;
            return bytes;
        },
        *merge_tree_settings,
        global_ctx->new_data_part->index_granularity_info,
        ctx->blocks_are_granules_size);

    global_ctx->rows_written = finished_columns ? finished_columns->index_granularity->getTotalRows() : 0;

    global_ctx->to = std::make_shared<MergedBlockOutputStream>(
        global_ctx->new_data_part,
        merge_tree_settings,
        global_ctx->metadata_snapshot,
        global_ctx->merging_columns,
        MergeTreeIndexFactory::instance().getMany(global_ctx->metadata_snapshot, global_ctx->merging_skip_indexes, *global_ctx->data_settings),
        global_ctx->compression_codec,
        std::move(index_granularity_ptr),
        global_ctx->txn ? global_ctx->txn->tid : Tx::NonTransactionalTID,
        global_ctx->merge_list_element_ptr->total_size_bytes_compressed,
        /*reset_columns=*/true,
        ctx->blocks_are_granules_size,
        getWriteSettingsForMergeOrMutation(global_ctx->context->getWriteSettings(), global_ctx->data->supportsReplication()),
        &global_ctx->written_offset_substreams,
        /*try_adaptive_codec=*/ !global_ctx->is_explicit_recompression,
        global_ctx->stream_base_manifest,
        std::move(finished_columns));

    /// Test hook: hold the merge here, when its temporary directory exists on disk but the
    /// result is not published yet (used to exercise failover with an in-flight merge).
    FailPointInjection::pauseFailPoint(FailPoints::merge_task_pause_after_temporary_directory_created);

    ctx->initial_reservation = global_ctx->space_reservation ? global_ctx->space_reservation->getSize() : 0;

    ctx->merge_cancelled = [merges_blocker = global_ctx->merges_blocker,
        ttl_merges_blocker = global_ctx->ttl_merges_blocker,
        ttl_cancellable = ctx->need_remove_expired_values || isTTLMergeType(global_ctx->future_part->merge_type),
        merge_list_element = global_ctx->merge_list_element_ptr,
        partition_id = global_ctx->future_part->part_info.getPartitionId()]() -> bool
    {
        /// Once cancellation is detected, persist it so that subsequent checks still see it
        /// even if the merge blocker is released in between (e.g. rapid SYSTEM STOP/START MERGES toggling).
        if (merge_list_element->is_cancelled.load(std::memory_order_relaxed))
            return true;

        bool cancelled = merges_blocker->isCancelledForPartition(partition_id)
            || (ttl_cancellable && ttl_merges_blocker->isCancelled());

        if (cancelled)
        {
            merge_list_element->is_cancelled.store(true, std::memory_order_relaxed);
            return true;
        }

        return false;
    };

    /// Lets the worker threads of long single-block steps (e.g. vector similarity index build) stop on cancellation.
    global_ctx->merge_list_element_ptr->thread_group->setQueryCancellationPredicates(
        ctx->merge_cancelled,
        [merge_cancelled = ctx->merge_cancelled]
        {
            if (merge_cancelled())
                throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");
        });

    /// This is the end of preparation. Execution will be per block.
    return false;
}

bool MergeTask::enabledBlockNumberColumn(GlobalRuntimeContextPtr global_ctx)
{
    if (global_ctx->parent_part)
        return false;

    return (*global_ctx->data_settings)[MergeTreeSetting::enable_block_number_column];
}

bool MergeTask::enabledBlockOffsetColumn(GlobalRuntimeContextPtr global_ctx)
{
    if (global_ctx->parent_part)
        return false;

    return (*global_ctx->data_settings)[MergeTreeSetting::enable_block_offset_column];
}

void MergeTask::addGatheringColumn(GlobalRuntimeContextPtr global_ctx, const String & name, const DataTypePtr & type)
{
    if (global_ctx->storage_columns.contains(name))
        return;

    global_ctx->storage_columns.emplace_back(name, type);
    global_ctx->gathering_columns.emplace_back(name, type);
}

void MergeTask::addMergingColumn(GlobalRuntimeContextPtr global_ctx, const String & name, const DataTypePtr & type)
{
    if (global_ctx->storage_columns.contains(name))
        return;

    global_ctx->storage_columns.emplace_back(name, type);
    global_ctx->merging_columns.emplace_back(name, type);
}

bool MergeTask::hasLightweightDelete(const FutureMergedMutatedPartPtr & future_part)
{
    for (const auto & part : future_part->parts)
    {
        if (part->hasLightweightDelete())
            return true;
    }

    for (const auto & patch_part : future_part->patch_parts)
    {
        if (patch_part->hasLightweightDelete())
            return true;
    }

    return false;
}

bool MergeTask::isVerticalLightweightDelete(const GlobalRuntimeContext & global_ctx)
{
    /// A patch part's rows with `_row_exists = 0` are payload, and the merge keeps them all.
    if (global_ctx.future_part->isResultPatch())
        return false;

    if (global_ctx.chosen_merge_algorithm != MergeAlgorithm::Vertical)
        return false;

    if (!(*global_ctx.data_settings)[MergeTreeSetting::vertical_merge_optimize_lightweight_delete])
        return false;

    return hasLightweightDelete(global_ctx.future_part);
}

/// Such a column shadows the virtual column that the mapping of `MergedPartOffsets` reads.
static bool hasPartOffsetOrIndexColumn(const ColumnsDescription & columns)
{
    return columns.has("_part_offset") || columns.has("_part_index");
}

MergeTask::RowsReduction MergeTask::getRowsReduction(const GlobalRuntimeContext & global_ctx, const ExecuteAndFinalizeHorizontalPartRuntimeContext & ctx)
{
    const auto & metadata = *global_ctx.metadata_snapshot;
    const auto mode = global_ctx.merging_params.mode;

    /// The UNIQUE KEY input filter skips bitmap-dead rows, so projections and
    /// minmax indexes must be rebuilt from the merge output, not inherited.
    if (global_ctx.is_unique_key_merge)
        return RowsReduction::Any;

    /// Rows are reduced in cases such as TTL expiration, cleanup merges, deduplication,
    /// or special merge modes like Collapsing/Replacing. Then projections and minmax indexes need to be updated.
    if (!ctx.need_remove_expired_values
        && global_ctx.future_part->patch_parts.empty()
        && !global_ctx.cleanup
        && !global_ctx.deduplicate
        && !hasLightweightDelete(global_ctx.future_part)
        && mode == MergeTreeData::MergingParams::Ordinary)
        return RowsReduction::None;

    if (!(*global_ctx.data_settings)[MergeTreeSetting::merge_text_indexes_and_projections_on_delete_only_merges])
        return RowsReduction::Any;

    /// Other modes synthesize rows, patch parts and column TTL rewrite values, GROUP BY TTL aggregates rows,
    /// and the TTL step recomputes `MATERIALIZED` columns that read the columns missing from all source parts.
    /// A merge that applies no TTL, e.g. with TTL merges stopped, runs no TTL algorithm and only fills the missing columns.
    bool is_supported_mode = mode == MergeTreeData::MergingParams::Ordinary
        || mode == MergeTreeData::MergingParams::Replacing
        || mode == MergeTreeData::MergingParams::Collapsing
        || mode == MergeTreeData::MergingParams::VersionedCollapsing;

    if (!is_supported_mode
        || !global_ctx.future_part->patch_parts.empty()
        || (ctx.need_remove_expired_values
            && (metadata.hasAnyGroupByTTL() || metadata.hasAnyColumnTTL() || !global_ctx.new_data_part->expired_columns.empty()))
        || hasPartOffsetOrIndexColumn(metadata.getColumns()))
        return RowsReduction::Any;

    for (const auto & part : global_ctx.future_part->parts)
    {
        if (hasPartOffsetOrIndexColumn(part->getColumnsDescription()))
            return RowsReduction::Any;
    }

    /// A pending mutation of any column but `_row_exists` changes the values the merge reads.
    for (const auto & conversions : global_ctx.alter_conversions)
    {
        auto columns = conversions->getColumnsInvalidatingIndexes();
        columns.erase(RowExistsColumn::name);

        if (!columns.empty())
            return RowsReduction::Any;
    }

    /// A name re-added while `DROP INDEX` or `DROP PROJECTION` is pending may still have the old definition's files.
    /// Only text indexes and projections with `_parent_part_offset` are reused.
    if (!AlterCommands::hasTextIndex(metadata) && std::ranges::none_of(metadata.getProjections(), &ProjectionDescription::with_parent_part_offset))
        return RowsReduction::OnlyDrops;

    for (const auto & [_, commands] : global_ctx.data->getUnfinishedMutationCommands())
    {
        for (const auto & command : commands)
            if (command.type == MutationCommand::DROP_INDEX || command.type == MutationCommand::DROP_PROJECTION)
                return RowsReduction::Any;
    }

    return RowsReduction::OnlyDrops;
}

static bool readsAliasColumn(const IAST & ast, const ColumnsDescription & columns)
{
    if (const auto * identifier = ast.as<ASTIdentifier>(); identifier && columns.hasAlias(identifier->name()))
        return true;

    return std::ranges::any_of(ast.children, [&](const auto & child) { return readsAliasColumn(*child, columns); });
}

/// Whether the source part's copy of the text index exists and contains every substream the merged index writes.
/// An older copy (e.g. no `.pos` while the index now has `support_phrase_search = 1`, or no `.dl` while it has
/// `scoring = 'bm25'`) is rebuilt from the rows instead.
static bool canMergeTextIndexFromIndexFiles(const IMergeTreeIndex & index, const IMergeTreeDataPart & part)
{
    auto format = index.getDeserializedFormat(part, index.getFileName());
    if (!format)
        return false;

    for (const auto & substream : index.getSubstreams())
    {
        if (!format.hasSubstream(substream.type))
            return false;
    }

    return true;
}

bool MergeTask::needRebuildTextIndexes(const GlobalRuntimeContext & global_ctx)
{
    const auto & columns = global_ctx.metadata_snapshot->getColumns();

    /// Merging text indexes maps rows to source parts by the `_part_index` virtual column, which a table column of that name shadows.
    if (columns.has("_part_index"))
        return true;

    if (global_ctx.rows_reduction == RowsReduction::None)
        return false;

    if (global_ctx.rows_reduction == RowsReduction::Any)
        return true;

    for (const auto & index : global_ctx.text_indexes_to_merge)
    {
        /// `MODIFY COLUMN ... ALIAS` redefines the index without rewriting its files.
        if (readsAliasColumn(*index.definition_ast, columns))
            return true;

        auto index_ptr = MergeTreeIndexFactory::instance().get(global_ctx.metadata_snapshot, index, *global_ctx.data_settings);

        /// The merge of a scoring index cannot derive the sum of document lengths of the surviving rows.
        if (typeid_cast<const MergeTreeIndexText &>(*index_ptr).getParams().hasScoring())
            return true;

        /// A part without a compatible index would build it from all of its rows, dropped ones included.
        for (const auto & part : global_ctx.future_part->parts)
        {
            if (part->rows_count != 0 && !canMergeTextIndexFromIndexFiles(*index_ptr, *part))
                return true;
        }
    }

    return false;
}

bool MergeTask::canVerticalTTLDelete(const GlobalRuntimeContext & global_ctx)
{
    if (!(*global_ctx.data_settings)[MergeTreeSetting::vertical_merge_optimize_ttl_delete])
        return false;

    if (global_ctx.metadata_snapshot->hasAnyGroupByTTL())
        return false;

    if (global_ctx.metadata_snapshot->hasAnyColumnTTL())
        return false;

    const auto & metadata = *global_ctx.metadata_snapshot;
    if (!metadata.hasRowsTTL() && !metadata.hasAnyRowsWhereTTL())
        return false;

    /// A rows TTL over a column that no source part stores keeps the merge horizontal: only `TTLTransform` fills that column.
    const auto & expired_columns = global_ctx.new_data_part->expired_columns;
    auto is_missing = [&](const NameAndTypePair & column)
    {
        return Nested::tryGetColumnNameInStorage(column.name, expired_columns).has_value();
    };
    auto reads_missing_column = [&](const TTLDescription & ttl)
    {
        return std::ranges::any_of(ttl.expression_columns, is_missing) || std::ranges::any_of(ttl.where_expression_columns, is_missing);
    };

    if (metadata.hasRowsTTL() && reads_missing_column(metadata.getRowsTTL()))
        return false;

    return std::ranges::none_of(metadata.getRowsWhereTTLs(), reads_missing_column);
}


MergeTask::StageRuntimeContextPtr MergeTask::ExecuteAndFinalizeHorizontalPart::getContextForNextStage()
{
    /// Do not increment for projection stage because time is already accounted in main task.
    if (global_ctx->parent_part == nullptr)
    {
        ProfileEvents::increment(ProfileEvents::MergeExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
        ProfileEvents::increment(ProfileEvents::MergeHorizontalStageExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
    }

    auto new_ctx = std::make_shared<VerticalMergeRuntimeContext>();

    new_ctx->rows_sources_temporary_file = std::move(ctx->rows_sources_temporary_file);
    new_ctx->column_sizes = std::move(ctx->column_sizes);
    new_ctx->it_name_and_type = std::move(ctx->it_name_and_type);
    new_ctx->read_with_direct_io = std::move(ctx->read_with_direct_io);
    new_ctx->need_sync = std::move(ctx->need_sync);

    ctx.reset();
    return new_ctx;
}

MergeTask::StageRuntimeContextPtr MergeTask::VerticalMergeStage::getContextForNextStage()
{
    /// Do not increment for projection stage because time is already accounted in main task.
    if (global_ctx->parent_part == nullptr)
    {
        ProfileEvents::increment(ProfileEvents::MergeExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
        ProfileEvents::increment(ProfileEvents::MergeVerticalStageExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
    }

    auto new_ctx = std::make_shared<MergeTextIndexRuntimeContext>();
    new_ctx->need_sync = ctx->need_sync;
    ctx.reset();
    return new_ctx;
}


bool MergeTask::ExecuteAndFinalizeHorizontalPart::execute()
{
    chassert(subtasks_iterator != subtasks.end());

    Stopwatch watch;
    bool res = (this->**subtasks_iterator)();
    ctx->elapsed_execute_ns += watch.elapsedNanoseconds();

    if (res)
        return res;

    /// Move to the next subtask in an array of subtasks
    ++subtasks_iterator;
    return subtasks_iterator != subtasks.end();
}

void MergeTask::ExecuteAndFinalizeHorizontalPart::cancel() noexcept
{
    if (ctx->merge_projection_parts_task_ptr)
        ctx->merge_projection_parts_task_ptr->cancel();
}


void MergeTask::ExecuteAndFinalizeHorizontalPart::prepareProjectionsToMergeAndRebuild() const
{
    const auto mode = (*global_ctx->data_settings)[MergeTreeSetting::deduplicate_merge_projection_mode];
    /// Under throw mode, we still choose to drop projections due to backward compatibility since some
    /// users might have projections before this change.
    if (global_ctx->data->merging_params.mode != MergeTreeData::MergingParams::Ordinary
        && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::DROP))
        return;

    const auto & projections = global_ctx->metadata_snapshot->getProjections();

    /// The merge may reconcile a `Nested` default with the shared offsets of a source part, so the
    /// values a projection part of that source part was built from may differ from the ones written
    /// to the merged part, including the values of the defaults computed from the reconciled column.
    NameSet reconciled_in_some_part;
    if ((*global_ctx->data_settings)[MergeTreeSetting::share_nested_offsets] && !projections.empty())
        reconciled_in_some_part = getNestedColumnsReconciledInSomePart(global_ctx->storage_columns, global_ctx->future_part->parts);

    const auto & columns_desc = global_ctx->metadata_snapshot->getColumns();
    const auto storage_column_names = global_ctx->storage_columns.getNameSet();

    auto may_read_reconciled_column = [&](const Names & required_columns)
    {
        return mayReadReconciledNestedDefault(required_columns, reconciled_in_some_part, columns_desc, storage_column_names);
    };

    for (const auto & projection : projections)
    {
        const auto & required_columns = projection.getRequiredColumns();
        bool some_source_column_expired = std::any_of(
            required_columns.begin(),
            required_columns.end(),
            [&](const String & name) { return global_ctx->new_data_part->expired_columns.contains(name); });

        /// Projections with `_parent_part_offset` can be merged even if the merge drops rows:
        /// rows of projection parts whose parent rows were dropped are filtered out at read time
        /// using the mapping in `MergedPartOffsetsWithDrops` (see MergeTreeSequentialSource).
        const bool can_merge_with_drops =
            global_ctx->rows_reduction == RowsReduction::OnlyDrops
            && projection.with_parent_part_offset
            && !projection.with_block_number
            && !projection.with_block_offset
            /// A projection `WHERE` may depend on `_part_offset`, which the merge changes.
            && !projection.where_clause_ast
            && !some_source_column_expired
            && global_ctx->metadata_snapshot->hasSortingKey();

        /// The IGNORE mode is checked here purely for backward compatibility.
        /// However, if the projection contains `_parent_part_offset`, it must still be rebuilt,
        /// since offset correctness cannot be ignored even in IGNORE mode.
        const bool is_special_projection = projection.with_parent_part_offset || projection.with_block_number || projection.with_block_offset;
        if (global_ctx->rows_reduction != RowsReduction::None && !can_merge_with_drops && (mode != DeduplicateMergeProjectionMode::IGNORE || is_special_projection))
        {
            global_ctx->projections_to_rebuild.push_back(&projection);
            continue;
        }
        else if (some_source_column_expired && mode != DeduplicateMergeProjectionMode::IGNORE)
        {
            global_ctx->projections_to_rebuild.push_back(&projection);
            continue;
        }

        /// An existing projection part may lack a column the current metadata expects (e.g. an ALIAS
        /// selected by the projection was re-pointed by ALTER; see projectionPartHasRequiredColumns).
        /// Merging it directly would bake default values into the merged part, so rebuild from the parent
        /// instead. A parent TABLE column the parent part also lacks is a legitimate late-add and does
        /// not count.
        const auto & parent_table_columns = global_ctx->metadata_snapshot->getColumns();
        bool projection_part_misses_column = false;

        MergeTreeData::DataPartsVector projection_parts;
        size_t parts_with_unloaded_projection = 0;
        for (const auto & part : global_ctx->future_part->parts)
        {
            auto it = part->getProjectionParts().find(projection.name);
            if (it != part->getProjectionParts().end() && !it->second->is_broken)
            {
                projection_part_misses_column |= part->hasStaleProjection(projection, parent_table_columns);
                projection_parts.push_back(it->second);
            }
            else if (part->hasUnloadedProjection(projection.name))
                ++parts_with_unloaded_projection;
        }

        if (projection_part_misses_column && (mode != DeduplicateMergeProjectionMode::IGNORE || can_merge_with_drops))
        {
            LOG_DEBUG(
                ctx->log,
                "Projection {} will be rebuilt because some projection parts miss columns the projection now expects",
                projection.name);
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else if (projection_parts.size() == global_ctx->future_part->parts.size() && may_read_reconciled_column(required_columns))
        {
            /// Rebuild from the values written to the merged part rather than merge the projection
            /// parts built from the values before the reconciliation.
            LOG_DEBUG(
                ctx->log,
                "Projection {} will be rebuilt because it reads a `Nested` column the merge may reconcile with the shared offsets",
                projection.name);
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else if (projection_parts.size() == global_ctx->future_part->parts.size())
        {
            global_ctx->projections_to_merge.push_back(&projection);
            global_ctx->projections_to_merge_parts[projection.name].assign(projection_parts.begin(), projection_parts.end());
        }
        else if (can_merge_with_drops)
        {
            /// Merging with filtering of dropped rows requires the projection part in every source part.
            chassert(projection_parts.size() < global_ctx->future_part->parts.size());
            LOG_DEBUG(ctx->log, "Projection {} will be rebuilt because some parts don't have it and the merge may drop rows", projection.name);
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else if (projection.with_block_number || projection.with_block_offset)
        {
            /// Commit-order projections are not written during insert (block number is not yet finalized).
            /// When some source parts don't have the projection, rebuild it during the horizontal phase
            /// where the correct `_block_number` values are available.
            chassert(projection_parts.size() < global_ctx->future_part->parts.size());
            LOG_DEBUG(ctx->log, "Projection {} will be rebuilt because some parts don't have it (commit-order projection)", projection.name);
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else if (parts_with_unloaded_projection
                 && projection_parts.size() + parts_with_unloaded_projection == global_ctx->future_part->parts.size())
        {
            LOG_DEBUG(ctx->log, "Projection {} will be rebuilt because some parts have it on disk but not loaded", projection.name);
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else if ((*global_ctx->data_settings)[MergeTreeSetting::materialize_projections_on_merge])
        {
            chassert(projection_parts.size() < global_ctx->future_part->parts.size());
            global_ctx->projections_to_rebuild.push_back(&projection);
        }
        else
        {
            chassert(projection_parts.size() < global_ctx->future_part->parts.size());
            LOG_DEBUG(ctx->log, "Projection {} is not merged because some parts don't have it", projection.name);
            continue;
        }
    }

    ProfileEvents::increment(ProfileEvents::MergedProjections, global_ctx->projections_to_merge.size());
    ProfileEvents::increment(ProfileEvents::RebuiltProjections, global_ctx->projections_to_rebuild.size());

    if (!global_ctx->projection)
    {
        auto * parent_elem = (*global_ctx->merge_entry)->ptr();
        std::lock_guard lock(parent_elem->projection_introspection_mutex);
        for (const auto * projection : global_ctx->projections_to_rebuild)
            parent_elem->projections_pending.push_back(projection->name);
        for (const auto * projection : global_ctx->projections_to_merge)
            parent_elem->projections_pending.push_back(projection->name);
    }

    const auto & settings = global_ctx->context->getSettingsRef();

    if (!global_ctx->projections_to_rebuild.empty())
    {
        /// Pre-calculate squash: accumulate source blocks to produce larger blocks for
        /// projection calculation. Shared across all projections since they all consume
        /// the same source blocks. The header will be set lazily on the first block.
        ctx->pre_calculate_squash.emplace(
            std::make_shared<const Block>(),
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);

        /// Collect the union of columns required by all projections. Only these columns
        /// are pushed into the squash buffer, so unrelated wide source columns are not
        /// retained until the squash boundary is reached.
        for (const auto * projection : global_ctx->projections_to_rebuild)
            for (const auto & name : projection->required_columns)
                ctx->pre_calculate_required_columns.insert(name);
    }

    for (const auto * projection : global_ctx->projections_to_rebuild)
    {
        /// Post-calculate squash: accumulates calculated projection blocks before writing.
        ctx->projection_squashes.emplace_back(std::make_shared<const Block>(projection->sample_block.cloneEmpty()),
            settings[Setting::min_insert_block_size_rows], settings[Setting::min_insert_block_size_bytes]);
    }
}


void MergeTask::ExecuteAndFinalizeHorizontalPart::calculateProjections(const Block & block, UInt64 starting_offset) const
{
    if (global_ctx->projections_to_rebuild.empty())
        return;

    /// Build a slim block containing only the columns required by at least one
    /// projection. This avoids retaining unrelated wide source columns in the
    /// pre-calculate squash buffer.
    Block slim_block;
    const auto & storage_columns = global_ctx->metadata_snapshot->getColumns();
    for (const auto & name : ctx->pre_calculate_required_columns)
        ProjectionDescription::insertRequiredColumn(slim_block, block, name, storage_columns);

    auto & pre_squash = *ctx->pre_calculate_squash;
    pre_squash.setHeader(slim_block.cloneEmpty());

    /// Record the starting offset when the accumulator is empty (new batch starts).
    if (pre_squash.empty())
        ctx->pre_calculate_starting_offset = starting_offset;

    pre_squash.add({slim_block.getColumns(), slim_block.rows()});
    Chunk squashed = Squashing::squash(
        pre_squash.generate(),
        pre_squash.getHeader());
    if (squashed)
    {
        Block big_block = pre_squash.getHeader()->cloneWithColumns(squashed.detachColumns());
        UInt64 batch_offset = ctx->pre_calculate_starting_offset;

        /// If the accumulator still has data (current block was excluded from the
        /// flush and started a new batch), record its offset now.
        if (!pre_squash.empty())
            ctx->pre_calculate_starting_offset = starting_offset;

        for (size_t i = 0, size = global_ctx->projections_to_rebuild.size(); i < size; ++i)
            calculateProjectionForBlock(i, big_block, batch_offset);
    }
}


void MergeTask::ExecuteAndFinalizeHorizontalPart::calculateProjectionForBlock(
    size_t projection_idx, const Block & block, UInt64 starting_offset) const
{
    const auto & projection = *global_ctx->projections_to_rebuild[projection_idx];
    Stopwatch projection_watch(CLOCK_MONOTONIC_COARSE);
    Block block_to_squash = projection.calculate(block, starting_offset, *global_ctx->metadata_snapshot, global_ctx->context);

    /// Everything is deleted by lightweight delete
    if (block_to_squash.rows() == 0)
    {
        ctx->projections_rebuild_elapsed_ns[projection.name] += projection_watch.elapsedNanoseconds();
        return;
    }

    auto & projection_squash_plan = ctx->projection_squashes[projection_idx];
    projection_squash_plan.setHeader(block_to_squash.cloneEmpty());
    projection_squash_plan.add({block_to_squash.getColumns(), block_to_squash.rows()});
    Chunk squashed_chunk = Squashing::squash(
        projection_squash_plan.generate(),
        projection_squash_plan.getHeader());

    if (squashed_chunk)
    {
        auto result = projection_squash_plan.getHeader()->cloneWithColumns(squashed_chunk.detachColumns());
        ++ctx->projection_block_num;
        auto tmp_part = MergeTreeDataWriter::writeTempProjectionPart(
            *global_ctx->data, result, projection, global_ctx->new_data_part.get(),
            global_ctx->compression_codec, ctx->projection_block_num,
            /*use_selected_codec=*/ false, global_ctx->is_explicit_recompression, global_ctx->context);

        tmp_part->finalize();
        tmp_part->part->getDataPartStorage().commitTransaction();
        ctx->projection_parts[projection.name].emplace_back(std::move(tmp_part->part));
    }
    ctx->projections_rebuild_elapsed_ns[projection.name] += projection_watch.elapsedNanoseconds();
}


void MergeTask::ExecuteAndFinalizeHorizontalPart::finalizeProjections() const
{
    /// First, flush the shared pre-calculate squash buffer.
    /// Skip the flush when the merge has been cancelled: starting a fresh
    /// `projection.calculate` and temp-part write here only to throw the part away in
    /// `checkOperationIsNotCanceled` below wastes work proportional to the squash size.
    if (ctx->pre_calculate_squash
        && !global_ctx->merge_list_element_ptr->is_cancelled.load(std::memory_order_relaxed))
    {
        auto & pre_squash = *ctx->pre_calculate_squash;
        Chunk remaining = Squashing::squash(pre_squash.flush(), pre_squash.getHeader());
        if (remaining)
        {
            Block big_block = pre_squash.getHeader()->cloneWithColumns(remaining.detachColumns());
            for (size_t i = 0, size = global_ctx->projections_to_rebuild.size(); i < size; ++i)
                calculateProjectionForBlock(i, big_block, ctx->pre_calculate_starting_offset);
        }
    }

    /// Then, flush any remaining post-calculate squash buffers.
    for (size_t i = 0, size = global_ctx->projections_to_rebuild.size(); i < size; ++i)
    {
        const auto & projection = *global_ctx->projections_to_rebuild[i];
        auto & projection_squash_plan = ctx->projection_squashes[i];
        auto squashed_chunk = Squashing::squash(
            projection_squash_plan.flush(),
            projection_squash_plan.getHeader());

        /// No row passed the projection's filter: write an empty projection part, so the merged part keeps the projection.
        if (!squashed_chunk && !ctx->projection_parts.contains(projection.name))
            squashed_chunk = Chunk(projection_squash_plan.getHeader()->cloneEmptyColumns(), 0);

        if (squashed_chunk)
        {
            auto result = projection_squash_plan.getHeader()->cloneWithColumns(squashed_chunk.detachColumns());
            ++ctx->projection_block_num;
            auto temp_part = MergeTreeDataWriter::writeTempProjectionPart(
                *global_ctx->data, result, projection, global_ctx->new_data_part.get(),
                global_ctx->compression_codec, ctx->projection_block_num,
                /*use_selected_codec=*/ false, global_ctx->is_explicit_recompression, global_ctx->context);

            temp_part->finalize();
            temp_part->part->getDataPartStorage().commitTransaction();
            ctx->projection_parts[projection.name].emplace_back(std::move(temp_part->part));
        }
    }

    if (!global_ctx->projection)
    {
        auto * parent_elem = (*global_ctx->merge_entry)->ptr();
        std::lock_guard lock(parent_elem->projection_introspection_mutex);
        for (const auto * proj : global_ctx->projections_to_rebuild)
        {
            if (!ctx->projection_parts.contains(proj->name))
            {
                std::erase(parent_elem->projections_pending, proj->name);
                parent_elem->projections_done.push_back(proj->name);
            }
        }
    }

    ctx->projection_parts_iterator = std::make_move_iterator(ctx->projection_parts.begin());
    if (ctx->projection_parts_iterator != std::make_move_iterator(ctx->projection_parts.end()))
        constructTaskForProjectionPartsMerge();
}


void MergeTask::ExecuteAndFinalizeHorizontalPart::constructTaskForProjectionPartsMerge() const
{
    auto && [name, parts] = *ctx->projection_parts_iterator;
    const auto & projection = global_ctx->metadata_snapshot->projections.get(name);

    ctx->merge_projection_parts_task_ptr = std::make_unique<MergeProjectionPartsTask>
    (
        name,
        std::move(parts),
        projection,
        ctx->projection_block_num,
        global_ctx->context,
        global_ctx->holder,
        global_ctx->mutator,
        global_ctx->merge_entry,
        global_ctx->time_of_merge,
        global_ctx->new_data_part,
        global_ctx->space_reservation,
        !global_ctx->projection ? (*global_ctx->merge_entry)->ptr() : nullptr
    );
}


bool MergeTask::ExecuteAndFinalizeHorizontalPart::executeMergeProjections() const
{
    /// In case if there are no projections we didn't construct a task
    if (!ctx->merge_projection_parts_task_ptr)
    {
        /// Transfer accumulated rebuild timings to global context
        for (auto & [name, elapsed_ns] : ctx->projections_rebuild_elapsed_ns)
            global_ctx->projections_merge_time[name] += elapsed_ns / 1000000;
        ctx->projections_rebuild_elapsed_ns.clear();
        return false;
    }

    const auto & current_projection_name = ctx->projection_parts_iterator->first;

    if (!global_ctx->projection)
    {
        bool new_projection = false;
        {
            auto * parent_elem = (*global_ctx->merge_entry)->ptr();
            std::lock_guard lock(parent_elem->projection_introspection_mutex);
            if (parent_elem->current_projection != current_projection_name)
            {
                parent_elem->current_projection = current_projection_name;
                new_projection = true;
            }
        }
        if (new_projection)
            FailPointInjection::pauseFailPoint(FailPoints::merge_task_projection_stage_pause);
    }

    Stopwatch step_watch(CLOCK_MONOTONIC_COARSE);

    if (ctx->merge_projection_parts_task_ptr->executeStep())
    {
        ctx->projections_rebuild_elapsed_ns[current_projection_name] += step_watch.elapsedNanoseconds();
        return true;
    }

    ctx->projections_rebuild_elapsed_ns[current_projection_name] += step_watch.elapsedNanoseconds();
    ++ctx->projection_parts_iterator;

    if (!global_ctx->projection)
    {
        auto * parent_elem = (*global_ctx->merge_entry)->ptr();
        std::lock_guard lock(parent_elem->projection_introspection_mutex);
        std::erase(parent_elem->projections_pending, current_projection_name);
        parent_elem->projections_done.push_back(current_projection_name);
        parent_elem->current_projection.clear();
        parent_elem->current_projection_progress.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_merging.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_remaining.store(0, std::memory_order_relaxed);
    }

    if (ctx->projection_parts_iterator == std::make_move_iterator(ctx->projection_parts.end()))
    {
        /// Transfer accumulated rebuild timings to global context
        for (auto & [name, elapsed_ns] : ctx->projections_rebuild_elapsed_ns)
            global_ctx->projections_merge_time[name] += elapsed_ns / 1000000;
        ctx->projections_rebuild_elapsed_ns.clear();
        return false;
    }

    constructTaskForProjectionPartsMerge();

    return true;
}

bool MergeTask::ExecuteAndFinalizeHorizontalPart::executeImpl() const
{
    /// TTLDrop short-circuit: no pipeline was created, skip directly to finalize.
    if (global_ctx->ttl_drop_short_circuit || global_ctx->resumed_columns)
    {
        finalize();
        return false;
    }

    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    UInt64 step_time_ms
        = (*global_ctx->data_settings)[MergeTreeSetting::background_task_preferred_step_execution_time_ms].totalMilliseconds();

    do
    {
        Block block;

        /// Latch the cancellation: capture the blocker state once and, if it is
        /// set, persist it into merge_list_element so that `checkOperationIsNotCanceled`
        /// in `finalize` reliably throws ABORTED even if SYSTEM START MERGES
        /// clears the blocker between these two reads.
        bool cancelled = ctx->merge_cancelled();
        if (cancelled || !global_ctx->merging_executor->pull(block))
        {
            if (cancelled)
                global_ctx->merge_list_element_ptr->is_cancelled.store(true, std::memory_order_relaxed);
            else
                throwIfPipelineCancelled(global_ctx->merged_pipeline);
            finalize();
            return false;
        }

        /// Record _part_offset mapping and remove unneeded columns
        if (global_ctx->merged_part_offsets && global_ctx->parent_part == nullptr
            && !isConcatenatedPartOffsets(global_ctx->merged_part_offsets))
        {
            chassert(block.has("_part_index"));
            auto part_index_column = block.getByName("_part_index").column->convertToFullColumnIfSparse();
            const auto & index_data = assert_cast<const ColumnUInt64 &>(*part_index_column).getData();

            if (auto * offsets_with_drops = typeid_cast<MergedPartOffsetsWithDrops *>(global_ctx->merged_part_offsets.get()))
            {
                /// Source rows missing from the sequence of original offsets were dropped by the merge.
                chassert(block.has("_part_offset"));
                auto part_offset_column = block.getByName("_part_offset").column->convertToFullColumnIfSparse();
                const auto & offset_data = assert_cast<const ColumnUInt64 &>(*part_offset_column).getData();
                offsets_with_drops->insert(index_data.begin(), index_data.end(), offset_data.begin());
                block.erase("_part_offset");
            }
            else
            {
                assert_cast<MergedPartOffsets &>(*global_ctx->merged_part_offsets).insert(index_data.begin(), index_data.end());
            }

            block.erase("_part_index");
        }

        size_t starting_offset = global_ctx->rows_written;
        global_ctx->rows_written += block.rows();
        ProfileEvents::increment(ProfileEvents::MergeWrittenRows, block.rows());

        /// All arrays of an aggregate projection are in its sorting key, so its merges cannot change their sizes.
        if (!global_ctx->parent_part)
            global_ctx->merging_params.checkNestedArraySizes(block, global_ctx->merging_columns, *global_ctx->data_settings);

        const_cast<MergedBlockOutputStream &>(*global_ctx->to).write(block);

        if (global_ctx->rows_reduction != RowsReduction::None)
        {
            /// Same rationale as the horizontal-stage `merge` above: keep the row-reducing merge's
            /// incrementally-built minmax index in the parts arena.
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            global_ctx->new_data_part->getMinMaxIndex()->update(block, global_ctx->minmax_idx_columns, global_ctx->metadata_snapshot->getColumns());
        }

        calculateProjections(block, starting_offset);

        UInt64 result_rows = 0;
        UInt64 result_bytes = 0;
        global_ctx->merged_pipeline.tryGetResultRowsAndBytes(result_rows, result_bytes);
        global_ctx->merge_list_element_ptr->rows_written = result_rows;
        global_ctx->merge_list_element_ptr->bytes_written_uncompressed = result_bytes;

        /// Reservation updates is not performed yet, during the merge it may lead to higher free space requirements
        if (global_ctx->space_reservation && ctx->sum_input_rows_upper_bound)
        {
            /// The same progress from merge_entry could be used for both algorithms (it should be more accurate)
            /// But now we are using inaccurate row-based estimation in Horizontal case for backward compatibility
            Float64 progress = (global_ctx->chosen_merge_algorithm == MergeAlgorithm::Horizontal)
                ? std::min(1., 1. * static_cast<double>(global_ctx->rows_written) / static_cast<double>(ctx->sum_input_rows_upper_bound))
                : std::min(1., global_ctx->merge_list_element_ptr->progress.load(std::memory_order_relaxed));

            global_ctx->space_reservation->update(static_cast<size_t>((1. - progress) * static_cast<double>(ctx->initial_reservation)));
        }
    } while (watch.elapsedMilliseconds() < step_time_ms);

    /// Need execute again
    return true;
}


bool MergeTask::ExecuteAndFinalizeHorizontalPart::finalizeRowsSources() const
{
    /// No need to execute this part if it is horizontal merge.
    if (global_ctx->chosen_merge_algorithm != MergeAlgorithm::Vertical)
        return false;

    /// A resumed merge did not write `rows_sources`: the attempt that did checked it.
    if (global_ctx->resumed_columns)
        return false;

    size_t sum_input_rows_exact = global_ctx->merge_list_element_ptr->total_rows_count;
    size_t input_rows_filtered = *global_ctx->input_rows_filtered;
    const auto & written_rows_sources = ctx->merged_rows_sources ? ctx->merged_rows_sources : ctx->rows_sources_temporary_file;

    /// Ensure data has written to disk.
    size_t rows_sources_count = written_rows_sources->finalizeWriting();

    /// In special case, when there is only one source part, and no rows were skipped, we may have
    /// skipped writing rows_sources file. Otherwise rows_sources_count must be equal to the total
    /// number of input rows.
    /// Note that only one byte index is written for each row, so number of rows is equals to the number of bytes written.
    if ((rows_sources_count > 0 || global_ctx->future_part->parts.size() > 1) && sum_input_rows_exact != rows_sources_count + input_rows_filtered)
        throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Number of rows in source parts ({}) excluding filtered rows ({}) differs from number "
                        "of bytes written to rows_sources file ({}). It is a bug.",
                        sum_input_rows_exact, input_rows_filtered, rows_sources_count);

    if (!ctx->merged_rows_sources)
        return false;

    /// `rows_sources` gets the rows dropped outside the merging algorithm that the gather stage still reads: lightweight-deleted
    /// rows when it reads without the mask, the rows a delete bitmap kills, and the rows `TTLTransform` drops.
    Stopwatch watch;
    const size_t num_kept_row_sources = rewriteRowsSources(
        *ctx->merged_rows_sources->getTemporaryFileForReading(RowsSourcesTemporaryFile::FILE_ID),
        ctx->rows_sources_temporary_file->getTemporaryFileForWriting(RowsSourcesTemporaryFile::FILE_ID),
        createPipelinesForReadingRowExists(), ctx->ttl_skip_flags ? ctx->ttl_skip_flags->read() : nullptr, *global_ctx);
    const size_t num_row_sources = ctx->rows_sources_temporary_file->finalizeWriting();
    LOG_DEBUG(getLogger("MergeTask"), "Rewrote rows_sources of {} in {} ms: {} row sources, {} kept",
        global_ctx->future_part->name, watch.elapsedMilliseconds(), num_row_sources, num_kept_row_sources);
    /// Free the temporary files before the gather stage.
    ctx->merged_rows_sources.reset();
    ctx->ttl_skip_flags.reset();
    if (num_kept_row_sources != global_ctx->rows_written)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "rows_sources of a vertical merge keeps {} rows after the rewrite, but the horizontal stage wrote {} rows",
            num_kept_row_sources, global_ctx->rows_written);

    return false;
}

std::vector<QueryPipeline> MergeTask::ExecuteAndFinalizeHorizontalPart::createPipelinesForReadingRowExists() const
{
    std::vector<QueryPipeline> pipelines;
    if (!global_ctx->vertical_lightweight_delete)
        return pipelines;

    size_t part_starting_offset = 0;
    for (size_t part_num = 0; part_num < global_ctx->future_part->parts.size(); ++part_num)
    {
        const auto & part = global_ctx->future_part->parts[part_num];
        pipelines.emplace_back(createMergeTreeSequentialSource(
            MergeTreeSequentialSourceType::Merge,
            *global_ctx->data,
            global_ctx->storage_snapshot,
            RangesInDataPart(part, nullptr, part_num, part_starting_offset),
            global_ctx->alter_conversions[part_num],
            global_ctx->merged_part_offsets,
            Names{RowExistsColumn::name},
            /*mark_ranges=*/ std::nullopt,
            /*filtered_rows_count=*/ nullptr,
            /*apply_deleted_mask=*/ false,
            ctx->read_with_direct_io,
            /*allow_remote_fs_prefetch=*/ false));
        part_starting_offset += part->rows_count;
    }
    return pipelines;
}

void MergeTask::ExecuteAndFinalizeHorizontalPart::finalize() const
{
    mergeBuiltStatistics(std::move(ctx->build_statistics_transforms), global_ctx);
    finalizeProjections();
    global_ctx->to->finalizeIndexGranularity();
    global_ctx->merging_executor.reset();
    global_ctx->merged_pipeline.reset();
    ctx->build_statistics_transforms.clear();

    global_ctx->checkOperationIsNotCanceled();

    if (ctx->need_remove_expired_values && global_ctx->ttl_merges_blocker->isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts with expired TTL");

    /// A transactional commit stores the removal of the source parts durably, so the merged part must be durable too.
    const bool commit_records_removal = global_ctx->txn || global_ctx->data->transactions_enabled.load(std::memory_order_relaxed);
    const size_t sum_compressed_bytes_upper_bound = global_ctx->merge_list_element_ptr->total_size_bytes_compressed;
    ctx->need_sync = commit_records_removal
        || global_ctx->data_settings->needSyncPart(ctx->sum_input_rows_upper_bound, sum_compressed_bytes_upper_bound);
    global_ctx->new_data_part->sync_before_commit = commit_records_removal;
}

namespace
{

/// Building the text indexes of the resulting part is cheaper than merging them when it keeps at most one row per this many source rows.
constexpr UInt64 SOURCE_ROWS_PER_BUILT_ROW = 10;

}

bool MergeTask::VerticalMergeStage::prepareVerticalMergeForAllColumns() const
{
    /// No need to execute this part if it is horizontal merge.
    if (global_ctx->chosen_merge_algorithm != MergeAlgorithm::Vertical)
        return false;

    global_ctx->merge_list_element_ptr->columns_written = global_ctx->merging_columns.size();
    global_ctx->merge_list_element_ptr->progress.store(ctx->column_sizes->keyColumnsWeight(), std::memory_order_relaxed);

    ctx->it_name_and_type = global_ctx->gathering_columns.cbegin();

    if (global_ctx->checkpoint)
    {
        if (const auto completed = std::exchange(global_ctx->resumed_columns, std::nullopt))
        {
            for (size_t i = 0; i < *completed; ++i, ++ctx->it_name_and_type)
            {
                global_ctx->merge_list_element_ptr->progress.fetch_add(ctx->column_sizes->columnWeight(ctx->it_name_and_type->name));
                global_ctx->merge_list_element_ptr->columns_written += 1;
            }
        }
        else
        {
            saveCheckpoint();
        }
    }

    const auto & storage_settings = *global_ctx->data_settings;

    if (global_ctx->new_data_part->getDataPartStorage().supportParallelWrite())
        ctx->max_delayed_streams = storage_settings[MergeTreeSetting::max_merge_delayed_streams_for_parallel_write];

    bool all_parts_on_remote_disks = std::ranges::all_of(global_ctx->future_part->parts, [](const auto & part) { return part->isStoredOnRemoteDisk(); });
    ctx->use_prefetch = all_parts_on_remote_disks && storage_settings[MergeTreeSetting::vertical_merge_remote_filesystem_prefetch];

    if (ctx->use_prefetch && ctx->it_name_and_type != global_ctx->gathering_columns.end())
    {
        ctx->prepared_pipeline = createPipelineForReadingOneColumn(ctx->it_name_and_type->name);
        prefetchMergeTreeSequentialSources(ctx->prepared_pipeline->pipeline);
    }

    return false;
}

/// Gathers values from all parts for one column using rows sources temporary file
class ColumnGathererStep : public ITransformingStep
{
public:
    ColumnGathererStep(
        const SharedHeader & input_header_,
        const String & rows_sources_temporary_file_name_,
        UInt64 merge_block_size_rows_,
        UInt64 merge_block_size_bytes_,
        std::optional<size_t> max_dynamic_subcolumns_,
        bool is_result_sparse_)
        : ITransformingStep(input_header_, input_header_, getTraits())
        , rows_sources_temporary_file_name(rows_sources_temporary_file_name_)
        , merge_block_size_rows(merge_block_size_rows_)
        , merge_block_size_bytes(merge_block_size_bytes_)
        , max_dynamic_subcolumns(max_dynamic_subcolumns_)
        , is_result_sparse(is_result_sparse_)
    {}

    [[nodiscard]] String getName() const override { return "ColumnGatherer"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & pipeline_settings) override
    {
        const auto & header = pipeline.getSharedHeader();
        const auto input_streams_count = pipeline.getNumStreams();

        if (!pipeline_settings.temporary_file_lookup)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file lookup is not set in pipeline settings for vertical merge");

        auto rows_sources_read_buf = pipeline_settings.temporary_file_lookup->getTemporaryFileForReading(rows_sources_temporary_file_name);

        auto transform = std::make_unique<ColumnGathererTransform>(
            header,
            input_streams_count,
            std::move(rows_sources_read_buf),
            merge_block_size_rows,
            merge_block_size_bytes,
            max_dynamic_subcolumns,
            is_result_sparse);

        pipeline.addTransform(std::move(transform));
    }

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

private:
    static Traits getTraits()
    {
        return ITransformingStep::Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = false,
            }
        };
    }

    MergeTreeData::MergingParams merging_params{};
    const String rows_sources_temporary_file_name;
    const UInt64 merge_block_size_rows;
    const UInt64 merge_block_size_bytes;
    const std::optional<size_t> max_dynamic_subcolumns;
    const bool is_result_sparse;
};

MergeTask::VerticalMergeRuntimeContext::PreparedColumnPipeline
MergeTask::VerticalMergeStage::createPipelineForReadingOneColumn(const String & column_name) const
{
    /// Read from all parts
    QueryPlanPtrs plans;
    size_t part_starting_offset = 0;
    /// Do not apply mask for lightweight delete in vertical merge, because `rows_sources` skips the deleted rows
    bool apply_deleted_mask = !global_ctx->vertical_lightweight_delete;
    /// Collect statistics transforms for this column separately.
    BuildStatisticsTransformMap column_build_statistics_transforms;

    /// The key columns are merged, so the number of surviving rows is known. If the merge keeps few rows,
    /// the text indexes of this column are built for the resulting part instead of merging the source indexes.
    const bool build_text_indexes_of_result = global_ctx->rebuild_text_indexes
        || (isMergedPartOffsetsWithDrops(global_ctx->merged_part_offsets)
            && global_ctx->rows_written != 0
            && global_ctx->rows_written * SOURCE_ROWS_PER_BUILT_ROW <= global_ctx->merge_list_element_ptr->total_rows_count);

    const bool allow_remote_fs_prefetch = canPrefetchInMergeOrMutation(*global_ctx->data, global_ctx->future_part->parts, Names{column_name}, global_ctx->context);

    for (size_t part_num = 0; part_num < global_ctx->future_part->parts.size(); ++part_num)
    {
        auto plan_for_part = std::make_unique<QueryPlan>();

        createReadFromPartStep(
            MergeTreeSequentialSourceType::Merge,
            *plan_for_part,
            *global_ctx->data,
            global_ctx->storage_snapshot,
            RangesInDataPart(global_ctx->future_part->parts[part_num], nullptr, part_num, part_starting_offset),
            global_ctx->alter_conversions[part_num],
            global_ctx->merged_part_offsets,
            Names{column_name},
            global_ctx->input_rows_filtered,
            apply_deleted_mask,
            /*filter=*/ std::nullopt,
            ctx->read_with_direct_io,
            allow_remote_fs_prefetch,
            global_ctx->context,
            getLogger("VerticalMergeStage"));


        /// Add steps for building missed text indexes and statistics for single parts.
        /// Otherwise they are rebuilt for the resulting part in the end of the pipeline.
        if (!build_text_indexes_of_result)
            addBuildTextIndexesStep(*plan_for_part, *global_ctx->future_part->parts[part_num], global_ctx);

        if (global_ctx->rows_reduction == RowsReduction::None)
        {
            if (auto transform = addBuildStatisticsStep(*plan_for_part, *global_ctx->future_part->parts[part_num], global_ctx))
                column_build_statistics_transforms.emplace(global_ctx->future_part->parts[part_num]->name, std::move(transform));
        }

        plans.emplace_back(std::move(plan_for_part));
        part_starting_offset += global_ctx->future_part->parts[part_num]->rows_count;
    }

    QueryPlan merge_column_query_plan;

    /// Union of all parts streams
    {
        SharedHeaders input_headers;
        input_headers.reserve(plans.size());
        for (auto & plan : plans)
            input_headers.emplace_back(plan->getCurrentHeader());

        auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
        merge_column_query_plan.unitePlans(std::move(union_step), std::move(plans));
    }

    /// Add column gatherer step
    {
        const auto & merge_tree_settings = global_ctx->data_settings;
        std::optional<size_t> max_dynamic_subcolumns = std::nullopt;
        if (global_ctx->future_part->part_format.part_type == MergeTreeDataPartType::Wide)
            max_dynamic_subcolumns = (*merge_tree_settings)[MergeTreeSetting::merge_max_dynamic_subcolumns_in_wide_part].valueOrNullopt();
        else if (global_ctx->future_part->part_format.part_type == MergeTreeDataPartType::Compact)
            max_dynamic_subcolumns = (*merge_tree_settings)[MergeTreeSetting::merge_max_dynamic_subcolumns_in_compact_part].valueOrNullopt();

        bool is_result_sparse = ISerialization::hasKind(global_ctx->new_data_part->getSerialization(column_name)->getKindStack(), ISerialization::Kind::SPARSE);
        auto merge_step = std::make_unique<ColumnGathererStep>(
            merge_column_query_plan.getCurrentHeader(),
            RowsSourcesTemporaryFile::FILE_ID,
            (*merge_tree_settings)[MergeTreeSetting::merge_max_block_size],
            (*merge_tree_settings)[MergeTreeSetting::merge_max_block_size_bytes],
            max_dynamic_subcolumns,
            is_result_sparse);

        merge_step->setStepDescription("Gather column");
        merge_column_query_plan.addStep(std::move(merge_step));
    }

    /// Add expression step for indexes
    MergeTreeIndices indexes_to_recalc;
    auto indexes_it = global_ctx->skip_indexes_by_column.find(column_name);

    if (indexes_it != global_ctx->skip_indexes_by_column.end())
    {
        indexes_to_recalc = MergeTreeIndexFactory::instance().getMany(global_ctx->metadata_snapshot, indexes_it->second, *global_ctx->data_settings);
        addSkipIndexesExpressionSteps(merge_column_query_plan, indexes_it->second, global_ctx);
    }

    if (build_text_indexes_of_result)
        addBuildTextIndexesStep(merge_column_query_plan, *global_ctx->new_data_part, global_ctx);

    /// If merge may reduce rows, rebuild statistics for the resulting part.
    if (global_ctx->rows_reduction != RowsReduction::None)
    {
        if (auto transform = addBuildStatisticsStep(merge_column_query_plan, *global_ctx->new_data_part, global_ctx))
            column_build_statistics_transforms.emplace(global_ctx->new_data_part->name, std::move(transform));
    }

    QueryPlanOptimizationSettings optimization_settings(global_ctx->context);
    auto pipeline_settings = BuildQueryPipelineSettings(global_ctx->context);
    pipeline_settings.temporary_file_lookup = ctx->rows_sources_temporary_file;
    auto builder = merge_column_query_plan.buildQueryPipeline(optimization_settings, pipeline_settings);

    return {QueryPipelineBuilder::getPipeline(std::move(*builder)), std::move(indexes_to_recalc), std::move(column_build_statistics_transforms)};
}

void MergeTask::VerticalMergeStage::prepareVerticalMergeForOneColumn() const
{
    const auto & column_name = ctx->it_name_and_type->name;

    ctx->progress_before = global_ctx->merge_list_element_ptr->progress.load(std::memory_order_relaxed);
    global_ctx->column_progress = std::make_unique<MergeStageProgress>(ctx->progress_before, ctx->column_sizes->columnWeight(column_name));

    if (!ctx->prepared_pipeline)
        ctx->prepared_pipeline.emplace(createPipelineForReadingOneColumn(column_name));

    /// From `ctx` to `ctx`, never through a local: if anything below throws, a pipeline with prefetches in flight
    /// must be destroyed with the task, after its runner cancels it.
    ctx->build_statistics_transforms = std::move(ctx->prepared_pipeline->build_statistics_transforms);
    ctx->column_parts_pipeline = std::move(ctx->prepared_pipeline->pipeline);
    MergeTreeIndices indexes_to_recalc = std::move(ctx->prepared_pipeline->indexes_to_recalc);
    ctx->prepared_pipeline.reset();

    /// Prepare next column pipeline to initiate prefetching
    auto next_column_it = std::next(ctx->it_name_and_type);
    if (ctx->use_prefetch && next_column_it != global_ctx->gathering_columns.end())
    {
        fiu_do_on(FailPoints::merge_task_throw_while_preparing_next_column,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while preparing the next column");
        });
        ctx->prepared_pipeline.emplace(createPipelineForReadingOneColumn(next_column_it->name));
        prefetchMergeTreeSequentialSources(ctx->prepared_pipeline->pipeline);
    }

    /// Dereference unique_ptr
    ctx->column_parts_pipeline.setProgressCallback(MergeProgressCallback(
        global_ctx->merge_list_element_ptr,
        global_ctx->watch_prev_elapsed,
        *global_ctx->column_progress,
        [&my_ctx = *global_ctx]() { my_ctx.checkOperationIsNotCanceled(); }));

    /// Is calculated inside MergeProgressCallback.
    ctx->column_parts_pipeline.disableProfileEventUpdate();
    ctx->executor = std::make_unique<PullingPipelineExecutor>(ctx->column_parts_pipeline);

    NamesAndTypesList columns_list = {*ctx->it_name_and_type};

    /// The horizontal `global_ctx->to` writer owns this part's `skp_idx.packed`. Share its
    /// `PackedFilesWriter` with this per-column writer so the per-column packed substreams land
    /// in the same in-memory archive instead of racing on the on-disk file. The horizontal
    /// writer is the one that finalizes `skp_idx.packed` (see `fillSkipIndicesChecksums`); this
    /// per-column writer just contributes entries.
    ctx->column_to = std::make_unique<MergedColumnOnlyOutputStream>(
        global_ctx->new_data_part,
        global_ctx->data_settings,
        global_ctx->metadata_snapshot,
        columns_list,
        indexes_to_recalc,
        global_ctx->compression_codec,
        global_ctx->to->getIndexGranularity(),
        global_ctx->merge_list_element_ptr->total_size_bytes_uncompressed,
        &global_ctx->written_offset_substreams,
        /*try_adaptive_codec=*/ !global_ctx->is_explicit_recompression,
        global_ctx->to->getSkipIndicesPackedWriter(),
        global_ctx->stream_base_manifest);

    ctx->column_elems_written = 0;
}


bool MergeTask::VerticalMergeStage::executeVerticalMergeForOneColumn() const
{
    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    UInt64 step_time_ms
        = (*global_ctx->data_settings)[MergeTreeSetting::background_task_preferred_step_execution_time_ms].totalMilliseconds();

    do
    {
        Block block;

        /// Latch the cancellation so that `finalizeVerticalMergeForOneColumn`
        /// sees it via `checkOperationIsNotCanceled` even if the blocker is
        /// released between these two reads.
        bool cancelled = global_ctx->isCancelled();
        if (cancelled || !ctx->executor->pull(block))
        {
            if (cancelled)
                global_ctx->merge_list_element_ptr->is_cancelled.store(true, std::memory_order_relaxed);
            else
                throwIfPipelineCancelled(ctx->column_parts_pipeline);
            return false;
        }

        ctx->column_elems_written += block.rows();
        ctx->column_to->write(block);
    } while (watch.elapsedMilliseconds() < step_time_ms);

    /// Need execute again
    return true;
}


void MergeTask::VerticalMergeStage::finalizeVerticalMergeForOneColumn() const
{
    const String & column_name = ctx->it_name_and_type->name;
    global_ctx->checkOperationIsNotCanceled();

    ctx->executor.reset();
    mergeBuiltStatistics(std::move(ctx->build_statistics_transforms), global_ctx);

    ctx->column_to->finalizeIndexGranularity();
    auto changed_checksums = ctx->column_to->fillChecksums(global_ctx->new_data_part, global_ctx->new_data_part->checksums);
    global_ctx->gathered_data.checksums.add(std::move(changed_checksums));

    const auto & columns_substreams = ctx->column_to->getColumnsSubstreams();
    global_ctx->gathered_data.columns_substreams = ColumnsSubstreams::merge(global_ctx->gathered_data.columns_substreams, columns_substreams, global_ctx->new_data_part->getColumns().getNames());

    auto cached_marks = ctx->column_to->releaseCachedMarks();
    for (auto & [name, marks] : cached_marks)
        global_ctx->cached_marks.emplace(name, std::move(marks));

    auto cached_index_marks = ctx->column_to->releaseCachedIndexMarks();
    for (auto & [name, marks] : cached_index_marks)
        global_ctx->cached_index_marks.emplace(name, std::move(marks));

    ctx->delayed_streams.emplace_back(std::move(ctx->column_to));

    while (ctx->delayed_streams.size() > ctx->max_delayed_streams)
    {
        ctx->delayed_streams.front()->finish(ctx->need_sync);
        ctx->delayed_streams.pop_front();
    }

    if (!global_ctx->isCancelled() && global_ctx->rows_written != ctx->column_elems_written)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Written {} elements of column {}, but {} rows of PK columns",
                        toString(ctx->column_elems_written), column_name, toString(global_ctx->rows_written));
    }

    UInt64 rows = 0;
    UInt64 bytes = 0;
    ctx->column_parts_pipeline.tryGetResultRowsAndBytes(rows, bytes);

    /// NOTE: 'progress' is modified by single thread, but it may be concurrently read from MergeListElement::getInfo() (StorageSystemMerges).

    global_ctx->merge_list_element_ptr->columns_written += 1;
    global_ctx->merge_list_element_ptr->bytes_written_uncompressed += bytes;
    global_ctx->merge_list_element_ptr->progress.store(ctx->progress_before + ctx->column_sizes->columnWeight(column_name), std::memory_order_relaxed);

    /// This is the external loop increment.
    ++ctx->it_name_and_type;
    /// Not after the last column: only the part metadata is left.
    if (global_ctx->checkpoint && ctx->it_name_and_type != global_ctx->gathering_columns.cend())
    {
        /// The next attempt resumes every column but the last from the checkpoint, whatever the interval.
        bool abort_before_last_column = false;
        if (std::next(ctx->it_name_and_type) == global_ctx->gathering_columns.cend())
            fiu_do_on(FailPoints::merge_checkpoint_abort_before_last_column, { abort_before_last_column = true; });

        const auto interval = (*global_ctx->data_settings)[MergeTreeSetting::merge_checkpoints_min_interval_seconds].totalSeconds();
        if (abort_before_last_column || ctx->since_checkpoint.elapsedSeconds() >= static_cast<double>(interval))
        {
            FailPointInjection::pauseFailPoint(FailPoints::merge_checkpoint_pause_before_column_commit);
            saveCheckpoint();
            FailPointInjection::pauseFailPoint(FailPoints::merge_checkpoint_pause_after_column);
        }

        if (abort_before_last_column)
            throw Exception(ErrorCodes::ABORTED, "Aborted the merge before its last column by a failpoint");
    }
}


void MergeTask::VerticalMergeStage::saveCheckpoint() const
{
    global_ctx->checkOperationIsNotCanceled();

    const auto & finished = global_ctx->to->finalizeDataFiles(global_ctx->new_data_part, ctx->need_sync);

    for (auto & stream : ctx->delayed_streams)
        stream->finish(ctx->need_sync);

    ctx->delayed_streams.clear();

    MergeCheckpointState state;
    state.identity = global_ctx->checkpoint_identity;
    state.completed_columns = std::distance(global_ctx->gathering_columns.cbegin(), ctx->it_name_and_type);
    state.rows_sources_size = assert_cast<const RowsSourcesInPart &>(*ctx->rows_sources_temporary_file).getFileSize();
    state.granularity = finished.index_granularity;
    state.checksums = finished.checksums;
    state.checksums.add(MergeTreeDataPartChecksums(global_ctx->gathered_data.checksums));
    state.columns_substreams = ColumnsSubstreams::merge(
        finished.columns_substreams, global_ctx->gathered_data.columns_substreams, global_ctx->storage_columns.getNames());
    /// A copy: do not change the infos of the part.
    state.serialization_infos = global_ctx->new_data_part->getSerializationInfos().clone();
    state.serialization_infos.replaceData(finished.serialization_infos);
    auto save_statistics = [&](const String & column_name)
    {
        const auto & statistics = global_ctx->gathered_data.statistics;
        if (auto it = statistics.find(column_name); it != statistics.end() && it->second)
            state.statistics.emplace(column_name, it->second);
    };
    for (const auto & column : global_ctx->merging_columns)
        save_statistics(column.name);
    for (auto it = global_ctx->gathering_columns.cbegin(); it != ctx->it_name_and_type; ++it)
        save_statistics(it->name);
    /// Otherwise the resumed merge computes the index again from the source parts.
    if (const auto & minmax_index = *global_ctx->new_data_part->getMinMaxIndex(); global_ctx->rows_reduction != RowsReduction::None && minmax_index.initialized)
        state.minmax_index = minmax_index.hyperrectangle;
    global_ctx->checkpoint->save(global_ctx->new_data_part->getDataPartStorage(), state);
    ctx->since_checkpoint.restart();
    LOG_INFO(
        getLogger("MergeTask"),
        "Saved vertical merge checkpoint for {} after {} gathered columns",
        global_ctx->future_part->name,
        state.completed_columns);
}


bool MergeTask::VerticalMergeStage::finalizeVerticalMergeForAllColumns() const
{
    for (auto & stream : ctx->delayed_streams)
        stream->finish(ctx->need_sync);

    if (global_ctx->checkpoint)
    {
        auto & part_storage = global_ctx->new_data_part->getDataPartStorage();
        part_storage.removeFile(MergeCheckpoint::STATE_FILE_NAME);
        part_storage.removeFile(MergeCheckpoint::ROWS_SOURCES_FILE_NAME);
    }

    return false;
}


bool MergeTask::MergeProjectionsStage::prepareProjections() const
{
    /// Print overall profiling info. NOTE: it may duplicates previous messages
    {
        ProfileEvents::increment(ProfileEvents::MergedColumns, global_ctx->merging_columns.size());
        ProfileEvents::increment(ProfileEvents::GatheredColumns, global_ctx->gathering_columns.size());

        double elapsed_seconds = global_ctx->merge_list_element_ptr->watch.elapsedSeconds();
        LOG_DEBUG(ctx->log,
            "Merge sorted {} rows, containing {} columns ({} merged, {} gathered) in {:.3f} sec., {:.3f} rows/sec., {}/sec.",
            global_ctx->merge_list_element_ptr->rows_read.load(),
            global_ctx->storage_columns.size(),
            global_ctx->merging_columns.size(),
            global_ctx->gathering_columns.size(),
            elapsed_seconds,
            static_cast<double>(global_ctx->merge_list_element_ptr->rows_read) / elapsed_seconds,
            ReadableSize(static_cast<double>(global_ctx->merge_list_element_ptr->bytes_read_uncompressed) / elapsed_seconds));
    }

    if (global_ctx->merged_part_offsets && !global_ctx->merged_part_offsets->isFinalized())
        global_ctx->merged_part_offsets->flush();

    for (const auto & projection : global_ctx->projections_to_merge)
    {
        MergeTreeData::DataPartsVector projection_parts = global_ctx->projections_to_merge_parts[projection->name];
        LOG_DEBUG(
            ctx->log,
            "Selected {} projection_parts from {} to {}",
            projection_parts.size(),
            projection_parts.front()->name,
            projection_parts.back()->name);

        auto projection_future_part = std::make_shared<FutureMergedMutatedPart>();
        projection_future_part->assign(std::move(projection_parts), /*patch_parts_=*/ {}, projection);
        projection_future_part->name = projection->name;
        projection_future_part->path = global_ctx->future_part->path + "/" + projection->name + ".proj/";
        projection_future_part->part_info = MergeListElement::FAKE_RESULT_PART_FOR_PROJECTION;

        MergeTreeData::MergingParams projection_merging_params;
        projection_merging_params.mode = MergeTreeData::MergingParams::Ordinary;
        if (projection->type == ProjectionDescription::Type::Aggregate)
            projection_merging_params.mode = MergeTreeData::MergingParams::Aggregating;

        auto child_merge_list_element = std::make_unique<MergeListElement>((*global_ctx->merge_entry)->table_id, projection_future_part, global_ctx->context);
        if (!global_ctx->projection)
            child_merge_list_element->parent_progress = &(*global_ctx->merge_entry)->ptr()->current_projection_progress;

        /// Deduplication of parent rows must not be re-applied to rows of a projection with
        /// `_parent_part_offset`: parent rows dropped by deduplication are already recorded
        /// in the offset mapping and the corresponding projection rows are filtered out at read time.
        bool nested_deduplicate = projection->with_parent_part_offset ? false : global_ctx->deduplicate;

        ctx->tasks_for_projections.emplace_back(std::make_shared<MergeTask>(
            projection_future_part,
            projection->metadata,
            global_ctx->merge_entry,
            std::move(child_merge_list_element),
            global_ctx->time_of_merge,
            global_ctx->context,
            *global_ctx->holder,
            global_ctx->space_reservation,
            nested_deduplicate,
            nested_deduplicate ? global_ctx->deduplicate_by_columns : Names{},
            global_ctx->cleanup,
            projection_merging_params,
            projection,
            global_ctx->new_data_part.get(),
            projection->with_parent_part_offset ? global_ctx->merged_part_offsets : nullptr,
            ".proj",
            NO_TRANSACTION_PTR,
            global_ctx->data,
            global_ctx->mutator,
            global_ctx->merges_blocker,
            global_ctx->ttl_merges_blocker));
    }

    /// merge projections with _part_offset first so that we can release offset mapping earlier.
    std::sort(
        ctx->tasks_for_projections.begin(),
        ctx->tasks_for_projections.end(),
        [](const auto & l, const auto & r) { return l->global_ctx->merged_part_offsets && !r->global_ctx->merged_part_offsets; });

    /// We will iterate through projections and execute them
    ctx->projections_iterator = ctx->tasks_for_projections.begin();

    return false;
}


bool MergeTask::MergeProjectionsStage::executeProjections() const
{
    if (ctx->projections_iterator == ctx->tasks_for_projections.end())
    {
        if (!global_ctx->projection)
        {
            auto * parent_elem = (*global_ctx->merge_entry)->ptr();
            std::lock_guard lock(parent_elem->projection_introspection_mutex);
            parent_elem->current_projection.clear();
            parent_elem->current_projection_progress.store(0, std::memory_order_relaxed);
            parent_elem->current_projection_parts_merging.store(0, std::memory_order_relaxed);
            parent_elem->current_projection_parts_remaining.store(0, std::memory_order_relaxed);
        }
        return false;
    }

    /// Release offset mapping when all projections with _part_offset has been merged.
    if (global_ctx->merged_part_offsets && !(*ctx->projections_iterator)->global_ctx->merged_part_offsets
        && !global_ctx->is_unique_key_merge)
        global_ctx->merged_part_offsets->clear();

    const auto & projection_name = (*ctx->projections_iterator)->global_ctx->future_part->name;

    if (!global_ctx->projection)
    {
        bool new_projection = false;
        {
            auto * parent_elem = (*global_ctx->merge_entry)->ptr();
            std::lock_guard lock(parent_elem->projection_introspection_mutex);
            if (parent_elem->current_projection != projection_name)
            {
                parent_elem->current_projection = projection_name;
                auto num_parts = (*ctx->projections_iterator)->global_ctx->future_part->parts.size();
                parent_elem->current_projection_parts_merging.store(num_parts, std::memory_order_relaxed);
                parent_elem->current_projection_parts_remaining.store(num_parts, std::memory_order_relaxed);
                new_projection = true;
            }
        }
        if (new_projection)
            FailPointInjection::pauseFailPoint(FailPoints::merge_task_projection_stage_pause);
    }

    Stopwatch projection_watch(CLOCK_MONOTONIC_COARSE);

    if ((*ctx->projections_iterator)->execute())
    {
        ctx->projections_merge_elapsed_ns[projection_name] += projection_watch.elapsedNanoseconds();
        return true;
    }

    /// Projection finished — convert accumulated nanoseconds to milliseconds.
    ctx->projections_merge_elapsed_ns[projection_name] += projection_watch.elapsedNanoseconds();
    global_ctx->projections_merge_time[projection_name] += ctx->projections_merge_elapsed_ns[projection_name] / 1000000;

    if (!global_ctx->projection)
    {
        auto * parent_elem = (*global_ctx->merge_entry)->ptr();
        std::lock_guard lock(parent_elem->projection_introspection_mutex);
        std::erase(parent_elem->projections_pending, projection_name);
        parent_elem->projections_done.push_back(projection_name);
        parent_elem->current_projection.clear();
        parent_elem->current_projection_progress.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_merging.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_remaining.store(0, std::memory_order_relaxed);
    }

    ++ctx->projections_iterator;
    return true;
}


bool MergeTask::MergeProjectionsStage::finalizeProjectionsAndWholeMerge() const
{
    for (const auto & task : ctx->tasks_for_projections)
    {
        auto part = task->takeResultPart();
        part->getDataPartStorage().commitTransaction();
        global_ctx->new_data_part->addProjectionPart(part->name, std::move(part));
    }

    /// Before `finalizePart`, so the dense index's checksum lands in `checksums.txt`, as on INSERT.
    if (global_ctx->is_unique_key_merge && global_ctx->rows_written > 0)
    {
        writeDenseIndexOnMerge(
            global_ctx->future_part->parts,
            *global_ctx->delete_bitmap_snapshot,
            assert_cast<const MergedPartOffsets &>(*global_ctx->merged_part_offsets),
            global_ctx->new_data_part->getDataPartStorage(),
            global_ctx->data->getContext(),
            *global_ctx->data_settings,
            global_ctx->gathered_data.checksums,
            ctx->need_sync);
    }

    /// Simulates a cancellation, e.g. by `MergeList::cancelAll` on shutdown, that arrives after the last block-level check.
    fiu_do_on(FailPoints::merge_task_cancel_before_finalize_part,
    {
        global_ctx->merge_list_element_ptr->is_cancelled.store(true, std::memory_order_relaxed);
    });

    if (global_ctx->chosen_merge_algorithm != MergeAlgorithm::Vertical)
        global_ctx->to->finalizePart(global_ctx->new_data_part, global_ctx->gathered_data, ctx->need_sync, nullptr);
    else
        global_ctx->to->finalizePart(global_ctx->new_data_part, global_ctx->gathered_data, ctx->need_sync, &global_ctx->storage_columns);

    auto cached_marks = global_ctx->to->releaseCachedMarks();
    for (auto & [name, marks] : cached_marks)
        global_ctx->cached_marks.emplace(name, std::move(marks));

    auto cached_index_marks = global_ctx->to->releaseCachedIndexMarks();
    for (auto & [name, marks] : cached_index_marks)
        global_ctx->cached_index_marks.emplace(name, std::move(marks));

    global_ctx->new_data_part->getDataPartStorage().setPreferredFileOrder(
        global_ctx->new_data_part->getPreferredFileOrder());

    global_ctx->new_data_part->getDataPartStorage().precommitTransaction();
    global_ctx->result_part = std::exchange(global_ctx->new_data_part, nullptr);
    if (!global_ctx->parent_part)
        FailPointInjection::pauseFailPoint(FailPoints::merge_mutate_task_pause_after_part_handoff);

    return false;
}

MergeTask::StageRuntimeContextPtr MergeTask::MergeProjectionsStage::getContextForNextStage()
{
    /// Do not increment for projection stage because time is already accounted in main task.
    /// The projection stage has its own empty projection stage which may add a drift of several milliseconds.
    if (global_ctx->parent_part == nullptr)
    {
        ProfileEvents::increment(ProfileEvents::MergeExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
        ProfileEvents::increment(ProfileEvents::MergeProjectionStageExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
    }

    return nullptr;
}

bool MergeTask::VerticalMergeStage::execute()
{
    chassert(subtasks_iterator != subtasks.end());

    Stopwatch watch;
    bool res = (this->**subtasks_iterator)();
    ctx->elapsed_execute_ns += watch.elapsedNanoseconds();

    if (res)
        return res;

    /// Move to the next subtask in an array of subtasks
    ++subtasks_iterator;

    return subtasks_iterator != subtasks.end();
}

void MergeTask::VerticalMergeStage::cancel() noexcept
{
    if (ctx->column_to)
        ctx->column_to->cancel();

    if (ctx->prepared_pipeline.has_value())
        ctx->prepared_pipeline->pipeline.cancel();

    for (auto & stream : ctx->delayed_streams)
        stream->cancel();

    if (ctx->executor)
        ctx->executor->cancel();

}

MergeTask::StageRuntimeContextPtr MergeTask::MergeTextIndexStage::getContextForNextStage()
{
    /// Do not increment for projection stage because time is already accounted in main task.
    if (global_ctx->parent_part == nullptr)
    {
        ProfileEvents::increment(ProfileEvents::MergeExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
        ProfileEvents::increment(ProfileEvents::MergeTextIndexStageExecuteMilliseconds, ctx->elapsed_execute_ns / 1000000UL);
    }

    auto new_ctx = std::make_shared<MergeProjectionsRuntimeContext>();
    new_ctx->need_sync = ctx->need_sync;
    ctx.reset();
    return new_ctx;
}

bool MergeTask::MergeTextIndexStage::execute()
{
    chassert(subtasks_iterator != subtasks.end());

    Stopwatch watch;
    bool res = (this->**subtasks_iterator)();
    ctx->elapsed_execute_ns += watch.elapsedNanoseconds();

    if (res)
        return res;

    /// Move to the next subtask in an array of subtasks
    ++subtasks_iterator;
    return subtasks_iterator != subtasks.end();
}

void MergeTask::MergeTextIndexStage::cancel() noexcept
{
    for (auto & task : ctx->merge_tasks)
        task->cancel();
}

std::vector<TextIndexSegment> MergeTask::MergeTextIndexStage::getTextIndexSegments(const String & part_name, const String & index_name, size_t part_idx) const
{
    auto it = global_ctx->build_text_index_transforms.find(part_name);
    if (it == global_ctx->build_text_index_transforms.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index transform for index {} and part {} not found", index_name, part_name);

    for (const auto & transform : it->second)
    {
        if (transform->hasIndex(index_name))
            return transform->getSegments(index_name, part_idx);
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index transform for index {} and part {} not found", index_name, part_name);
}

bool MergeTask::MergeTextIndexStage::prepare() const
{
    if (global_ctx->parent_part)
        return false;

    if (global_ctx->text_indexes_to_merge.empty())
        return false;

    /// A TTLDrop merge that drops all rows runs no pipeline (see `prepare`), so there is nothing to merge or remap.
    if (!global_ctx->rebuild_text_indexes && !global_ctx->ttl_drop_short_circuit)
    {
        /// If merge text indexes without rebuilt, part offsets must be set.
        if (!global_ctx->merged_part_offsets)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Merged part offsets are not set");

        global_ctx->merged_part_offsets->flush();
    }

    if (global_ctx->temporary_text_index_storage)
        global_ctx->temporary_text_index_storage->commitTransaction();

    auto reader_settings = MergeTreeReaderSettings::createForMergeMutation(getMergeReadSettings(global_ctx->context, *global_ctx->data_settings));

    /// Whether the index was built for the resulting part: always if the indexes are rebuilt,
    /// and for a gathered column of a vertical merge that dropped most rows (see `createPipelineForReadingOneColumn`).
    auto is_built_for_result = [&](const String & index_name)
    {
        if (global_ctx->rebuild_text_indexes)
            return true;

        auto it = global_ctx->build_text_index_transforms.find(global_ctx->new_data_part->name);
        if (it == global_ctx->build_text_index_transforms.end())
            return false;

        return std::ranges::any_of(it->second, [&](const auto & transform) { return transform->hasIndex(index_name); });
    };

    for (const auto & index : global_ctx->text_indexes_to_merge)
    {
        auto index_ptr = MergeTreeIndexFactory::instance().get(global_ctx->metadata_snapshot, index, *global_ctx->data_settings);
        std::vector<TextIndexSegment> segments;
        const bool built_for_result = !global_ctx->ttl_drop_short_circuit && is_built_for_result(index.name);

        if (global_ctx->ttl_drop_short_circuit)
        {
            /// No read pipeline ran, so no transform built segments. The resulting part has no
            /// rows, which is exactly what a 0-row pipeline would have produced anyway.
        }
        else if (built_for_result)
        {
            /// Text index was built for the resulting part.
            ProfileEvents::increment(ProfileEvents::RebuiltTextIndexes);
            segments = getTextIndexSegments(global_ctx->new_data_part->name, index.name, 0);
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::MergedTextIndexes);
            const auto * offsets_with_drops = typeid_cast<const MergedPartOffsetsWithDrops *>(global_ctx->merged_part_offsets.get());

            for (size_t part_idx = 0; part_idx < global_ctx->future_part->parts.size(); ++part_idx)
            {
                const auto & part = global_ctx->future_part->parts[part_idx];

                /// An empty part contributes nothing to the merged index and its files are empty.
                if (part->rows_count == 0)
                    continue;

                /// Nor does a part whose rows were all dropped by the merge.
                if (offsets_with_drops && offsets_with_drops->getPartSurvivingRowsCount(part_idx) == 0)
                    continue;

                if (canMergeTextIndexFromIndexFiles(*index_ptr, *part))
                {
                    /// If a compatible text index exists in the source part, take it as is.
                    segments.emplace_back(part->getDataPartStoragePtr(), index_ptr->getFileName(), part_idx);
                }
                else
                {
                    /// Otherwise, it should be materialized on merge.
                    /// Take the segments from the build text index transform.
                    auto part_segments = getTextIndexSegments(part->name, index.name, part_idx);
                    std::move(part_segments.begin(), part_segments.end(), std::back_inserter(segments));
                }
            }
        }

        /// If the index was rebuilt, its segments belong to the resulting part
        /// and their doc ids are final, so no offset remapping is needed.
        auto task = std::make_unique<MergeTextIndexesTask>(
            std::move(segments),
            global_ctx->new_data_part,
            global_ctx->to->getIndexGranularity(),
            global_ctx->rows_written,
            index_ptr,
            built_for_result ? nullptr : global_ctx->merged_part_offsets,
            reader_settings,
            global_ctx->to->getWriterSettings(),
            ctx->need_sync);

        ctx->merge_tasks.emplace_back(std::move(task));
    }

    return false;
}

bool MergeTask::MergeTextIndexStage::execute() const
{
    if (global_ctx->parent_part)
        return false;

    if (ctx->merge_tasks.empty())
        return false;

    auto & task = ctx->merge_tasks.back();
    if (task->executeStep())
        return true;

    task->addToChecksums(global_ctx->gathered_data.checksums);
    ctx->merge_tasks.pop_back();
    return !ctx->merge_tasks.empty();
}

bool MergeTask::MergeTextIndexStage::finalize() const
{
    if (global_ctx->parent_part)
        return false;

    /// A unique-key merge still needs the mapping at its commit.
    if (global_ctx->merged_part_offsets && global_ctx->projections_to_merge.empty() && !global_ctx->is_unique_key_merge)
        global_ctx->merged_part_offsets->clear();

    if (global_ctx->temporary_text_index_storage)
        global_ctx->temporary_text_index_storage->removeRecursive();

    return false;
}

bool MergeTask::MergeProjectionsStage::execute()
{
    chassert(subtasks_iterator != subtasks.end());

    Stopwatch watch;
    bool res = (this->**subtasks_iterator)();
    ctx->elapsed_execute_ns += watch.elapsedNanoseconds();

    if (res)
        return res;

    /// Move to the next subtask in an array of subtasks
    ++subtasks_iterator;
    return subtasks_iterator != subtasks.end();
}

void MergeTask::MergeProjectionsStage::cancel() noexcept
{
    for (auto & prj_task: ctx->tasks_for_projections)
        prj_task->cancel();

    if (!global_ctx->projection)
    {
        auto * parent_elem = (*global_ctx->merge_entry)->ptr();
        parent_elem->current_projection_progress.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_merging.store(0, std::memory_order_relaxed);
        parent_elem->current_projection_parts_remaining.store(0, std::memory_order_relaxed);
    }
}


bool MergeTask::VerticalMergeStage::executeVerticalMergeForAllColumns() const
{
    /// No need to execute this part if it is horizontal merge.
    if (global_ctx->chosen_merge_algorithm != MergeAlgorithm::Vertical)
        return false;

    /// This is the external cycle condition
    if (ctx->it_name_and_type == global_ctx->gathering_columns.end())
        return false;

    switch (ctx->vertical_merge_one_column_state)
    {
        case VerticalMergeRuntimeContext::State::NEED_PREPARE:
        {
            prepareVerticalMergeForOneColumn();
            ctx->vertical_merge_one_column_state = VerticalMergeRuntimeContext::State::NEED_EXECUTE;
            return true;
        }
        case VerticalMergeRuntimeContext::State::NEED_EXECUTE:
        {
            if (executeVerticalMergeForOneColumn())
                return true;

            ctx->vertical_merge_one_column_state = VerticalMergeRuntimeContext::State::NEED_FINISH;
            return true;
        }
        case VerticalMergeRuntimeContext::State::NEED_FINISH:
        {
            finalizeVerticalMergeForOneColumn();
            ctx->vertical_merge_one_column_state = VerticalMergeRuntimeContext::State::NEED_PREPARE;
            return true;
        }
    }
    return false;
}


bool MergeTask::execute()
try
{
    chassert(stages_iterator != stages.end());
    const auto & current_stage = *stages_iterator;

    if (current_stage->execute())
        return true;

    /// Stage is finished, need to initialize context for the next stage and update profile events.

    UInt64 current_elapsed_ms = global_ctx->merge_list_element_ptr->watch.elapsedMilliseconds();
    UInt64 stage_elapsed_ms = current_elapsed_ms - global_ctx->prev_elapsed_ms;
    global_ctx->prev_elapsed_ms = current_elapsed_ms;

    auto next_stage_context = current_stage->getContextForNextStage();

    /// Do not increment for projection stage because time is already accounted in main task.
    if (global_ctx->parent_part == nullptr)
    {
        ProfileEvents::increment(current_stage->getTotalTimeProfileEvent(), stage_elapsed_ms);
        ProfileEvents::increment(ProfileEvents::MergeTotalMilliseconds, stage_elapsed_ms);
    }

    /// Move to the next stage in an array of stages
    ++stages_iterator;
    if (stages_iterator == stages.end())
        return false;

    (*stages_iterator)->setRuntimeContext(std::move(next_stage_context), global_ctx);
    return true;
}
catch (...)
{
    DimensionalMetrics::add(
        DimensionalMetrics::MergeFailures,
        {String(ErrorCodes::getName(getCurrentExceptionCode()))});
    throw;
}

void MergeTask::cancel() noexcept
{
    (*global_ctx->merge_entry)->is_cancelled.store(true, std::memory_order_relaxed);

    if (stages_iterator != stages.end())
        (*stages_iterator)->cancel();

    if (global_ctx->merging_executor)
        global_ctx->merging_executor->cancel();

    global_ctx->merged_pipeline.cancel();

    if (global_ctx->to)
        global_ctx->to->cancel();

    if (global_ctx->temporary_text_index_storage)
        tryUndoTransaction(*global_ctx->temporary_text_index_storage);

    if (auto part = global_ctx->new_data_part ? global_ctx->new_data_part : global_ctx->result_part)
    {
        LOG_DEBUG(global_ctx->data->log, "Rolling back uncommitted part {} of a cancelled merge",
            part->getDataPartStorage().getPartDirectory());
        /// The transaction is uncommitted, and on object storage its blobs are staged only there.
        tryUndoTransaction(part->getDataPartStorage());
        part->removeIfNeeded();
    }
}

const MergedPartOffsets & MergeTask::getUniqueKeyMergedPartOffsets() const
{
    chassert(global_ctx->merged_part_offsets);
    return assert_cast<const MergedPartOffsets &>(*global_ctx->merged_part_offsets);
}

void tryUndoTransaction(IDataPartStorage & storage) noexcept
{
    try
    {
        storage.undoTransaction();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


/// Apply merge strategy (Ordinary, Collapsing, Aggregating, etc) to the stream
class MergePartsStep : public ITransformingStep
{
public:
    MergePartsStep(
        const SharedHeader & input_header_,
        const PositionalSortDescription & sort_description_,
        const Names & partition_and_sorting_required_columns_,
        const MergeTreeData::MergingParams & merging_params_,
        const String & rows_sources_temporary_file_name_,
        UInt64 merge_block_size_rows_,
        UInt64 merge_block_size_bytes_,
        std::optional<size_t> max_dynamic_subcolumns_,
        bool blocks_are_granules_size_,
        SortingQueueStrategy sorting_queue_strategy_,
        bool cleanup_,
        time_t time_of_merge_)
        : ITransformingStep(input_header_, input_header_, getTraits())
        , sort_description(sort_description_)
        , partition_and_sorting_required_columns(partition_and_sorting_required_columns_)
        , merging_params(merging_params_)
        , rows_sources_temporary_file_name(rows_sources_temporary_file_name_)
        , merge_block_size_rows(merge_block_size_rows_)
        , merge_block_size_bytes(merge_block_size_bytes_)
        , max_dynamic_subcolumns(max_dynamic_subcolumns_)
        , blocks_are_granules_size(blocks_are_granules_size_)
        , sorting_queue_strategy(sorting_queue_strategy_)
        , cleanup(cleanup_)
        , time_of_merge(time_of_merge_)
    {}

    [[nodiscard]] String getName() const override { return "MergeParts"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & pipeline_settings) override
    {
        /// The order of the streams is important: when the key is matched, the elements go in the order of the source stream number.
        /// In the merged part, the lines with the same key must be in the ascending order of the identifier of original part,
        ///  that is going in insertion order.
        ProcessorPtr merged_transform;

        auto header = pipeline.getSharedHeader();
        const auto input_streams_count = pipeline.getNumStreams();

        WriteBuffer * rows_sources_write_buf = nullptr;
        if (!rows_sources_temporary_file_name.empty())
        {
            if (!pipeline_settings.temporary_file_lookup)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary file lookup is not set in pipeline settings for vertical merge");
            rows_sources_write_buf = &pipeline_settings.temporary_file_lookup->getTemporaryFileForWriting(rows_sources_temporary_file_name);
        }

        switch (merging_params.mode)
        {
            case MergeTreeData::MergingParams::Ordinary:
                merged_transform = std::make_shared<MergingSortedTransform>(
                    header,
                    input_streams_count,
                    sort_description,
                    merge_block_size_rows,
                    merge_block_size_bytes,
                    max_dynamic_subcolumns,
                    sorting_queue_strategy,
                    /* limit_= */0,
                    /* always_read_till_end_= */false,
                    rows_sources_write_buf,
                    blocks_are_granules_size);
                break;

            case MergeTreeData::MergingParams::Collapsing:
                merged_transform = std::make_shared<CollapsingSortedTransform>(
                    header, input_streams_count, sort_description, merging_params.sign_column, false,
                    merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, rows_sources_write_buf,
                    blocks_are_granules_size);
                break;

            case MergeTreeData::MergingParams::Summing:
                merged_transform = std::make_shared<SummingSortedTransform>(
                    header, input_streams_count, sort_description, merging_params.columns_to_sum, partition_and_sorting_required_columns, merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, merging_params.allow_tuple_element_aggregation);
                break;

            case MergeTreeData::MergingParams::Aggregating:
                merged_transform = std::make_shared<AggregatingSortedTransform>(header, input_streams_count, sort_description, merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, merging_params.allow_tuple_element_aggregation);
                break;

            case MergeTreeData::MergingParams::Replacing:
                merged_transform = std::make_shared<ReplacingSortedTransform>(
                    header, input_streams_count, sort_description, merging_params.is_deleted_column, merging_params.version_column,
                    merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, rows_sources_write_buf,
                    blocks_are_granules_size, cleanup);
                break;

            case MergeTreeData::MergingParams::Coalescing:
                merged_transform = std::make_shared<CoalescingSortedTransform>(
                    header, input_streams_count, sort_description, merging_params.columns_to_sum, partition_and_sorting_required_columns, merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, merging_params.allow_tuple_element_aggregation);
                break;

            case MergeTreeData::MergingParams::Graphite:
                merged_transform = std::make_shared<GraphiteRollupSortedTransform>(
                    header, input_streams_count, sort_description, merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns,
                    merging_params.graphite_params, time_of_merge);
                break;

            case MergeTreeData::MergingParams::VersionedCollapsing:
                merged_transform = std::make_shared<VersionedCollapsingTransform>(
                    header, input_streams_count, sort_description, merging_params.sign_column,
                    merge_block_size_rows, merge_block_size_bytes, max_dynamic_subcolumns, rows_sources_write_buf,
                    blocks_are_granules_size);
                break;
        }

        pipeline.addTransform(std::move(merged_transform));

#ifndef NDEBUG
        if (!sort_description.empty())
        {
            pipeline.addSimpleTransform([&](const SharedHeader & header_)
            {
                auto transform = std::make_shared<CheckSortedTransform>(header_, sort_description);
                return transform;
            });
        }
#endif
    }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<MergePartsStep>(
            input_headers.front(),
            sort_description,
            partition_and_sorting_required_columns,
            merging_params,
            rows_sources_temporary_file_name,
            merge_block_size_rows,
            merge_block_size_bytes,
            max_dynamic_subcolumns,
            blocks_are_granules_size,
            sorting_queue_strategy,
            cleanup,
            time_of_merge
        );
    }

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

private:
    static Traits getTraits()
    {
        return ITransformingStep::Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = false,
            }
        };
    }

    const PositionalSortDescription sort_description;
    const Names partition_and_sorting_required_columns;
    const MergeTreeData::MergingParams merging_params{};
    const String rows_sources_temporary_file_name;
    const UInt64 merge_block_size_rows;
    const UInt64 merge_block_size_bytes;
    const std::optional<size_t> max_dynamic_subcolumns;
    const bool blocks_are_granules_size;
    const SortingQueueStrategy sorting_queue_strategy;
    const bool cleanup{false};
    const time_t time_of_merge{0};
};

class TTLStep : public ITransformingStep
{
public:
    TTLStep(
        const SharedHeader & input_header_,
        const ContextPtr & context_,
        const MergeTreeData & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        const MergeTreeData::MutableDataPartPtr & data_part_,
        const NamesAndTypesList & expired_columns_,
        time_t current_time,
        bool apply_ttl_,
        bool force_,
        std::shared_ptr<WriteBuffer> ttl_skip_flags_)
        : ITransformingStep(input_header_, TTLTransform::addExpiredColumnsToBlock(input_header_, expired_columns_), getTraits())
    {
        transform = std::make_shared<TTLTransform>(
            context_, input_header_, storage_, metadata_snapshot_, data_part_, expired_columns_, current_time, apply_ttl_, force_,
            std::move(ttl_skip_flags_));

        /// Build sets eagerly here rather than via addCreatingSetsStep.
        /// If they were built inside the merge pipeline, the subquery progress (rows read)
        /// would be counted in merge_list_element->rows_read, causing a mismatch with
        /// the rows_sources file size assertion in vertical merge.
        for (auto & subquery : transform->getSubqueries())
            subquery->buildSetInplace(context_);
    }

    [[nodiscard]] String getName() const override { return "TTL"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        pipeline.addTransform(transform);
    }

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

private:
    static Traits getTraits()
    {
        return ITransformingStep::Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = false,
            }
        };
    }

    std::shared_ptr<TTLTransform> transform;
};

class BuildTextIndexStep : public ITransformingStep, private WithContext
{
public:
    BuildTextIndexStep(SharedHeader input_header_, SharedHeader output_header_, std::shared_ptr<BuildTextIndexTransform> transform_, ContextPtr context_)
        : ITransformingStep(std::move(input_header_), output_header_, getTraits())
        , WithContext(context_)
        , transform(std::move(transform_))
        , original_output_header(output_header_)
    {
    }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        pipeline.addTransform(transform);

        /// Remove possible temporary columns added by index expression.
        if (!isCompatibleHeader(*pipeline.getSharedHeader(), *getOutputHeader()))
        {
            auto converting_dag = ActionsDAG::makeConvertingActions(
                pipeline.getSharedHeader()->getColumnsWithTypeAndName(),
                getOutputHeader()->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                getContext());

            auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));

            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, std::move(converting_actions));
            });
        }
    }

    void updateOutputHeader() override
    {
        /// The output header must be the original header (without extra index
        /// expression columns), not the input header which may contain extra
        /// columns added by index expression steps. This is important to keep
        /// all per-part plan headers compatible in the UnionStep during merge.
        output_header = original_output_header;
    }

    [[nodiscard]] String getName() const override { return "BuildTextIndex"; }

private:
    static Traits getTraits()
    {
        return ITransformingStep::Traits
        {
            {
                .returns_single_stream = true,
                .preserves_number_of_streams = true,
                .preserves_sorting = true,
            },
            {
                .preserves_number_of_rows = true,
            }
        };
    }

    std::shared_ptr<BuildTextIndexTransform> transform;
    const SharedHeader original_output_header;
};

void MergeTask::addSkipIndexesExpressionSteps(QueryPlan & plan, const IndicesDescription & indices_description, const GlobalRuntimeContextPtr & global_ctx)
{
    /// Virtual columns are needed for implicit indices created for virtual columns.
    auto columns_for_indices = global_ctx->metadata_snapshot->getColumns();
    for (const auto & vc : global_ctx->metadata_snapshot->virtuals.toColumnsDescription(VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader))
        if (!columns_for_indices.has(vc.name))
            columns_for_indices.add(vc);

    auto indices_expression = indices_description.getSingleExpressionForIndices(columns_for_indices, global_ctx->data->getContext());
    auto indices_expression_dag = indices_expression->getActionsDAG().clone();
    auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(
        *plan.getCurrentHeader(), indices_expression_dag.getRequiredColumnsNames(), global_ctx->data->getContext(), &global_ctx->metadata_snapshot->getColumns());
    indices_expression_dag.addMaterializingOutputActions(/*materialize_sparse=*/ true); /// Const columns cannot be written without materialization.

    auto calculate_indices_expression_step = std::make_unique<ExpressionStep>(
        plan.getCurrentHeader(),
        ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(indices_expression_dag)));

    plan.addStep(std::move(calculate_indices_expression_step));
}

void MergeTask::addBuildTextIndexesStep(QueryPlan & plan, const IMergeTreeDataPart & data_part, const GlobalRuntimeContextPtr & global_ctx)
{
    if (global_ctx->text_indexes_to_merge.empty())
        return;

    auto original_header = plan.getCurrentHeader();
    auto read_column_names = original_header->getNameSet();

    IndicesDescription description_to_build;
    std::vector<MergeTreeIndexPtr> indexes_to_build;
    /// Index dependencies refer to table columns, including expired columns omitted from the output part.
    const auto storage_columns = global_ctx->metadata_snapshot->getColumns().getAllPhysical().getNameSet();
    const auto virtual_columns = global_ctx->virtual_columns.getNameSet();

    for (const auto & index : global_ctx->text_indexes_to_merge)
    {
        auto required_columns = index.expression->getRequiredColumns();

        bool read_any_required_column = std::ranges::any_of(required_columns, [&](const auto & column_name)
        {
            return read_column_names.contains(getColumnNameInStorage(column_name, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns()));
        });

        if (!read_any_required_column)
            continue;

        auto index_ptr = MergeTreeIndexFactory::instance().get(global_ctx->metadata_snapshot, index, *global_ctx->data_settings);

        /// Rebuild index if part offsets cannot be adjusted for this merge.
        /// Build index if it is not materialized in the data part or lacks a substream of the current definition.
        if (global_ctx->rebuild_text_indexes || !canMergeTextIndexFromIndexFiles(*index_ptr, data_part))
        {
            description_to_build.push_back(index);
            indexes_to_build.push_back(std::move(index_ptr));
        }
    }

    if (indexes_to_build.empty())
        return;

    if (!global_ctx->temporary_text_index_storage)
    {
        auto new_part_path = global_ctx->new_data_part->getDataPartStorage().getRelativePath();
        global_ctx->temporary_text_index_storage = createTemporaryTextIndexStorage(global_ctx->disk, new_part_path);
    }

    addSkipIndexesExpressionSteps(plan, description_to_build, global_ctx);

    MergeTreeWriterSettings writer_settings(
        global_ctx->data->getContext()->getSettingsRef(),
        global_ctx->context->getWriteSettings(),
        global_ctx->data->getSettings(),
        global_ctx->new_data_part,
        global_ctx->new_data_part->index_granularity_info.mark_type.adaptive,
        /*rewrite_primary_key=*/ false,
        /*save_marks_in_cache=*/ false,
        /*save_primary_index_in_memory=*/ false,
        /*blocks_are_granules_size=*/ false,
        /*try_adaptive_codec=*/ false); /// Writes text index files, not column data.

    auto transform = std::make_shared<BuildTextIndexTransform>(
        plan.getCurrentHeader(),
        "tmp_" + data_part.name,
        std::move(indexes_to_build),
        global_ctx->temporary_text_index_storage,
        std::move(writer_settings),
        global_ctx->compression_codec,
        global_ctx->new_data_part->index_granularity_info.mark_type.getFileExtension(),
        global_ctx->data->getSettings());

    /// Pass original header as output header to remove temporary columns added by the transform.
    /// This is important to make this part's plan compatible with other parts' plans that don't materialize indexes.
    auto build_text_index_step = std::make_unique<BuildTextIndexStep>(plan.getCurrentHeader(), original_header, transform, global_ctx->context);

    /// Save transform to the context to be able to take segments for merging from it later.
    global_ctx->build_text_index_transforms[data_part.name].push_back(std::move(transform));
    plan.addStep(std::move(build_text_index_step));
}

BuildStatisticsTransformPtr MergeTask::addBuildStatisticsStep(QueryPlan & plan, const IMergeTreeDataPart & data_part, const GlobalRuntimeContextPtr & global_ctx)
{
    auto it = global_ctx->statistics_to_build_by_part.find(data_part.name);
    if (it == global_ctx->statistics_to_build_by_part.end() || it->second.empty())
        return nullptr;

    auto read_column_names = plan.getCurrentHeader()->getNameSet();
    ColumnsStatistics statistics_to_build;

    for (const auto & [column_name, column_stats] : it->second)
    {
        if (read_column_names.contains(column_name))
            statistics_to_build.emplace(column_name, column_stats->cloneEmpty());
    }

    if (statistics_to_build.empty())
        return nullptr;

    auto transform = std::make_shared<BuildStatisticsTransform>(
        plan.getCurrentHeader(),
        std::move(statistics_to_build));

    auto build_statistics_step = std::make_unique<BuildStatisticsStep>(plan.getCurrentHeader(), transform);
    plan.addStep(std::move(build_statistics_step));
    return transform;
}

void MergeTask::mergeBuiltStatistics(BuildStatisticsTransformMap && build_statistics_transforms, const GlobalRuntimeContextPtr & global_ctx)
{
    for (const auto & [name, transform] : build_statistics_transforms)
    {
        const auto & built_statistics = transform->getStatistics();
        global_ctx->gathered_data.statistics.merge(built_statistics);
    }
}

void MergeTask::ExecuteAndFinalizeHorizontalPart::createMergedStream() const
{
    /** Read from all parts, merge and write into a new one.
      * In passing, we calculate expression for sorting.
      */

    global_ctx->watch_prev_elapsed = 0;

    /// We count total amount of bytes in parts
    /// and use direct_io + aio if there is more than min_merge_bytes_to_use_direct_io
    ctx->read_with_direct_io = false;
    const auto & merge_tree_settings = global_ctx->data_settings;
    if ((*merge_tree_settings)[MergeTreeSetting::min_merge_bytes_to_use_direct_io] != 0)
    {
        size_t total_size = 0;
        for (const auto & part : global_ctx->future_part->parts)
        {
            total_size += part->getBytesOnDisk();
            if (total_size >= (*merge_tree_settings)[MergeTreeSetting::min_merge_bytes_to_use_direct_io])
            {
                LOG_DEBUG(ctx->log, "Will merge parts reading files in O_DIRECT");
                ctx->read_with_direct_io = true;

                break;
            }
        }
    }

    /// Using unique_ptr, because MergeStageProgress has no default constructor
    global_ctx->horizontal_stage_progress = std::make_unique<MergeStageProgress>(
        ctx->column_sizes ? ctx->column_sizes->keyColumnsWeight() : 1.0);

    global_ctx->rebuild_text_indexes = needRebuildTextIndexes(*global_ctx);

    /// The merge may reconcile a `Nested` default with the shared offsets of a source part, and
    /// recompute the stored `MATERIALIZED` columns that read it. The segments of a text index over
    /// such a column were built from the values before the reconciliation, so the index is built
    /// from the values written to the merged part instead of merging those segments.
    if (!global_ctx->rebuild_text_indexes && (*global_ctx->data_settings)[MergeTreeSetting::share_nested_offsets])
    {
        NameSet reconciled_in_some_part;
        bool reconciled_columns_collected = false;

        for (const auto & index : global_ctx->metadata_snapshot->getSecondaryIndices())
        {
            if (index.type != "text")
                continue;

            if (!reconciled_columns_collected)
            {
                reconciled_in_some_part = getNestedColumnsReconciledInSomePart(global_ctx->storage_columns, global_ctx->future_part->parts);
                reconciled_columns_collected = true;
            }

            if (mayReadReconciledNestedDefault(
                    index.expression->getRequiredColumns(), reconciled_in_some_part,
                    global_ctx->metadata_snapshot->getColumns(), global_ctx->storage_columns.getNameSet()))
            {
                LOG_DEBUG(
                    ctx->log,
                    "Text indexes will be rebuilt because index {} reads a `Nested` column the merge may reconcile with the shared offsets",
                    index.name);
                global_ctx->rebuild_text_indexes = true;
                break;
            }
        }
    }

    /// In a merge that may drop rows the mapping must record the dropped rows as well,
    /// which additionally requires reading the original `_part_offset` of every surviving row.
    auto make_merged_part_offsets = [&]() -> MergedPartOffsetsPtr
    {
        if (global_ctx->rows_reduction != RowsReduction::None)
        {
            chassert(global_ctx->rows_reduction == RowsReduction::OnlyDrops);
            std::vector<UInt64> source_part_rows;
            source_part_rows.reserve(global_ctx->future_part->parts.size());
            for (const auto & part : global_ctx->future_part->parts)
                source_part_rows.push_back(part->rows_count);
            return std::make_shared<MergedPartOffsetsWithDrops>(std::move(source_part_rows));
        }
        return std::make_shared<MergedPartOffsets>(global_ctx->future_part->parts.size());
    };

    Names merging_column_names = global_ctx->merging_columns.getNames();
    merging_column_names.append_range(global_ctx->merging_subcolumns);

    /// Text indexes built for source parts need their inputs before TTL restores expired columns.
    /// Read these inputs without adding them to merging_columns or storage_columns: the reader supplies
    /// defaults for missing columns, while the writer keeps the original physical column selection.
    /// When rows may be removed, indexes are never built for source parts: they are either merged from
    /// the index files of all source parts or built after TTL, and then already receive the restored columns.
    if (global_ctx->rows_reduction == RowsReduction::None && !global_ctx->text_indexes_to_merge.empty())
    {
        auto read_columns = global_ctx->merging_columns.getNameSet();
        const auto storage_columns = global_ctx->metadata_snapshot->getColumns().getAllPhysical().getNameSet();
        const auto virtual_columns = global_ctx->virtual_columns.getNameSet();
        for (const auto & index : global_ctx->text_indexes_to_merge)
        {
            for (const auto & column : index.expression->getRequiredColumns())
            {
                auto column_name = getColumnNameInStorage(column, storage_columns, virtual_columns, global_ctx->metadata_snapshot->getColumns());
                if (global_ctx->new_data_part->expired_columns.contains(column_name) && read_columns.insert(column_name).second)
                    merging_column_names.push_back(std::move(column_name));
            }
        }
    }

    for (const auto * projection : global_ctx->projections_to_merge)
    {
        /// If projection needs part offset mapping, add _part_index column to build this mapping.
        /// Without a sorting key the merge concatenates the source parts, so nothing is recorded:
        /// `_parent_part_offset` is shifted by the starting offset of the part (see MergeTreeSequentialSource).
        /// Such projections are merged only if the merge cannot drop rows, see prepareProjectionsToMergeAndRebuild.
        if (projection->with_parent_part_offset)
        {
            chassert(global_ctx->merged_part_offsets == nullptr);
            if (global_ctx->metadata_snapshot->hasSortingKey())
            {
                chassert(std::find(merging_column_names.begin(), merging_column_names.end(), "_part_index") == merging_column_names.end());
                global_ctx->merged_part_offsets = make_merged_part_offsets();
                merging_column_names.push_back("_part_index");
            }
            else
            {
                chassert(global_ctx->rows_reduction == RowsReduction::None);
                global_ctx->merged_part_offsets = std::make_shared<ConcatenatedPartOffsets>();
            }
            break;
        }
    }

    /// A unique-key merge maps the rows killed after its snapshot onto the merged part through it.
    /// Its reader drops the rows dead at the snapshot, so every row it reads survives the merge.
    if (global_ctx->is_unique_key_merge)
    {
        chassert(global_ctx->merged_part_offsets == nullptr);
        chassert(std::find(merging_column_names.begin(), merging_column_names.end(), "_part_index") == merging_column_names.end());
        global_ctx->merged_part_offsets = std::make_shared<MergedPartOffsets>(global_ctx->future_part->parts.size());
        merging_column_names.push_back("_part_index");
    }

    /// Text indexes need the recorded mapping, which also serves projections of a merge without a sorting key.
    if (!global_ctx->rebuild_text_indexes
        && !global_ctx->text_indexes_to_merge.empty()
        && (!global_ctx->merged_part_offsets || isConcatenatedPartOffsets(global_ctx->merged_part_offsets)))
    {
        global_ctx->merged_part_offsets = make_merged_part_offsets();
        merging_column_names.push_back("_part_index");
    }

    if (isMergedPartOffsetsWithDrops(global_ctx->merged_part_offsets))
        merging_column_names.push_back("_part_offset");

    const bool allow_remote_fs_prefetch = canPrefetchInMergeOrMutation(*global_ctx->data, global_ctx->future_part->parts, merging_column_names, global_ctx->context);

    /// Read from all parts
    QueryPlanPtrs plans;
    size_t part_starting_offset = 0;
    for (size_t i = 0; i < global_ctx->future_part->parts.size(); ++i)
    {
        auto plan_for_part = std::make_unique<QueryPlan>();
        const auto & part = global_ctx->future_part->parts[i];

        if (part->getMarksCount() == 0)
            LOG_TRACE(ctx->log, "Part {} is empty", part->name);

        RangesInDataPart part_ranges(part, nullptr, i, part_starting_offset);
        if (global_ctx->is_unique_key_merge)
        {
            part_ranges.delete_bitmap = global_ctx->delete_bitmap_snapshot->bitmapAt(part->info);
            /// The reader drops these rows, so the merging algorithm writes no row source for them.
            *global_ctx->input_rows_filtered += part_ranges.delete_bitmap->cardinality();
        }

        createReadFromPartStep(
            MergeTreeSequentialSourceType::Merge,
            *plan_for_part,
            *global_ctx->data,
            global_ctx->storage_snapshot,
            std::move(part_ranges),
            global_ctx->alter_conversions[i],
            global_ctx->merged_part_offsets,
            merging_column_names,
            global_ctx->input_rows_filtered,
            /*apply_deleted_mask=*/ true,
            /*filter=*/ std::nullopt,
            ctx->read_with_direct_io,
            allow_remote_fs_prefetch,
            global_ctx->context,
            ctx->log);

        if ((*merge_tree_settings)[MergeTreeSetting::share_nested_offsets]
            && storesNestedMemberAsNonArray(part, *global_ctx->alter_conversions[i], global_ctx->storage_columns))
            plan_for_part->addStep(std::make_unique<ValidateNestedArraySizesStep>(plan_for_part->getCurrentHeader()));

        /// Add steps for building missed text indexes and statistics for single parts.
        /// Otherwise they are rebuilt for the resulting part in the end of the pipeline.
        if (!global_ctx->rebuild_text_indexes)
            addBuildTextIndexesStep(*plan_for_part, *part, global_ctx);

        if (global_ctx->rows_reduction == RowsReduction::None)
        {
            if (auto transform = addBuildStatisticsStep(*plan_for_part, *part, global_ctx))
                ctx->build_statistics_transforms.emplace(part->name, std::move(transform));
        }

        plans.emplace_back(std::move(plan_for_part));
        part_starting_offset += global_ctx->future_part->parts[i]->rows_count;
    }

    QueryPlan merge_parts_query_plan;

    /// Union of all parts streams
    {
        SharedHeaders input_headers;
        input_headers.reserve(plans.size());
        for (auto & plan : plans)
            input_headers.emplace_back(plan->getCurrentHeader());

        auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
        merge_parts_query_plan.unitePlans(std::move(union_step), std::move(plans));
    }

    if (global_ctx->metadata_snapshot->hasSortingKey())
    {
        /// Calculate sorting key expressions so that they are available for merge sorting.
        const auto & sorting_key_expression = global_ctx->metadata_snapshot->getSortingKey().expression;
        auto sorting_key_expression_dag = sorting_key_expression->getActionsDAG().clone();
        auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(
            *merge_parts_query_plan.getCurrentHeader(), sorting_key_expression_dag.getRequiredColumnsNames(), global_ctx->data->getContext(),
            &global_ctx->metadata_snapshot->getColumns());
        auto calculate_sorting_key_expression_step = std::make_unique<ExpressionStep>(
            merge_parts_query_plan.getCurrentHeader(),
            ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(sorting_key_expression_dag)));
        merge_parts_query_plan.addStep(std::move(calculate_sorting_key_expression_step));
    }

    SortDescription sort_description;
    /// Merge
    {
        Names sort_columns = global_ctx->metadata_snapshot->getSortingKeyColumns();
        std::vector<bool> reverse_flags = global_ctx->metadata_snapshot->getSortingKeyReverseFlags();
        sort_description.compile_sort_description = global_ctx->data->getContext()->getSettingsRef()[Setting::compile_sort_description];
        sort_description.min_count_to_compile_sort_description = global_ctx->data->getContext()->getSettingsRef()[Setting::min_count_to_compile_sort_description];

        size_t sort_columns_size = sort_columns.size();
        sort_description.reserve(sort_columns_size);

        auto partition_and_sorting_required_columns = global_ctx->metadata_snapshot->getPartitionKey().expression->getRequiredColumns();
        partition_and_sorting_required_columns.append_range(global_ctx->metadata_snapshot->getSortingKey().expression->getRequiredColumns());

        for (size_t i = 0; i < sort_columns_size; ++i)
        {
            if (!reverse_flags.empty() && reverse_flags[i])
                sort_description.emplace_back(sort_columns[i], -1, 1);
            else
                sort_description.emplace_back(sort_columns[i], 1, 1);
        }

        const bool is_vertical_merge = (global_ctx->chosen_merge_algorithm == MergeAlgorithm::Vertical);

        if (global_ctx->cleanup && !(*merge_tree_settings)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");

        bool cleanup = global_ctx->cleanup && global_ctx->future_part->final;

        std::optional<size_t> max_dynamic_subcolumns = std::nullopt;
        if (global_ctx->future_part->part_format.part_type == MergeTreeDataPartType::Wide)
            max_dynamic_subcolumns = (*merge_tree_settings)[MergeTreeSetting::merge_max_dynamic_subcolumns_in_wide_part].valueOrNullopt();
        else if (global_ctx->future_part->part_format.part_type == MergeTreeDataPartType::Compact)
            max_dynamic_subcolumns = (*merge_tree_settings)[MergeTreeSetting::merge_max_dynamic_subcolumns_in_compact_part].valueOrNullopt();

        const auto sorting_queue_strategy = (*merge_tree_settings)[MergeTreeSetting::merge_use_batch_sorting_queue]
            ? SortingQueueStrategy::Batch
            : SortingQueueStrategy::Default;

        auto merge_step = std::make_unique<MergePartsStep>(
            merge_parts_query_plan.getCurrentHeader(),
            bindSortDescription(sort_description, *merge_parts_query_plan.getCurrentHeader()),
            partition_and_sorting_required_columns,
            global_ctx->merging_params,
            (is_vertical_merge ? RowsSourcesTemporaryFile::FILE_ID : ""), /// rows_sources' temporary file is used only for vertical merge
            (*merge_tree_settings)[MergeTreeSetting::merge_max_block_size],
            (*merge_tree_settings)[MergeTreeSetting::merge_max_block_size_bytes],
            max_dynamic_subcolumns,
            is_vertical_merge,
            sorting_queue_strategy,
            cleanup,
            global_ctx->time_of_merge);

        merge_step->setStepDescription("Merge sorted parts");
        merge_parts_query_plan.addStep(std::move(merge_step));
    }

    if (global_ctx->deduplicate)
    {
        const auto & virtuals = global_ctx->metadata_snapshot->virtuals;

        /// We don't want to deduplicate by virtual persistent column.
        /// If deduplicate_by_columns is empty, add all columns except virtuals.
        if (global_ctx->deduplicate_by_columns.empty())
        {
            for (const auto & column : global_ctx->merging_columns)
            {
                if (virtuals.tryGet(column.name, VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader))
                    continue;

                global_ctx->deduplicate_by_columns.emplace_back(column.name);
            }
        }

        auto deduplication_step = std::make_unique<DistinctStep>(
            merge_parts_query_plan.getCurrentHeader(),
            DistinctStep::Settings{}, 0 /*limit_hint*/,
            global_ctx->deduplicate_by_columns,
            false /*pre_distinct*/);

        deduplication_step->setStepDescription("Deduplication step");
        deduplication_step->applyOrder(sort_description); // Distinct-in-order.
        merge_parts_query_plan.addStep(std::move(deduplication_step));
    }

    /// Without `need_remove_expired_values` the TTL step runs no TTL algorithm and only fills the expired columns.
    if (ctx->need_remove_expired_values || !global_ctx->merging_columns_expired_by_ttl.empty())
    {
        auto ttl_step = std::make_unique<TTLStep>(
            merge_parts_query_plan.getCurrentHeader(),
            global_ctx->context,
            *global_ctx->data,
            global_ctx->metadata_snapshot,
            global_ctx->new_data_part,
            global_ctx->merging_columns_expired_by_ttl,
            global_ctx->time_of_merge,
            ctx->need_remove_expired_values,
            ctx->force_ttl,
            ctx->ttl_skip_flags);

        ttl_step->setStepDescription("TTL step");
        merge_parts_query_plan.addStep(std::move(ttl_step));
    }

    /// Secondary indices expressions
    if (!global_ctx->merging_skip_indexes.empty())
        addSkipIndexesExpressionSteps(merge_parts_query_plan, global_ctx->merging_skip_indexes, global_ctx);

    if (global_ctx->rebuild_text_indexes)
        addBuildTextIndexesStep(merge_parts_query_plan, *global_ctx->new_data_part, global_ctx);

    /// If merge may reduce rows, rebuild statistics for the resulting part.
    if (global_ctx->rows_reduction != RowsReduction::None)
    {
        if (auto transform = addBuildStatisticsStep(merge_parts_query_plan, *global_ctx->new_data_part, global_ctx))
            ctx->build_statistics_transforms.emplace(global_ctx->new_data_part->name, std::move(transform));
    }

    {
        QueryPlanOptimizationSettings optimization_settings(global_ctx->context);
        auto pipeline_settings = BuildQueryPipelineSettings(global_ctx->context);
        pipeline_settings.temporary_file_lookup = ctx->merged_rows_sources ? ctx->merged_rows_sources : ctx->rows_sources_temporary_file;
        auto builder = merge_parts_query_plan.buildQueryPipeline(optimization_settings, pipeline_settings);

        global_ctx->merged_pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    }

    /// Dereference unique_ptr and pass horizontal_stage_progress by reference
    global_ctx->merged_pipeline.setProgressCallback(MergeProgressCallback(
        global_ctx->merge_list_element_ptr,
        global_ctx->watch_prev_elapsed,
        *global_ctx->horizontal_stage_progress,
        [&my_ctx = *global_ctx]() { my_ctx.checkOperationIsNotCanceled(); }));

    /// Is calculated inside MergeProgressCallback.
    global_ctx->merged_pipeline.disableProfileEventUpdate();
    global_ctx->merging_executor = std::make_unique<PullingPipelineExecutor>(global_ctx->merged_pipeline);
}


bool MergeTask::ExecuteAndFinalizeHorizontalPart::canCheckpointVerticalMerge() const
{
    /// Every attempt must build the same part from the source parts alone. Partially built indexes and projections
    /// cannot be resumed, patch parts need the offsets mapping of the horizontal stage, a merge of a single part
    /// may skip writing `rows_sources`, and non-adaptive marks round the row count up until the part is finalized.
    /// A `CLEANUP` merge keeps other rows than an ordinary merge with the same checkpoint identity.
    return global_ctx->future_part->part_format.storage_type != MergeTreeDataPartStorageType::Packed
        && !(global_ctx->cleanup && global_ctx->future_part->final)
        && global_ctx->new_data_part->index_granularity_info.mark_type.adaptive
        && global_ctx->future_part->patch_parts.empty()
        && !global_ctx->parent_part && !global_ctx->txn && global_ctx->suffix.empty()
        && global_ctx->future_part->merge_type == MergeType::Regular
        && global_ctx->future_part->parts.size() > 1
        && !global_ctx->metadata_snapshot->hasAnyTTL()
        && global_ctx->metadata_snapshot->getProjections().empty()
        && global_ctx->metadata_snapshot->getSecondaryIndices().empty();
}

bool MergeTask::ExecuteAndFinalizeHorizontalPart::recordsTTLSkipFlags() const
{
    /// `rows_sources` marks every row the merging algorithm emits as kept, so the gather stage has to learn which ones
    /// `TTLTransform` drops after the merge. `TTLAggregationAlgorithm` rebuilds the block without the row positions,
    /// so a table with a `GROUP BY` TTL records no skip flags. Without `need_remove_expired_values`, `TTLTransform` runs
    /// no TTL algorithm and drops no row.
    return global_ctx->chosen_merge_algorithm == MergeAlgorithm::Vertical
        && ctx->need_remove_expired_values
        && !global_ctx->metadata_snapshot->hasAnyGroupByTTL();
}

MergeTask::ExecuteAndFinalizeHorizontalPart::SavedCheckpointLoadResult MergeTask::ExecuteAndFinalizeHorizontalPart::readSavedCheckpoint() const
{
    try
    {
        auto state = MergeCheckpoint::readState(global_ctx->new_data_part->getDataPartStorage());

        if (auto match = state.identity.match(global_ctx->checkpoint_identity); !match)
            throw Exception(
                ErrorCodes::ABORTED, "Merge checkpoint of {} does not match the merge: {} differs", global_ctx->future_part->name, match.error());

        if (state.completed_columns > state.identity.gathering_columns.size())
            throw Exception(
                ErrorCodes::CORRUPTED_DATA, "Checkpoint of {} has more completed columns than the merge", state.identity.result_part);

        state.checkFiles(global_ctx->new_data_part->getDataPartStorage());

        MergedBlockOutputStream::FinishedColumns finished_columns{
            .serialization_infos = state.serialization_infos.clone(),
            .checksums = state.checksums,
            .columns_substreams = state.columns_substreams,
            .index_granularity = state.granularity,
        };

        ProfileEvents::increment(ProfileEvents::MergeCheckpointsResumed);
        LOG_INFO(ctx->log, "Resuming vertical merge {} after {} gathered columns", state.identity.result_part, state.completed_columns);
        return SavedCheckpointLoadResult{
            std::move(state),
            std::move(finished_columns),
        };
    }
    catch (...)
    {
        global_ctx->checkpoint->discard(getCurrentExceptionMessage(/*with_stacktrace=*/false));
        /// The part is opened in the removed checkpoint directory.
        throw Exception(ErrorCodes::ABORTED, "Discarded the merge checkpoint of {}, the merge starts again", global_ctx->future_part->name);
    }
}

MergeCheckpointIdentity MergeTask::makeMergeCheckpointIdentity(const GlobalRuntimeContext & global_ctx)
{
    MergeCheckpointIdentity identity;
    identity.result_part = global_ctx.future_part->name;
    for (const auto & part : global_ctx.future_part->parts)
    {
        identity.source_parts.push_back(part->name);
        identity.source_checksums.push_back(part->checksums.getTotalChecksumHex());
    }
    identity.metadata_version = global_ctx.metadata_snapshot->getMetadataVersion();
    identity.codec = global_ctx.compression_codec->getFullCodecDescription()->formatWithSecretsOneLine();
    identity.marks_extension = global_ctx.new_data_part->getMarksFileExtension();
    identity.storage_type = global_ctx.future_part->part_format.storage_type;
    SipHash serialization_settings;
    global_ctx.new_data_part->getSerializationInfos().getSettings().updateHash(serialization_settings);
    identity.serialization_settings = serialization_settings.get64();
    identity.algorithm = global_ctx.chosen_merge_algorithm;
    identity.merging_columns = global_ctx.merging_columns;
    identity.gathering_columns = global_ctx.gathering_columns;
    identity.minmax_columns = global_ctx.minmax_idx_columns;
    for (const auto & [column_name, _] : global_ctx.gathered_data.statistics)
        identity.statistics.push_back(column_name);
    identity.vertical_lightweight_delete = isVerticalLightweightDelete(global_ctx);
    return identity;
}

MergeAlgorithm MergeTask::ExecuteAndFinalizeHorizontalPart::chooseMergeAlgorithm() const
{
    const size_t total_rows_count = global_ctx->merge_list_element_ptr->total_rows_count;
    const size_t total_size_bytes_uncompressed = global_ctx->merge_list_element_ptr->total_size_bytes_uncompressed;
    const auto & merge_tree_settings = global_ctx->data_settings;

    if (global_ctx->deduplicate)
        return MergeAlgorithm::Horizontal;

    /// This is a merge of projection parts with filtering out rows of dropped parent rows.
    /// The filter must be applied to whole rows exactly once, which the vertical algorithm
    /// cannot guarantee because its gather stage re-reads every column independently.
    if (global_ctx->parent_part != nullptr
        && isMergedPartOffsetsWithDrops(global_ctx->merged_part_offsets))
        return MergeAlgorithm::Horizontal;

    if ((*merge_tree_settings)[MergeTreeSetting::enable_vertical_merge_algorithm] == 0)
        return MergeAlgorithm::Horizontal;
    if (ctx->need_remove_expired_values)
    {
        /// `TTLTransform` stops reading after the first block when the rows TTL has expired for the whole part,
        /// while a vertical merge reads every key row to write `rows_sources`.
        if (global_ctx->future_part->merge_type == MergeType::TTLDrop && global_ctx->metadata_snapshot->hasRowsTTL())
            return MergeAlgorithm::Horizontal;
        if (!canVerticalTTLDelete(*global_ctx))
            return MergeAlgorithm::Horizontal;
    }
    if (global_ctx->future_part->part_format.part_type != MergeTreeDataPartType::Wide)
        return MergeAlgorithm::Horizontal;

    if (!(*merge_tree_settings)[MergeTreeSetting::allow_vertical_merges_from_compact_to_wide_parts])
    {
        for (const auto & part : global_ctx->future_part->parts)
        {
            if (!isWidePart(part))
                return MergeAlgorithm::Horizontal;
        }
    }

    bool is_supported_storage =
        global_ctx->merging_params.mode == MergeTreeData::MergingParams::Ordinary ||
        global_ctx->merging_params.mode == MergeTreeData::MergingParams::Collapsing ||
        global_ctx->merging_params.mode == MergeTreeData::MergingParams::Replacing ||
        global_ctx->merging_params.mode == MergeTreeData::MergingParams::VersionedCollapsing;

    bool enough_ordinary_cols = global_ctx->gathering_columns.size() >= (*merge_tree_settings)[MergeTreeSetting::vertical_merge_algorithm_min_columns_to_activate];

    bool enough_total_rows = total_rows_count >= (*merge_tree_settings)[MergeTreeSetting::vertical_merge_algorithm_min_rows_to_activate];

    bool enough_total_bytes = total_size_bytes_uncompressed >= (*merge_tree_settings)[MergeTreeSetting::vertical_merge_algorithm_min_bytes_to_activate];

    bool no_parts_overflow = global_ctx->future_part->parts.size() <= RowSourcePart::MAX_PARTS;

    if ((*merge_tree_settings)[MergeTreeSetting::share_nested_offsets])
    {
        /// The array sizes of a Nested member converted on read are checked against the other members in one block.
        for (size_t i = 0; i < global_ctx->future_part->parts.size(); ++i)
        {
            if (storesNestedMemberAsNonArray(global_ctx->future_part->parts[i], *global_ctx->alter_conversions[i], global_ctx->storage_columns))
                return MergeAlgorithm::Horizontal;
        }
    }

    auto merge_alg = (is_supported_storage && enough_total_rows && enough_total_bytes && enough_ordinary_cols && no_parts_overflow) ?
                        MergeAlgorithm::Vertical : MergeAlgorithm::Horizontal;

    return merge_alg;
}

}
