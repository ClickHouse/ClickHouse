#include <Storages/MergeTree/Streaming/ReadRound/Plan/buildReadRoundPipeline.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/AlignStreams.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/StampPartitionCursors.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/StampProcessingTime.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

#include <Parsers/IAST.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/Streaming/Utils.h>

#include <IO/WriteBufferFromString.h>

#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/printPipeline.h>

#include <Processors/QueryPlan/Streaming/CalculateWatermarksStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Streaming/Markers.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>

#include <Core/Block.h>
#include <Core/SortDescription.h>
#include <Core/Streaming/StreamColumns.h>
#include <Core/Streaming/Time/Clock.h>

#include <algorithm>
#include <memory>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace
{

/// Commit-order key + everything the watermark needs.
Names metadataStreamColumns(const StreamSettings & stream_settings, const StorageMetadataPtr & metadata, const ContextPtr & context)
{
    Names columns{PartitionIdColumn::name, BlockNumberColumn::name, BlockOffsetColumn::name};

    if (!std::ranges::contains(columns, stream_settings.time->event_time_column))
        columns.push_back(stream_settings.time->event_time_column);

    const auto source_columns = collectWatermarkSourceColumns(stream_settings.time->watermark_expression, metadata->getColumns().getAllPhysical(), context);
    for (const auto & source_column : source_columns)
        if (!std::ranges::contains(columns, source_column))
            columns.push_back(source_column);

    return columns;
}

/// Read the partition in commit order.
QueryPlanPtr buildPartitionCommitOrderReadPlan(
    const ReadRoundContext & reading_context,
    const ReadState & state,
    const String & partition_id,
    const Int64 & end_block_number,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & columns)
{
    const auto & stream_settings = reading_context.stream_settings;
    const auto & context = reading_context.context;

    auto plan = MergeTreeDataSelectExecutor(reading_context.storage).read(
        columns,
        storage_snapshot,
        reading_context.query_info,
        context,
        reading_context.max_block_size,
        reading_context.requested_num_streams,
        /*max_block_numbers_to_read=*/nullptr,
        /*enable_parallel_reading=*/false);

    if (!plan || !plan->getRootNode())
        return nullptr;

    /// Add cursor filter to read only the safe round slice.
    auto cursor_filter = buildPartitionFilter(partition_id, state.getPartitionCursor(partition_id), end_block_number, *plan->getCurrentHeader(), context);
    plan->addStep(std::make_unique<FilterStep>(
        plan->getCurrentHeader(),
        std::move(cursor_filter.actions),
        cursor_filter.column_name,
        cursor_filter.do_remove_column));

    /// Commit-order sort (_block_number, _block_offset); skipped for unordered streams (ordering holds only between rounds).
    if (!stream_settings.unordered)
    {
        SortDescription sort_desc;
        sort_desc.emplace_back(BlockNumberColumn::name, 1);
        sort_desc.emplace_back(BlockOffsetColumn::name, 1);
        SortingStep::Settings sort_settings(context->getSettingsRef());
        plan->addStep(std::make_unique<SortingStep>(
            plan->getCurrentHeader(),
            std::move(sort_desc),
            /*limit=*/ 0,
            sort_settings,
            /*is_sorting_for_merge_join=*/false));
    }

    return plan;
}

ActionsDAG makeOutputActions(const Block & header, const Block & output_header, const StreamSettings & stream_settings, const ContextPtr & context)
{
    ActionsDAG actions(header.getColumnsWithTypeAndName());

    if (isEventTimeStream(stream_settings))
    {
        const auto & time_attribute = actions.findInOutputs(stream_settings.time->event_time_column);
        actions.getOutputs().push_back(&actions.addAlias(time_attribute, getStreamColumnName(StreamColumn::TimeAttribute)));
    }

    auto convert = ActionsDAG::makeConvertingActions(
        actions.getResultColumns(),
        output_header.getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    return ActionsDAG::merge(std::move(actions), std::move(convert));
}

Pipe buildPartitionReadingPipeline(
    const ReadRoundContext & reading_context,
    const ReadState & state,
    const String & partition_id,
    const Int64 & end_block_number,
    const StorageSnapshotPtr & storage_snapshot,
    const QueryPlanOptimizationSettings & opt_settings,
    QueryPlanResourceHolder & resources)
{
    const auto & stream_settings = reading_context.stream_settings;
    const auto & context = reading_context.context;
    const auto & output_header = reading_context.output_header;

    auto plan = buildPartitionCommitOrderReadPlan(reading_context, state, partition_id, end_block_number, storage_snapshot, reading_context.columns_to_read);
    if (!plan)
        return {};

    for (const auto & filter : reading_context.row_level_filter_steps)
        plan->addStep(std::make_unique<FilterStep>(plan->getCurrentHeader(), filter.actions.clone(), filter.column_name, filter.do_remove_column));

    if (const auto & filter = reading_context.prewhere_filter)
        plan->addStep(std::make_unique<FilterStep>(plan->getCurrentHeader(), filter->actions.clone(), filter->column_name, filter->do_remove_column));

    plan->addStep(std::make_unique<StampPartitionCursorsStep>(plan->getCurrentHeader(), partition_id, stream_settings.unordered));

    if (isProcessingTimeStream(stream_settings))
    {
        const auto & time_attribute_type = output_header->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type;
        const auto initial_watermark = std::max(state.getPartitionWatermark(partition_id), state.getGlobalWatermark());
        plan->addStep(std::make_unique<StampProcessingTimeStep>(plan->getCurrentHeader(), partition_id, time_attribute_type, initial_watermark));
    }
    else if (isEventTimeStream(stream_settings))
    {
        /// The watermarks are computed on the unfiltered metadata stream and aligned with data stream.
        const auto metadata_columns = metadataStreamColumns(stream_settings, storage_snapshot->metadata, context);
        auto metadata_plan = buildPartitionCommitOrderReadPlan(reading_context, state, partition_id, end_block_number, storage_snapshot, metadata_columns);
        metadata_plan->addStep(std::make_unique<StampPartitionCursorsStep>(metadata_plan->getCurrentHeader(), partition_id, stream_settings.unordered));
        metadata_plan->addStep(std::make_unique<CalculateWatermarksStep>(metadata_plan->getCurrentHeader(), stream_settings.time, state.getPartitionWatermark(partition_id), context));

        auto align_step = std::make_unique<AlignStreamsStep>(metadata_plan->getCurrentHeader(), plan->getCurrentHeader(), partition_id, state.getPartitionWatermark(partition_id));

        QueryPlanPtrs plans;
        plans.push_back(std::move(metadata_plan));
        plans.push_back(std::move(plan));

        plan = std::make_unique<QueryPlan>();
        plan->unitePlans(std::move(align_step), std::move(plans));
    }

    /// Add projection to required header.
    auto output_actions = makeOutputActions(*plan->getCurrentHeader(), *output_header, stream_settings, context);
    plan->addStep(std::make_unique<ExpressionStep>(plan->getCurrentHeader(), std::move(output_actions)));

    auto builder = plan->buildQueryPipeline(opt_settings, BuildQueryPipelineSettings(context));
    return QueryPipelineBuilder::getPipe(std::move(*builder), resources);
}

Pipe makePlaceholderPipe(const SharedHeader & output_header, const Field & watermark, bool is_idle)
{
    Chunks markers;

    if (!watermark.isNull())
        markers.push_back(WatermarkMarker::create(*output_header, watermark));

    if (is_idle)
        markers.push_back(IdleMarker::create(*output_header));

    return Pipe(std::make_shared<SourceFromChunks>(output_header, std::move(markers)));
}

}

std::optional<ReadRoundPipeline> buildReadRoundPipeline(
    const ReadRoundContext & reading_context,
    const ReadState & state,
    const ClassifiedPartitions & partitions,
    const std::map<String, Int64> & end_block_numbers)
{
    const auto & stream_settings = reading_context.stream_settings;
    const auto & context = reading_context.context;
    const auto & output_header = reading_context.output_header;

    ReadRoundPipeline result;
    Pipes pipes;

    if (!partitions.pending_partitions.empty())
    {
        const auto storage_metadata = reading_context.storage.getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/true);
        const auto storage_snapshot = reading_context.storage.getStorageSnapshot(storage_metadata, context);
        QueryPlanOptimizationSettings opt_settings(context);

        /// Each of these filters must see only the rows that passed the ones before it. Merging the filter steps, or
        /// reading a projection instead of them, would apply the filters as one condition.
        if (reading_context.row_level_filter_steps.size() + reading_context.prewhere_filter.has_value() > 1)
        {
            opt_settings.merge_filters = false;
            opt_settings.optimize_projection = false;
        }

        for (const auto & partition_id : partitions.pending_partitions)
        {
            auto pipe = buildPartitionReadingPipeline(
                reading_context,
                state,
                partition_id,
                end_block_numbers.at(partition_id),
                storage_snapshot,
                opt_settings,
                result.resources);

            if (!pipe.empty())
                pipes.emplace_back(std::move(pipe));
        }
    }

    if (isProcessingTimeStream(stream_settings))
    {
        /// A round with nothing to read sends the clock, so a source is never idle, also one with no partitions.
        if (partitions.pending_partitions.empty())
        {
            const auto now = getProcessingTime(*output_header->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type);
            pipes.emplace_back(makePlaceholderPipe(output_header, now, /*is_idle=*/false));
        }
    }
    else if (isEventTimeStream(stream_settings))
    {
        /// Caught-up partitions have nothing to read but are active, so they hold the watermark of the source.
        for (const auto & partition_id : partitions.caught_up_partitions)
            pipes.emplace_back(makePlaceholderPipe(output_header, state.getPartitionWatermark(partition_id), /*is_idle=*/false));

        /// Idle partitions are left out of the watermark.
        for (const auto & partition_id : partitions.idle_partitions)
            pipes.emplace_back(makePlaceholderPipe(output_header, state.getPartitionWatermark(partition_id), /*is_idle=*/true));

        /// A source with no partitions is idle, so it does not hold the sources that have some.
        const bool is_global_idle = partitions.pending_partitions.empty() && partitions.caught_up_partitions.empty() && partitions.idle_partitions.empty();
        if (is_global_idle)
            pipes.emplace_back(makePlaceholderPipe(output_header, Field{}, /*is_idle=*/true));
    }

    if (pipes.empty())
        return std::nullopt;

    result.pipe = Pipe::unitePipes(std::move(pipes));

    if (stream_settings.time)
        result.pipe.addTransform(std::make_shared<CalibrateWatermarksProcessor>(result.pipe.getSharedHeader(), result.pipe.numOutputPorts(), /*num_outputs=*/1, state.getGlobalWatermark(), state.isSourceIdle(), /*ended_input_is_idle_=*/false));
    else
        result.pipe.addTransform(std::make_shared<ResizeProcessor>(result.pipe.getSharedHeader(), result.pipe.numOutputPorts(), /*num_outputs=*/1));

    return result;
}

}
