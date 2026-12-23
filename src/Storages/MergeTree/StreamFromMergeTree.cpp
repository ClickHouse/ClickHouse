#include <Storages/MergeTree/StreamFromMergeTree.h>

#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/MergeTreeBoundedStream.h>
#include <Storages/MergeTree/Streaming/MergeTreeUnboundedStream.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/StreamFromMergeTreeSnapshot.h>
#include <Storages/StorageSnapshot.h>

#include <Processors/Streaming/Watermarks/AssignTimeAttributeTransform.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Interpreters/Context.h>

#include <Core/Settings.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotParticipant.h>
#include <Core/Streaming/Settings.h>

#include <Common/assert_cast.h>
#include <Common/Exception.h>
#include <Common/getNumberOfCPUCoresToUse.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_streams_for_merge_tree_reading;
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

bool hasTimeAttribute(const SelectQueryInfo & query_info)
{
    return query_info.table_expression_modifiers->getStreamSettings()->watermark != nullptr;
}

bool isBoundedRead(const SelectQueryInfo & query_info)
{
    return !query_info.table_expression_modifiers->getStreamSettings()->subscribe_for_updates;
}

const String & getTimeAttributeColumn(const SelectQueryInfo & query_info)
{
    return query_info.table_expression_modifiers->getStreamSettings()->watermark->time_attribute_column;
}

Block makeSourceHeader(const StorageSnapshotPtr & storage_snapshot, const Names & column_names, const SelectQueryInfo & query_info)
{
    auto header = SourceStepWithFilter::applyPrewhereActions(
        storage_snapshot->getSampleBlockForColumns(column_names),
        query_info.row_level_filter,
        query_info.prewhere_info);

    if (hasTimeAttribute(query_info) && !header.has(getTimeAttributeColumn(query_info)))
    {
        const auto type = storage_snapshot->getColumn(GetColumnsOptions::AllPhysical, getTimeAttributeColumn(query_info)).type;
        header.insert({type->createColumn(), type, getTimeAttributeColumn(query_info)});
    }

    return header;
}

Block makeOutputHeader(const StorageSnapshotPtr & storage_snapshot, const Names & column_names, const SelectQueryInfo & query_info)
{
    auto header = makeSourceHeader(storage_snapshot, column_names, query_info);

    if (hasTimeAttribute(query_info))
        header = AssignTimeAttributeTransform::transformHeader(std::move(header), getTimeAttributeColumn(query_info));

    return header;
}

Names makeSourceColumns(Names column_names, const SelectQueryInfo & query_info)
{
    if (hasTimeAttribute(query_info) && !std::ranges::contains(column_names, getTimeAttributeColumn(query_info)))
        column_names.push_back(getTimeAttributeColumn(query_info));

    return column_names;
}

size_t limitNumStreams(size_t num_streams, const ContextPtr & context)
{
    if (const UInt64 max_streams = context->getSettingsRef()[Setting::max_streams_for_merge_tree_reading])
        num_streams = std::min<size_t>(num_streams, max_streams);

    return std::clamp<size_t>(num_streams, 1, 256 * getNumberOfCPUCoresToUse());
}

SelectQueryInfo makeSelectQueryInfo(SelectQueryInfo query_info, const StorageSnapshotPtr & storage_snapshot)
{
    const auto modifiers = *query_info.table_expression_modifiers;
    auto stream_settings = *modifiers.getStreamSettings();

    if (stream_settings.tail)
    {
        const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

        stream_settings.tail = false;
        stream_settings.cursor = buildTailCursor(*snapshot_data.parts);

        query_info.table_expression_modifiers = TableExpressionModifiers(
            modifiers.hasFinal(),
            modifiers.getSampleSizeRatio(),
            modifiers.getSampleOffsetRatio(),
            std::move(stream_settings));
    }

    return query_info;
}

}

StreamFromMergeTree::StreamFromMergeTree(
    const MergeTreeData & data_,
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    UInt64 max_block_size_,
    size_t num_streams_)
    : SourceStepWithFilter(
        std::make_shared<const Block>(makeOutputHeader(storage_snapshot_, column_names_, query_info_)),
        column_names_,
        makeSelectQueryInfo(query_info_, storage_snapshot_),
        storage_snapshot_,
        context_)
    , data(data_)
    , max_block_size(max_block_size_)
    , num_streams(limitNumStreams(num_streams_, context_))
{
    /// TODO(unique-key): support streaming reads.
    if (storage_snapshot->metadata->hasUniqueKey())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Streaming reads (FROM ... STREAM) are not supported on tables with UNIQUE KEY.");

    setStepDescription(data.getStorageID().getFullNameNotQuoted(), context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
}

String StreamFromMergeTree::getName() const
{
    return "StreamFromMergeTree";
}

QueryPlanStepPtr StreamFromMergeTree::clone() const
{
    return std::make_unique<StreamFromMergeTree>(data, required_source_columns, query_info, storage_snapshot, context, max_block_size, num_streams);
}

void StreamFromMergeTree::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    const auto source_header = std::make_shared<const Block>(makeSourceHeader(storage_snapshot, required_source_columns, query_info));
    const auto source_columns = makeSourceColumns(required_source_columns, query_info);

    const auto & query_snapshot_participant = settings.query_snapshot_participant;
    const auto step_id = getUniqID();

    if (query_snapshot_participant)
        query_snapshot_participant->registerStep(step_id, std::make_shared<StreamFromMergeTreeSnapshotFactory>());

    Pipes pipes;
    pipes.reserve(num_streams);

    for (size_t i = 0; i < num_streams; ++i)
    {
        if (query_snapshot_participant)
            query_snapshot_participant->registerProcessor(step_id);

        auto subscription = std::make_shared<MergeTreeBoundsSubscription>(num_streams, i);
        data.subscription_manager.registerSubscription(subscription);

        if (isBoundedRead(query_info))
            pipes.emplace_back(makeMergeTreeBoundedStream(source_header, data, query_info, context, source_columns, num_streams, max_block_size, std::move(subscription), query_snapshot_participant, step_id));
        else
            pipes.emplace_back(makeMergeTreeUnboundedStream(source_header, data, query_info, context, source_columns, num_streams, max_block_size, std::move(subscription)));
    }

    data.triggerStreamingSubscriptionEnrichment();

    auto pipe = Pipe::unitePipes(std::move(pipes));

    if (hasTimeAttribute(query_info))
    {
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<AssignTimeAttributeTransform>(header, getTimeAttributeColumn(query_info));
        });
    }

    for (const auto & processor : pipe.getProcessors())
    {
        processor->setStorageLimits(query_info.storage_limits);
        processors.emplace_back(processor);
    }

    pipeline.init(std::move(pipe));
    pipeline.addContext(context);
}

void StreamFromMergeTree::applyFilters(ActionDAGNodes /*added_filter_nodes*/)
{
    /// A read round does the index analysis.
}

void StreamFromMergeTree::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    query_info.prewhere_info = prewhere_info_value;
    output_header = std::make_shared<const Block>(makeOutputHeader(storage_snapshot, required_source_columns, query_info));
}

}
