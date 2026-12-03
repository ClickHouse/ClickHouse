#include <Storages/MergeTree/Streaming/StreamFromMergeTree.h>

#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/MergeTreeCommitOrderSource.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageSnapshot.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Interpreters/Context.h>

#include <Core/Settings.h>
#include <Core/Streaming/Settings.h>
#include <Core/Streaming/StreamColumns.h>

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

Block makeOutputHeader(const StorageSnapshotPtr & storage_snapshot, const Names & column_names, const SelectQueryInfo & query_info)
{
    auto header = SourceStepWithFilter::applyPrewhereActions(
        storage_snapshot->getSampleBlockForColumns(column_names),
        query_info.row_level_filter,
        query_info.prewhere_info);

    if (hasTimeAttribute(query_info))
    {
        const auto & watermark = *query_info.table_expression_modifiers->getStreamSettings()->watermark;
        const auto type = storage_snapshot->getColumn(GetColumnsOptions::AllPhysical, watermark.time_attribute_column).type;
        header.insert({type->createColumn(), type, getStreamColumnName(StreamColumn::TimeAttribute)});
    }

    return header;
}

size_t limitNumStreams(size_t num_streams, const ContextPtr & context)
{
    if (const UInt64 max_streams = context->getSettingsRef()[Setting::max_streams_for_merge_tree_reading])
        num_streams = std::min<size_t>(num_streams, max_streams);

    return std::clamp<size_t>(num_streams, 1, 256 * getNumberOfCPUCoresToUse());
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
        query_info_,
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

void StreamFromMergeTree::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/)
{
#if !defined(OS_LINUX) && !defined(OS_DARWIN)
    UNUSED(pipeline);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Streaming queries are supported only on Linux and macOS");
#else
    Pipes pipes;
    pipes.reserve(num_streams);

    for (size_t i = 0; i < num_streams; ++i)
    {
        auto subscription = std::make_shared<MergeTreeBoundsSubscription>(num_streams, i);
        data.subscription_manager.registerSubscription(subscription);
        pipes.emplace_back(std::make_shared<MergeTreeCommitOrderSource>(
            getOutputHeader(),
            data,
            query_info,
            context,
            required_source_columns,
            num_streams,
            max_block_size,
            std::move(subscription)));
    }

    data.triggerStreamingSubscriptionEnrichment();

    auto pipe = Pipe::unitePipes(std::move(pipes));
    for (const auto & processor : pipe.getProcessors())
    {
        processor->setStorageLimits(query_info.storage_limits);
        processors.emplace_back(processor);
    }

    pipeline.init(std::move(pipe));
    pipeline.addContext(context);
#endif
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
