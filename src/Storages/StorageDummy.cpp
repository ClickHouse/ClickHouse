#include <Storages/StorageDummy.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Processors/Chunk.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <Interpreters/Streaming/Utils.h>

#include <Core/Streaming/StreamColumns.h>

namespace DB
{

namespace
{

Block makeOutputHeader(const StorageSnapshotPtr & storage_snapshot, const Names & column_names, const SelectQueryInfo & query_info)
{
    auto header = SourceStepWithFilter::applyPrewhereActions(
        storage_snapshot->getSampleBlockForColumns(column_names),
        query_info.row_level_filter,
        query_info.prewhere_info);

    const auto & modifiers = query_info.table_expression_modifiers;
    if (modifiers && modifiers->hasStream())
        if (const auto type = tryGetTimeAttributeType(*modifiers->getStreamSettings(), storage_snapshot))
            header.insert({type->createColumn(), type, getStreamColumnName(StreamColumn::TimeAttribute)});

    return header;
}

}

StorageDummy::StorageDummy(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const StorageSnapshotPtr & original_storage_snapshot_,
    bool supports_replication_)
    : StorageWithCommonVirtualColumns(table_id_)
    , original_storage_snapshot(original_storage_snapshot_)
    , supports_replication(supports_replication_)
    , share_nested_offsets(original_storage_snapshot_ ? original_storage_snapshot_->storage.sharesNestedOffsets() : columns_.sharesNestedOffsets())
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(createVirtuals(original_storage_snapshot_));
    setInMemoryMetadata(storage_metadata);
}

bool StorageDummy::supportsStreaming() const
{
    return original_storage_snapshot && original_storage_snapshot->storage.supportsStreaming();
}

QueryProcessingStage::Enum StorageDummy::getQueryProcessingStage(
    ContextPtr,
    QueryProcessingStage::Enum,
    const StorageSnapshotPtr &,
    SelectQueryInfo &) const
{
    return QueryProcessingStage::FetchColumns;
}

VirtualColumnsDescription StorageDummy::createVirtuals(const StorageSnapshotPtr & original_storage_snapshot)
{
    if (original_storage_snapshot)
        return original_storage_snapshot->metadata->virtuals;

    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageDummy::readImpl(QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum,
    size_t,
    size_t)
{
    query_plan.addStep(std::make_unique<ReadFromDummy>(
        column_names,
        query_info,
        original_storage_snapshot ? original_storage_snapshot : storage_snapshot,
        local_context,
        *this));
}

ReadFromDummy::ReadFromDummy(
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const StorageDummy & storage_)
    : SourceStepWithFilter(std::make_shared<const Block>(makeOutputHeader(storage_snapshot_, column_names_, query_info_)),
        column_names_,
        query_info_,
        storage_snapshot_,
        context_)
    , storage(storage_)
    , column_names(column_names_)
{
}

void ReadFromDummy::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    Pipe pipe(std::make_shared<SourceFromSingleChunk>(getOutputHeader()));
    pipeline.init(std::move(pipe));
}

void ReadFromDummy::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    query_info.prewhere_info = prewhere_info_value;
    output_header = std::make_shared<const Block>(makeOutputHeader(storage_snapshot, column_names, query_info));
}

}
