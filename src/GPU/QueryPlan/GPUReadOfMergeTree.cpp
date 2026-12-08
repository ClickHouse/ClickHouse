#include <GPU/QueryPlan/GPUReadOfMergeTree.h>

#if USE_GPU

#include <Access/EnabledRowPolicies.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <Core/Settings.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <GPU/GPUColumns.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUFilterStep.h>
#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>

#include <algorithm>
#include <set>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 gpu_aggregation_batch_bytes;
    extern const SettingsUInt64 gpu_aggregation_readers;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsInt64 max_partitions_to_read;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsInt64 max_partitions_to_read;
    extern const MergeTreeSettingsUInt64 max_concurrent_queries;
}

}

namespace DB::QueryPlanOptimizations
{

namespace
{

/// The device views the rows of a part with 32-bit indexes.
constexpr size_t max_rows_per_part = (1UL << 31) - 1;

/// Whether the device can read a column as the compressed blocks of a codec it expands: those of the part's default codec,
/// or a codec of the column's own that is one such codec alone, or `BitPacking` and then one, which a pipeline such as
/// `CODEC(Delta, ZSTD)` is not.
bool deviceExpandsColumnCodec(const ColumnsDescription & columns, const String & name)
{
    if (!columns.hasCompressionCodec(name))
        return true;
    if (columns.hasExplicitDefaultCompressionCodec(name))
        return false;
    const ColumnDescription & column = columns.get(name);
    const CompressionCodecPtr codec = CompressionCodecFactory::instance().get(column.codec, column.type);
    return GPU::deviceCodecOf(*codec).has_value();
}

/// The conjuncts of a predicate, through `and`s and aliases.
void collectConjuncts(const ActionsDAG::Node * node, ActionsDAG::NodeRawConstPtrs & conjuncts)
{
    node = withoutAliases(node);
    if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == "and")
    {
        for (const auto * child : node->children)
            collectConjuncts(child, conjuncts);
        return;
    }
    conjuncts.push_back(node);
}

/// Of the parts and ranges the read selected, those the device reads, or none if it does not read one of them.
std::optional<RangesInDataParts> matchParts(
    const ReadFromMergeTree & reading,
    const RangesInDataParts & parts_with_ranges,
    const std::vector<NameAndTypePair> & columns,
    std::string_view doing)
{
    const MergeTreeData::MutationsSnapshotPtr & mutations = reading.getMutationsSnapshot();
    if (!mutations)
        GPU_PLAN_REFUSE(doing, "the read has no mutations snapshot");

    if (mutations->hasDataMutations() || mutations->hasAlterMutations() || mutations->hasMetadataMutations()
        || mutations->hasPatchParts() || mutations->hasLightweightDeletedMask())
        GPU_PLAN_REFUSE(doing, "the table has mutations, patch parts or a lightweight delete mask");

    if (reading.getMergeTreeData().hasEnabledMaskingPolicies(reading.getContext()))
        GPU_PLAN_REFUSE(doing, "a masking policy applies to the table");

    RangesInDataParts parts;
    parts.reserve(parts_with_ranges.size());

    for (const auto & part_with_ranges : parts_with_ranges)
    {
        const DataPartPtr & part = part_with_ranges.data_part;
        if (part->isProjectionPart() || part_with_ranges.parent_part)
            GPU_PLAN_REFUSE(doing, "a projection part");

        if (part->hasLightweightDelete())
            GPU_PLAN_REFUSE(doing, "a part with a lightweight delete mask");

        if (!mutations->getOnFlyMutationCommandsForPart(part).empty() || !mutations->getPatchesForPart(part).empty())
            GPU_PLAN_REFUSE(doing, "a part with an on-the-fly mutation or a patch");

        if (part->rows_count > max_rows_per_part)
            GPU_PLAN_REFUSE(doing, "a part with more rows than the device can view at once");

        if (part->rows_count == 0)
            continue;

        if (part->getType() != MergeTreeDataPartType::Wide)
            GPU_PLAN_REFUSE(doing, "a part that is not wide");

        if (!part->default_codec || !GPU::codecOf(part->default_codec->getMethodByte()))
            GPU_PLAN_REFUSE(doing, "a part written with a codec the device cannot expand");

        for (const auto & column : columns)
        {
            /// A column's `.bin` file holds every value of the part only under the default serialization: a sparse one
            /// leaves the default values out and keeps their positions in a stream of its own.
            const auto part_column = part->tryGetColumn(column.name);
            if (!part_column || !part_column->type->equals(*column.type) || !part->hasColumnFiles(*part_column)
                || part->getSerialization(column.name)->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
                GPU_PLAN_REFUSE(doing, "a part that does not store a column read with the table's type and the default serialization");

            /// The device reads a string's bytes from its own file and their sizes from the `.size` stream beside it,
            /// which parts written before `string_serialization_version` was `with_size_stream` do not have: their sizes
            /// are inline, a varint before each string.
            if (GPU::isStringKey(*column.type))
            {
                ISerialization::SubstreamPath sizes_path;
                sizes_path.push_back(ISerialization::Substream::StringSizes);
                if (!IMergeTreeDataPart::getStreamNameForColumn(column, sizes_path, ".bin", part->checksums, part->storage.getSettings()))
                    GPU_PLAN_REFUSE(doing, "a part that keeps the sizes of a string read inline rather than in a stream of their own");
            }
        }

        parts.push_back(part_with_ranges);
    }

    return parts;
}

SharedHeader headerOf(const std::vector<NameAndTypePair> & columns)
{
    ColumnsWithTypeAndName header;
    header.reserve(columns.size());
    for (const auto & column : columns)
        header.emplace_back(column.type, column.name);
    return std::make_shared<const Block>(Block(std::move(header)));
}

}

const ActionsDAG::Node * withoutAliases(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node;
}

bool isDeviceReadableColumn(const ReadFromMergeTree & reading, const NameAndTypePair & column)
{
    const StorageMetadataPtr metadata = reading.getStorageMetadata();
    const ColumnsDescription & table_columns = metadata->getColumns();
    return !metadata->virtuals.has(column.name) && table_columns.hasPhysical(column.name)
        && table_columns.getPhysical(column.name).type->equals(*column.type) && deviceExpandsColumnCodec(table_columns, column.name);
}

bool canReadOnDevice(const ReadFromMergeTree & reading, const QueryPlanOptimizationSettings & settings, std::string_view doing)
{
    /// Every replica would read every part it is given, and the coordination that keeps them from reading the same rows
    /// twice is in the read this replaces.
    if (settings.make_distributed_plan || settings.enable_parallel_replicas || reading.isParallelReadingFromReplicas()
        || reading.isParallelReadingEnabled() || reading.getDistributedReadBucketCount() > 0)
        GPU_PLAN_REFUSE(doing, "the read is distributed across replicas");

    /// The device reads the stored rows of the parts: of a filter of the rows the read applies, only a `PREWHERE`, which a
    /// pass takes to the device or refuses. A lazy `FINAL` plan leaves a deferred one behind.
    if (reading.getRowLevelFilter() || reading.getDeferredPrewhereInfo() || reading.getDeferredRowLevelFilter())
        GPU_PLAN_REFUSE(doing, "a row-level filter or a deferred PREWHERE in the read");

    /// `FINAL` collapses rows across parts, and sampling reads a fraction of each part and scales the result.
    if (reading.isQueryWithFinal() || reading.isQueryWithSampling())
        GPU_PLAN_REFUSE(doing, "the read is FINAL or sampled");

    /// Reads of something other than the stored columns: a direct read from a text index adds virtual columns, a vector
    /// search replaces a column with `_distance` or filters rows by a candidate list, a top-k read filters by a threshold.
    if (!reading.getIndexReadTasks().empty() || reading.getVectorSearchParameters() || reading.isVectorColumnReplaced()
        || reading.isSelectedForTopKFilterOptimization() || !reading.getProjectionIndexReadDescription().read_ranges.empty())
        GPU_PLAN_REFUSE(doing, "the read is from an index, a vector search, a top-k threshold or a projection index");

    /// A read with an output port per partition feeds several steps rather than one.
    if (reading.willOutputEachPartitionThroughSeparatePort())
        GPU_PLAN_REFUSE(doing, "the read outputs each partition through its own port");

    /// A `UNIQUE KEY` table filters rows by a delete bitmap while reading.
    if (reading.getStorageMetadata()->hasUniqueKey())
        GPU_PLAN_REFUSE(doing, "the table has a UNIQUE KEY");

    const ContextPtr context = reading.getContext();
    const Settings & query_settings = context->getSettingsRef();

    /// `ReadFromGPUCompressedColumns` has no serialization.
    if (query_settings[Setting::serialize_query_plan])
        GPU_PLAN_REFUSE(doing, "`serialize_query_plan` is on");

    /// A transaction can see Outdated parts, and what it may see is decided by the read this replaces.
    if (context->getCurrentTransaction())
        GPU_PLAN_REFUSE(doing, "the query is in a transaction");

    /// The read this replaces holds a place among the `max_concurrent_queries` of the table while it runs, which the read
    /// on the device has nowhere to hold.
    const auto & data_settings = *reading.getMergeTreeData().getSettings();
    if (data_settings[MergeTreeSetting::max_concurrent_queries] > 0)
        GPU_PLAN_REFUSE(doing, "the table has `max_concurrent_queries` set");

    /// The read this replaces throws `TOO_MANY_PARTITIONS`, so it is left to throw.
    const Int64 max_partitions_to_read = query_settings[Setting::max_partitions_to_read].changed
        ? query_settings[Setting::max_partitions_to_read]
        : data_settings[MergeTreeSetting::max_partitions_to_read];
    if (max_partitions_to_read > 0)
    {
        std::set<String> partitions;
        for (const auto & part_with_ranges : reading.getParts())
            partitions.insert(part_with_ranges.data_part->info.getPartitionId());
        if (partitions.size() > static_cast<size_t>(max_partitions_to_read))
            GPU_PLAN_REFUSE(doing, "the read is over more than `max_partitions_to_read` partitions");
    }

    /// A row policy filters the rows the device would read.
    const StorageID storage_id = reading.getStorageID();
    if (!storage_id.hasDatabase())
        GPU_PLAN_REFUSE(doing, "the table has no database name to look a row policy up by");
    if (const auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
        row_policy_filter && !row_policy_filter->isAlwaysTrue())
        GPU_PLAN_REFUSE(doing, "a row policy applies to the table");

    return true;
}

std::optional<SplitPrewhere> splitPrewhere(const ReadFromMergeTree & reading, std::string_view doing)
{
    const PrewhereInfoPtr prewhere = reading.getPrewhereInfo();
    chassert(prewhere);
    if (!prewhere->need_filter || !prewhere->remove_prewhere_column)
        GPU_PLAN_REFUSE(doing, "a PREWHERE that does not filter, or whose column the read keeps");

    const ActionsDAG & dag = prewhere->prewhere_actions;
    const ActionsDAG::Node * predicate = dag.tryFindInOutputs(prewhere->prewhere_column_name);
    if (!predicate)
        GPU_PLAN_REFUSE(doing, "a PREWHERE without its predicate among its outputs");

    ActionsDAG::NodeRawConstPtrs conjuncts;
    collectConjuncts(predicate, conjuncts);

    ActionsDAG::NodeRawConstPtrs on_device;
    SplitPrewhere split;
    for (const auto * conjunct : conjuncts)
    {
        auto alone = ActionsDAG::buildFilterActionsDAG({conjunct});
        String refusal;
        auto compiled = alone ? GPU::compileGPUFilter(*alone, alone->getOutputs().front()->result_name, refusal) : std::nullopt;
        const bool readable = compiled
            && std::ranges::all_of(compiled->columns, [&](const NameAndTypePair & column) { return isDeviceReadableColumn(reading, column); });
        if (readable)
            on_device.push_back(conjunct);
        else
            split.on_host.push_back(conjunct);
    }

    if (on_device.empty())
        GPU_PLAN_REFUSE(doing, "a PREWHERE of which the device evaluates no conjunct");

    auto device_dag = ActionsDAG::buildFilterActionsDAG(on_device);
    String refusal;
    auto compiled = device_dag ? GPU::compileGPUFilter(*device_dag, device_dag->getOutputs().front()->result_name, refusal) : std::nullopt;
    if (!compiled)
        GPU_PLAN_REFUSE(doing, "the conjuncts of a PREWHERE the device evaluates one at a time, but not together: " + refusal);

    split.device = {.compiled = std::move(*compiled), .description = device_dag->getOutputs().front()->result_name};
    split.on_device.insert(on_device.begin(), on_device.end());
    return split;
}

QueryPlan::Node * addGPURead(
    ReadFromMergeTree & reading,
    std::vector<NameAndTypePair> columns,
    std::optional<DeviceFilter> filter,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings,
    std::string_view doing)
{
    if (filter)
    {
        for (const auto & column : filter->compiled.columns)
        {
            if (std::ranges::none_of(columns, [&](const auto & read) { return read.name == column.name; }))
                columns.push_back(column);
        }
    }

    if (!reading.getAnalyzedResult())
        reading.setAnalyzedResult(reading.selectRangesToRead());

    /// The device reads the ranges itself, where the skip indexes that the read applies to the granules it reads are not.
    const auto analysis = reading.selectRangesToReadApplyingSkipIndexes();
    if (!analysis || !analysis->isUsable())
        GPU_PLAN_REFUSE(doing, "the read has no usable analyzed result");

    if (analysis->readFromProjection() || analysis->sampling.use_sampling || analysis->sampling.read_nothing)
        GPU_PLAN_REFUSE(doing, "the read is from a projection or sampled");

    auto parts = matchParts(reading, analysis->parts_with_ranges, columns, doing);
    if (!parts)
        return nullptr;

    const ContextPtr context = reading.getContext();
    const Settings & query_settings = context->getSettingsRef();
    size_t readers = query_settings[Setting::gpu_aggregation_readers];
    if (readers == 0)
        readers = std::max<size_t>(reading.getNumStreams(), 1);

    auto & read_node = nodes.emplace_back();
    read_node.step = std::make_unique<ReadFromGPUCompressedColumns>(
        headerOf(columns),
        std::move(*parts),
        reading.getStorageSnapshot(),
        context,
        reading.getQueryInfo().storage_limits,
        query_settings[Setting::gpu_aggregation_batch_bytes],
        readers);
    read_node.step->setStepDescription("Compressed columns decompressed on the device", settings.max_step_description_length);
    if (!filter)
        return &read_node;

    auto & filter_node = nodes.emplace_back();
    filter_node.step = std::make_unique<GPUFilterStep>(read_node.step->getOutputHeader(), std::move(filter->compiled), filter->description);
    filter_node.step->setStepDescription("PREWHERE on the device", settings.max_step_description_length);
    filter_node.children = {&read_node};
    return &filter_node;
}

}

#endif
