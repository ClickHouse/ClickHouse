#include <GPU/QueryPlan/GPUOptimizations.h>

#if USE_GPU

#include <Access/EnabledRowPolicies.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Functions/FunctionFactory.h>
#include <IO/SharedThreadPools.h>
#include <GPU/GPUColumns.h>
#include <GPU/GPUExpressionCompiler.h>
#include <GPU/GPUHashJoin.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUAggregatingStep.h>
#include <GPU/QueryPlan/GPUExpressionStep.h>
#include <GPU/QueryPlan/GPUFilterStep.h>
#include <GPU/QueryPlan/GPUJoinStep.h>
#include <GPU/QueryPlan/GPUToHostStep.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>
#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>
#include <Interpreters/Context.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/assert_cast.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <set>

namespace DB
{

namespace Setting
{
    extern const SettingsBool gpu_aggregation_hash_table;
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

#define GPU_AGGREGATION_REFUSE(reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not aggregating on the device: {}", (reason)); \
        return {}; \
    } while (false)

/// The aggregation of the node, if the device can compute it: final values of one aggregation, of aggregates the device
/// computes each on its own, a `count` of no argument and every other aggregate of one, without parameters.
const AggregatingStep * aggregationOnDevice(const QueryPlan::Node & node, const QueryPlanOptimizationSettings & settings)
{
    const auto * aggregating = typeid_cast<const AggregatingStep *>(node.step.get());
    if (!aggregating || node.children.size() != 1 || !settings.gpu_aggregation)
        return nullptr;

    if (!aggregating->isFinal() || aggregating->isGroupingSets() || aggregating->isGroupByUseNulls() || aggregating->isMergingSkipped()
        || !aggregating->getGroupBySortDescription().empty() || aggregating->explicitSortingRequired())
        return nullptr;

    const Aggregator::Params & params = aggregating->getParams();
    if (params.aggregates.empty() || params.only_merge || params.overflow_row || params.max_rows_to_group_by != 0)
        return nullptr;

    return aggregating;
}

/// Of a `sumCount` of a column, which `optimize_syntax_fuse_functions` makes of a `sum`, an `avg` or a `count` of it and
/// another of them: the types of its `sum` and its `count`, which the device computes, and the host makes a tuple of.
std::optional<DataTypes> sumCountElements(const AggregateDescription & aggregate)
{
    if (aggregate.function->getName() != "sumCount" || !aggregate.parameters.empty() || aggregate.argument_names.size() != 1)
        return {};
    const auto * tuple = typeid_cast<const DataTypeTuple *>(aggregate.function->getResultType().get());
    if (!tuple || tuple->getElements().size() != 2)
        return {};
    return tuple->getElements();
}

/// Of each aggregate of the plan, the aggregates of the device it is: one, or of a `sumCount`, its `sum` and its `count`.
std::optional<std::vector<std::vector<GPU::GPUAggregationKind>>> gpuAggregationsOf(const Aggregator::Params & params)
{
    std::vector<std::vector<GPU::GPUAggregationKind>> aggregations;
    aggregations.reserve(params.aggregates.size());
    for (const auto & aggregate : params.aggregates)
    {
        if (sumCountElements(aggregate))
        {
            aggregations.push_back({GPU::GPUAggregationKind::Sum, GPU::GPUAggregationKind::Count});
            continue;
        }
        const auto aggregation = GPU::aggregationOf(aggregate.function->getName());
        if (!aggregation || !aggregate.parameters.empty()
            || aggregate.argument_names.size() != (*aggregation == GPU::GPUAggregationKind::Count ? 0 : 1))
            return {};
        aggregations.push_back({*aggregation});
    }
    return aggregations;
}

/// The names on the device of the `sum` and the `count` of a `sumCount`.
String sumOfSumCount(const String & name)
{
    return "__sum_of_" + name;
}

String countOfSumCount(const String & name)
{
    return "__count_of_" + name;
}

const ActionsDAG::Node * withoutAliases(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node;
}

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

/// A stored column of the table, of the table's type, that the device reads as the compressed blocks of a codec it
/// expands.
bool isDeviceReadableColumn(const ReadFromMergeTree & reading, const NameAndTypePair & column)
{
    const StorageMetadataPtr metadata = reading.getStorageMetadata();
    const ColumnsDescription & table_columns = metadata->getColumns();
    return !metadata->virtuals.has(column.name) && table_columns.hasPhysical(column.name)
        && table_columns.getPhysical(column.name).type->equals(*column.type) && deviceExpandsColumnCodec(table_columns, column.name);
}

/// Whether the device can read the rows `reading` reads, whatever the columns.
bool canReadOnDevice(const ReadFromMergeTree & reading, const QueryPlanOptimizationSettings & settings)
{
    /// Every replica would read every part it is given, and the coordination that keeps them from reading the same rows
    /// twice is in the read this replaces.
    if (settings.make_distributed_plan || settings.enable_parallel_replicas || reading.isParallelReadingFromReplicas()
        || reading.isParallelReadingEnabled() || reading.getDistributedReadBucketCount() > 0)
        GPU_AGGREGATION_REFUSE("the read is distributed across replicas");

    /// The device reads the stored rows of the parts: of a filter of the rows the read applies, only a `PREWHERE`. A lazy
    /// `FINAL` plan leaves a deferred one behind.
    if (reading.getRowLevelFilter() || reading.getDeferredPrewhereInfo() || reading.getDeferredRowLevelFilter())
        GPU_AGGREGATION_REFUSE("a row-level filter or a deferred PREWHERE in the read");

    /// `FINAL` collapses rows across parts, and sampling reads a fraction of each part and scales the result.
    if (reading.isQueryWithFinal() || reading.isQueryWithSampling())
        GPU_AGGREGATION_REFUSE("the read is FINAL or sampled");

    /// Reads of something other than the stored columns: a direct read from a text index adds virtual columns, a vector
    /// search replaces a column with `_distance` or filters rows by a candidate list, a top-k read filters by a threshold.
    if (!reading.getIndexReadTasks().empty() || reading.getVectorSearchParameters() || reading.isVectorColumnReplaced()
        || reading.isSelectedForTopKFilterOptimization() || !reading.getProjectionIndexReadDescription().read_ranges.empty())
        GPU_AGGREGATION_REFUSE("the read is from an index, a vector search, a top-k threshold or a projection index");

    /// A read with an output port per partition feeds several aggregations rather than one.
    if (reading.willOutputEachPartitionThroughSeparatePort())
        GPU_AGGREGATION_REFUSE("the read outputs each partition through its own port");

    /// A `UNIQUE KEY` table filters rows by a delete bitmap while reading.
    if (reading.getStorageMetadata()->hasUniqueKey())
        GPU_AGGREGATION_REFUSE("the table has a UNIQUE KEY");

    const ContextPtr context = reading.getContext();
    const Settings & query_settings = context->getSettingsRef();

    /// `ReadFromGPUCompressedColumns` has no serialization.
    if (query_settings[Setting::serialize_query_plan])
        GPU_AGGREGATION_REFUSE("`serialize_query_plan` is on");

    /// A transaction can see Outdated parts, and what it may see is decided by the read this replaces.
    if (context->getCurrentTransaction())
        GPU_AGGREGATION_REFUSE("the query is in a transaction");

    /// The read this replaces holds a place among the `max_concurrent_queries` of the table while it runs, which the read
    /// on the device has nowhere to hold.
    const auto & data_settings = *reading.getMergeTreeData().getSettings();
    if (data_settings[MergeTreeSetting::max_concurrent_queries] > 0)
        GPU_AGGREGATION_REFUSE("the table has `max_concurrent_queries` set");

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
            GPU_AGGREGATION_REFUSE("the read is over more than `max_partitions_to_read` partitions");
    }

    /// A row policy filters the rows the device would read.
    const StorageID storage_id = reading.getStorageID();
    if (!storage_id.hasDatabase())
        GPU_AGGREGATION_REFUSE("the table has no database name to look a row policy up by");
    if (const auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
        row_policy_filter && !row_policy_filter->isAlwaysTrue())
        GPU_AGGREGATION_REFUSE("a row policy applies to the table");

    return true;
}

bool isRuntimeFilter(const ActionsDAG::Node * node, const NameSet & filter_keys)
{
    node = withoutAliases(node);
    if (node->type != ActionsDAG::ActionType::FUNCTION || node->function_base->getName() != "__applyFilter")
        return false;
    const ActionsDAG::Node * key = withoutAliases(node->children.front());
    return key->column && filter_keys.contains(key->column->getValue<String>());
}

bool compileFilter(
    const ActionsDAG & filter_actions, String column_name, const NameSet & runtime_filters, const ContextPtr & context, std::optional<GPUFilter> & filter)
{
    ActionsDAG actions = filter_actions.clone();
    auto conditions = ActionsDAG::extractConjunctionAtomsInWrittenOrder(&actions.findInOutputs(column_name));
    if (std::erase_if(conditions, [&](const auto * condition) { return isRuntimeFilter(condition, runtime_filters); }) != 0)
    {
        if (conditions.empty())
            return true;
        const ActionsDAG::Node * rest = conditions.front();
        if (conditions.size() > 1)
            rest = &actions.addFunction(FunctionFactory::instance().get("and", context), std::move(conditions), {});
        column_name = rest->result_name;
        actions.addOrReplaceInOutputs(*rest);
    }

    String refusal;
    filter = GPUFilter::compile(actions, column_name, refusal);
    if (!filter)
        GPU_AGGREGATION_REFUSE("a filter the device does not evaluate: " + refusal);
    return true;
}

/// Of the parts and ranges the read selected, those the device reads, or none if it does not read one of them.
std::optional<RangesInDataParts> matchParts(
    const ReadFromMergeTree & reading, const RangesInDataParts & parts_with_ranges, const std::vector<NameAndTypePair> & columns)
{
    const MergeTreeData::MutationsSnapshotPtr & mutations = reading.getMutationsSnapshot();
    if (!mutations)
        GPU_AGGREGATION_REFUSE("the read has no mutations snapshot");

    if (const char * reason = whyNotReadOnDevice(*mutations))
        GPU_AGGREGATION_REFUSE(fmt::format("the table has {}", reason));

    if (reading.getMergeTreeData().hasEnabledMaskingPolicies(reading.getContext()))
        GPU_AGGREGATION_REFUSE("a masking policy applies to the table");

    RangesInDataParts parts;
    parts.reserve(parts_with_ranges.size());

    for (const auto & part_with_ranges : parts_with_ranges)
    {
        const DataPartPtr & part = part_with_ranges.data_part;
        if (part->isProjectionPart() || part_with_ranges.parent_part)
            GPU_AGGREGATION_REFUSE("a projection part");

        if (const char * reason = whyNotReadOnDevice(*mutations, part))
            GPU_AGGREGATION_REFUSE(reason);

        if (part->rows_count > GPU::max_batch_rows)
            GPU_AGGREGATION_REFUSE("a part with more rows than the device can view at once");

        if (part->rows_count == 0)
            continue;

        const bool compact = part->getType() == MergeTreeDataPartType::Compact;
        if (part->getType() != MergeTreeDataPartType::Wide && !compact)
            GPU_AGGREGATION_REFUSE("a part that is neither wide nor compact");

        if (!part->default_codec || !GPU::codecOf(part->default_codec->getMethodByte()))
            GPU_AGGREGATION_REFUSE("a part written with a codec the device cannot expand");

        for (const auto & column : columns)
        {
            /// A column's `.bin` file holds every value of the part only under the default serialization: a sparse one
            /// leaves the default values out and keeps their positions in a stream of its own.
            const auto part_column = part->tryGetColumn(column.name);
            if (!part_column || !part_column->type->equals(*column.type) || !part->hasColumnFiles(*part_column)
                || part->getSerialization(column.name)->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
                GPU_AGGREGATION_REFUSE("a part that does not store a column read with the table's type and the default serialization");

            /// Of a compact part, the device reads only columns of a fixed width: the bytes of a string in `data.bin`
            /// are followed by those of the next column of the granule, and only their sizes tell where they end.
            if (compact && isString(*column.type))
                GPU_AGGREGATION_REFUSE("a string column of a compact part");

            /// The device reads a string's bytes from its own file and their sizes from the `.size` stream beside it,
            /// which parts written before `string_serialization_version` was `with_size_stream` do not have: their sizes
            /// are inline, a varint before each string.
            if (isString(*column.type))
            {
                if (!IMergeTreeDataPart::getStreamNameForColumn(
                        column, MergeTreeCompressedColumnsReader::stringSizesPath(), ".bin", part->checksums, part->storage.getSettings()))
                    GPU_AGGREGATION_REFUSE("a part that keeps the sizes of a string read inline rather than in a stream of their own");
            }
        }

        /// Of a part written without `compress_per_column_in_compact_parts`, a block of `data.bin` holds every column of a
        /// granule, of which the device would take pieces with gaps between them.
        if (compact && !MergeTreeCompressedColumnsReader::compactBlocksHoldOneColumn(*part, columns, reading.getReaderSettings()))
            GPU_AGGREGATION_REFUSE("a compact part whose blocks hold more than one column of a granule");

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

QueryPlan::Node * addNode(
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings,
    QueryPlanStepPtr step,
    std::vector<QueryPlan::Node *> children,
    const String & description)
{
    auto & added = nodes.emplace_back();
    step->setStepDescription(description, settings.max_step_description_length);
    added.step = std::move(step);
    added.children = {children.begin(), children.end()};
    return &added;
}

QueryPlan::Node * convertToGPU(
    const QueryPlan::Node & node, NameSet & runtime_filters, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings);

QueryPlan::Node * addExpression(
    QueryPlan::Node * input,
    const ActionsDAG & actions,
    const Block & header,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings)
{
    const Block & input_header = *input->step->getOutputHeader();
    std::vector<GPUExpressionStep::Column> columns;
    for (const auto & column : header)
    {
        const auto * output = actions.tryFindInOutputs(column.name);
        const auto * source = output ? withoutAliases(output) : nullptr;
        if (!source || source->type == ActionsDAG::ActionType::INPUT)
        {
            const String & name = source ? source->result_name : column.name;
            if (input_header.has(name))
                columns.push_back({.name = column.name, .input = name, .compiled = {}});
            continue;
        }

        String refusal;
        auto compiled = GPU::compileGPUExpression(actions, column.name, refusal);
        if (compiled && std::ranges::any_of(compiled->columns, [&](const auto & read) { return !input_header.has(read.name); }))
            refusal = "an expression of a column the device does not have";
        else if (compiled && !compiled->result_type->equals(*column.type))
            refusal = "an expression of a type other than that of the column";
        else if (compiled)
        {
            columns.push_back({.name = column.name, .input = {}, .compiled = std::move(compiled)});
            continue;
        }
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not computing column {} on the device: {}", column.name, refusal);
    }
    if (columns.empty())
        GPU_AGGREGATION_REFUSE("an expression of no column the device has");

    if (columns.size() == input_header.columns() && std::ranges::all_of(columns, [](const auto & column) { return column.input == column.name; }))
        return input;
    return addNode(
        nodes, settings, std::make_unique<GPUExpressionStep>(input->step->getOutputHeader(), std::move(columns)), {input}, "Expression on the device");
}

QueryPlan::Node * convertRead(
    ReadFromMergeTree & reading, const NameSet & runtime_filters, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    if (!canReadOnDevice(reading, settings))
        return nullptr;

    const ContextPtr context = reading.getContext();
    const PrewhereInfoPtr prewhere = reading.getPrewhereInfo();
    std::optional<GPUFilter> filter;
    if (prewhere)
    {
        if (!prewhere->need_filter)
            GPU_AGGREGATION_REFUSE("a PREWHERE that does not filter");
        if (!compileFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, runtime_filters, context, filter))
            return nullptr;
    }

    std::vector<NameAndTypePair> columns;
    const auto add_column = [&](const NameAndTypePair & column)
    {
        if (GPU::uploadTypeOf(*column.type) && isDeviceReadableColumn(reading, column) && !std::ranges::contains(columns, column))
            columns.push_back(column);
    };
    for (const auto & column : reading.getOutputHeader()->getNamesAndTypesList())
    {
        if (!prewhere || !prewhere->prewhere_actions.tryFindInOutputs(column.name))
            add_column(column);
    }
    if (prewhere)
    {
        for (const auto & column : prewhere->prewhere_actions.getRequiredColumns())
            add_column(column);
    }
    if (columns.empty())
        GPU_AGGREGATION_REFUSE("a read of no column the device reads");
    const SharedHeader header = headerOf(columns);
    if (filter && !filter->isOver(*header))
        GPU_AGGREGATION_REFUSE("a PREWHERE over a column that is not a stored column the device reads");

    if (!reading.getAnalyzedResult())
        reading.setAnalyzedResult(reading.selectRangesToRead());

    /// The device reads the ranges itself, where the skip indexes that the read applies to the granules it reads are not.
    const auto analysis = reading.selectRangesToReadApplyingSkipIndexes();
    if (!analysis || !analysis->isUsable())
        GPU_AGGREGATION_REFUSE("the read has no usable analyzed result");

    if (analysis->readFromProjection() || analysis->sampling.use_sampling || analysis->sampling.read_nothing)
        GPU_AGGREGATION_REFUSE("the read is from a projection or sampled");

    auto parts = matchParts(reading, analysis->parts_with_ranges, columns);
    if (!parts)
        return nullptr;

    const Settings & query_settings = context->getSettingsRef();
    size_t readers = query_settings[Setting::gpu_aggregation_readers];
    if (readers == 0)
        readers = std::max<size_t>(reading.getNumStreams(), 1);

    QueryPlan::Node * read = addNode(
        nodes,
        settings,
        std::make_unique<ReadFromGPUCompressedColumns>(
            header,
            std::move(*parts),
            reading.getStorageSnapshot(),
            context,
            reading.getQueryInfo().storage_limits,
            query_settings[Setting::gpu_aggregation_batch_bytes],
            readers),
        {},
        "Compressed columns decompressed on the device");
    if (!prewhere)
        return read;

    if (filter)
        read = addNode(nodes, settings, std::make_unique<GPUFilterStep>(header, std::move(*filter)), {read}, "PREWHERE on the device");
    return addExpression(read, prewhere->prewhere_actions, *reading.getOutputHeader(), nodes, settings);
}

const ReadFromGPUCompressedColumns & readBelow(const QueryPlan::Node & node)
{
    const QueryPlan::Node * read = &node;
    while (!read->children.empty())
        read = read->children.front();
    return typeid_cast<const ReadFromGPUCompressedColumns &>(*read->step);
}

QueryPlan::Node * convertFilter(
    const FilterStep & step,
    QueryPlan::Node * input,
    const NameSet & runtime_filters,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings)
{
    const ActionsDAG & actions = step.getExpression();
    if (actions.hasArrayJoin())
        GPU_AGGREGATION_REFUSE("an `arrayJoin` in a filter");

    const SharedHeader header = input->step->getOutputHeader();
    std::optional<GPUFilter> filter;
    if (!compileFilter(actions, step.getFilterColumnName(), runtime_filters, readBelow(*input).getContext(), filter))
        return nullptr;
    if (filter && !filter->isOver(*header))
        GPU_AGGREGATION_REFUSE("a filter over a column the device does not have");

    if (filter)
        input = addNode(nodes, settings, std::make_unique<GPUFilterStep>(header, std::move(*filter)), {input}, "Filter on the device");
    return addExpression(input, actions, *step.getOutputHeader(), nodes, settings);
}

QueryPlan::Node * convertJoin(
    const JoinStep & step,
    const QueryPlan::Node & node,
    NameSet & runtime_filters,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings)
{
    const TableJoin & table_join = step.getJoin()->getTableJoin();
    if (const char * reason = GPU::GPUHashJoin::whyNotSupported(table_join))
        GPU_AGGREGATION_REFUSE(reason);

    const QueryPlan::Node & left_node = *node.children.at(step.areInputsSwapped() ? 1 : 0);
    const QueryPlan::Node & right_node = *node.children.at(step.areInputsSwapped() ? 0 : 1);

    QueryPlan::Node * right = convertToGPU(right_node, runtime_filters, nodes, settings);
    if (!right)
        return nullptr;
    QueryPlan::Node * left = convertToGPU(left_node, runtime_filters, nodes, settings);
    if (!left)
        return nullptr;
    const SharedHeader left_header = left->step->getOutputHeader();
    const SharedHeader right_header = right->step->getOutputHeader();

    const auto & clause = table_join.getOnlyClause();
    for (size_t i = 0; i < clause.key_names_left.size(); ++i)
    {
        const auto * left_key = left_header->findByName(clause.key_names_left[i]);
        const auto * right_key = right_header->findByName(clause.key_names_right[i]);
        if (!left_key || !right_key)
            GPU_AGGREGATION_REFUSE("a key of a join that the device does not have");
        if (!left_key->type->equals(*right_key->type))
            GPU_AGGREGATION_REFUSE("keys of a join of different types");
        const auto key_type = GPU::keyElementTypeOf(*left_key->type);
        if (!isString(*left_key->type) && (!key_type || !GPU::isInteger(*key_type)))
            GPU_AGGREGATION_REFUSE("a key of a join of a type the device does not join by");
    }

    const QueryPlan::Node * right_read = right;
    while (right_read->children.size() == 1)
        right_read = right_read->children.front();
    if (const auto * read = typeid_cast<const ReadFromGPUCompressedColumns *>(right_read->step.get());
        read && read->getParts().getRowsCountAllParts() >= GPU::max_batch_rows)
        GPU_AGGREGATION_REFUSE("a right side of a join of more rows than the device can view at once");

    Block header;
    for (const auto & column : *step.getOutputHeader())
    {
        const bool of_left = left_node.step->getOutputHeader()->has(column.name);
        const bool of_right = right_node.step->getOutputHeader()->has(column.name);
        if (of_left != of_right && (of_left ? left_header : right_header)->has(column.name))
            header.insert({column.type, column.name});
    }

    return addNode(
        nodes,
        settings,
        std::make_unique<GPUJoinStep>(
            left_header, right_header, std::make_shared<const TableJoin>(table_join), std::make_shared<const Block>(std::move(header))),
        {left, right},
        "JOIN on the device");
}

QueryPlan::Node * convertToGPU(
    const QueryPlan::Node & node, NameSet & runtime_filters, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    IQueryPlanStep * step = node.step.get();
    if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
        return convertRead(*reading, runtime_filters, nodes, settings);
    if (const auto * join = typeid_cast<const JoinStep *>(step))
        return convertJoin(*join, node, runtime_filters, nodes, settings);

    const auto * expression = typeid_cast<const ExpressionStep *>(step);
    const auto * filter = typeid_cast<const FilterStep *>(step);
    const auto * sorting = typeid_cast<const SortingStep *>(step);
    const auto * build_filter = typeid_cast<const BuildRuntimeFilterStep *>(step);

    if (expression && expression->getExpression().hasArrayJoin())
        GPU_AGGREGATION_REFUSE("an `arrayJoin` in an expression");
    const bool only_sorts = sorting && sorting->getLimit() == 0 && sorting->getLimitWithTies() == 0;
    const bool builds_join_filter = build_filter && build_filter->allowsNotExactFilter();
    if (!expression && !filter && !only_sorts && !builds_join_filter)
        GPU_AGGREGATION_REFUSE("a step that the device does not do: " + step->getName());

    if (builds_join_filter)
        runtime_filters.insert(build_filter->getFilterKey());

    QueryPlan::Node * input = convertToGPU(*node.children.front(), runtime_filters, nodes, settings);
    if (!input)
        return nullptr;
    if (expression)
        return addExpression(input, expression->getExpression(), *expression->getOutputHeader(), nodes, settings);
    if (filter)
        return convertFilter(*filter, input, runtime_filters, nodes, settings);
    return input;
}

/// The row an aggregation without keys emits where no row is aggregated: the result of each aggregate of the device over
/// no rows, of a `sumCount` its `sum` and its `count`.
Columns resultOverNoRows(const Aggregator::Params & params)
{
    Arena arena;
    Columns columns;
    columns.reserve(params.aggregates.size());
    for (const auto & aggregate : params.aggregates)
    {
        const IAggregateFunction & function = *aggregate.function;
        AlignedBuffer place(function.sizeOfData(), function.alignOfData());
        function.create(place.data());
        SCOPE_EXIT(function.destroy(place.data()));

        MutableColumnPtr column = function.getResultType()->createColumn();
        function.insertResultInto(place.data(), *column, &arena);
        if (sumCountElements(aggregate))
        {
            const auto & tuple = assert_cast<const ColumnTuple &>(*column);
            columns.push_back(tuple.getColumnPtr(0));
            columns.push_back(tuple.getColumnPtr(1));
            continue;
        }
        columns.push_back(std::move(column));
    }
    return columns;
}

#define GPU_IN_ORDER_REFUSE(reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not aggregating in the order of the keys: {}", (reason)); \
        return false; \
    } while (false)

/// Whether the device may group the batches of `input` in the order of the keys, see `GPU::CudfSortedGroupBy`: the keys
/// are the first columns of the primary key, of a fixed width, and the parts cover ranges of them that do not overlap, so
/// that a key is in one part only, sorted. The first and the last row of a part are in its index, of its final mark. Ranges of
/// the first columns of the keys that do not overlap are enough, as an index in memory may be without the others.
bool aggregatesInOrder(const QueryPlan::Node & input, Names keys)
{
    if (keys.empty())
        GPU_IN_ORDER_REFUSE("no keys");

    const QueryPlan::Node * node = &input;
    for (; !node->children.empty(); node = node->children.front())
    {
        if (node->children.size() != 1)
            GPU_IN_ORDER_REFUSE("the rows of a join");
        const auto * expression = typeid_cast<const GPUExpressionStep *>(node->step.get());
        if (!expression)
            continue;
        for (auto & key : keys)
        {
            const auto stored = expression->inputOf(key);
            if (!stored)
                GPU_IN_ORDER_REFUSE("a computed key");
            key = *stored;
        }
    }
    const auto & read = typeid_cast<const ReadFromGPUCompressedColumns &>(*node->step);
    const RangesInDataParts & parts = read.getParts();

    const KeyDescription & primary_key_description = read.getStorageSnapshot()->metadata->getPrimaryKey();
    const Names & primary_key = primary_key_description.column_names;
    /// Of a key `DESC`, the rows of a part go from its greatest to its least value of it.
    const std::vector<bool> & reverse = primary_key_description.reverse_flags;
    if (primary_key.size() < keys.size())
        GPU_IN_ORDER_REFUSE("more keys than the primary key has columns");
    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (!std::ranges::contains(keys, primary_key[i]))
            GPU_IN_ORDER_REFUSE("the keys are not the first columns of the primary key");
    }
    for (const auto & key : keys)
    {
        if (isString(*read.getOutputHeader()->getByName(key).type))
            GPU_IN_ORDER_REFUSE("a key of varying width");
    }

    /// The first and the last key of each part, as the rows of its index.
    struct Range
    {
        IMergeTreeDataPart::IndexPtr index;
        size_t last = 0;
    };
    for (const auto & part : parts)
    {
        if (!part.data_part->index_granularity->hasFinalMark())
            GPU_IN_ORDER_REFUSE("a part without a final mark, whose index does not have its last row");
    }

    /// The indexes not in memory yet are read at once, each a file of its own: one after another, those of 1000 parts on S3
    /// took 31 s, 31 ms a file, of a query of 37 s.
    /// Declared before the runner, whose destructor waits for the jobs that fill it, also on an exception.
    std::vector<IMergeTreeDataPart::IndexPtr> indexes(parts.size());
    {
        ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::MERGETREE_INDEX);
        for (size_t i = 0; i < parts.size(); ++i)
        {
            const DataPartPtr & part = parts[i].data_part;
            if (part->isIndexInMemory())
                indexes[i] = part->getIndex();
            else
                runner.enqueueAndKeepTrack([&indexes, i, part] { indexes[i] = part->getIndex(); });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    std::vector<Range> ranges;
    size_t compared_keys = keys.size();
    for (size_t i = 0; i < parts.size(); ++i)
    {
        const auto & granularity = *parts[i].data_part->index_granularity;
        auto & index = indexes[i];
        if (!index || index->empty() || index->front()->size() != granularity.getMarksCount())
            GPU_IN_ORDER_REFUSE("a part whose index does not have every mark");
        compared_keys = std::min(compared_keys, index->size());
        ranges.push_back({.index = index, .last = granularity.getMarksCount() - 1});
    }

    const auto compare = [&](const Range & left, size_t left_row, const Range & right, size_t right_row)
    {
        for (size_t i = 0; i < compared_keys; ++i)
        {
            if (const int order = (*left.index)[i]->compareAt(left_row, right_row, *(*right.index)[i], 1))
                return i < reverse.size() && reverse[i] ? -order : order;
        }
        return 0;
    };
    std::ranges::sort(ranges, [&](const Range & left, const Range & right) { return compare(left, 0, right, 0) < 0; });
    for (size_t i = 1; i < ranges.size(); ++i)
    {
        if (compare(ranges[i - 1], ranges[i - 1].last, ranges[i], 0) >= 0)
            GPU_IN_ORDER_REFUSE("parts whose ranges of the keys overlap");
    }
    return true;
}

/// A `HAVING` right above a `GROUP BY` the device computes, which the device evaluates over the groups before it sends
/// them back: `to_host` takes them from a `GPUFilterStep` below it. The filter step stays and evaluates it again over the
/// groups that are left.
void pushGroupFilterToDevice(const FilterStep & filter, QueryPlan::Node & to_host, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    String refusal;
    auto compiled = GPUFilter::compile(filter.getExpression(), filter.getFilterColumnName(), refusal);
    if (!compiled)
    {
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: {}", refusal);
        return;
    }

    QueryPlan::Node & groups = *to_host.children.front();
    if (!compiled->isOver(*groups.step->getOutputHeader()))
    {
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: a column it reads is not one of the groups");
        return;
    }

    auto & having = nodes.emplace_back();
    having.step = std::make_unique<GPUFilterStep>(groups.step->getOutputHeader(), std::move(*compiled));
    having.step->setStepDescription("HAVING on the device", settings.max_step_description_length);
    having.children = {&groups};
    to_host.children = {&having};
}

}

bool optimizeOnGPU(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    /// The plan is optimized from the top down, so the aggregation below a `HAVING` is made into steps on the GPU here.
    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()); filter && node.children.size() == 1)
    {
        QueryPlan::Node & child = *node.children.front();
        if (!aggregationOnDevice(child, settings) || !optimizeOnGPU(child, nodes, settings))
            return false;
        /// Below the tuples of `sumCount`, if there are any, which the device does not filter by.
        QueryPlan::Node & to_host = typeid_cast<const GPUToHostStep *>(child.step.get()) ? child : *child.children.front();
        pushGroupFilterToDevice(*filter, to_host, nodes, settings);
        return true;
    }

    const AggregatingStep * aggregating = aggregationOnDevice(node, settings);
    if (!aggregating)
        return false;

    if (settings.force_use_projection || !settings.force_projection_name.empty())
        GPU_AGGREGATION_REFUSE("the query insists on using a projection");

    const Aggregator::Params & params = aggregating->getParams();
    const auto aggregations = gpuAggregationsOf(params);
    if (!aggregations)
        GPU_AGGREGATION_REFUSE("an aggregate the device does not compute on its own");

    /// Of the device: its aggregates, the kind, the type of the argument and of the result of each, and the columns of the
    /// groups it emits, the keys and then the aggregates.
    const Block & input_header = *aggregating->getInputHeaders().front();
    std::vector<GPUAggregatingStep::Aggregate> aggregates;
    std::vector<GPU::GPUAggregationKind> device_aggregations;
    DataTypes argument_types;
    DataTypes result_types;
    ColumnsWithTypeAndName device_groups(
        aggregating->getOutputHeader()->begin(), aggregating->getOutputHeader()->begin() + params.keys.size());
    Names needed_columns = params.keys;
    bool has_sum_count = false;
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const auto & aggregate = params.aggregates[i];
        std::optional<String> argument;
        DataTypePtr argument_type;
        if (!aggregate.argument_names.empty())
        {
            argument = aggregate.argument_names.front();
            argument_type = input_header.getByName(*argument).type;
            if (std::ranges::contains(params.keys, *argument))
                GPU_AGGREGATION_REFUSE("a column that is both a key and an aggregated column");
            needed_columns.push_back(*argument);
        }

        const auto add = [&](GPU::GPUAggregationKind kind, std::optional<String> of, DataTypePtr of_type, DataTypePtr result_type, String name)
        {
            aggregates.push_back({.aggregation = kind, .argument = std::move(of), .description = name});
            device_aggregations.push_back(kind);
            argument_types.push_back(std::move(of_type));
            result_types.push_back(result_type);
            device_groups.emplace_back(result_type, std::move(name));
        };
        if (const auto elements = sumCountElements(aggregate))
        {
            /// The `count` of a column is of its rows, but of a `Nullable` one, whose `sumCount` is of the rows not null.
            if (argument_type->isNullable())
                GPU_AGGREGATION_REFUSE("a `sumCount` of a `Nullable` column");
            add(GPU::GPUAggregationKind::Sum, argument, argument_type, (*elements)[0], sumOfSumCount(aggregate.column_name));
            add(GPU::GPUAggregationKind::Count, std::nullopt, nullptr, (*elements)[1], countOfSumCount(aggregate.column_name));
            has_sum_count = true;
            continue;
        }
        add((*aggregations)[i].front(), argument, argument_type, aggregate.function->getResultType(), aggregate.column_name);
    }

    if (needed_columns.size() == params.keys.size())
        GPU_AGGREGATION_REFUSE("an aggregation of no column");

    DataTypes key_types;
    for (const auto & key : params.keys)
        key_types.push_back(input_header.getByName(key).type);
    if (!GPU::canAggregateOnDevice(key_types, argument_types, result_types, device_aggregations))
        GPU_AGGREGATION_REFUSE("keys or aggregated columns of types the device does not group by");

    /// cuDF groups also the rows of an aggregation without keys, and sums a `Float32` into a `Float32`, where ClickHouse
    /// sums it into a `Float64`.
    for (size_t i = 0; i < device_aggregations.size(); ++i)
    {
        if (device_aggregations[i] == GPU::GPUAggregationKind::Sum && argument_types[i]
            && GPU::elementTypeOf(*argument_types[i]) == GPU::GPUElementType::Float32)
            GPU_AGGREGATION_REFUSE("a sum of a Float32, which cuDF groups into a Float32");
    }

    QueryPlan::Nodes gpu_nodes;
    NameSet runtime_filters;
    QueryPlan::Node * top = convertToGPU(*node.children.front(), runtime_filters, gpu_nodes, settings);
    if (!top)
        return false;
    for (const auto & name : needed_columns)
    {
        if (!top->step->getOutputHeader()->has(name))
            GPU_AGGREGATION_REFUSE("a key or an aggregated column that the device does not have: " + name);
    }
    nodes.splice(nodes.end(), gpu_nodes);

    LOG_DEBUG(
        getLogger("GPUCompressedColumns"),
        "Aggregating on the device: {} keys, {} aggregates",
        params.keys.size(),
        aggregates.size());

    const ContextPtr context = readBelow(*top).getContext();
    const bool in_order = aggregatesInOrder(*top, params.keys);

    std::optional<Columns> result_over_no_rows;
    if (params.keys.empty() && !params.empty_result_for_aggregation_by_empty_set)
        result_over_no_rows = resultOverNoRows(params);

    const auto layout = GPUAggregatingStep::layoutOf(*top->step->getOutputHeader(), Block(device_groups), params.keys, aggregates);
    const GPU::GroupByMethod method = GPU::chooseGroupByMethod(
        layout.key_types, layout.value_types, layout.aggregates, in_order, context->getSettingsRef()[Setting::gpu_aggregation_hash_table]);
    const auto groups_header = std::make_shared<const Block>(Block(std::move(device_groups)));
    top = addNode(
        nodes,
        settings,
        std::make_unique<GPUAggregatingStep>(
            top->step->getOutputHeader(),
            groups_header,
            params.keys,
            std::move(aggregates),
            std::move(result_over_no_rows),
            GPUGroupsStatistics(params.stats_collecting_params),
            method),
        {top},
        "GROUP BY on the device, one row per group");

    if (!has_sum_count)
    {
        node.step = std::make_unique<GPUToHostStep>(top->step->getOutputHeader(), aggregating->getOutputHeader());
        node.step->setStepDescription("The groups sent back to the host", settings.max_step_description_length);
        node.children = {top};
        return true;
    }

    top = addNode(nodes, settings, std::make_unique<GPUToHostStep>(groups_header, groups_header), {top}, "The groups sent back to the host");
    /// Of the `sum` and the `count` of each `sumCount`, its tuple, as the aggregation emits it.
    ActionsDAG tuples(groups_header->getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs outputs;
    const auto tuple = FunctionFactory::instance().get("tuple", context);
    for (size_t i = 0; i < aggregating->getOutputHeader()->columns(); ++i)
    {
        const ColumnWithTypeAndName & column = aggregating->getOutputHeader()->getByPosition(i);
        const bool sum_count = i >= params.keys.size() && sumCountElements(params.aggregates[i - params.keys.size()]);
        if (!sum_count)
        {
            outputs.push_back(&tuples.findInOutputs(column.name));
            continue;
        }
        const ActionsDAG::Node * made = &tuples.addFunction(
            tuple, {&tuples.findInOutputs(sumOfSumCount(column.name)), &tuples.findInOutputs(countOfSumCount(column.name))}, column.name);
        if (!made->result_type->equals(*column.type))
            made = &tuples.addCast(*made, column.type, column.name, context);
        outputs.push_back(made);
    }
    tuples.getOutputs() = std::move(outputs);
    node.step = std::make_unique<ExpressionStep>(top->step->getOutputHeader(), std::move(tuples));
    node.step->setStepDescription("The tuples of `sumCount` on the host", settings.max_step_description_length);
    node.children = {top};
    return true;
}

}

#endif
