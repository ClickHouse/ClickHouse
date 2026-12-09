#include <GPU/QueryPlan/GPUOptimizations.h>

#if USE_GPU

#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <GPU/QueryPlan/GPUAggregatingStep.h>
#include <GPU/QueryPlan/GPUExpressionStep.h>
#include <GPU/QueryPlan/GPUFilterStep.h>
#include <GPU/QueryPlan/GPUToHostStep.h>
#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>
#include <GPU/QueryPlan/ReadFromGPUCompressedColumns.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Common/assert_cast.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>

#include <Access/EnabledRowPolicies.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <GPU/GPUDevice.h>
#include <GPU/GPUExpressionCompiler.h>
#include <GPU/GPUColumns.h>
#include <GPU/GPUTypeMapping.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <set>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

namespace
{

#define GPU_COMPRESSED_REFUSE(reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not aggregating compressed columns on the device: {}", (reason)); \
        return {}; \
    } while (false)

}

namespace Setting
{
    extern const SettingsBool allow_experimental_gpu_aggregation;
    extern const SettingsBool allow_experimental_gpu_filtered_read;
    extern const SettingsFloat gpu_filtered_read_max_selectivity;
    extern const SettingsUInt64 gpu_aggregation_batch_bytes;
    extern const SettingsUInt64 gpu_aggregation_readers;
    extern const SettingsBool gpu_aggregation_hash_table;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsInt64 max_partitions_to_read;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsUInt64 max_bytes_to_read_leaf;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode_leaf;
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

constexpr size_t max_rows_per_part = (1UL << 31) - 1;

SharedHeader headerOf(const std::vector<NameAndTypePair> & columns)
{
    ColumnsWithTypeAndName header;
    header.reserve(columns.size());
    for (const auto & column : columns)
        header.emplace_back(column.type, column.name);
    return std::make_shared<const Block>(Block(std::move(header)));
}

struct ReducedAggregates
{
    Names keys;
    Names arguments;
    std::vector<GPU::GPUAggregationKind> aggregations;
};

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

/// The names on the device of the `sum` and the `count` of a `sumCount`.
String sumOfSumCount(const String & name)
{
    return "__sum_of_" + name;
}

String countOfSumCount(const String & name)
{
    return "__count_of_" + name;
}

/// The groups the device emits: the keys, then its aggregates, of a `sumCount` its `sum` and its `count`.
SharedHeader deviceGroupsOf(const AggregatingStep & aggregating)
{
    const Aggregator::Params & params = aggregating.getParams();
    const Block & output = *aggregating.getOutputHeader();
    ColumnsWithTypeAndName groups(output.begin(), output.begin() + params.keys.size());
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const ColumnWithTypeAndName & column = output.getByPosition(params.keys.size() + i);
        if (const auto elements = sumCountElements(params.aggregates[i]))
        {
            groups.emplace_back((*elements)[0], sumOfSumCount(column.name));
            groups.emplace_back((*elements)[1], countOfSumCount(column.name));
            continue;
        }
        groups.push_back(column);
    }
    return std::make_shared<const Block>(Block(std::move(groups)));
}

/// The aggregations of the aggregates, if the device computes each of them on its own: a `count` of no argument and every
/// other aggregate of one, without parameters; of a `sumCount`, a `sum`, which its `count` follows on the device.
std::optional<std::vector<GPU::GPUAggregationKind>> gpuAggregationsOf(const Aggregator::Params & params)
{
    std::vector<GPU::GPUAggregationKind> aggregations;
    aggregations.reserve(params.aggregates.size());

    for (const auto & aggregate : params.aggregates)
    {
        if (sumCountElements(aggregate))
        {
            aggregations.push_back(GPU::GPUAggregationKind::Sum);
            continue;
        }
        if (!aggregate.parameters.empty())
            return {};

        const auto aggregation = GPU::aggregationOf(aggregate.function->getName());
        if (!aggregation)
            return {};

        /// A `count` of no argument, and every other aggregate of one.
        if (aggregate.argument_names.size() != (*aggregation == GPU::GPUAggregationKind::Count ? 0 : 1))
            return {};

        aggregations.push_back(*aggregation);
    }

    return aggregations;
}

std::optional<ReducedAggregates> collectReducedAggregates(const AggregatingStep & aggregating)
{
    const Aggregator::Params & params = aggregating.getParams();

    if (params.aggregates.empty())
        GPU_COMPRESSED_REFUSE("the aggregation has no aggregate functions");

    if (params.only_merge || params.overflow_row || params.max_rows_to_group_by != 0)
        GPU_COMPRESSED_REFUSE("the aggregation merges states, has an overflow row or a group limit");

    auto aggregations = gpuAggregationsOf(params);
    if (!aggregations)
        GPU_COMPRESSED_REFUSE("an aggregate the device cannot reduce by on its own");

    /// A `count` has none.
    Names arguments;
    arguments.reserve(params.aggregates.size());

    for (const auto & aggregate : params.aggregates)
        if (!aggregate.argument_names.empty())
            arguments.push_back(aggregate.argument_names.front());

    return ReducedAggregates{.keys = params.keys, .arguments = std::move(arguments), .aggregations = std::move(*aggregations)};
}

std::optional<String> passedThroughInputName(const ActionsDAG & dag, const String & name)
{
    const auto * node = dag.tryFindInOutputs(name);
    if (!node)
        return {};

    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();

    if (node->type != ActionsDAG::ActionType::INPUT)
        return {};

    return node->result_name;
}

/// An aggregated argument that an expression between the aggregation and the read computes, and the device computes
/// in its place: of the columns that `input_keys` name in `MatchedChain::read_names`.
struct ComputedArgument
{
    GPU::CompiledGPUExpression compiled;
    Names input_keys;
};

struct MatchedChain
{
    ReadFromMergeTree * reading = nullptr;
    std::unordered_map<String, String> read_names;
    std::unordered_map<String, ComputedArgument> computed;
};

std::optional<MatchedChain> matchChain(QueryPlan::Node & aggregating_node, const Names & keys, const Names & arguments)
{
    MatchedChain matched;

    for (const auto & key : keys)
        matched.read_names[key] = key;
    for (const auto & argument : arguments)
        matched.read_names[argument] = argument;

    const NameSet key_names(keys.begin(), keys.end());

    QueryPlan::Node * current = &aggregating_node;

    while (true)
    {
        if (current->children.size() != 1)
            GPU_COMPRESSED_REFUSE("a step with other than one input below the aggregation");

        QueryPlan::Node * child = current->children.front();
        IQueryPlanStep * step = child->step.get();

        if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
        {
            matched.reading = reading;
            return matched;
        }

        if (typeid_cast<FilterStep *>(step))
            GPU_COMPRESSED_REFUSE("a filter between the aggregation and the read");

        const auto * expression = typeid_cast<ExpressionStep *>(step);
        if (!expression)
            GPU_COMPRESSED_REFUSE("a step that is neither an expression nor the read of a MergeTree table");

        if (!expression->getTransformTraits().preserves_number_of_rows)
            GPU_COMPRESSED_REFUSE("an expression that does not preserve the number of rows");

        const ActionsDAG & dag = expression->getExpression();

        std::vector<std::pair<String, String>> inputs_of_computed;
        for (auto it = matched.read_names.begin(); it != matched.read_names.end();)
        {
            auto & [traced, name] = *it;
            if (const auto input_name = passedThroughInputName(dag, name))
            {
                name = *input_name;
                ++it;
                continue;
            }

            /// An aggregated argument the device can compute, of columns this step passes through from below.
            const bool is_argument = !key_names.contains(traced) && !matched.computed.contains(traced) && traced.find('\n') == String::npos;
            if (!is_argument)
                GPU_COMPRESSED_REFUSE("an expression that computes a key or the input of a computed argument instead of passing it through");

            String refusal;
            auto compiled = GPU::compileGPUExpression(dag, name, refusal);
            if (!compiled)
                GPU_COMPRESSED_REFUSE("an expression that computes an aggregated column the device does not: " + refusal);

            ComputedArgument computed{.compiled = std::move(*compiled), .input_keys = {}};
            for (size_t i = 0; i < computed.compiled.columns.size(); ++i)
            {
                computed.input_keys.push_back(traced + "\n" + std::to_string(i));
                inputs_of_computed.emplace_back(computed.input_keys.back(), computed.compiled.columns[i].name);
            }
            matched.computed.emplace(traced, std::move(computed));
            it = matched.read_names.erase(it);
        }

        /// From the inputs of this step, so the next one down maps them further.
        for (auto & [traced, name] : inputs_of_computed)
            matched.read_names.emplace(std::move(traced), std::move(name));

        current = child;
    }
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


/// What the device reads, computes and aggregates: the columns by their names in the read.
struct ReadColumns
{
    std::vector<NameAndTypePair> keys;
    /// The columns the aggregates and the computed arguments are of, once each.
    std::vector<NameAndTypePair> values;
    std::vector<GPUExpressionStep::Expression> derived;
    std::vector<GPUAggregatingStep::Aggregate> aggregates;
};

std::optional<ReadColumns> matchReducedColumns(
    const AggregatingStep & aggregating,
    const ReadFromMergeTree & reading,
    const std::unordered_map<String, String> & read_names,
    const std::unordered_map<String, ComputedArgument> & computed,
    const Names & keys,
    const std::vector<GPU::GPUAggregationKind> & aggregations)
{
    const Block & read_header = *reading.getOutputHeader();
    const StorageMetadataPtr metadata = reading.getStorageMetadata();
    const ColumnsDescription & table_columns = metadata->getColumns();

    const auto & aggregates = aggregating.getParams().aggregates;

    NameSet key_names;
    ReadColumns matched;

    for (const auto & key : keys)
    {
        const auto read_name = read_names.find(key);
        if (read_name == read_names.end())
            GPU_COMPRESSED_REFUSE("a key column the descent did not translate");

        const String & name = read_name->second;

        const ColumnWithTypeAndName * read_column = read_header.findByName(name);
        if (!read_column)
            GPU_COMPRESSED_REFUSE("a key column that is not in the read step's header");

        if (metadata->virtuals.has(name))
            GPU_COMPRESSED_REFUSE("a key column that is a virtual column");

        if (!table_columns.hasPhysical(name))
            GPU_COMPRESSED_REFUSE("a key column that is not a stored column of the table");

        if (!table_columns.getPhysical(name).type->equals(*read_column->type))
            GPU_COMPRESSED_REFUSE("a key column whose type differs from the table's");

        if (!deviceExpandsColumnCodec(table_columns, name))
            GPU_COMPRESSED_REFUSE("a key column with a CODEC of its own the device does not expand");

        if (!key_names.insert(name).second)
            GPU_COMPRESSED_REFUSE("a column that is a key twice over");

        matched.keys.emplace_back(name, read_column->type);
    }

    /// The device reads a column once, however many aggregates are of it.
    NameSet value_names;
    const auto add_value = [&](const String & name, const DataTypePtr & type)
    {
        if (value_names.insert(name).second)
            matched.values.emplace_back(name, type);
    };

    DataTypes argument_types;
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const auto & aggregate = aggregates[i];
        const GPU::GPUAggregationKind aggregation = aggregations[i];

        if (aggregate.argument_names.empty())
        {
            matched.aggregates.push_back({.aggregation = aggregation, .argument = std::nullopt, .description = aggregate.column_name});
            argument_types.push_back(nullptr);
            continue;
        }

        const String & argument = aggregate.argument_names.front();
        if (const auto same = std::ranges::find(matched.derived, argument, &GPUExpressionStep::Expression::name); same != matched.derived.end())
        {
            argument_types.push_back(same->compiled.result_type);
            matched.aggregates.push_back({.aggregation = aggregation, .argument = argument, .description = aggregate.column_name});
            continue;
        }

        if (const auto computed_argument = computed.find(argument); computed_argument != computed.end())
        {
            /// Of the columns of the read, which it names as the expression below the aggregation names them.
            GPU::CompiledGPUExpression compiled = computed_argument->second.compiled;
            for (size_t input = 0; input < compiled.columns.size(); ++input)
            {
                const auto input_name = read_names.find(computed_argument->second.input_keys[input]);
                if (input_name == read_names.end())
                    GPU_COMPRESSED_REFUSE("a column of a computed argument the descent did not translate");
                const String & name = input_name->second;

                const ColumnWithTypeAndName * read_column = read_header.findByName(name);
                if (!read_column || metadata->virtuals.has(name) || !table_columns.hasPhysical(name))
                    GPU_COMPRESSED_REFUSE("a column of a computed argument that is not a stored column the read produces");
                if (!table_columns.getPhysical(name).type->equals(*read_column->type) || !GPU::columnTypeOf(*read_column->type)
                    || GPU::isStringKey(*read_column->type))
                    GPU_COMPRESSED_REFUSE("a column of a computed argument that is not a stored column of a fixed width");
                if (!deviceExpandsColumnCodec(table_columns, name))
                    GPU_COMPRESSED_REFUSE("a column of a computed argument with a CODEC of its own the device does not expand");
                if (key_names.contains(name))
                    GPU_COMPRESSED_REFUSE("a column that is both a key and the input of a computed argument");
                if (!compiled.columns[input].type->equals(*read_column->type))
                    GPU_COMPRESSED_REFUSE("a column of a computed argument of another type than the read produces");

                add_value(name, read_column->type);
                compiled.columns[input].name = name;
            }

            if (read_header.has(argument))
                GPU_COMPRESSED_REFUSE("a computed argument of the name of a column the read produces");

            argument_types.push_back(compiled.result_type);
            matched.derived.push_back({.compiled = std::move(compiled), .name = argument});
            matched.aggregates.push_back({.aggregation = aggregation, .argument = argument, .description = aggregate.column_name});
            continue;
        }

        const auto read_name = read_names.find(argument);
        if (read_name == read_names.end())
            GPU_COMPRESSED_REFUSE("an aggregated column the descent did not translate");

        const String & name = read_name->second;

        const ColumnWithTypeAndName * read_column = read_header.findByName(name);
        if (!read_column)
            GPU_COMPRESSED_REFUSE("an aggregated column that is not in the read step's header");

        if (metadata->virtuals.has(name))
            GPU_COMPRESSED_REFUSE("an aggregated column that is a virtual column");

        if (!table_columns.hasPhysical(name))
            GPU_COMPRESSED_REFUSE("an aggregated column that is not a stored column of the table");

        const DataTypePtr & type = read_column->type;
        if (!table_columns.getPhysical(name).type->equals(*type))
            GPU_COMPRESSED_REFUSE("an aggregated column whose type differs from the table's");

        if (!deviceExpandsColumnCodec(table_columns, name))
            GPU_COMPRESSED_REFUSE("an aggregated column with a CODEC of its own the device does not expand");

        if (key_names.contains(name))
            GPU_COMPRESSED_REFUSE("a column that is both a key and an aggregated column");

        add_value(name, type);
        argument_types.push_back(type);
        matched.aggregates.push_back({.aggregation = aggregation, .argument = name, .description = aggregate.column_name});
    }

    for (const auto & read_column : read_header)
    {
        if (key_names.contains(read_column.name))
        {
            if (!GPU::isStringKey(*read_column.type) && !GPU::keyElementTypeOf(*read_column.type))
                GPU_COMPRESSED_REFUSE("a key column of a type the device has no element type for");
            continue;
        }

        if (!GPU::columnTypeOf(*read_column.type))
            GPU_COMPRESSED_REFUSE("a column of a type the device has no element type for");

        if (!value_names.contains(read_column.name))
            GPU_COMPRESSED_REFUSE("the read produces a column nothing aggregates or groups by");
    }

    if (matched.values.empty())
        GPU_COMPRESSED_REFUSE("an aggregation of no column");

    DataTypes key_types;
    for (const auto & key : matched.keys)
        key_types.push_back(key.type);

    /// Of the device: of a `sumCount`, its `sum` and its `count`.
    std::vector<GPUAggregatingStep::Aggregate> device_aggregates;
    std::vector<GPU::GPUAggregationKind> device_aggregations;
    DataTypes device_argument_types;
    DataTypes result_types;
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        if (const auto elements = sumCountElements(aggregates[i]))
        {
            /// The `count` of a column is of its rows, but of a `Nullable` one, whose `sumCount` is of the rows not null.
            if (argument_types[i]->isNullable())
                GPU_COMPRESSED_REFUSE("a `sumCount` of a `Nullable` column");
            device_aggregates.push_back(
                {.aggregation = GPU::GPUAggregationKind::Sum, .argument = matched.aggregates[i].argument, .description = sumOfSumCount(aggregates[i].column_name)});
            device_aggregates.push_back(
                {.aggregation = GPU::GPUAggregationKind::Count, .argument = std::nullopt, .description = countOfSumCount(aggregates[i].column_name)});
            device_aggregations.insert(device_aggregations.end(), {GPU::GPUAggregationKind::Sum, GPU::GPUAggregationKind::Count});
            device_argument_types.insert(device_argument_types.end(), {argument_types[i], nullptr});
            result_types.insert(result_types.end(), elements->begin(), elements->end());
            continue;
        }
        device_aggregates.push_back(std::move(matched.aggregates[i]));
        device_aggregations.push_back(aggregations[i]);
        device_argument_types.push_back(argument_types[i]);
        result_types.push_back(aggregates[i].function->getResultType());
    }
    matched.aggregates = std::move(device_aggregates);

    if (!GPU::canAggregateOnDevice(key_types, device_argument_types, result_types, device_aggregations))
        GPU_COMPRESSED_REFUSE("keys or aggregated columns of types the device does not group by");

    /// The read groups the rows by cuDF also without keys, which sums a `Float32` into a `Float32`, where ClickHouse sums it
    /// into a `Float64`.
    for (size_t i = 0; i < device_aggregations.size(); ++i)
    {
        if (device_aggregations[i] == GPU::GPUAggregationKind::Sum && device_argument_types[i]
            && GPU::elementTypeOf(*device_argument_types[i]) == GPU::GPUElementType::Float32)
            GPU_COMPRESSED_REFUSE("a sum of a Float32, which cuDF groups into a Float32");
    }

    return matched;
}

/// The `PREWHERE` of the read as an expression for the device, when the read has one and the
/// device can evaluate it. The read's header is without the predicate's column, so the columns the
/// predicate reads come along as a group of their own; `readIsOfWholeParts` still holds, since a
/// `PREWHERE` filters rows, not parts.
struct DeviceFilter
{
    GPU::CompiledGPUExpression compiled;
    /// The predicate as the plan names it.
    String description;
};

struct MatchedFilter
{
    std::optional<DeviceFilter> filter;
};

std::optional<MatchedFilter> matchPrewhere(const ReadFromMergeTree & reading)
{
    const PrewhereInfoPtr prewhere = reading.getPrewhereInfo();
    if (!prewhere)
        return MatchedFilter{};

    if (!prewhere->need_filter)
        GPU_COMPRESSED_REFUSE("a PREWHERE that does not filter");

    if (!prewhere->remove_prewhere_column)
        GPU_COMPRESSED_REFUSE("a PREWHERE whose column the read keeps");

    /// The read's other outputs are the `PREWHERE`'s outputs, which must be its inputs as they
    /// are for the read's header to name stored columns.
    for (const ActionsDAG::Node * output : prewhere->prewhere_actions.getOutputs())
    {
        if (output->result_name == prewhere->prewhere_column_name)
            continue;
        if (output->type != ActionsDAG::ActionType::INPUT)
            GPU_COMPRESSED_REFUSE("a PREWHERE that computes a column besides its predicate");
    }

    String refusal;
    auto compiled = GPU::compileGPUFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, refusal);
    if (!compiled)
        GPU_COMPRESSED_REFUSE("a PREWHERE the device does not evaluate: " + refusal);

    const StorageMetadataPtr metadata = reading.getStorageMetadata();
    const ColumnsDescription & table_columns = metadata->getColumns();

    for (const auto & column : compiled->columns)
    {
        if (metadata->virtuals.has(column.name))
            GPU_COMPRESSED_REFUSE("a PREWHERE over a virtual column");

        if (!table_columns.hasPhysical(column.name))
            GPU_COMPRESSED_REFUSE("a PREWHERE over a column that is not a stored column of the table");

        if (!table_columns.getPhysical(column.name).type->equals(*column.type))
            GPU_COMPRESSED_REFUSE("a PREWHERE over a column whose type differs from the table's");

        if (!deviceExpandsColumnCodec(table_columns, column.name))
            GPU_COMPRESSED_REFUSE("a PREWHERE over a column with a CODEC of its own the device does not expand");
    }

    return MatchedFilter{DeviceFilter{
        .compiled = std::move(*compiled),
        .description = prewhere->prewhere_column_name,
    }};
}

bool readIsOfWholeParts(const ReadFromMergeTree & reading)
{
    /// A row-level filter drops rows, and a filtered part's result is not the result over its
    /// whole column. A filter pushed into the read as `filter_actions_dag` only prunes what is
    /// read, which `matchParts` sees; a `PREWHERE` is `matchPrewhere`'s to take or refuse.
    /// Each of the last two has a deferred form that a lazy `FINAL` plan leaves behind.
    if (reading.getRowLevelFilter())
        GPU_COMPRESSED_REFUSE("a row-level filter in the read");

    if (reading.getDeferredPrewhereInfo() || reading.getDeferredRowLevelFilter())
        GPU_COMPRESSED_REFUSE("a deferred PREWHERE or row-level filter in the read");

    /// `FINAL` collapses rows across parts, so the rows of the parts are not those of the table.
    /// Sampling reads a fraction of each part and scales the result.
    if (reading.isQueryWithFinal() || reading.isQueryWithSampling())
        GPU_COMPRESSED_REFUSE("the read is FINAL or sampled");

    /// Reads that produce something other than the table's stored columns: a direct read from a
    /// text index adds virtual columns, a vector search replaces a column with `_distance` or
    /// filters rows by a candidate list, and a top-k read filters by a threshold.
    if (!reading.getIndexReadTasks().empty() || reading.getVectorSearchParameters() || reading.isVectorColumnReplaced())
        GPU_COMPRESSED_REFUSE("the read is from an index or a vector search");

    if (reading.isSelectedForTopKFilterOptimization())
        GPU_COMPRESSED_REFUSE("the read is filtered by a top-k threshold");

    if (!reading.getProjectionIndexReadDescription().read_ranges.empty())
        GPU_COMPRESSED_REFUSE("the read uses a projection index");

    /// A read with an output port per partition feeds several aggregations rather than one.
    if (reading.willOutputEachPartitionThroughSeparatePort())
        GPU_COMPRESSED_REFUSE("the read outputs each partition through its own port");

    /// Every replica would reduce every part it is given, and the coordination that keeps them from
    /// reading the same rows twice is in the reader this replaces.
    if (reading.isParallelReadingFromReplicas() || reading.isParallelReadingEnabled() || reading.getDistributedReadBucketCount() > 0)
        GPU_COMPRESSED_REFUSE("the read is distributed across replicas");

    /// A `UNIQUE KEY` table filters rows by a delete bitmap while reading, which the sequential
    /// source that fills the cache does not apply.
    if (reading.getStorageMetadata()->hasUniqueKey())
        GPU_COMPRESSED_REFUSE("the table has a UNIQUE KEY");

    return true;
}

/// Whether the query around the read is one whose answer does not depend on how much was read -
/// because on a cache hit nothing is.
bool queryLimitsAllowReading(const ReadFromMergeTree & reading)
{
    const ContextPtr context = reading.getContext();
    const Settings & settings = context->getSettingsRef();

    /// `ReadFromGPUCompressedColumns` has no serialization, so it must not end up in a plan that is
    /// sent somewhere.
    if (settings[Setting::serialize_query_plan])
        GPU_COMPRESSED_REFUSE("`serialize_query_plan` is on");

    /// A transaction can see Outdated parts, and what it may see is decided by the reader.
    if (context->getCurrentTransaction())
        GPU_COMPRESSED_REFUSE("the query is in a transaction");

    /// These bound how much a query may read, and on a cache hit it reads nothing - so the same
    /// query would throw on the run that fills the cache and succeed on the next one. Refusing the
    /// optimization keeps the limit meaning what it says.
    if (settings[Setting::max_rows_to_read] != 0 || settings[Setting::max_bytes_to_read] != 0
        || settings[Setting::max_rows_to_read_leaf] != 0 || settings[Setting::max_bytes_to_read_leaf] != 0)
        GPU_COMPRESSED_REFUSE("a limit on how much may be read is set");

    /// With `break`, a query that runs out of time stops reading and returns what it has. A part
    /// whose read stopped half way has no partial answer here - the row the source emits claims to
    /// be the result over that part's every row - so this path only takes queries whose time limit
    /// throws.
    if (settings[Setting::timeout_overflow_mode] != OverflowMode::THROW
        || settings[Setting::timeout_overflow_mode_leaf] != OverflowMode::THROW)
        GPU_COMPRESSED_REFUSE("`timeout_overflow_mode` is not `throw`");

    /// The rewrite bypasses the reader's `checkLimits`, so mirror the two things it establishes:
    /// `max_concurrent_queries`, which needs a holder kept for the length of the execution that
    /// this pass has nowhere to put, and `max_partitions_to_read`, which the reader would have
    /// thrown `TOO_MANY_PARTITIONS` for.
    const auto & data_settings = *reading.getMergeTreeData().getSettings();

    if (data_settings[MergeTreeSetting::max_concurrent_queries] > 0)
        GPU_COMPRESSED_REFUSE("the table has `max_concurrent_queries` set");

    const Int64 max_partitions_to_read = settings[Setting::max_partitions_to_read].changed
        ? settings[Setting::max_partitions_to_read]
        : data_settings[MergeTreeSetting::max_partitions_to_read];

    if (max_partitions_to_read > 0)
    {
        std::set<String> partitions;
        for (const auto & part_with_ranges : reading.getParts())
        {
            partitions.insert(part_with_ranges.data_part->info.getPartitionId());
            if (partitions.size() > static_cast<size_t>(max_partitions_to_read))
                GPU_COMPRESSED_REFUSE("the read is over more than `max_partitions_to_read` partitions");
        }
    }

    /// A row policy filters rows that a part's whole result ignores. Without a database name the
    /// policy cannot be looked up, so that case is refused rather than assumed to be empty.
    const StorageID storage_id = reading.getStorageID();
    if (!storage_id.hasDatabase())
        GPU_COMPRESSED_REFUSE("the table has no database name to look a row policy up by");

    if (const auto row_policy_filter = context->getRowPolicyFilter(
            storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
        row_policy_filter && !row_policy_filter->isAlwaysTrue())
        GPU_COMPRESSED_REFUSE("a row policy applies to the table");

    return true;
}

/// The parts to read, in the ranges of marks the indexes left of them.
/// `gpu_aggregation_readers`, or as many as the read on the CPU would have.
size_t readersOf(const ReadFromMergeTree & reading, const Context & context)
{
    if (const size_t readers = context.getSettingsRef()[Setting::gpu_aggregation_readers])
        return readers;
    return std::max<size_t>(reading.getNumStreams(), 1);
}

std::optional<RangesInDataParts> matchParts(
    const ReadFromMergeTree & reading, const RangesInDataParts & parts_with_ranges, const std::vector<NameAndTypePair> & columns)
{
    const MergeTreeData::MutationsSnapshotPtr & mutations = reading.getMutationsSnapshot();

    if (!mutations)
        GPU_COMPRESSED_REFUSE("the read has no mutations snapshot");

    if (mutations->hasDataMutations() || mutations->hasAlterMutations() || mutations->hasMetadataMutations()
        || mutations->hasPatchParts() || mutations->hasLightweightDeletedMask())
        GPU_COMPRESSED_REFUSE("the table has mutations, patch parts or a lightweight delete mask");

    if (reading.getMergeTreeData().hasEnabledMaskingPolicies(reading.getContext()))
        GPU_COMPRESSED_REFUSE("a masking policy applies to the table");

    RangesInDataParts parts;
    parts.reserve(parts_with_ranges.size());

    for (const auto & part_with_ranges : parts_with_ranges)
    {
        const DataPartPtr & part = part_with_ranges.data_part;
        if (!part)
            GPU_COMPRESSED_REFUSE("a part without a data part object");

        if (part->isProjectionPart() || part_with_ranges.parent_part)
            GPU_COMPRESSED_REFUSE("a projection part");


        if (part->hasLightweightDelete())
            GPU_COMPRESSED_REFUSE("a part with a lightweight delete mask");

        if (!mutations->getOnFlyMutationCommandsForPart(part).empty() || !mutations->getPatchesForPart(part).empty())
            GPU_COMPRESSED_REFUSE("a part with an on-the-fly mutation or a patch");

        if (part->rows_count > max_rows_per_part)
            GPU_COMPRESSED_REFUSE("a part with more rows than the device can view at once");

        if (part->rows_count == 0)
            continue;

        if (part->getType() != MergeTreeDataPartType::Wide && part->getType() != MergeTreeDataPartType::Compact)
            GPU_COMPRESSED_REFUSE("a part that is neither wide nor compact");

        if (!part->default_codec || !GPU::codecOf(part->default_codec->getMethodByte()))
            GPU_COMPRESSED_REFUSE("a part written with a codec the device cannot expand");

        /// A column's `.bin` file holds every value of the part only under the default
        /// serialization: a sparse one leaves the default values out and keeps their positions in
        /// a stream of its own.
        const auto part_stores = [&](const NameAndTypePair & column)
        {
            const auto part_column = part->tryGetColumn(column.name);
            if (!part_column || !part_column->type->equals(*column.type))
                return false;
            if (!part->hasColumnFiles(*part_column))
                return false;
            return part->getSerialization(column.name)->getKindStack() == ISerialization::KindStack{ISerialization::Kind::DEFAULT};
        };

        /// The device reads a string's bytes from its own file and their sizes from the `.size` stream
        /// beside it, which parts written before `string_serialization_version` was `with_size_stream`
        /// do not have: their sizes are inline, a varint before each string.
        const auto part_stores_sizes = [&](const NameAndTypePair & column)
        {
            if (!GPU::isStringKey(*column.type))
                return true;
            ISerialization::SubstreamPath sizes_path;
            sizes_path.push_back(ISerialization::Substream::StringSizes);
            return IMergeTreeDataPart::getStreamNameForColumn(column, sizes_path, ".bin", part->checksums, part->storage.getSettings()).has_value();
        };

        for (const auto & column : columns)
        {
            if (part->getType() == MergeTreeDataPartType::Compact && GPU::isStringKey(*column.type))
                GPU_COMPRESSED_REFUSE("a string column of a compact part");
            if (!part_stores(column))
                GPU_COMPRESSED_REFUSE("a part that does not store a column read with the table's type and the default serialization");
            if (!part_stores_sizes(column))
                GPU_COMPRESSED_REFUSE("a part that keeps the sizes of a string read inline rather than in a stream of their own");
        }

        /// Of a part written without `compress_per_column_in_compact_parts`, a block of `data.bin` holds every column of a
        /// granule, of which the device would take pieces with gaps between them.
        if (part->getType() == MergeTreeDataPartType::Compact && !MergeTreeCompressedColumnsReader::compactBlocksHoldOneColumn(*part, columns, reading.getReaderSettings()))
            GPU_COMPRESSED_REFUSE("a compact part whose blocks hold more than one column of a granule");

        parts.push_back(part_with_ranges);
    }

    return parts;
}

#define GPU_IN_ORDER_REFUSE(reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not aggregating in the order of the keys: {}", (reason)); \
        return false; \
    } while (false)

/// Whether the device may group the batches of the read in the order of the keys, see `GPU::CudfSortedGroupBy`: the keys
/// are the first columns of the primary key, of a fixed width, and the parts cover ranges of them that do not overlap, so
/// that a key is in one part only, sorted. The first and the last row of a part are in its index, of its final mark. Ranges of
/// the first columns of the keys that do not overlap are enough, as an index in memory may be without the others.
bool aggregatesInOrder(const ReadFromMergeTree & reading, const std::vector<NameAndTypePair> & keys, const RangesInDataParts & parts)
{
    if (keys.empty())
        GPU_IN_ORDER_REFUSE("no keys");
    const KeyDescription & primary_key_description = reading.getStorageMetadata()->getPrimaryKey();
    const Names & primary_key = primary_key_description.column_names;
    /// Of a key `DESC`, the rows of a part go from its greatest to its least value of it.
    const std::vector<bool> & reverse = primary_key_description.reverse_flags;
    if (primary_key.size() < keys.size())
        GPU_IN_ORDER_REFUSE("more keys than the primary key has columns");
    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (std::ranges::none_of(keys, [&](const NameAndTypePair & key) { return key.name == primary_key[i]; }))
            GPU_IN_ORDER_REFUSE("the keys are not the first columns of the primary key");
    }
    for (const auto & key : keys)
    {
        if (GPU::isStringKey(*key.type))
            GPU_IN_ORDER_REFUSE("a key of varying width");
    }

    /// The first and the last key of each part, as the rows of its index.
    struct Range
    {
        IMergeTreeDataPart::IndexPtr index;
        size_t last = 0;
    };
    std::vector<Range> ranges;
    size_t compared_keys = keys.size();
    for (const auto & part : parts)
    {
        const auto & granularity = *part.data_part->index_granularity;
        if (!granularity.hasFinalMark())
            GPU_IN_ORDER_REFUSE("a part without a final mark, whose index does not have its last row");
        auto index = part.data_part->getIndex();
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
    auto compiled = GPU::compileGPUFilter(filter.getExpression(), filter.getFilterColumnName(), refusal);
    if (!compiled)
    {
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: {}", refusal);
        return;
    }

    QueryPlan::Node & groups = *to_host.children.front();
    const Block & header = *groups.step->getOutputHeader();
    for (const auto & column : compiled->columns)
    {
        const auto * group_column = header.findByName(column.name);
        if (!group_column)
        {
            LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: a column the groups do not have");
            return;
        }
        if (!group_column->type->equals(*column.type) || GPU::isStringKey(*group_column->type) || !GPU::filterElementTypeOf(*group_column->type))
        {
            LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: a column of a type the device does not compare");
            return;
        }
    }

    auto & having = nodes.emplace_back();
    having.step = std::make_unique<GPUFilterStep>(groups.step->getOutputHeader(), std::move(*compiled), filter.getFilterColumnName());
    having.step->setStepDescription("HAVING on the device", settings.max_step_description_length);
    having.children = {&groups};
    to_host.children = {&having};
}

}

namespace
{

/// The row an aggregation without keys emits where no row is aggregated: the result of each aggregate over no rows.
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

/// The aggregation of the node, if the device can compute it: final values of one aggregation, of aggregates and keys
/// the device computes. The rest of what it takes is matched below.
const AggregatingStep * aggregationOnDevice(const QueryPlan::Node & node, const QueryPlanOptimizationSettings & settings)
{
    const auto * aggregating = typeid_cast<const AggregatingStep *>(node.step.get());
    if (!aggregating || node.children.size() != 1 || !settings.gpu_aggregation)
        return nullptr;

    if (!aggregating->isFinal() || aggregating->isGroupingSets() || aggregating->isGroupByUseNulls() || aggregating->isMergingSkipped()
        || !aggregating->getGroupBySortDescription().empty() || aggregating->explicitSortingRequired())
        return nullptr;

    return aggregating;
}

}

bool optimizeAggregationFromGPUCompressedColumns(
    QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    /// The plan is optimized from the top down, so the aggregation below a `HAVING` is made into steps on the GPU here.
    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()); filter && node.children.size() == 1)
    {
        QueryPlan::Node & child = *node.children.front();
        if (!aggregationOnDevice(child, settings) || !optimizeAggregationFromGPUCompressedColumns(child, nodes, settings))
            return false;
        /// Below the tuples of `sumCount`, if there are any, which the device does not filter by.
        QueryPlan::Node & to_host = typeid_cast<const GPUToHostStep *>(child.step.get()) ? child : *child.children.front();
        pushGroupFilterToDevice(*filter, to_host, nodes, settings);
        return true;
    }

    if (settings.make_distributed_plan || settings.enable_parallel_replicas)
        GPU_COMPRESSED_REFUSE("the plan is being made distributed");

    if (settings.force_use_projection || !settings.force_projection_name.empty())
        GPU_COMPRESSED_REFUSE("the query insists on using a projection");

    const AggregatingStep * aggregating = aggregationOnDevice(node, settings);
    if (!aggregating)
        return false;

    const auto reduced = collectReducedAggregates(*aggregating);
    if (!reduced)
        return false;

    auto chain = matchChain(node, reduced->keys, reduced->arguments);
    if (!chain)
        return false;

    ReadFromMergeTree * reading = chain->reading;
    const ContextPtr context = reading->getContext();

    if (!context->getSettingsRef()[Setting::allow_experimental_gpu_aggregation])
        GPU_COMPRESSED_REFUSE("`allow_experimental_gpu_aggregation` is off");

    if (!readIsOfWholeParts(*reading))
        return false;

    auto columns = matchReducedColumns(*aggregating, *reading, chain->read_names, chain->computed, reduced->keys, reduced->aggregations);
    if (!columns)
        return false;

    auto filter = matchPrewhere(*reading);
    if (!filter)
        return false;

    if (!reading->getAnalyzedResult())
        reading->setAnalyzedResult(reading->selectRangesToRead());

    /// The device reads the ranges itself, where the skip indexes that the read applies to the granules it reads are not.
    const auto analysis = reading->selectRangesToReadApplyingSkipIndexes();
    if (!analysis)
        GPU_COMPRESSED_REFUSE("the read has no analyzed result");

    if (!analysis->isUsable())
        GPU_COMPRESSED_REFUSE("the read exceeded its row limits");

    if (!queryLimitsAllowReading(*reading))
        return false;

    if (analysis->readFromProjection())
        GPU_COMPRESSED_REFUSE("the read is from a projection");

    if (analysis->sampling.use_sampling || analysis->sampling.read_nothing)
        GPU_COMPRESSED_REFUSE("the read is sampled");

    /// The keys, the values, then the columns of the filter that are neither.
    std::vector<NameAndTypePair> read_columns = columns->keys;
    read_columns.insert(read_columns.end(), columns->values.begin(), columns->values.end());
    if (filter->filter)
    {
        for (const auto & column : filter->filter->compiled.columns)
        {
            if (std::ranges::none_of(read_columns, [&](const auto & read) { return read.name == column.name; }))
                read_columns.push_back(column);
        }
    }

    auto parts = matchParts(*reading, analysis->parts_with_ranges, read_columns);
    if (!parts)
        return false;

    LOG_DEBUG(
        getLogger("GPUCompressedColumns"),
        "Aggregating compressed columns on the device: {} parts, {} of them in ranges of marks, {} keys, {} columns{}",
        parts->size(),
        std::ranges::count_if(
            *parts, [](const RangesInDataPart & part) { return part.getRowsCount() != part.data_part->rows_count; }),
        columns->keys.size(),
        columns->values.size(),
        filter->filter ? ", a PREWHERE over " + std::to_string(filter->filter->compiled.columns.size()) + " columns" : "");

    const Aggregator::Params & params = aggregating->getParams();
    std::optional<Columns> result_over_no_rows;
    if (columns->keys.empty() && !params.empty_result_for_aggregation_by_empty_set)
        result_over_no_rows = resultOverNoRows(params);

    const bool in_order = aggregatesInOrder(*reading, columns->keys, *parts);

    const auto add_node = [&](QueryPlanStepPtr step, QueryPlan::Node * child, const String & description)
    {
        auto & added = nodes.emplace_back();
        step->setStepDescription(description, settings.max_step_description_length);
        added.step = std::move(step);
        if (child)
            added.children = {child};
        return &added;
    };

    QueryPlan::Node * top = add_node(
        std::make_unique<ReadFromGPUCompressedColumns>(
            headerOf(read_columns),
            std::move(*parts),
            reading->getStorageSnapshot(),
            context,
            reading->getQueryInfo().storage_limits,
            context->getSettingsRef()[Setting::gpu_aggregation_batch_bytes],
            readersOf(*reading, *context)),
        nullptr,
        "Compressed columns decompressed on the device");

    if (filter->filter)
        top = add_node(
            std::make_unique<GPUFilterStep>(
                top->step->getOutputHeader(), std::move(filter->filter->compiled), filter->filter->description),
            top,
            "PREWHERE on the device");

    if (!columns->derived.empty())
        top = add_node(
            std::make_unique<GPUExpressionStep>(top->step->getOutputHeader(), std::move(columns->derived)), top, "Arguments of the aggregates on the device");

    Names keys;
    for (const auto & key : columns->keys)
        keys.push_back(key.name);
    const SharedHeader groups_header = deviceGroupsOf(*aggregating);
    const auto layout = GPUAggregatingStep::layoutOf(*top->step->getOutputHeader(), *groups_header, keys, columns->aggregates);
    const GPU::GroupByMethod method = GPU::chooseGroupByMethod(
        layout.key_types, layout.value_types, layout.aggregates, in_order, context->getSettingsRef()[Setting::gpu_aggregation_hash_table]);
    top = add_node(
        std::make_unique<GPUAggregatingStep>(
            top->step->getOutputHeader(),
            groups_header,
            std::move(keys),
            std::move(columns->aggregates),
            std::move(result_over_no_rows),
            GPUGroupsStatistics(params.stats_collecting_params),
            method),
        top,
        "GROUP BY on the device, one row per group");

    const bool has_sum_count = std::ranges::any_of(params.aggregates, [](const auto & aggregate) { return sumCountElements(aggregate).has_value(); });
    if (!has_sum_count)
    {
        node.step = std::make_unique<GPUToHostStep>(top->step->getOutputHeader(), aggregating->getOutputHeader());
        node.step->setStepDescription("The groups sent back to the host", settings.max_step_description_length);
        node.children = {top};
        return true;
    }

    top = add_node(std::make_unique<GPUToHostStep>(groups_header, groups_header), top, "The groups sent back to the host");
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

namespace
{

#define GPU_FILTERED_READ_REFUSE(reason) \
    do \
    { \
        LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the read on the device: {}", (reason)); \
        return {}; \
    } while (false)

/// A stored column of the table, of the table's type, that the device reads as the compressed blocks of a codec it
/// expands.
bool isDeviceReadableColumn(const ReadFromMergeTree & reading, const NameAndTypePair & column)
{
    const StorageMetadataPtr metadata = reading.getStorageMetadata();
    const ColumnsDescription & table_columns = metadata->getColumns();
    return !metadata->virtuals.has(column.name) && table_columns.hasPhysical(column.name)
        && table_columns.getPhysical(column.name).type->equals(*column.type) && deviceExpandsColumnCodec(table_columns, column.name);
}

const ActionsDAG::Node * withoutAliases(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node;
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

/// A `PREWHERE` split into what the device evaluates and what the CPU does over the rows the device keeps.
struct SplitPrewhere
{
    DeviceFilter device;
    /// The conjuncts the device evaluates: for the rows it sends back, each is true.
    std::unordered_set<const ActionsDAG::Node *> on_device;
    ActionsDAG::NodeRawConstPtrs on_host;
};

std::optional<SplitPrewhere> splitPrewhere(const ReadFromMergeTree & reading)
{
    const PrewhereInfoPtr prewhere = reading.getPrewhereInfo();
    if (!prewhere)
        GPU_FILTERED_READ_REFUSE("the read has no PREWHERE");
    if (!prewhere->need_filter || !prewhere->remove_prewhere_column)
        GPU_FILTERED_READ_REFUSE("a PREWHERE that does not filter, or whose column the read keeps");

    const ActionsDAG & dag = prewhere->prewhere_actions;
    const ActionsDAG::Node * predicate = dag.tryFindInOutputs(prewhere->prewhere_column_name);
    if (!predicate)
        GPU_FILTERED_READ_REFUSE("a PREWHERE without its predicate among its outputs");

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
        GPU_FILTERED_READ_REFUSE("a PREWHERE of which the device evaluates no conjunct");

    auto device_dag = ActionsDAG::buildFilterActionsDAG(on_device);
    String refusal;
    auto compiled = device_dag ? GPU::compileGPUFilter(*device_dag, device_dag->getOutputs().front()->result_name, refusal) : std::nullopt;
    if (!compiled)
        GPU_FILTERED_READ_REFUSE("the conjuncts of a PREWHERE the device evaluates one at a time, but not together: " + refusal);

    split.device = {
        .compiled = std::move(*compiled),
        .description = device_dag->getOutputs().front()->result_name,
    };
    split.on_device.insert(on_device.begin(), on_device.end());
    return split;
}

/// What the CPU computes of the `PREWHERE` over the rows the device sends back: the conjuncts the device leaves, and the
/// read's outputs. A conjunct the device evaluates that the read outputs, for a filter above, is a constant true there.
/// Returns the actions and the name of their filter column, if there is one.
std::pair<ActionsDAG, std::optional<String>> prewhereOnHost(const ActionsDAG & dag, const String & predicate_name, const SplitPrewhere & split)
{
    const ActionsDAG::Node * predicate = dag.tryFindInOutputs(predicate_name);

    ActionsDAG::NodeRawConstPtrs to_clone;
    for (const auto * output : dag.getOutputs())
    {
        if (output != predicate && !split.on_device.contains(withoutAliases(output)))
            to_clone.push_back(output);
    }
    to_clone.insert(to_clone.end(), split.on_host.begin(), split.on_host.end());

    ActionsDAG::NodeMapping mapping;
    ActionsDAG actions = ActionsDAG::cloneSubDAG(to_clone, mapping, /*remove_aliases=*/false);

    const ActionsDAG::Node * filter = nullptr;
    if (split.on_host.size() == 1)
    {
        filter = mapping.at(split.on_host.front());
    }
    else if (!split.on_host.empty())
    {
        ActionsDAG::NodeRawConstPtrs rest;
        for (const auto * conjunct : split.on_host)
            rest.push_back(mapping.at(conjunct));
        FunctionOverloadResolverPtr function_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        filter = &actions.addFunction(function_and, std::move(rest), {});
    }

    ActionsDAG::NodeRawConstPtrs outputs;
    for (const auto * output : dag.getOutputs())
    {
        if (output == predicate)
        {
            if (filter)
                outputs.push_back(filter);
            continue;
        }
        if (split.on_device.contains(withoutAliases(output)))
        {
            const ColumnConstPtr always_true = ColumnConst::create(output->result_type->createColumnConst(1, Field(UInt64(1)))->convertToFullColumnIfConst(), 0);
            outputs.push_back(&actions.addColumn(always_true, output->result_type, output->result_name));
            continue;
        }
        outputs.push_back(mapping.at(output));
    }
    actions.getOutputs() = std::move(outputs);

    return {std::move(actions), filter ? std::optional<String>(filter->result_name) : std::nullopt};
}

}

bool optimizeReadFilteredOnGPU(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    auto * reading = typeid_cast<ReadFromMergeTree *>(node.step.get());
    if (!reading)
        return false;

    const ContextPtr context = reading->getContext();
    if (!context->getSettingsRef()[Setting::allow_experimental_gpu_filtered_read])
        return false;

    if (settings.make_distributed_plan || settings.enable_parallel_replicas)
        GPU_FILTERED_READ_REFUSE("the plan is being made distributed");

    if (!readIsOfWholeParts(*reading))
        return false;

    /// The steps above a read in the order of the sorting key take its rows as sorted, and the device sends back the
    /// rows of the parts in no order.
    if (reading->readsInOrder() || reading->getInputOrder())
        GPU_FILTERED_READ_REFUSE("the read is in the order of the sorting key");

    const PrewhereInfoPtr prewhere = reading->getPrewhereInfo();
    if (!prewhere)
        GPU_FILTERED_READ_REFUSE("the read has no PREWHERE");

    /// By the column statistics, what the `PREWHERE` keeps: a read that keeps much of the table sends most of it back from
    /// the device, over the link it came by, and is faster on the CPU.
    {
        const auto max_selectivity = static_cast<double>(context->getSettingsRef()[Setting::gpu_filtered_read_max_selectivity]);
        const ActionsDAG::Node * predicate = prewhere->prewhere_actions.tryFindInOutputs(prewhere->prewhere_column_name);
        if (!predicate)
            GPU_FILTERED_READ_REFUSE("a PREWHERE without its predicate among its outputs");
        Names predicate_columns;
        for (const auto * input : prewhere->prewhere_actions.getInputs())
            predicate_columns.push_back(input->result_name);
        const auto estimator = reading->getConditionSelectivityEstimatorForPrewhere(predicate_columns, predicate);
        if (!estimator)
            GPU_FILTERED_READ_REFUSE("a PREWHERE whose selectivity there are no statistics to estimate");
        const UInt64 total_rows = estimator->getTotalRows();
        const UInt64 kept_rows = estimator->estimateRelationProfile(reading->getStorageMetadata(), predicate).rows;
        if (total_rows == 0 || static_cast<double>(kept_rows) > max_selectivity * static_cast<double>(total_rows))
            GPU_FILTERED_READ_REFUSE(fmt::format("a PREWHERE estimated to keep {} of {} rows, more than {} of them", kept_rows, total_rows, max_selectivity));
    }

    auto split = splitPrewhere(*reading);
    if (!split)
        return false;
    auto [on_host, filter_name] = prewhereOnHost(prewhere->prewhere_actions, prewhere->prewhere_column_name, *split);

    /// What the device sends back: the columns the actions on the host take, and the columns of the read the `PREWHERE`
    /// does not compute.
    const Block & read_header = *reading->getOutputHeader();
    ColumnsWithTypeAndName collected;
    NameSet collected_names;
    for (const auto * input : on_host.getInputs())
    {
        if (collected_names.insert(input->result_name).second)
            collected.emplace_back(input->result_type, input->result_name);
    }
    for (const auto & column : read_header)
    {
        if (!on_host.tryFindInOutputs(column.name) && collected_names.insert(column.name).second)
            collected.emplace_back(column.type, column.name);
    }
    if (collected.empty())
        GPU_FILTERED_READ_REFUSE("the read sends back no column");

    /// The columns sent back, then the columns of the filter that are not.
    std::vector<NameAndTypePair> read_columns;
    for (const auto & column : collected)
    {
        const NameAndTypePair name_and_type(column.name, column.type);
        if (!isDeviceReadableColumn(*reading, name_and_type))
            GPU_FILTERED_READ_REFUSE("a column that is not a stored column the device reads: " + column.name);
        if (!GPU::collectElementTypeOf(*column.type))
            GPU_FILTERED_READ_REFUSE("a column of a type the device has no element type for: " + column.name);
        read_columns.push_back(name_and_type);
    }
    for (const auto & column : split->device.compiled.columns)
    {
        if (!collected_names.contains(column.name))
            read_columns.push_back(column);
    }

    if (!reading->getAnalyzedResult())
        reading->setAnalyzedResult(reading->selectRangesToRead());

    const auto analysis = reading->selectRangesToReadApplyingSkipIndexes();
    if (!analysis || !analysis->isUsable())
        GPU_FILTERED_READ_REFUSE("the read has no usable analyzed result");

    if (!queryLimitsAllowReading(*reading))
        return false;

    if (analysis->readFromProjection() || analysis->sampling.use_sampling || analysis->sampling.read_nothing)
        GPU_FILTERED_READ_REFUSE("the read is from a projection or sampled");

    auto parts = matchParts(*reading, analysis->parts_with_ranges, read_columns);
    if (!parts)
        return false;

    LOG_DEBUG(
        getLogger("GPUCompressedColumns"),
        "Filtering the read on the device: {} parts, {} columns sent back, a PREWHERE over {} columns, {} conjuncts of it on the CPU",
        parts->size(),
        collected.size(),
        split->device.compiled.columns.size(),
        split->on_host.size());

    auto & read_node = nodes.emplace_back();
    read_node.step = std::make_unique<ReadFromGPUCompressedColumns>(
        headerOf(read_columns),
        std::move(*parts),
        reading->getStorageSnapshot(),
        context,
        reading->getQueryInfo().storage_limits,
        context->getSettingsRef()[Setting::gpu_aggregation_batch_bytes],
        readersOf(*reading, *context));
    read_node.step->setStepDescription("Compressed columns decompressed on the device", settings.max_step_description_length);

    auto & filter_node = nodes.emplace_back();
    filter_node.step = std::make_unique<GPUFilterStep>(
        read_node.step->getOutputHeader(), std::move(split->device.compiled), split->device.description);
    filter_node.step->setStepDescription("PREWHERE on the device", settings.max_step_description_length);
    filter_node.children = {&read_node};

    const auto source_header = std::make_shared<const Block>(Block(collected));
    auto & source_node = nodes.emplace_back();
    source_node.step = std::make_unique<GPUToHostStep>(filter_node.step->getOutputHeader(), source_header);
    source_node.step->setStepDescription("The rows the PREWHERE keeps sent back to the host", settings.max_step_description_length);
    source_node.children = {&filter_node};

    /// The rest of the `PREWHERE`, over the rows the device kept, and the columns the `PREWHERE` does not take, through it.
    for (const auto & column : *source_header)
    {
        if (!on_host.tryFindInOutputs(column.name) && std::ranges::none_of(on_host.getInputs(), [&](const auto * input) { return input->result_name == column.name; }))
            on_host.getOutputs().push_back(&on_host.addInput(column.name, column.type));
    }
    QueryPlanStepPtr on_host_step;
    if (filter_name)
        on_host_step = std::make_unique<FilterStep>(source_header, std::move(on_host), *filter_name, /*remove_filter_column_=*/true);
    else
        on_host_step = std::make_unique<ExpressionStep>(source_header, std::move(on_host));
    on_host_step->setStepDescription("The rest of the PREWHERE, on the CPU", settings.max_step_description_length);

    auto & on_host_node = nodes.emplace_back();
    on_host_node.children.push_back(&source_node);
    const SharedHeader on_host_header = on_host_step->getOutputHeader();
    on_host_node.step = std::move(on_host_step);

    /// In the read's header, which the steps above take.
    node.step = std::make_unique<ExpressionStep>(
        on_host_header,
        ActionsDAG::makeConvertingActions(
            on_host_header->getColumnsWithTypeAndName(), read_header.getColumnsWithTypeAndName(), ActionsDAG::MatchColumnsMode::Name, context));
    node.step->setStepDescription("The columns of the read", settings.max_step_description_length);
    node.children = {&on_host_node};
    return true;
}

}

#endif
