#include <GPU/QueryPlan/GPUOptimizations.h>

#if USE_GPU

#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Settings.h>
#include <GPU/GPUColumns.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUAggregatingStep.h>
#include <GPU/QueryPlan/GPUExpressionStep.h>
#include <GPU/QueryPlan/GPUFilterStep.h>
#include <GPU/QueryPlan/GPUReadOfMergeTree.h>
#include <GPU/QueryPlan/GPUToHostStep.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool gpu_aggregation_hash_table;
}

}

namespace DB::QueryPlanOptimizations
{

namespace
{

constexpr std::string_view doing = "aggregating";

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

std::optional<std::vector<GPU::GPUAggregationKind>> gpuAggregationsOf(const Aggregator::Params & params)
{
    std::vector<GPU::GPUAggregationKind> aggregations;
    aggregations.reserve(params.aggregates.size());
    for (const auto & aggregate : params.aggregates)
    {
        const auto aggregation = GPU::aggregationOf(aggregate.function->getName());
        if (!aggregation || !aggregate.parameters.empty()
            || aggregate.argument_names.size() != (*aggregation == GPU::GPUAggregationKind::Count ? 0 : 1))
            return {};
        aggregations.push_back(*aggregation);
    }
    return aggregations;
}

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
        columns.push_back(std::move(column));
    }
    return columns;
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
        if (!group_column || !group_column->type->equals(*column.type) || GPU::isStringKey(*group_column->type)
            || !GPU::filterElementTypeOf(*group_column->type))
        {
            LOG_TRACE(getLogger("GPUCompressedColumns"), "Not filtering the groups on the device: a column of the groups the device does not compare");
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

bool optimizeAggregationOnGPU(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings)
{
    /// The plan is optimized from the top down, so the aggregation below a `HAVING` is made into steps on the GPU here.
    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()); filter && node.children.size() == 1)
    {
        QueryPlan::Node & child = *node.children.front();
        if (!aggregationOnDevice(child, settings) || !optimizeAggregationOnGPU(child, nodes, settings))
            return false;
        pushGroupFilterToDevice(*filter, child, nodes, settings);
        return true;
    }

    const AggregatingStep * aggregating = aggregationOnDevice(node, settings);
    if (!aggregating)
        return false;

    if (settings.force_use_projection || !settings.force_projection_name.empty())
        GPU_PLAN_REFUSE(doing, "the query insists on using a projection");

    const Aggregator::Params & params = aggregating->getParams();
    const auto aggregations = gpuAggregationsOf(params);
    if (!aggregations)
        GPU_PLAN_REFUSE(doing, "an aggregate the device does not compute on its own");

    /// The read, and the expression between it and the aggregation, if there is one.
    QueryPlan::Node * below = node.children.front();
    const auto * expression = typeid_cast<const ExpressionStep *>(below->step.get());
    if (expression)
    {
        if (below->children.size() != 1)
            GPU_PLAN_REFUSE(doing, "an expression of other than one input below the aggregation");
        below = below->children.front();
    }
    auto * reading = typeid_cast<ReadFromMergeTree *>(below->step.get());
    if (!reading)
        GPU_PLAN_REFUSE(doing, "a step other than one expression between the aggregation and the read of a MergeTree table");

    if (!canReadOnDevice(*reading, settings, doing))
        return false;

    /// The device groups the rows its filter keeps, so it evaluates the whole `PREWHERE`.
    const PrewhereInfoPtr prewhere = reading->getPrewhereInfo();
    std::optional<SplitPrewhere> split;
    if (prewhere)
    {
        split = splitPrewhere(*reading, doing);
        if (!split)
            return false;
        if (!split->on_host.empty())
            GPU_PLAN_REFUSE(doing, "a PREWHERE of which the device evaluates only some conjuncts");
    }

    /// A column of the read that is a stored column the device reads, not one the `PREWHERE` computes.
    const Block & read_header = *reading->getOutputHeader();
    const auto read_column_of = [&](const String & name) -> std::optional<NameAndTypePair>
    {
        if (prewhere)
        {
            const auto * output = prewhere->prewhere_actions.tryFindInOutputs(name);
            if (output && (output->type != ActionsDAG::ActionType::INPUT || output->result_name != name))
                return {};
        }
        const auto * column = read_header.findByName(name);
        if (!column || !isDeviceReadableColumn(*reading, {column->name, column->type}))
            return {};
        return NameAndTypePair(column->name, column->type);
    };

    /// The column of the read that a column the aggregation takes is, which the expression passes through.
    const auto stored_column_of = [&](const String & name) -> std::optional<NameAndTypePair>
    {
        if (!expression)
            return read_column_of(name);
        const auto * output = expression->getExpression().tryFindInOutputs(name);
        if (!output || withoutAliases(output)->type != ActionsDAG::ActionType::INPUT)
            return {};
        return read_column_of(withoutAliases(output)->result_name);
    };

    std::vector<NameAndTypePair> keys;
    NameSet key_names;
    for (const auto & key : params.keys)
    {
        const auto column = stored_column_of(key);
        if (!column)
            GPU_PLAN_REFUSE(doing, "a key that is not a stored column the device reads");
        if (!key_names.insert(column->name).second)
            GPU_PLAN_REFUSE(doing, "a column that is a key twice over");
        keys.push_back(*column);
    }

    /// The columns the aggregates are of, and the columns of the arguments the device computes, once each.
    std::vector<NameAndTypePair> values;
    NameSet value_names;
    std::vector<GPUExpressionStep::Expression> derived;
    std::vector<GPUAggregatingStep::Aggregate> aggregates;
    DataTypes argument_types;
    DataTypes result_types;
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const auto & aggregate = params.aggregates[i];
        result_types.push_back(aggregate.function->getResultType());
        GPUAggregatingStep::Aggregate & added = aggregates.emplace_back(
            GPUAggregatingStep::Aggregate{.aggregation = (*aggregations)[i], .argument = std::nullopt, .description = aggregate.column_name});

        if (aggregate.argument_names.empty())
        {
            argument_types.push_back(nullptr);
            continue;
        }

        const String & argument = aggregate.argument_names.front();
        if (const auto column = stored_column_of(argument))
        {
            if (key_names.contains(column->name))
                GPU_PLAN_REFUSE(doing, "a column that is both a key and an aggregated column");
            if (value_names.insert(column->name).second)
                values.push_back(*column);
            argument_types.push_back(column->type);
            added.argument = column->name;
            continue;
        }

        if (const auto same = std::ranges::find(derived, argument, &GPUExpressionStep::Expression::name); same != derived.end())
        {
            argument_types.push_back(same->compiled.result_type);
            added.argument = argument;
            continue;
        }

        /// An argument the expression computes, of stored columns of a fixed width, which the device computes in its place.
        String refusal;
        auto compiled = expression ? GPU::compileGPUExpression(expression->getExpression(), argument, refusal) : std::nullopt;
        if (!compiled)
            GPU_PLAN_REFUSE(doing, "an aggregated column that is neither a stored column the device reads nor one it computes: " + refusal);
        if (read_header.has(argument))
            GPU_PLAN_REFUSE(doing, "a computed argument of the name of a column the read produces");
        for (const auto & input : compiled->columns)
        {
            const auto column = read_column_of(input.name);
            if (!column || !column->type->equals(*input.type) || GPU::isStringKey(*column->type) || !GPU::columnTypeOf(*column->type))
                GPU_PLAN_REFUSE(doing, "a computed argument of a column that is not a stored column of a fixed width");
            if (key_names.contains(column->name))
                GPU_PLAN_REFUSE(doing, "a column that is both a key and the input of a computed argument");
            if (value_names.insert(column->name).second)
                values.push_back(*column);
        }
        argument_types.push_back(compiled->result_type);
        added.argument = argument;
        derived.push_back({.compiled = std::move(*compiled), .name = argument});
    }

    if (values.empty())
        GPU_PLAN_REFUSE(doing, "an aggregation of no column");

    DataTypes key_types;
    for (const auto & key : keys)
        key_types.push_back(key.type);
    if (!GPU::canAggregateOnDevice(key_types, argument_types, result_types, *aggregations))
        GPU_PLAN_REFUSE(doing, "keys or aggregated columns of types the device does not group by");

    /// cuDF groups also the rows of an aggregation without keys, and sums a `Float32` into a `Float32`, where ClickHouse
    /// sums it into a `Float64`.
    for (size_t i = 0; i < aggregations->size(); ++i)
    {
        if ((*aggregations)[i] == GPU::GPUAggregationKind::Sum && argument_types[i]
            && GPU::elementTypeOf(*argument_types[i]) == GPU::GPUElementType::Float32)
            GPU_PLAN_REFUSE(doing, "a sum of a Float32, which cuDF groups into a Float32");
    }

    std::vector<NameAndTypePair> read_columns = keys;
    read_columns.insert(read_columns.end(), values.begin(), values.end());
    std::optional<DeviceFilter> device_filter;
    if (split)
        device_filter = std::move(split->device);
    QueryPlan::Node * top = addGPURead(*reading, std::move(read_columns), std::move(device_filter), nodes, settings, doing);
    if (!top)
        return false;

    LOG_DEBUG(
        getLogger("GPUCompressedColumns"),
        "Aggregating on the device: {} keys, {} columns, {} computed arguments{}",
        keys.size(),
        values.size(),
        derived.size(),
        prewhere ? ", and a PREWHERE" : "");

    const auto add_node = [&](QueryPlanStepPtr step, QueryPlan::Node * child, const String & description)
    {
        auto & added = nodes.emplace_back();
        step->setStepDescription(description, settings.max_step_description_length);
        added.step = std::move(step);
        added.children = {child};
        return &added;
    };

    if (!derived.empty())
        top = add_node(
            std::make_unique<GPUExpressionStep>(top->step->getOutputHeader(), std::move(derived)), top, "Arguments of the aggregates on the device");

    std::optional<Columns> result_over_no_rows;
    if (keys.empty() && !params.empty_result_for_aggregation_by_empty_set)
        result_over_no_rows = resultOverNoRows(params);

    Names key_columns;
    for (const auto & key : keys)
        key_columns.push_back(key.name);
    top = add_node(
        std::make_unique<GPUAggregatingStep>(
            top->step->getOutputHeader(),
            aggregating->getOutputHeader(),
            std::move(key_columns),
            std::move(aggregates),
            std::move(result_over_no_rows),
            GPUGroupsStatistics(params.stats_collecting_params),
            reading->getContext()->getSettingsRef()[Setting::gpu_aggregation_hash_table]),
        top,
        "GROUP BY on the device, one row per group");

    node.step = std::make_unique<GPUToHostStep>(top->step->getOutputHeader(), aggregating->getOutputHeader());
    node.step->setStepDescription("The groups sent back to the host", settings.max_step_description_length);
    node.children = {top};
    return true;
}

}

#endif
