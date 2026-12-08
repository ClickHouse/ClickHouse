#include <GPU/QueryPlan/GPUOptimizations.h>

#if USE_GPU

#include <Columns/ColumnConst.h>
#include <Core/Settings.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <GPU/GPUColumns.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUReadOfMergeTree.h>
#include <GPU/QueryPlan/GPUToHostStep.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_experimental_gpu_filtered_read;
    extern const SettingsFloat gpu_filtered_read_max_selectivity;
}

}

namespace DB::QueryPlanOptimizations
{

namespace
{

constexpr std::string_view doing = "filtering the read";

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

    const PrewhereInfoPtr prewhere = reading->getPrewhereInfo();
    if (!prewhere)
        GPU_PLAN_REFUSE(doing, "the read has no PREWHERE");

    if (!canReadOnDevice(*reading, settings, doing))
        return false;

    /// The steps above a read in the order of the sorting key take its rows as sorted, and the device sends back the
    /// rows of the parts in no order.
    if (reading->readsInOrder() || reading->getInputOrder())
        GPU_PLAN_REFUSE(doing, "the read is in the order of the sorting key");

    /// By the column statistics, what the `PREWHERE` keeps: a read that keeps much of the table sends most of it back from
    /// the device, over the link it came by, and is faster on the CPU.
    {
        const auto max_selectivity = static_cast<double>(context->getSettingsRef()[Setting::gpu_filtered_read_max_selectivity]);
        const ActionsDAG::Node * predicate = prewhere->prewhere_actions.tryFindInOutputs(prewhere->prewhere_column_name);
        if (!predicate)
            GPU_PLAN_REFUSE(doing, "a PREWHERE without its predicate among its outputs");
        Names predicate_columns;
        for (const auto * input : prewhere->prewhere_actions.getInputs())
            predicate_columns.push_back(input->result_name);
        const auto estimator = reading->getConditionSelectivityEstimatorForPrewhere(predicate_columns, predicate);
        if (!estimator)
            GPU_PLAN_REFUSE(doing, "a PREWHERE whose selectivity there are no statistics to estimate");
        const UInt64 total_rows = estimator->getTotalRows();
        const UInt64 kept_rows = estimator->estimateRelationProfile(reading->getStorageMetadata(), predicate).rows;
        if (total_rows == 0 || static_cast<double>(kept_rows) > max_selectivity * static_cast<double>(total_rows))
            GPU_PLAN_REFUSE(doing, fmt::format("a PREWHERE estimated to keep {} of {} rows, more than {} of them", kept_rows, total_rows, max_selectivity));
    }

    auto split = splitPrewhere(*reading, doing);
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
        GPU_PLAN_REFUSE(doing, "the read sends back no column");

    std::vector<NameAndTypePair> read_columns;
    for (const auto & column : collected)
    {
        const NameAndTypePair name_and_type(column.name, column.type);
        if (!isDeviceReadableColumn(*reading, name_and_type))
            GPU_PLAN_REFUSE(doing, "a column that is not a stored column the device reads: " + column.name);
        if (!GPU::collectElementTypeOf(*column.type))
            GPU_PLAN_REFUSE(doing, "a column of a type the device has no element type for: " + column.name);
        read_columns.push_back(name_and_type);
    }

    const size_t device_columns = split->device.compiled.columns.size();
    QueryPlan::Node * on_device = addGPURead(*reading, std::move(read_columns), std::move(split->device), nodes, settings, doing);
    if (!on_device)
        return false;

    LOG_DEBUG(
        getLogger("GPUCompressedColumns"),
        "Filtering the read on the device: {} columns sent back, a PREWHERE over {} columns, {} conjuncts of it on the CPU",
        collected.size(),
        device_columns,
        split->on_host.size());

    const auto source_header = std::make_shared<const Block>(Block(collected));
    auto & source_node = nodes.emplace_back();
    source_node.step = std::make_unique<GPUToHostStep>(on_device->step->getOutputHeader(), source_header);
    source_node.step->setStepDescription("The rows the PREWHERE keeps sent back to the host", settings.max_step_description_length);
    source_node.children = {on_device};

    /// The rest of the `PREWHERE`, over the rows the device kept, and the columns the `PREWHERE` does not take, through it.
    for (const auto & column : *source_header)
    {
        if (!on_host.tryFindInOutputs(column.name)
            && std::ranges::none_of(on_host.getInputs(), [&](const auto * input) { return input->result_name == column.name; }))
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
