#include <Planner/PlannerWindowFunctions.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/WindowNode.h>

#include <Core/Settings.h>
#include <Core/callOnTypeIndex.h>

#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/Context.h>

#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerSorting.h>
#include <Planner/Utils.h>

#include <Columns/IColumn.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool compile_sort_description;
    extern const SettingsUInt64 min_count_to_compile_sort_description;
}

namespace
{

DataTypePtr tryGetNumberTypeOfColumn(const IDataType & type)
{
    DataTypePtr number_type;
    callOnBasicType<void, /*_int=*/true, /*_float=*/true, /*_decimal=*/false, /*_datetime=*/false>(
        type.createColumn()->getDataType(),
        [&](const auto & types)
        {
            number_type = std::make_shared<DataTypeNumber<typename std::decay_t<decltype(types)>::RightType>>();
            return true;
        });

    return number_type;
}

const ActionsDAG::Node * castToType(ActionsDAG & actions, const ActionsDAG::Node * node, const DataTypePtr & type, const ContextPtr & context)
{
    if (removeNullable(node->result_type)->equals(*type))
        return node;
    else
        return &actions.addCast(*node, node->result_type->isNullable() ? makeNullable(type) : type, {}, context);
}

const ActionsDAG::Node * addRangeBound(
    ActionsDAG & actions,
    const ActionsDAG::Node * key,
    const ConstantNode & offset,
    bool is_before_key,
    const String & bound_name,
    const ContextPtr & context)
{
    const DataTypePtr offset_type = removeNullable(offset.getResultType());
    const ActionsDAG::Node * offset_node = &actions.addColumn(offset_type->createColumnConst(1, offset.getValue()), offset_type, calculateConstantActionNodeName(offset.getValue(), offset_type));
    const FunctionOverloadResolverPtr shift = FunctionFactory::instance().get(is_before_key ? "minus" : "plus", context);

    const DataTypePtr key_type = removeNullable(key->result_type);
    const DataTypePtr number_type = tryGetNumberTypeOfColumn(*key_type);
    const ActionsDAG::Node * bound = nullptr;

    if (isInterval(offset_type) && isDate(key_type))
    {
        const ActionsDAG::Node * date32_key = castToType(actions, key, std::make_shared<DataTypeDate32>(), context);
        const ActionsDAG::Node * shifted = &actions.addFunction(shift, {date32_key, offset_node}, {});
        bound = castToType(actions, shifted, number_type, context);
    }
    else if (isInterval(offset_type))
    {
        bound = &actions.addFunction(shift, {key, offset_node}, {});
    }
    else if (number_type)
    {
        const ActionsDAG::Node * number_key = castToType(actions, key, number_type, context);
        const ActionsDAG::Node * shifted = &actions.addFunction(shift, {number_key, offset_node}, {});
        bound = castToType(actions, shifted, number_type, context);
    }
    else
    {
        const ActionsDAG::Node * shifted = &actions.addFunction(shift, {key, offset_node}, {});
        bound = castToType(actions, shifted, key_type, context);
    }

    return &actions.addAlias(*bound, bound_name);
}

void addRangeBoundOutput(
    ActionsDAG & actions,
    const ActionsDAG::Node * key,
    const ConstantNode & offset,
    bool is_before_key,
    const String & bound_name,
    const ContextPtr & context)
{
    if (actions.tryFindInOutputs(bound_name))
        return;

    const ActionsDAG::Node * bound = actions.tryFindInInputs(bound_name);
    if (!bound)
        bound = addRangeBound(actions, key, offset, is_before_key, bound_name, context);

    actions.getOutputs().push_back(bound);
}

WindowDescription extractWindowDescriptionFromWindowNode(const QueryTreeNodePtr & func_node_, const PlannerContext & planner_context)
{
    const auto & func_node = func_node_->as<FunctionNode &>();
    auto node = func_node.getWindowNode();
    auto & window_node = node->as<WindowNode &>();

    WindowDescription window_description;
    window_description.window_name = calculateWindowNodeActionName(node, planner_context);

    for (const auto & partition_by_node : window_node.getPartitionBy().getNodes())
    {
        auto partition_by_node_action_name = calculateActionNodeName(partition_by_node, planner_context);
        auto partition_by_sort_column_description
            = SortColumnDescription(partition_by_node_action_name, 1 /* direction */, 1 /* nulls_direction */);
        window_description.partition_by.push_back(std::move(partition_by_sort_column_description));
    }

    window_description.order_by = extractSortDescription(window_node.getOrderByNode(), planner_context);

    window_description.full_sort_description = window_description.partition_by;
    window_description.full_sort_description.insert(
        window_description.full_sort_description.end(), window_description.order_by.begin(), window_description.order_by.end());

    /// WINDOW frame is validated during query analysis stage
    window_description.frame = window_node.getWindowFrame();

    const auto & query_context = planner_context.getQueryContext();
    const auto & query_context_settings = query_context->getSettingsRef();

    bool compile_sort_description = query_context_settings[Setting::compile_sort_description];
    size_t min_count_to_compile_sort_description = query_context_settings[Setting::min_count_to_compile_sort_description];

    window_description.partition_by.compile_sort_description = compile_sort_description;
    window_description.partition_by.min_count_to_compile_sort_description = min_count_to_compile_sort_description;

    window_description.order_by.compile_sort_description = compile_sort_description;
    window_description.order_by.min_count_to_compile_sort_description = min_count_to_compile_sort_description;

    window_description.full_sort_description.compile_sort_description = compile_sort_description;
    window_description.full_sort_description.min_count_to_compile_sort_description = min_count_to_compile_sort_description;

    return window_description;
}

}

std::vector<WindowDescription>
extractWindowDescriptions(const QueryTreeNodes & window_function_nodes, const PlannerContext & planner_context)
{
    std::unordered_map<std::string, WindowDescription> window_name_to_description;

    /// The same window function can appear many times in the query tree, e.g. when it is reached through
    /// several references to an alias, and it must be computed only once.
    NameSet unique_window_function_names;

    for (const auto & window_function_node : window_function_nodes)
    {
        auto & window_function_node_typed = window_function_node->as<FunctionNode &>();

        auto window_function_name = calculateActionNodeName(window_function_node, planner_context);
        if (!unique_window_function_names.emplace(window_function_name).second)
            continue;

        auto function_window_description = extractWindowDescriptionFromWindowNode(window_function_node, planner_context);

        auto window_name = function_window_description.window_name;

        auto [it, _] = window_name_to_description.emplace(window_name, std::move(function_window_description));
        auto & window_description = it->second;

        WindowFunctionDescription window_function;
        window_function.column_name = std::move(window_function_name);
        window_function.aggregate_function = window_function_node_typed.getAggregateFunction();
        window_function.general_function = window_function_node_typed.getWindowFunction();

        const auto & parameters_nodes = window_function_node_typed.getParameters().getNodes();
        window_function.function_parameters.reserve(parameters_nodes.size());

        for (const auto & parameter_node : parameters_nodes)
        {
            /// Function parameters constness validated during analysis stage
            window_function.function_parameters.push_back(parameter_node->as<ConstantNode &>().getValue());
        }

        const auto & arguments_nodes = window_function_node_typed.getArguments().getNodes();
        size_t arguments_nodes_size = arguments_nodes.size();

        window_function.argument_names.reserve(arguments_nodes_size);
        window_function.argument_types.reserve(arguments_nodes_size);

        for (const auto & argument_node : arguments_nodes)
        {
            String argument_node_name = calculateActionNodeName(argument_node, planner_context);
            window_function.argument_names.emplace_back(std::move(argument_node_name));
            window_function.argument_types.emplace_back(argument_node->getResultType());
        }

        window_description.window_functions.push_back(window_function);
    }

    std::vector<WindowDescription> result;
    result.reserve(window_name_to_description.size());

    for (auto && [_, window_description] : window_name_to_description)
    {
        validateWindowFunctions(window_description);
        result.push_back(std::move(window_description));
    }

    return result;
}

void sortWindowDescriptions(std::vector<WindowDescription> & window_descriptions)
{
    auto window_description_comparator = [](const WindowDescription & lhs, const WindowDescription & rhs) -> bool
    {
        const auto & left = lhs.full_sort_description;
        const auto & right = rhs.full_sort_description;

        for (size_t i = 0; i < std::min(left.size(), right.size()); ++i)
        {
            if (left[i].column_name < right[i].column_name)
                return true;
            if (left[i].column_name > right[i].column_name)
                return false;
            if (left[i].direction < right[i].direction)
                return true;
            if (left[i].direction > right[i].direction)
                return false;
            if (left[i].nulls_direction < right[i].nulls_direction)
                return true;
            if (left[i].nulls_direction > right[i].nulls_direction)
                return false;

            if (left[i].collator || right[i].collator)
            {
                if (!left[i].collator)
                    return true;
                if (!right[i].collator)
                    return false;
                if (left[i].collator->getLocale() < right[i].collator->getLocale())
                    return true;
                if (left[i].collator->getLocale() > right[i].collator->getLocale())
                    return false;
            }

            chassert(left[i] == right[i]);
        }

        /** Note that we check the length last, because we want to put together the
          * sort orders that have common prefix but different length.
          */
        return left.size() > right.size();
    };

    ::sort(window_descriptions.begin(), window_descriptions.end(), window_description_comparator);
}

void addRangeBounds(ActionsDAG & before_window_actions, const WindowDescription & window_description, const WindowNode & window_node, const ContextPtr & context)
{
    const WindowFrame & frame = window_description.frame;
    const bool is_range = frame.type == WindowFrame::FrameType::RANGE;
    const bool has_begin_bound = is_range && frame.begin_type == WindowFrame::BoundaryType::Offset;
    const bool has_end_bound = is_range && frame.end_type == WindowFrame::BoundaryType::Offset;
    if (!has_begin_bound && !has_end_bound)
        return;

    chassert(window_description.order_by.size() == 1);
    const SortColumnDescription & order = window_description.order_by.front();
    const ActionsDAG::Node * key = &before_window_actions.findInOutputs(order.column_name);

    if (has_begin_bound)
    {
        const auto & offset = window_node.getFrameBeginOffsetNode()->as<ConstantNode &>();
        const bool is_before_key = frame.begin_preceding == (order.direction > 0);
        const String bound_name = window_description.getRangeBeginBoundColumnName();
        addRangeBoundOutput(before_window_actions, key, offset, is_before_key, bound_name, context);
    }

    if (has_end_bound)
    {
        const auto & offset = window_node.getFrameEndOffsetNode()->as<ConstantNode &>();
        const bool is_before_key = frame.end_preceding == (order.direction > 0);
        const String bound_name = window_description.getRangeEndBoundColumnName();
        addRangeBoundOutput(before_window_actions, key, offset, is_before_key, bound_name, context);
    }
}

}
