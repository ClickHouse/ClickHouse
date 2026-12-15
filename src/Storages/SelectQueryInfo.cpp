#include <Columns/ColumnConst.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/Set.h>
#include <Interpreters/convertFieldToType.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectQuery.h>
#include <Planner/PlannerContext.h>
#include <Storages/SelectQueryInfo.h>
#include <Processors/QueryPlan/Serialization.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

SelectQueryInfo::SelectQueryInfo()
    : prepared_sets(std::make_shared<PreparedSets>())
{}

bool SelectQueryInfo::isFinal() const
{
    if (table_expression_modifiers)
        return table_expression_modifiers->hasFinal();

    if (query_tree && !apply_query_level_final_if_no_modifiers)
        return false;

    const auto & select = query->as<ASTSelectQuery &>();
    return select.final();
}

bool SelectQueryInfo::isStream() const
{
    return table_expression_modifiers && table_expression_modifiers->hasStream();
}

/// With a query tree, every table expression carries its own modifiers, while the query AST holds
/// only the `SAMPLE` of the left-most table. A table expression without modifiers is not sampled.
std::optional<TableExpressionModifiers::Rational> SelectQueryInfo::getSampleSizeRatio() const
{
    if (table_expression_modifiers)
        return table_expression_modifiers->getSampleSizeRatio();

    if (query_tree)
        return {};

    if (auto sample_size = query->as<ASTSelectQuery &>().sampleSize())
        return sample_size->as<ASTSampleRatio &>().ratio;
    return {};
}

std::optional<TableExpressionModifiers::Rational> SelectQueryInfo::getSampleOffsetRatio() const
{
    if (table_expression_modifiers)
        return table_expression_modifiers->getSampleOffsetRatio();

    if (query_tree)
        return {};

    if (auto sample_offset = query->as<ASTSelectQuery &>().sampleOffset())
        return sample_offset->as<ASTSampleRatio &>().ratio;
    return {};
}

UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> SelectQueryInfo::buildNodeNameToInputNodeColumn() const
{
    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> node_name_to_input_node_column;
    if (planner_context)
    {
        auto & table_expression_data = planner_context->getTableExpressionDataOrThrow(table_expression);
        for (const auto & [column_identifier, column_name] : table_expression_data.getColumnIdentifierToColumnName())
        {
            /// ALIAS columns cannot be used in the filter expression without being calculated in ActionsDAG,
            /// so they should not be added to the input nodes.
            if (table_expression_data.hasAliasColumn(column_name))
                continue;
            const auto & column = table_expression_data.getColumnOrThrow(column_name);
            node_name_to_input_node_column.emplace(column_identifier, ColumnWithTypeAndName(nullptr, column.type, column_name));
        }
    }
    return node_name_to_input_node_column;
}

PrewhereInfo PrewhereInfo::clone() const
{
    PrewhereInfo prewhere_info;

    prewhere_info.prewhere_actions = prewhere_actions.clone();
    prewhere_info.prewhere_column_name = prewhere_column_name;
    prewhere_info.remove_prewhere_column = remove_prewhere_column;
    prewhere_info.need_filter = need_filter;

    return prewhere_info;
}

void PrewhereInfo::serialize(IQueryPlanStep::Serialization & ctx) const
{
    prewhere_actions.serialize(ctx.out, ctx.registry);
    writeStringBinary(prewhere_column_name, ctx.out);
    writeBinary(remove_prewhere_column, ctx.out);
    writeBinary(need_filter, ctx.out);
}

PrewhereInfo PrewhereInfo::deserialize(IQueryPlanStep::Deserialization & ctx)
{
    PrewhereInfo prewhere_info;

    prewhere_info.prewhere_actions = ActionsDAG::deserialize(ctx.in, ctx.registry, ctx.context, ctx.max_type_complexity);
    readStringBinary(prewhere_info.prewhere_column_name, ctx.in);
    readBinary(prewhere_info.remove_prewhere_column, ctx.in);
    readBinary(prewhere_info.need_filter, ctx.in);

    return prewhere_info;
}

FilterDAGInfo FilterDAGInfo::clone() const
{
    return {actions.clone(), column_name, do_remove_column, row_policy_step, has_additional_table_filters};
}

std::vector<FilterDAGInfo> getRowLevelFilterSteps(const FilterDAGInfo & filter)
{
    std::vector<FilterDAGInfo> steps;
    if (!filter.row_policy_step)
    {
        steps.push_back(filter.clone());
        return steps;
    }

    steps.push_back(filter.row_policy_step->clone());

    FilterDAGInfo second{filter.actions.clone(), filter.column_name, filter.do_remove_column};
    const ActionsDAG::Node * policy_node = nullptr;
    size_t policy_nodes = 0;
    for (const auto & node : second.actions.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::INPUT && node.result_name == filter.row_policy_step->column_name)
        {
            policy_node = &node;
            ++policy_nodes;
        }
    }
    if (policy_nodes != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected one row policy node {} in the row-level filter, found {}",
            filter.row_policy_step->column_name, policy_nodes);

    const auto & type = policy_node->result_type;
    ColumnWithTypeAndName one(type->createColumnConst(1, convertFieldToType(Field(UInt64(1)), *type)), type, policy_node->result_name);
    second.actions.substitute({{policy_node, std::move(one)}});
    second.actions.removeUnusedActions(/*allow_remove_inputs=*/ false);
    steps.push_back(std::move(second));
    return steps;
}

CombinedRowLevelFilters combineRowLevelFilters(
    const FilterDAGInfo & first, const FilterDAGInfo & second, const NamesAndTypesList & table_columns, bool pass_through_all_inputs)
{
    /// Unique against every node of both filters, so the first filter is found by its name in the conjunction.
    NameSet reserved_names;
    for (const auto & node : first.actions.getNodes())
        reserved_names.insert(node.result_name);
    for (const auto & node : second.actions.getNodes())
        reserved_names.insert(node.result_name);
    for (const auto & column : table_columns)
        reserved_names.insert(column.name);
    auto make_unique_name = [&]
    {
        String name = "__row_policy_filter";
        for (size_t i = 0; reserved_names.contains(name); ++i)
            name = "__row_policy_filter_" + std::to_string(i);
        reserved_names.insert(name);
        return name;
    };

    /// A filter over a bare column has that input both as the filter and as a pass-through output.
    NameSet pass_through_names;
    for (const auto * filter : {&first, &second})
        for (const auto * output : filter->actions.getOutputs())
            if (output->type == ActionsDAG::ActionType::INPUT)
                pass_through_names.insert(output->result_name);

    auto first_dag = first.actions.clone();
    const auto & first_filter = first_dag.findInOutputs(first.column_name);
    const auto & first_alias = first_dag.addAlias(first_filter, make_unique_name());
    for (auto & output : first_dag.getOutputs())
        if (output == &first_filter)
            output = &first_alias;
    const String first_column_name = first_alias.result_name;

    auto dag = ActionsDAG::merge(std::move(first_dag), second.actions.clone());
    const auto * first_node = &dag.findInOutputs(first_column_name);
    const auto * second_node = &dag.findInOutputs(second.column_name);
    FunctionOverloadResolverPtr function_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
    const auto & conjunction_node = dag.addFunction(function_and, {first_node, second_node}, {});

    CombinedRowLevelFilters result;
    result.first_filter_column_name = first_column_name;
    result.filter.column_name = make_unique_name();
    result.filter.do_remove_column = true;
    const auto & alias_node = dag.addAlias(conjunction_node, result.filter.column_name);

    ActionsDAG::NodeRawConstPtrs outputs;
    std::unordered_set<const ActionsDAG::Node *> output_set;
    for (const auto * output : dag.getOutputs())
    {
        if (output == first_node || (second.do_remove_column && output == second_node))
            continue;
        outputs.push_back(output);
        output_set.insert(output);
    }
    for (const auto * input : dag.getInputs())
        if ((pass_through_all_inputs || pass_through_names.contains(input->result_name)) && output_set.insert(input).second)
            outputs.push_back(input);
    outputs.push_back(&alias_node);
    dag.getOutputs() = std::move(outputs);

    result.filter.actions = std::move(dag);
    return result;
}

std::shared_ptr<const FilterDAGInfo> makeRowPolicyStep(const FilterDAGInfo & policy, const String & column_name)
{
    const auto & policy_filter = policy.actions.findInOutputs(policy.column_name);
    auto dag = ActionsDAG::cloneSubDAG({&policy_filter}, /*remove_aliases=*/ false);
    const auto & alias = dag.addAlias(*dag.getOutputs().front(), column_name);
    auto & outputs = dag.getOutputs();
    outputs.assign(dag.getInputs().begin(), dag.getInputs().end());
    outputs.push_back(&alias);
    return std::make_shared<const FilterDAGInfo>(FilterDAGInfo{std::move(dag), column_name, /*do_remove_column=*/ true});
}

void FilterDAGInfo::serialize(IQueryPlanStep::Serialization & ctx) const
{
    actions.serialize(ctx.out, ctx.registry);
    writeStringBinary(column_name, ctx.out);
    writeBinary(do_remove_column, ctx.out);
}

FilterDAGInfo FilterDAGInfo::deserialize(IQueryPlanStep::Deserialization & ctx)
{
    FilterDAGInfo filter_dag_info;

    filter_dag_info.actions = ActionsDAG::deserialize(ctx.in, ctx.registry, ctx.context, ctx.max_type_complexity);
    readStringBinary(filter_dag_info.column_name, ctx.in);
    readBinary(filter_dag_info.do_remove_column, ctx.in);

    return filter_dag_info;
}

}
