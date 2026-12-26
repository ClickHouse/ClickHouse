#include <Interpreters/Set.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectQuery.h>
#include <Planner/PlannerContext.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Serialization.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

namespace DB
{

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
    prewhere_actions.serialize(ctx.out, ctx.actions_dag_version, ctx.registry);
    writeStringBinary(prewhere_column_name, ctx.out);
    writeBinary(remove_prewhere_column, ctx.out);
    writeBinary(need_filter, ctx.out);
}

PrewhereInfo PrewhereInfo::deserialize(IQueryPlanStep::Deserialization & ctx)
{
    PrewhereInfo prewhere_info;

    prewhere_info.prewhere_actions = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);
    readStringBinary(prewhere_info.prewhere_column_name, ctx.in);
    readBinary(prewhere_info.remove_prewhere_column, ctx.in);
    readBinary(prewhere_info.need_filter, ctx.in);

    return prewhere_info;
}

void FilterDAGInfo::serialize(IQueryPlanStep::Serialization & ctx) const
{
    actions.serialize(ctx.out, ctx.actions_dag_version, ctx.registry);
    writeStringBinary(column_name, ctx.out);
    writeBinary(do_remove_column, ctx.out);
}

FilterDAGInfo FilterDAGInfo::deserialize(IQueryPlanStep::Deserialization & ctx)
{
    FilterDAGInfo filter_dag_info;

    filter_dag_info.actions = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);
    readStringBinary(filter_dag_info.column_name, ctx.in);
    readBinary(filter_dag_info.do_remove_column, ctx.in);

    return filter_dag_info;
}


FilterDAGInfoPtr castFilterInputsToSnapshotTypes(const FilterDAGInfo & filter, const StorageSnapshot & snapshot, const ContextPtr & context)
{
    ColumnsWithTypeAndName source;
    ColumnsWithTypeAndName result;
    NameSet cast_names;
    const auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
    for (const auto * input : filter.actions.getInputs())
    {
        result.emplace_back(nullptr, input->result_type, input->result_name);
        auto column = snapshot.tryGetColumn(options, input->result_name);
        if (column && !column->type->equals(*input->result_type) && cast_names.insert(input->result_name).second)
            source.emplace_back(nullptr, column->type, input->result_name);
        else
            source.emplace_back(nullptr, input->result_type, input->result_name);
    }

    if (cast_names.empty())
        return nullptr;

    auto converting_dag = ActionsDAG::makeConvertingActions(source, result, ActionsDAG::MatchColumnsMode::Name, context);
    auto dag = ActionsDAG::merge(std::move(converting_dag), filter.actions.clone());

    auto casted = std::make_shared<FilterDAGInfo>();
    casted->column_name = filter.column_name;
    casted->do_remove_column = filter.do_remove_column;

    /// The filter passes its inputs through, and they are the cast columns now: the read keeps the types of `snapshot`.
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> snapshot_inputs;
    for (const auto * input : dag.getInputs())
        if (cast_names.contains(input->result_name))
            snapshot_inputs.emplace(input->result_name, input);

    /// A filter that consists of a column (`USING k`) has that column as its result. The result must be computed from
    /// the cast column while the column itself is passed through with the type of `snapshot`.
    auto & outputs = dag.getOutputs();
    std::optional<size_t> result_position;
    if (cast_names.contains(filter.column_name))
    {
        for (size_t i = 0; i < outputs.size() && !result_position; ++i)
            if (outputs[i]->result_name == filter.column_name)
                result_position = i;
    }

    for (size_t i = 0; i < outputs.size(); ++i)
        if (i != result_position)
            if (auto it = snapshot_inputs.find(outputs[i]->result_name); it != snapshot_inputs.end())
                outputs[i] = it->second;

    /// So the result gets its own name and is removed after filtering, and the column is kept if it was kept before.
    if (result_position)
    {
        String name = "__filter_" + filter.column_name;
        for (size_t i = 0; dag.tryFindInOutputs(name) || snapshot.tryGetColumn(options, name); ++i)
            name = "__filter_" + filter.column_name + "_" + std::to_string(i);
        outputs[*result_position] = &dag.addAlias(*outputs[*result_position], name);
        casted->column_name = name;
        casted->do_remove_column = true;
        if (!filter.do_remove_column)
            outputs.push_back(snapshot_inputs.at(filter.column_name));
    }

    casted->actions = std::move(dag);
    return casted;
}

}
