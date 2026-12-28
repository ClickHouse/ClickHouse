#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Interpreters/Set.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectQuery.h>
#include <Planner/PlannerContext.h>
#include <Storages/IStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Interpreters/Context.h>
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

std::optional<String> SelectQueryInfo::getRowCountOnlyColumnName(const IStorage & storage, const ContextPtr & context) const
{
    if (!planner_context || !table_expression)
        return {};

    /// The planner looks up the row policies by the name the analyzer resolved the table by.
    auto storage_id = storage.getStorageID();
    if (const auto * table_node = table_expression->as<TableNode>())
        storage_id = table_node->getStorageID();
    else if (const auto * table_function_node = table_expression->as<TableFunctionNode>())
        storage_id = table_function_node->getStorageID();

    if (prewhere_info || row_level_filter || additional_filter_ast || getEffectiveRowPolicyFilter(storage, storage_id, context)
        || context->canUseParallelReplicasCustomKey())
        return {};

    const auto * data = planner_context->getTableExpressionDataOrNull(table_expression);
    if (!data || !data->getRowCountOnlyColumnIdentifier())
        return {};

    if (const auto * column_name = data->getColumnNameOrNull(*data->getRowCountOnlyColumnIdentifier()))
        return *column_name;
    return {};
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

}
