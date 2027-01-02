#include <Analyzer/Passes/GroupByUnionDistributedPushdownPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionMerge.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <AggregateFunctions/Combinators/AggregateFunctionSimpleState.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Storages/StorageDistributed.h>
#include <IO/WriteHelpers.h>
#include <Common/typeid_cast.h>

#include <unordered_map>
#include <unordered_set>

/** Rewrite GROUP BY over a UNION ALL of passthrough subqueries on Distributed tables
  * (or a single such subquery) so aggregation happens inside the arms:
  *
  *     SELECT x, avg(y) FROM (SELECT x, y FROM dist1 UNION ALL SELECT x, y FROM dist2) GROUP BY x
  *
  * becomes per-arm GROUP BY with avgState(y), merged outside by avgMerge - the shape
  * one would write by hand. Shards then exchange aggregate states instead of raw rows.
  */


namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_group_by_pushdown_over_union;
    extern const SettingsUInt64 distributed_group_by_no_merge;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsUInt64 max_rows_to_group_by;
}

namespace
{

/// Whether an expression can be evaluated on the shards with identical results.
bool isPushableExpression(const IQueryTreeNode * node, const IQueryTreeNode * source)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::COLUMN:
        {
            const auto * column_source = node->as<const ColumnNode &>().getColumnSourceOrNull().get();
            return column_source == source;
        }
        case QueryTreeNodeType::CONSTANT:
            return node->as<const ConstantNode &>().isDeterministic();
        case QueryTreeNodeType::FUNCTION:
        {
            const auto & function_node = node->as<const FunctionNode &>();
            const auto function = function_node.getFunction();
            if (!function || !function->isDeterministic() || !function->isDeterministicInScopeOfQuery()
                || function->isStateful() || function->isServerConstant()
                || function_node.getFunctionName() == "arrayJoin")
                return false;
            for (const auto & argument : function_node.getArguments().getNodes())
                if (!isPushableExpression(argument.get(), source))
                    return false;
            return true;
        }
        default:
            return false;
    }
}

/// Collect aggregate nodes; false if the expression forbids the rewrite.
bool collectAggregates(
    const QueryTreeNodePtr & node,
    std::vector<FunctionNode *> & out)
{
    if (auto * function_node = node->as<FunctionNode>())
    {
        if (function_node->getFunctionName() == "arrayJoin")
            return false;
        if (function_node->hasWindow())
            return false;
        if (function_node->isAggregationCall())
        {
            out.push_back(function_node);
            /// Nested aggregations are forbidden by the analyzer, no need to descend.
            return true;
        }
    }

    switch (node->getNodeType())
    {
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
        case QueryTreeNodeType::LAMBDA:
        case QueryTreeNodeType::TABLE:
        case QueryTreeNodeType::TABLE_FUNCTION:
            return false;
        default:
            break;
    }

    for (const auto & child : node->getChildren())
        if (child && !collectAggregates(child, out))
            return false;

    return true;
}


/// No ONLY_FULL_GROUP_BY here: a bare non-key column is legal SQL but would vanish
/// from the rewritten union output, so every outside-aggregate reference must be a key.
bool onlyKeysReferencedOutsideAggregates(
    const QueryTreeNodePtr & node,
    const IQueryTreeNode * source,
    const std::unordered_set<String> & key_column_names)
{
    if (const auto * function_node = node->as<FunctionNode>())
    {
        if (function_node->isAggregationCall())
            return true; /// arguments are validated separately
    }

    if (const auto * column = node->as<ColumnNode>())
    {
        if (column->getColumnSourceOrNull().get() == source)
            return key_column_names.contains(column->getColumnName());
        return true;
    }

    for (const auto & child : node->getChildren())
        if (child && !onlyKeysReferencedOutsideAggregates(child, source, key_column_names))
            return false;

    return true;
}

struct AggregateToRewrite
{
    String key;
    String function_name;
    QueryTreeNodes arguments;
    QueryTreeNodes parameters;
    String state_column_name;
};

String aggregateSignature(const FunctionNode & function_node)
{
    String key = function_node.getFunctionName() + "(";
    for (const auto & parameter : function_node.getParameters().getNodes())
        key += parameter->formatConvertedASTForErrorMessage() + ",";
    key += "):";
    for (const auto & argument : function_node.getArguments().getNodes())
        key += argument->formatConvertedASTForErrorMessage() + ",";
    return key;
}

/// Clone an outer expression into arm terms: union columns become arm-local projection
/// entries, recast to the union common type. nullptr on anything unexpected.
QueryTreeNodePtr translateExpressionForArm(
    const QueryTreeNodePtr & node,
    const IQueryTreeNode * source,
    const std::unordered_map<String, size_t> & union_column_position,
    const NamesAndTypes & union_columns,
    const QueryTreeNodes & arm_projection_entries,
    const ContextPtr & context)
{
    if (const auto * column = node->as<ColumnNode>())
    {
        if (column->getColumnSourceOrNull().get() != source)
            return nullptr;

        auto it = union_column_position.find(column->getColumnName());
        if (it == union_column_position.end())
            return nullptr;

        size_t position = it->second;
        QueryTreeNodePtr replacement = arm_projection_entries[position]->clone();

        const auto & arm_type = replacement->getResultType();
        const auto & common_type = union_columns[position].type;
        if (!arm_type->equals(*common_type))
            replacement = createCastFunction(std::move(replacement), common_type, context);

        return replacement;
    }

    auto result = node->clone();
    bool changed = false;
    for (auto & child : result->getChildren())
    {
        if (!child)
            continue;
        auto translated = translateExpressionForArm(child, source, union_column_position, union_columns, arm_projection_entries, context);
        if (!translated)
            return nullptr;
        if (translated.get() != child.get())
        {
            child = translated;
            changed = true;
        }
    }

    /// Re-resolve ordinary functions whose argument types may have changed after the casts.
    if (changed)
    {
        if (auto * function_node = result->as<FunctionNode>())
        {
            if (!function_node->isAggregationCall() && function_node->getFunction())
            {
                try
                {
                    resolveOrdinaryFunctionNodeByName(*function_node, function_node->getFunctionName(), context);
                }
                catch (...)
                {
                    return nullptr;
                }
            }
        }
    }

    return result;
}

/// Plain per-row expressions only; e.g. `sum(y) AS s` in a global-aggregation arm
/// would break when cloned into the new GROUP BY or state arguments.
bool isRowPassthroughExpression(const IQueryTreeNode * node)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
        case QueryTreeNodeType::LAMBDA:
        case QueryTreeNodeType::TABLE:
        case QueryTreeNodeType::TABLE_FUNCTION:
            return false;
        case QueryTreeNodeType::FUNCTION:
        {
            const auto & function_node = node->as<const FunctionNode &>();
            if (function_node.isAggregationCall() || function_node.hasWindow()
                || function_node.getFunctionName() == "arrayJoin")
                return false;
            break;
        }
        default:
            break;
    }

    for (const auto & child : node->getChildren())
        if (child && !isRowPassthroughExpression(child.get()))
            return false;

    return true;
}

/// Keys are cloned into both the arm projection and the arm GROUP BY, and the two clones
/// evaluate independently: rand()-style expressions would decorrelate them.
bool isDeterministicRowExpression(const IQueryTreeNode * node)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::CONSTANT:
        case QueryTreeNodeType::COLUMN:
            return true;
        case QueryTreeNodeType::FUNCTION:
        {
            const auto & function_node = node->as<const FunctionNode &>();
            const auto function = function_node.getFunction();
            if (!function || !function->isDeterministic() || !function->isDeterministicInScopeOfQuery()
                || function->isStateful() || function->isServerConstant())
                return false;
            break;
        }
        default:
            return false;
    }

    for (const auto & child : node->getChildren())
        if (child && !isDeterministicRowExpression(child.get()))
            return false;

    return true;
}

/// Whether the arm is a row-passthrough SELECT over a single Distributed table.
/// WHERE/PREWHERE are fine - they filter rows before aggregation in both shapes.
bool isTransparentArm(const QueryNode & arm)
{
    if (arm.hasGroupBy() || arm.hasHaving() || arm.hasWindow()
        || arm.hasOrderBy() || arm.hasLimitBy() || arm.hasLimit() || arm.hasLimitAfter() || arm.hasLimitUntil() || arm.hasOffset()
        || arm.isDistinct() || arm.hasSettingsChanges() || arm.hasInterpolate() || arm.hasWith() || arm.isCTE())
        return false;

    const auto & arm_join_tree = arm.getJoinTreeNode();
    if (!arm_join_tree)
        return false;

    const auto * table_node = arm_join_tree->as<TableNode>();
    if (!table_node)
        return false;

    if (!typeid_cast<const StorageDistributed *>(table_node->getStorage().get()))
        return false;

    /// FINAL/SAMPLE are neither proven safe nor obviously broken: bail.
    if (table_node->hasTableExpressionModifiers())
        return false;

    for (const auto & projection_entry : arm.getProjection().getNodes())
        if (!isRowPassthroughExpression(projection_entry.get()))
            return false;

    return true;
}

class GroupByUnionDistributedPushdownVisitor : public InDepthQueryTreeVisitorWithContext<GroupByUnionDistributedPushdownVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<GroupByUnionDistributedPushdownVisitor>;
    using Base::Base;

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_group_by_pushdown_over_union])
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        tryRewrite(*query_node);
    }

private:
    void tryRewrite(QueryNode & outer)
    {
        const auto & settings = getSettings();

        /// group_by_use_nulls wraps keys into Nullable per aggregation block,
        /// which would change arm output types and break the union header.
        if (settings[Setting::distributed_group_by_no_merge] != 0 || settings[Setting::group_by_use_nulls]
            || settings[Setting::max_rows_to_group_by] != 0)
            return;

        /// Outer SETTINGS are fine: they apply to the whole query context, arms included.
        if (outer.isGroupByWithRollup() || outer.isGroupByWithCube() || outer.isGroupByWithGroupingSets()
            || outer.isGroupByWithTotals()
            || outer.isDistinct() || outer.hasWindow() || outer.hasWhere() || outer.hasPrewhere()
            || outer.hasInterpolate() || outer.hasWith()
            || outer.hasLimitAfter() || outer.hasLimitUntil())
            return;

        auto join_tree = outer.getJoinTreeNode();
        if (!join_tree)
            return;

        const auto * union_node = join_tree->as<UnionNode>();
        const auto * single_query_node = union_node ? nullptr : join_tree->as<QueryNode>();

        if (!union_node && !single_query_node)
            return;

        if (union_node && union_node->getUnionMode() != SelectUnionMode::UNION_ALL)
            return;

        if (union_node && (union_node->isCTE() || union_node->hasSettingsChanges()))
            return;

        const IQueryTreeNode * source = join_tree.get();

        QueryTreeNodes arm_nodes;
        if (union_node)
        {
            for (const auto & child : union_node->getQueries().getNodes())
            {
                auto * arm_query = child->as<QueryNode>();
                if (!arm_query || !isTransparentArm(*arm_query))
                    return;
                arm_nodes.push_back(child);
            }
            if (arm_nodes.size() < 2)
                return;
        }
        else
        {
            if (!single_query_node->isSubquery() || single_query_node->isCTE() || !isTransparentArm(*single_query_node))
                return;
            arm_nodes.push_back(join_tree);
        }

        NamesAndTypes union_columns;
        if (union_node)
            union_columns = union_node->computeProjectionColumns();
        else
            union_columns = arm_nodes.front()->as<QueryNode &>().getProjectionColumns();

        std::unordered_map<String, size_t> union_column_position;
        for (size_t i = 0; i < union_columns.size(); ++i)
        {
            if (!union_column_position.emplace(union_columns[i].name, i).second)
                return;
        }

        /// GROUP BY keys must be plain union-output columns.
        std::vector<size_t> key_positions;
        if (outer.hasGroupBy())
        {
            for (const auto & key : outer.getGroupBy().getNodes())
            {
                const auto * key_column = key->as<ColumnNode>();
                if (!key_column || key_column->getColumnSourceOrNull().get() != source)
                    return;
                auto it = union_column_position.find(key_column->getColumnName());
                if (it == union_column_position.end())
                    return;
                if (std::find(key_positions.begin(), key_positions.end(), it->second) == key_positions.end())
                    key_positions.push_back(it->second);
            }
        }

        std::unordered_set<String> key_column_names;
        for (size_t key_position : key_positions)
            key_column_names.insert(union_columns[key_position].name);

        std::vector<FunctionNode *> aggregate_nodes;
        for (const auto & projection_node : outer.getProjection().getNodes())
        {
            if (!collectAggregates(projection_node, aggregate_nodes))
                return;
            if (!onlyKeysReferencedOutsideAggregates(projection_node, source, key_column_names))
                return;
        }
        if (outer.hasHaving())
        {
            if (!collectAggregates(outer.getHaving(), aggregate_nodes))
                return;
            if (!onlyKeysReferencedOutsideAggregates(outer.getHaving(), source, key_column_names))
                return;
        }
        if (outer.hasOrderBy())
        {
            if (!collectAggregates(outer.getOrderByNode(), aggregate_nodes))
                return;
            if (!onlyKeysReferencedOutsideAggregates(outer.getOrderByNode(), source, key_column_names))
                return;
        }
        if (outer.hasLimitBy())
        {
            if (!collectAggregates(outer.getLimitByNode(), aggregate_nodes))
                return;
            if (!onlyKeysReferencedOutsideAggregates(outer.getLimitByNode(), source, key_column_names))
                return;
        }

        if (aggregate_nodes.empty() && key_positions.empty())
            return;

        std::vector<AggregateToRewrite> aggregates;
        std::unordered_map<String, size_t> aggregate_index_by_key;
        std::unordered_map<String, DataTypePtr> original_result_type_by_key;
        for (const auto * aggregate_node : aggregate_nodes)
        {
            const auto aggregate_function = aggregate_node->getAggregateFunction();
            if (!aggregate_function)
                return;
            if (typeid_cast<const AggregateFunctionState *>(aggregate_function.get())
                || typeid_cast<const AggregateFunctionSimpleState *>(aggregate_function.get())
                || typeid_cast<const AggregateFunctionMerge *>(aggregate_function.get()))
                return;

            const auto & arguments = aggregate_node->getArguments().getNodes();
            for (const auto & argument : arguments)
                if (!isPushableExpression(argument.get(), source))
                    return;

            /// Order-dependent aggregates change observably when input is pre-aggregated
            /// (groupArray, any, argMin ties); ordered-state ones (deltaSum) don't merge at all.
            DataTypes argument_types;
            for (const auto & argument : arguments)
                argument_types.push_back(argument->getResultType());
            auto properties = AggregateFunctionFactory::instance().tryGetProperties(
                aggregate_node->getFunctionName(), NullsAction::EMPTY, argument_types);
            if (!properties || properties->is_order_dependent || properties->requires_ordered_rows_per_state)
                return;

            String key = aggregateSignature(*aggregate_node);
            original_result_type_by_key.emplace(key, aggregate_node->getResultType());

            if (aggregate_index_by_key.emplace(key, aggregates.size()).second)
            {
                AggregateToRewrite entry;
                entry.key = key;
                entry.function_name = aggregate_node->getFunctionName();
                for (const auto & argument : arguments)
                    entry.arguments.push_back(argument);
                for (const auto & parameter : aggregate_node->getParameters().getNodes())
                    entry.parameters.push_back(parameter);
                entry.state_column_name = "__pushdown_state_" + toString(aggregates.size());
                aggregates.push_back(std::move(entry));
            }
        }

        for (const auto & aggregate : aggregates)
            if (union_column_position.contains(aggregate.state_column_name))
                return;

        struct ArmRewrite
        {
            QueryTreeNodes projection_entries;
            QueryTreeNodes group_by_entries;
        };

        DataTypes state_types(aggregates.size());
        std::vector<ArmRewrite> arm_rewrites;
        arm_rewrites.reserve(arm_nodes.size());

        for (const auto & arm_node : arm_nodes)
        {
            const auto & arm_query = arm_node->as<QueryNode &>();
            const auto & arm_projection_entries = arm_query.getProjection().getNodes();

            ArmRewrite rewrite;

            for (size_t key_position : key_positions)
            {
                if (!isDeterministicRowExpression(arm_projection_entries[key_position].get()))
                    return;

                auto key_entry = arm_projection_entries[key_position]->clone();
                key_entry->setAlias(union_columns[key_position].name);
                rewrite.projection_entries.push_back(key_entry);
                auto group_by_entry = key_entry->clone();
                group_by_entry->setAlias({});
                rewrite.group_by_entries.push_back(std::move(group_by_entry));
            }

            for (size_t aggregate_index = 0; aggregate_index < aggregates.size(); ++aggregate_index)
            {
                const auto & aggregate = aggregates[aggregate_index];

                auto state_function = std::make_shared<FunctionNode>(aggregate.function_name + "State");
                auto & state_arguments = state_function->getArguments().getNodes();
                for (const auto & argument : aggregate.arguments)
                {
                    auto translated = translateExpressionForArm(
                        argument, source, union_column_position, union_columns, arm_projection_entries, getContext());
                    if (!translated)
                        return;
                    state_arguments.push_back(std::move(translated));
                }
                for (const auto & parameter : aggregate.parameters)
                    state_function->getParameters().getNodes().push_back(parameter->clone());

                try
                {
                    resolveAggregateFunctionNodeByName(*state_function, state_function->getFunctionName());
                }
                catch (...)
                {
                    return;
                }

                auto state_type = state_function->getResultType();
                if (!typeid_cast<const DataTypeAggregateFunction *>(state_type.get()))
                    return;

                if (!state_types[aggregate_index])
                    state_types[aggregate_index] = state_type;
                else if (!DataTypeAggregateFunction::strictEquals(state_types[aggregate_index], state_type))
                    return;

                state_function->setAlias(aggregate.state_column_name);
                rewrite.projection_entries.push_back(std::move(state_function));
            }

            arm_rewrites.push_back(std::move(rewrite));
        }

        /// Validate the outer merge result types before committing anything.
        for (size_t aggregate_index = 0; aggregate_index < aggregates.size(); ++aggregate_index)
        {
            const auto & aggregate = aggregates[aggregate_index];

            auto merge_function = std::make_shared<FunctionNode>(aggregate.function_name + "Merge");
            merge_function->getArguments().getNodes().push_back(std::make_shared<ColumnNode>(
                NameAndTypePair{aggregate.state_column_name, state_types[aggregate_index]},
                outer.getJoinTreeNodeTyped()));
            for (const auto & parameter : aggregate.parameters)
                merge_function->getParameters().getNodes().push_back(parameter->clone());

            try
            {
                resolveAggregateFunctionNodeByName(*merge_function, merge_function->getFunctionName());
            }
            catch (...)
            {
                return;
            }

            const auto & original_type = original_result_type_by_key.at(aggregate.key);
            if (!original_type->equals(*merge_function->getResultType()))
                return;
        }

        /// Commit. Replace the projection and GROUP BY of every arm and re-resolve
        /// the cached projection columns.
        for (size_t arm_index = 0; arm_index < arm_nodes.size(); ++arm_index)
        {
            auto & arm_query = arm_nodes[arm_index]->as<QueryNode &>();
            auto & new_projection = arm_query.getProjectionNode()->as<ListNode &>().getNodes();
            new_projection = arm_rewrites[arm_index].projection_entries;

            if (!arm_rewrites[arm_index].group_by_entries.empty())
                arm_query.getGroupByNode()->as<ListNode &>().getNodes() = arm_rewrites[arm_index].group_by_entries;

            NamesAndTypes new_projection_columns;
            size_t entry_index = 0;
            for (size_t key_position : key_positions)
                new_projection_columns.emplace_back(
                    union_columns[key_position].name,
                    arm_rewrites[arm_index].projection_entries[entry_index++]->getResultType());
            for (const auto & aggregate : aggregates)
                new_projection_columns.emplace_back(
                    aggregate.state_column_name,
                    arm_rewrites[arm_index].projection_entries[entry_index++]->getResultType());

            arm_query.setProjectionAliasesToOverride({});
            arm_query.clearProjectionColumns();
            arm_query.resolveProjectionColumns(std::move(new_projection_columns));
        }

        /// Replace outer aggregates with the merge composition, in place; types are unchanged,
        /// so the outer cached projection columns stay valid. Direct projection entries keep
        /// their output name via forced alias, or `avg(y)` would rename to the merge expression.
        const auto & outer_projection_columns = outer.getProjectionColumns();
        auto source_expression = outer.getJoinTreeNodeTyped();
        auto & outer_projection_nodes = outer.getProjection().getNodes();
        for (size_t projection_index = 0; projection_index < outer_projection_nodes.size(); ++projection_index)
        {
            const String * forced_name = projection_index < outer_projection_columns.size()
                ? &outer_projection_columns[projection_index].name
                : nullptr;
            replaceAggregatesInPlace(outer_projection_nodes[projection_index], aggregates, state_types, source_expression, forced_name);
        }
        if (outer.hasHaving())
            replaceAggregatesInPlace(outer.getHaving(), aggregates, state_types, source_expression);
        if (outer.hasOrderBy())
            replaceAggregatesInPlace(outer.getOrderByNode(), aggregates, state_types, source_expression);
        if (outer.hasLimitBy())
            replaceAggregatesInPlace(outer.getLimitByNode(), aggregates, state_types, source_expression);
    }

    void replaceAggregatesInPlace(
        QueryTreeNodePtr & node,
        const std::vector<AggregateToRewrite> & aggregates,
        const DataTypes & state_types,
        const TableExpressionNodePtr & source_expression,
        const String * forced_root_name = nullptr)
    {
        if (auto * function_node = node->as<FunctionNode>())
        {
            if (function_node->isAggregationCall() && !function_node->hasWindow())
            {
                String key = aggregateSignature(*function_node);
                for (size_t aggregate_index = 0; aggregate_index < aggregates.size(); ++aggregate_index)
                {
                    if (aggregates[aggregate_index].key != key)
                        continue;

                    auto merge_function = std::make_shared<FunctionNode>(function_node->getFunctionName() + "Merge");
                    merge_function->getArguments().getNodes().push_back(std::make_shared<ColumnNode>(
                        NameAndTypePair{aggregates[aggregate_index].state_column_name, state_types[aggregate_index]},
                        source_expression));
                    for (const auto & parameter : function_node->getParameters().getNodes())
                        merge_function->getParameters().getNodes().push_back(parameter->clone());

                    const auto alias = function_node->getAlias();
                    if (!alias.empty())
                        merge_function->setAlias(alias);
                    else if (forced_root_name && !forced_root_name->empty())
                        merge_function->setAlias(*forced_root_name);

                    resolveAggregateFunctionNodeByName(*merge_function, merge_function->getFunctionName());
                    node = std::move(merge_function);
                    return;
                }
                return;
            }
        }

        for (auto & child : node->getChildren())
            if (child)
                replaceAggregatesInPlace(child, aggregates, state_types, source_expression);
    }
};

}

void GroupByUnionDistributedPushdownPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    GroupByUnionDistributedPushdownVisitor visitor(context);
    visitor.visit(query_tree_node);
}

}
