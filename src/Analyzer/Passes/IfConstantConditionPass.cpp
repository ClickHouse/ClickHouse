#include <Analyzer/Passes/IfConstantConditionPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Storages/IStorage.h>

namespace DB
{

namespace
{

/// The planner tells GROUP BY keys apart by expression and by column source, not by the aliases in the expression.
/// A column is named after the unique alias of its source instead, so that comparing keys does not compare sources.
QueryTreeNodePtr cloneForComparison(const QueryTreeNodePtr & node)
{
    auto name_after_source = [](QueryTreeNodePtr & current)
    {
        const auto * column_node = current->as<ColumnNode>();
        if (!column_node)
            return;
        auto source = column_node->getColumnSourceOrNull();
        if (source && source->hasAlias())
            current = std::make_shared<ColumnNode>(
                NameAndTypePair{source->getAlias() + "." + column_node->getColumnName(), column_node->getColumnType()},
                TableExpressionNodeWeakPtr{});
    };

    auto result = node->clone();
    name_after_source(result);
    std::vector<IQueryTreeNode *> nodes{result.get()};
    while (!nodes.empty())
    {
        auto * current = nodes.back();
        nodes.pop_back();
        current->removeAlias();
        for (auto & child : current->getChildren())
        {
            if (!child || child->getNodeType() == QueryTreeNodeType::QUERY || child->getNodeType() == QueryTreeNodeType::UNION)
                continue;
            name_after_source(child);
            nodes.push_back(child.get());
        }
    }
    return result;
}

std::optional<bool> tryGetConstantCondition(const ConstantNode & constant_node)
{
    const auto & value = constant_node.getValue();
    switch (value.getType())
    {
        case Field::Types::Int64:
            return value.safeGet<Int64>() != 0;
        case Field::Types::UInt64:
            return value.safeGet<UInt64>() != 0;
        case Field::Types::Bool:
            return value.safeGet<bool>();
        default:
            return {};
    }
}

/// A column of a table expression: the table expression and the name of the column.
using ColumnsOfTableExpressions = SetWithMemoryTracking<std::pair<const IQueryTreeNode *, String>>;

/** Calls `visit_column` for every column that the expression reads, and for the columns that `visit_column` adds
  * to `nodes`. Returns false as soon as `visit_column` does.
  * A subquery inside the expression is not entered: what it reads from the outside are its correlated columns.
  */
template <typename VisitColumn>
bool visitColumnsOfExpression(const QueryTreeNodePtr & expression, VisitColumn && visit_column)
{
    VectorWithMemoryTracking<QueryTreeNodePtr> nodes{expression};
    while (!nodes.empty())
    {
        auto node = std::move(nodes.back());
        nodes.pop_back();

        const auto * query_node = node->as<QueryNode>();
        const auto * union_node = node->as<UnionNode>();
        if (query_node || union_node)
        {
            const auto & correlated_columns = query_node ? query_node->getCorrelatedColumns() : union_node->getCorrelatedColumns();
            for (const auto & correlated_column : correlated_columns)
                nodes.push_back(correlated_column);
            continue;
        }

        if (const auto * column_node = node->as<ColumnNode>())
        {
            auto source = column_node->getColumnSourceOrNull();
            if (source && !visit_column(*source, column_node->getColumnName(), nodes))
                return false;
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes.push_back(child);
    }
    return true;
}

/// Adds the expressions of the columns of the subquery that have the name. Returns false if there are none.
bool addProjectionExpressions(const QueryNode & subquery, const String & column_name, VectorWithMemoryTracking<QueryTreeNodePtr> & nodes)
{
    const auto & projection_columns = subquery.getProjectionColumns();
    const auto & projection_nodes = subquery.getProjection().getNodes();

    bool found = false;
    for (size_t i = 0; i < projection_columns.size() && i < projection_nodes.size(); ++i)
    {
        if (projection_columns[i].name == column_name)
        {
            nodes.push_back(projection_nodes[i]);
            found = true;
        }
    }
    return found;
}

/** Whether the query is the same without `dropped_node`, an argument with aggregate functions, as with it,
  * while `chosen_node` remains.
  *
  * A column that only the dropped argument reads is not used anymore, and then it is not calculated at all:
  * `RemoveUnusedProjectionColumnsPass` removes it from a subquery when the query is analyzed again, which is
  * on a shard and inside a view, and a table is asked for fewer columns, which changes the query of a view,
  * of a `Merge` table and of a `Distributed` table. It is what happens to a query that is written without the argument,
  * but it is not always the same result: a query without its last aggregate function treats the constant keys of
  * GROUP BY in another way, see https://github.com/ClickHouse/ClickHouse/issues/141194.
  *
  * So every column that the dropped argument reads must be one that
  * - the chosen argument reads as well, also through the columns of subqueries: such a column remains used;
  * - or is an expression without aggregate functions of a subquery, over the columns of these kinds;
  * - or is a column of a `MergeTree` table, which returns the same rows whatever columns it is asked for.
  */
bool isSameQueryWithoutArgument(const QueryTreeNodePtr & dropped_node, const QueryTreeNodePtr & chosen_node)
{
    ColumnsOfTableExpressions retained_columns;
    visitColumnsOfExpression(chosen_node,
        [&](const IQueryTreeNode & source, const String & column_name, VectorWithMemoryTracking<QueryTreeNodePtr> & nodes)
        {
            if (retained_columns.emplace(&source, column_name).second)
            {
                if (const auto * subquery = source.as<QueryNode>())
                    addProjectionExpressions(*subquery, column_name, nodes);
            }
            return true;
        });

    ColumnsOfTableExpressions checked_columns;
    return visitColumnsOfExpression(dropped_node,
        [&](const IQueryTreeNode & source, const String & column_name, VectorWithMemoryTracking<QueryTreeNodePtr> & nodes)
        {
            if (retained_columns.contains({&source, column_name}) || !checked_columns.emplace(&source, column_name).second)
                return true;

            switch (source.getNodeType())
            {
                case QueryTreeNodeType::QUERY:
                {
                    const auto first_expression = nodes.size();
                    if (!addProjectionExpressions(source.as<QueryNode &>(), column_name, nodes))
                        return false;

                    for (size_t i = first_expression; i < nodes.size(); ++i)
                        if (hasAggregateFunctionNodes(nodes[i]))
                            return false;
                    return true;
                }
                case QueryTreeNodeType::TABLE:
                {
                    return source.as<TableNode &>().getStorage()->isMergeTree();
                }
                case QueryTreeNodeType::LAMBDA:
                case QueryTreeNodeType::LAMBDA_ARGS:
                {
                    /// An argument of a lambda function.
                    return true;
                }
                default:
                {
                    /// Among others, a column of a union, which has more ways to change when a column is removed.
                    return false;
                }
            }
        });
}

class IfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * query_node = node->as<QueryNode>())
            skip_query_folding.push_back(ifConstantConditionFoldingMergesGroupingKeys(*query_node, getContext()));
    }

    /// After the arguments, so that a chain collapses in one visit and visiting a shared node again is a no-op.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            skip_query_folding.pop_back();
            return;
        }

        if (!skip_query_folding.empty() && skip_query_folding.back())
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
            return;

        if (function_node->getArguments().getNodes().size() != 3)
            return;

        auto & first_argument = function_node->getArguments().getNodes()[0];
        const auto * first_argument_constant_node = first_argument->as<ConstantNode>();
        if (!first_argument_constant_node)
            return;

        const auto condition = tryGetConstantCondition(*first_argument_constant_node);
        if (!condition)
            return;
        const bool condition_boolean_value = *condition;

        const auto & arguments = function_node->getArguments().getNodes();
        QueryTreeNodePtr argument_node = arguments[condition_boolean_value ? 1 : 2];
        const auto & dropped_node = arguments[condition_boolean_value ? 2 : 1];

        /// Aggregate functions and `arrayJoin` decide the number of rows. A branch with `arrayJoin` must not be dropped,
        /// and a branch with aggregate functions only if the query calculates aggregate functions without it,
        /// which is if the chosen branch has them as well:
        ///
        /// SELECT if(toTypeName(x) = 'UInt8', toFloat64(sum(x)), sum(toFloat64(x))) FROM test_table;
        ///
        /// Here only one of the two aggregate functions is calculated. And the columns that only the dropped branch
        /// reads must be the ones that change nothing when they are not calculated: see `isSameQueryWithoutArgument`.
        if (!isQueryOrUnionNode(dropped_node))
        {
            if (hasFunctionNode(dropped_node, "arrayJoin"))
                return;

            if (hasAggregateFunctionNodes(dropped_node)
                && (isQueryOrUnionNode(argument_node) || !hasAggregateFunctionNodes(argument_node)
                    || !isSameQueryWithoutArgument(dropped_node, argument_node)))
                return;
        }

        /// `equals` does not tell `Bool` from `UInt8`: `if(0, x, b)` is `UInt8` for `x UInt8, b Bool`.
        if (isSameType(*node->getResultType(), *argument_node->getResultType()))
        {
            node = argument_node;
            return;
        }

        /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: fold it like the key and keep it Nullable.
        const auto argument_node_type = argument_node->getNodeType();
        const bool argument_can_be_nullable = argument_node_type == QueryTreeNodeType::COLUMN
            || (argument_node_type == QueryTreeNodeType::FUNCTION && argument_node->as<FunctionNode &>().isOrdinaryCall());
        if (argument_can_be_nullable && isSameType(*function_node->getFunctionOrThrow()->getResultType(), *argument_node->getResultType()))
        {
            auto nullable_argument_node = argument_node->clone();
            nullable_argument_node->convertToNullable();
            node = std::move(nullable_argument_node);
        }
    }

private:
    /// Whether folding is skipped in the expressions of each enclosing query; nested queries decide for themselves.
    std::vector<bool> skip_query_folding;
};

class AggregateFunctionIfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<AggregateFunctionIfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<AggregateFunctionIfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall())
            return;

        auto & arguments = function_node->getArguments().getNodes();
        if (arguments.empty())
            return;

        /// Only the outermost combinator takes the condition as the last argument. It is checked first, because the last
        /// argument of another function can be a constant too large to be a `Field`.
        const auto & function_name = function_node->getFunctionName();
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(function_name);
        if (!combinator || combinator->getName() != "If")
            return;

        const auto * condition_node = arguments.back()->as<ConstantNode>();
        if (!condition_node || tryGetConstantCondition(*condition_node) != true)
            return;

        DataTypes argument_types;
        for (size_t i = 0; i + 1 < arguments.size(); ++i)
            argument_types.push_back(arguments[i]->getResultType());

        const auto & if_function = function_node->getAggregateFunction();
        const auto & parameters = if_function->getParameters();
        const auto name = function_name.substr(0, function_name.size() - combinator->getName().size());
        /// The shards of a distributed query resolve the name again, and a renamed function is another one:
        /// `countDistinct` is `count_distinct_implementation`, but `countDistinctIf` may be the exact `count` with -Distinct.
        /// A user defined function of that name is resolved before an aggregate function.
        if (QueryAnalyzer::rewriteAggregateFunctionNameIfNeeded(name, NullsAction::EMPTY, argument_types, parameters, getContext()) != name
            || UserDefinedSQLFunctionFactory::instance().has(name)
            || UserDefinedExecutableFunctionFactory::has(name, getContext())) /// NOLINT(readability-static-accessed-through-instance)
            return;

        AggregateFunctionProperties properties;
        auto function = AggregateFunctionFactory::instance().get(name, NullsAction::EMPTY, argument_types, parameters, properties);

        /// Not the same for a few functions with `Nullable` arguments, for example returning a `Tuple` or a state.
        if (!isSameType(*function->getResultType(), *if_function->getResultType()))
            return;

        arguments.pop_back();
        function_node->resolveAsAggregateFunction(std::move(function));
    }
};

}

/// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so folding may make two keys
/// equal only if they are in the same grouping sets; a ROLLUP or CUBE key is told apart by its position.
bool ifConstantConditionFoldingMergesGroupingKeys(const QueryNode & query_node, const ContextPtr & context)
{
    if (!query_node.isGroupByWithRollup() && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets())
        return false;

    QueryTreeNodePtrWithLocalHashMap<std::vector<size_t>> key_grouping_sets;
    auto add_key = [&](const QueryTreeNodePtr & key, size_t grouping_set)
    {
        auto & grouping_sets = key_grouping_sets[cloneForComparison(key)];
        if (grouping_sets.empty() || grouping_sets.back() != grouping_set)
            grouping_sets.push_back(grouping_set);
    };

    const auto & group_by_nodes = query_node.getGroupBy().getNodes();
    for (size_t i = 0; i < group_by_nodes.size(); ++i)
    {
        if (query_node.isGroupByWithGroupingSets())
        {
            for (const auto & key : group_by_nodes[i]->as<ListNode &>().getNodes())
                add_key(key, i);
        }
        else
        {
            add_key(group_by_nodes[i], i);
        }
    }

    QueryTreeNodePtrWithLocalHashMap<const std::vector<size_t> *> folded_key_grouping_sets;
    for (const auto & [key, grouping_sets] : key_grouping_sets)
    {
        auto folded_key = key.node->clone();
        IfConstantConditionVisitor(context).visit(folded_key);
        auto [it, inserted] = folded_key_grouping_sets.emplace(std::move(folded_key), &grouping_sets);
        if (!inserted && *it->second != grouping_sets)
            return true;
    }

    return false;
}

void IfConstantConditionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    IfConstantConditionVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

void AggregateFunctionIfConstantConditionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    AggregateFunctionIfConstantConditionVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
