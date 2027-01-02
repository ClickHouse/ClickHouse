#include <Analyzer/createUniqueAliasesIfNecessary.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/Utils.h>

namespace DB
{

namespace
{

class CreateUniqueTableAliasesVisitor : public InDepthQueryTreeVisitorWithContext<CreateUniqueTableAliasesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CreateUniqueTableAliasesVisitor>;

    explicit CreateUniqueTableAliasesVisitor(const ContextPtr & context)
        : Base(context)
    {
        // Insert a fake node on top of the stack.
        scope_nodes_stack.push_back(std::make_shared<LambdaNode>(std::make_shared<LambdaArgumentsNode>(Names{}), nullptr, false));
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto node_type = node->getNodeType();

        switch (node_type)
        {
            case QueryTreeNodeType::QUERY:
                [[fallthrough]];
            case QueryTreeNodeType::UNION:
            {
                /// Queries like `(SELECT 1) as t` have invalid syntax. To avoid creating such queries (e.g. in StorageDistributed)
                /// we need to remove aliases for top level queries.
                /// N.B. Subquery depth starts count from 1, so the following condition checks if it's a top level.
                if (getSubqueryDepth() == 1)
                {
                    node->removeAlias();
                    break;
                }
                [[fallthrough]];
            }
            case QueryTreeNodeType::TABLE:
                [[fallthrough]];
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                auto & alias = table_expression_to_alias[node];
                if (alias.empty())
                {
                    scope_to_nodes_with_aliases[scope_nodes_stack.back()].push_back(node);
                    ++next_id;
                    alias = fmt::format("__table{}", next_id);
                    node->setAlias(alias);
                }
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                ++array_join_count;
                /// Simulate previous behaviour and preserve table naming with previous versions
                ++next_id;
                break;
            }
            default:
                break;
        }

        switch (node_type)
        {
            case QueryTreeNodeType::QUERY:
                [[fallthrough]];
            case QueryTreeNodeType::UNION:
                [[fallthrough]];
            case QueryTreeNodeType::LAMBDA:
                scope_nodes_stack.push_back(node);
                break;
            default:
                break;
        }
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (scope_nodes_stack.back() == node)
        {
            if (auto it = scope_to_nodes_with_aliases.find(scope_nodes_stack.back());
                it != scope_to_nodes_with_aliases.end())
            {
                for (const auto & node_with_alias : it->second)
                {
                    table_expression_to_alias.erase(node_with_alias);
                }
                scope_to_nodes_with_aliases.erase(it);
            }
            scope_nodes_stack.pop_back();
        }

        /// Here we revisit subquery for IN function. Reasons:
        /// * For remote query execution, query tree may be traversed a few times.
        ///   In such a case, it is possible to get AST like
        ///   `IN ((SELECT ... FROM table AS __table4) AS __table1)` which result in
        ///   `Multiple expressions for the alias` exception
        /// * Tables in subqueries could have different aliases => different three hashes,
        ///   which is important to be able to find a set in PreparedSets
        /// See 01253_subquery_in_aggregate_function_JustStranger.
        ///
        /// So, we revisit this subquery to make aliases stable.
        /// This should be safe cause columns from IN subquery can't be used in main query anyway.
        /// The new visitor revisits the INs inside the right argument, so this visitor does not.
        if (node->getNodeType() == QueryTreeNodeType::FUNCTION)
        {
            auto * function_node = node->as<FunctionNode>();
            if (isNameOfInFunction(function_node->getFunctionName()))
            {
                auto & arguments = function_node->getArguments().getNodes();
                for (size_t i = 0; i + 1 < arguments.size(); ++i)
                    visit(arguments[i]);

                /// Avoid aliasing IN `table`
                bool revisit = arguments.back()->getNodeType() != QueryTreeNodeType::TABLE;
                const auto previous_array_join_count = array_join_count;
                in_subquery_depth += revisit;
                visit(arguments.back());
                in_subquery_depth -= revisit;

                if (array_join_count != previous_array_join_count && isQueryOrUnionNode(arguments.back())
                    && !isCorrelatedQueryOrUnionNode(arguments.back()))
                    in_subqueries_with_array_join.push_back(arguments.back());

                if (revisit && in_subquery_depth == 0)
                    CreateUniqueTableAliasesVisitor(getContext()).visit(arguments.back());
            }
        }
    }

    /// leaveImpl visits the arguments of IN itself.
    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
    {
        if (auto * function_node = parent->as<FunctionNode>())
            return !(isNameOfInFunction(function_node->getFunctionName()) && child == function_node->getArgumentsNode());
        return true;
    }

    QueryTreeNodes in_subqueries_with_array_join;

private:
    size_t array_join_count = 0;
    size_t next_id = 0;
    size_t in_subquery_depth = 0;

    // Stack of nodes which create scopes: QUERY, UNION and LAMBDA.
    QueryTreeNodes scope_nodes_stack;

    std::unordered_map<QueryTreeNodePtr, QueryTreeNodes> scope_to_nodes_with_aliases;

    // We need to use raw pointer as a key, not a QueryTreeNodePtrWithHash.
    std::unordered_map<QueryTreeNodePtr, String> table_expression_to_alias;
};

class CreateUniqueArrayJoinAliasesVisitor : public InDepthQueryTreeVisitorWithContext<CreateUniqueArrayJoinAliasesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CreateUniqueArrayJoinAliasesVisitor>;
    CreateUniqueArrayJoinAliasesVisitor(const ContextPtr & context, const QueryTreeNodes & in_subqueries)
        : Base(context)
    {
        if (in_subqueries.size() < 2)
            return;

        /// `PlannerContext::createSetKey` includes the generated column names. group equal `IN` subqueries
        /// before renaming any columns, so the keys of the structural comparison never change.
        QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<size_t> groups;
        for (const auto & subquery : in_subqueries)
        {
            auto it = groups.try_emplace(subquery, groups.size()).first;
            subquery_group.emplace(subquery.get(), it->second);
        }
        group_start.resize(groups.size());
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (auto * array_join_typed = node->as<ArrayJoinNode>())
        {
            populateRenamingMap(array_join_typed, renaming[array_join_typed]);
            return;
        }

        auto * column_node = node->as<ColumnNode>();
        if (!column_node || replaced_nodes_set.contains(node))
            return;

        /// A column without a source can only be the virtual `__grouping_set` column, which is never an
        /// `ARRAY JOIN` expression and therefore never needs to be renamed. Assert the invariant instead of
        /// silently skipping every sourceless column, so that a genuinely broken query tree is still caught.
        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
        {
            chassert(column_node->mayHaveNoSource(), "Column node without a source: " + column_node->getColumnName());
            return;
        }

        auto * array_join = column_source->as<ArrayJoinNode>();
        if (!array_join)
            return;

        auto & renaming_map = getRenamingMap(array_join);

        auto new_column = column_node->getColumn();
        new_column.name = renaming_map[column_node->getColumnName()];
        auto new_column_node = std::make_shared<ColumnNode>(new_column, column_source);

        node = std::move(new_column_node);
        replaced_nodes_set.insert(node);
    }

    bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr & child)
    {
        if (subquery_group.empty() || !isQueryOrUnionNode(child))
            return true;
        auto it = subquery_group.find(child.get());
        if (it == subquery_group.end())
            return true;

        auto & start = group_start[it->second];
        if (!start)
        {
            start = next_id;
            return true;
        }

        /// repeat the first copy's numbering, but still count the expressions for subsequent joins.
        const size_t outer_id = next_id;
        next_id = *start;
        visit(child);
        next_id = outer_id + (next_id - *start);
        return false;
    }

private:

    using RenamingMap = std::unordered_map<String, String>;

    void populateRenamingMap(ArrayJoinNode * array_join, RenamingMap & result)
    {
        if (result.empty())
        {
            for (auto & array_join_expression : array_join->getJoinExpressions())
            {
                auto * array_join_column = array_join_expression->as<ColumnNode>();
                chassert(array_join_column != nullptr);

                ++next_id;
                String unique_expression_name = fmt::format("__array_join_exp_{}", next_id);
                result.emplace(array_join_column->getColumnName(), unique_expression_name);

                auto replacement_column = array_join_column->getColumn();
                replacement_column.name = unique_expression_name;
                auto replacement_column_node = std::make_shared<ColumnNode>(replacement_column, array_join_column->getExpression(), array_join_column->getColumnSource());
                replacement_column_node->setAlias(unique_expression_name);

                array_join_expression = std::move(replacement_column_node);
                replaced_nodes_set.insert(array_join_expression);
            }
        }
    }

    RenamingMap & getRenamingMap(ArrayJoinNode * array_join)
    {
        auto & result  = renaming[array_join];

        populateRenamingMap(array_join, result);

        return result;
    }

    size_t next_id = 0;

    std::unordered_map<const IQueryTreeNode *, size_t> subquery_group;
    std::vector<std::optional<size_t>> group_start;
    std::unordered_map<ArrayJoinNode *, RenamingMap> renaming;

    // TODO: Remove this field when identifier resolution cache removed from analyzer.
    std::unordered_set<QueryTreeNodePtr> replaced_nodes_set;
};

}

void createUniqueAliasesIfNecessary(QueryTreeNodePtr & node, const ContextPtr & context)
{
    /*
     * For each table expression in the Query Tree generate and add a unique alias.
     * If table expression had an alias in initial query tree, override it.
     */
    CreateUniqueTableAliasesVisitor table_aliases(context);
    table_aliases.visit(node);

    /* Generate unique aliases for array join expressions.
     * It's required to create a valid AST for distributed query.
     */
    CreateUniqueArrayJoinAliasesVisitor(context, table_aliases.in_subqueries_with_array_join).visit(node);
}

}
