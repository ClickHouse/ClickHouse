#include <Analyzer/Passes/CrossToInnerJoinPass.h>

#include <Columns/ColumnConst.h>

#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/getLeastSupertype.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>

#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Utils.h>

#include <Functions/logical.h>

#include <Interpreters/JoinUtils.h>

#include <Processors/QueryPlan/FilterStep.h>

#include <Core/Settings.h>
#include <Common/typeid_cast.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_dynamic_type_in_join_keys;
    extern const SettingsUInt64 cross_to_inner_join_rewrite;
    extern const SettingsBool use_variant_default_implementation_for_comparisons;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
}

namespace
{

using ConditionPositions = UnorderedMapWithMemoryTracking<const IQueryTreeNode *, size_t>;

bool conditionCanBeMovedToTheFrontOfAndChain(const QueryTreeNodePtr & condition)
{
    QueryTreeNodes nodes_to_visit = {condition};
    while (!nodes_to_visit.empty())
    {
        auto current = nodes_to_visit.back();
        nodes_to_visit.pop_back();

        auto current_type = current->getNodeType();
        if (current_type == QueryTreeNodeType::QUERY || current_type == QueryTreeNodeType::UNION)
            continue;

        if (const auto * function_node = current->as<FunctionNode>())
        {
            auto function_base = function_node->getFunction();
            if (!function_base)
                return false;

            DataTypesWithConstInfo arguments;
            for (const auto & argument : function_node->getArgumentColumns())
                arguments.push_back({argument.type, argument.column != nullptr, typeid_cast<const ColumnConst *>(argument.column.get())});

            if (!canFunctionBeMovedToTheFrontOfAndChain(*function_base, arguments))
                return false;
        }

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_visit.push_back(child);
    }

    return true;
}

void extractJoinConditions(
    const QueryTreeNodePtr & node,
    QueryTreeNodes & equi_conditions,
    QueryTreeNodes & other,
    ConditionPositions & positions)
{
    auto * func = node->as<FunctionNode>();
    if (!func || func->getFunctionName() != "and")
        positions.emplace(node.get(), positions.size());

    if (!func)
    {
        other.push_back(node);
        return;
    }

    const auto & args = func->getArguments().getNodes();

    if (args.size() == 2 && func->getFunctionName() == "equals")
    {
        /// A JOIN key is computed on every row of its table, ahead of the conditions written before it.
        bool is_first = equi_conditions.empty()
            && std::ranges::all_of(other, [](const auto & condition) { return condition->getNodeType() == QueryTreeNodeType::CONSTANT; });
        if (is_first || conditionCanBeMovedToTheFrontOfAndChain(node))
        {
            equi_conditions.push_back(node);
        }
        else
        {
            other.push_back(node);
        }
    }
    else if (func->getFunctionName() == "and")
    {
        for (const auto & arg : args)
            extractJoinConditions(arg, equi_conditions, other, positions);
    }
    else
    {
        other.push_back(node);
    }
}

/// A condition may become a join key only if its value is stable within one query: in the key position it
/// is evaluated per row of each joined side instead of once per row of the cross product. Hence
/// `isDeterministicInScopeOfQuery` rather than `isDeterministic`, which would reject a sound `now`.
bool canMoveToJoinExpression(const QueryTreeNodePtr & node)
{
    QueryTreeNodes nodes_to_visit = {node};
    while (!nodes_to_visit.empty())
    {
        auto current = nodes_to_visit.back();
        nodes_to_visit.pop_back();

        auto current_type = current->getNodeType();
        if (current_type == QueryTreeNodeType::QUERY || current_type == QueryTreeNodeType::UNION)
            continue;

        if (const auto * function_node = current->as<FunctionNode>())
        {
            if (function_node->isWindowCall() || !function_node->isOrdinaryCall())
                return false;

            auto function_base = function_node->getFunction();
            if (!function_base || function_base->isStateful() || !function_base->isDeterministicInScopeOfQuery()
                || function_base->isServerConstant())
                return false;
        }

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_visit.push_back(child);
    }

    return true;
}

const QueryTreeNodePtr & getEquiArgument(const QueryTreeNodePtr & cond, size_t index)
{
    const auto * func = cond->as<FunctionNode>();
    chassert(func && func->getFunctionName() == "equals" && func->getArguments().getNodes().size() == 2);
    return func->getArguments().getNodes()[index];
}

bool findInTableExpression(const QueryTreeNodePtr & source, const QueryTreeNodePtr & table_expression)
{
    if (!source)
        return true;

    if (source->isEqual(*table_expression))
        return true;

    if (const auto * join_node = table_expression->as<JoinNode>())
    {
        return findInTableExpression(source, join_node->getLeftTableExpressionNode())
            || findInTableExpression(source, join_node->getRightTableExpressionNode());
    }

    return false;
}

void getJoinNodes(QueryTreeNodePtr & join_tree_node, std::vector<JoinNode *> & join_nodes)
{
    auto * join_node = join_tree_node->as<JoinNode>();
    if (!join_node)
        return;

    if (!isCrossOrComma(join_node->getKind()))
        return;

    join_nodes.push_back(join_node);
    getJoinNodes(join_node->getLeftTableExpressionNode(), join_nodes);
    getJoinNodes(join_node->getRightTableExpressionNode(), join_nodes);
}

class CrossToInnerJoinVisitor : public InDepthQueryTreeVisitorWithContext<CrossToInnerJoinVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CrossToInnerJoinVisitor>;
    using Base::Base;

    /// The graph for cross join.
    /// Nodes are table expressions,
    /// Edges are equality conditions which are suitable for CROSS -> INNER rewriting.
    struct JoinGraph
    {
        struct Edge
        {
            QueryTreeNodes equi_conditions;
        };

        struct Node
        {
            QueryTreeNodePtr table_node;

            /// The join type is stored for the right table.
            /// For the left-most table it's default and not-used.
            CrossJoinNode::JoinType join_type{};
            std::map<size_t, Edge *> edges{};
        };

        std::vector<Node> nodes;
        std::list<Edge> edges;
    };

    JoinGraph buildJoinGraph(
        const QueryTreeNodes & table_nodes,
        const CrossJoinNode::JoinTypes & join_types,
        QueryTreeNodes & equi_conditions,
        QueryTreeNodes & other_conditions,
        ConditionPositions & positions)
    {
        JoinGraph graph;

        graph.nodes.reserve(table_nodes.size());
        for (const auto & table_node : table_nodes)
            graph.nodes.emplace_back(JoinGraph::Node{.table_node = table_node});

        for (size_t i = 0; i < join_types.size(); ++i)
            graph.nodes[i + 1].join_type = join_types[i];

        for (auto & condition : equi_conditions)
        {
            if (!canMoveToJoinExpression(condition))
            {
                other_conditions.push_back(std::move(condition));
                continue;
            }

            const auto & lhs_equi_argument = getEquiArgument(condition, 0);
            const auto & rhs_equi_argument = getEquiArgument(condition, 1);

            bool is_useful = false;

            DataTypes key_types = {lhs_equi_argument->getResultType(), rhs_equi_argument->getResultType()};
            DataTypePtr common_key_type = tryGetLeastSupertype(key_types);

            /// The planner rejects a `Dynamic` JOIN key unless `allow_dynamic_type_in_join_keys` is set.
            bool dynamic_key_rejected = !getSettings()[Setting::allow_dynamic_type_in_join_keys]
                && (hasDynamicType(key_types[0]) || hasDynamicType(key_types[1]));

            /// `equals` matches `Variant` values held by different alternatives, which a JOIN key does not.
            bool variant_key_rejected = getSettings()[Setting::use_variant_default_implementation_for_comparisons]
                && (hasVariantType(key_types[0]) || hasVariantType(key_types[1]));

            /// If there is common key type, we can join on this condition
            if (common_key_type && !dynamic_key_rejected && !variant_key_rejected)
            {
                auto left_src = getExpressionSource(lhs_equi_argument).first;
                auto right_src = getExpressionSource(rhs_equi_argument).first;

                if (left_src && right_src)
                {
                    std::optional<size_t> lhs_index;
                    std::optional<size_t> rhs_index;
                    for (size_t i = 0; i < table_nodes.size(); ++i)
                    {
                        const auto & table_node = table_nodes[i];
                        if (findInTableExpression(left_src, table_node))
                            lhs_index = i;
                        if (findInTableExpression(right_src, table_node))
                            rhs_index = i;
                    }

                    if (lhs_index != std::nullopt && rhs_index != std::nullopt && *lhs_index != *rhs_index)
                    {
                        is_useful = true;
                        auto & edge = graph.nodes[*lhs_index].edges[*rhs_index];
                        if (!edge)
                        {
                            edge = &graph.edges.emplace_back();
                            graph.nodes[*rhs_index].edges[*lhs_index] = edge;
                        }

                        /// Such a key matches pairs `equals` rejects, so WHERE keeps the condition too.
                        if (JoinCommon::keyMatchesValuesEqualsRejects(lhs_equi_argument->getResultType())
                            || JoinCommon::keyMatchesValuesEqualsRejects(rhs_equi_argument->getResultType()))
                        {
                            auto condition_copy = condition->clone();
                            positions.emplace(condition_copy.get(), positions.at(condition.get()));
                            other_conditions.push_back(std::move(condition_copy));
                        }

                        edge->equi_conditions.push_back(std::move(condition));
                    }
                }
            }

            if (!is_useful)
                other_conditions.push_back(std::move(condition));
        }

        return graph;
    }

    struct TableWithConditions
    {
        QueryTreeNodePtr table_node;
        QueryTreeNodes equi_conditions;
        CrossJoinNode::JoinType join_type{};
    };

    /// Here we return the ordered list of tables with (possibly) equi conditions.
    /// The graph is split into the connected components, each component can be represented as a chain of INNER joins.
    /// For now, join selectivity and table sizes are not accounted, and the join tree is left-heavy.
    /// Every component is BFS-traversed, preferring the node with the smallest number.
    /// Connected components are ordered by the min node number in the component.
    /// This allows keeping the tables order as much as possible, assuming the left tables are the havier ones.
    std::vector<TableWithConditions> buildJoinsChain(const JoinGraph & graph)
    {
        std::vector<TableWithConditions> res;

        /// This is the set of candidates to be joined with the current connected component.
        /// The ordered set is important to prefer the left-most table.
        std::set<size_t> active_set;
        /// This is the set of tables which are joined and added to the result.
        std::vector<bool> visited(graph.nodes.size(), false);

        for (size_t i = 0; i < graph.nodes.size(); ++i)
        {
            if (visited[i])
                continue;

            active_set.insert(i);

            while (!active_set.empty())
            {
                size_t node = *active_set.begin();
                active_set.erase(active_set.begin());
                visited[node] = true;

                QueryTreeNodes equi_conditions;
                for (const auto & [dest, edge] : graph.nodes[node].edges)
                {
                    /// The edge which connects to added table means that we can use this condition in INNER join.
                    /// Othervise, we can increase the active set.
                    if (visited[dest])
                        equi_conditions.insert(equi_conditions.end(), edge->equi_conditions.begin(), edge->equi_conditions.end());
                    else
                        active_set.insert(dest);
                }

                res.emplace_back(graph.nodes[node].table_node, std::move(equi_conditions), graph.nodes[node].join_type);
            }
        }

        return res;
    }

    /// Build a left-heavy INNER JOIN within the connected component.
    /// If there are many connected components, add a CROSS JOIN on top.
    QueryTreeNodePtr rebuildJoins(std::vector<TableWithConditions> tables)
    {
        std::shared_ptr<CrossJoinNode> cross;
        CrossJoinNode::JoinType cross_join_type;
        QueryTreeNodePtr lhs;
        for (auto & table_with_condition : tables)
        {
            if (!lhs)
            {
                lhs = table_with_condition.table_node;
                cross_join_type = table_with_condition.join_type;
                continue;
            }

            auto join_node = std::make_shared<JoinNode>(
                std::move(lhs),
                std::move(table_with_condition.table_node),
                nullptr,
                table_with_condition.join_type.locality,
                JoinStrictness::Unspecified,
                table_with_condition.join_type.is_comma ? JoinKind::Comma : JoinKind::Cross,
                false);

            if (!table_with_condition.equi_conditions.empty())
            {
                join_node->crossToInner(makeConjunction(table_with_condition.equi_conditions));
                lhs = std::move(join_node);
                continue;
            }

            checkNotRewritten(table_with_condition.join_type.is_comma, join_node);

            if (!cross)
                cross = std::make_shared<CrossJoinNode>(std::move(join_node->getLeftTableExpressionNode()));
            else
                cross->appendTable(std::move(join_node->getLeftTableExpressionNode()), cross_join_type);

            cross_join_type = table_with_condition.join_type;
            lhs = std::move(join_node->getRightTableExpressionNode());
        }

        if (!cross)
            return lhs;

        cross->appendTable(std::move(lhs), cross_join_type);
        return std::move(cross);
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!isEnabled())
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        auto & where_node = query_node->getWhere();
        if (!where_node)
            return;

        auto & join_tree_node = query_node->getJoinTreeNode();
        if (!join_tree_node || join_tree_node->getNodeType() != QueryTreeNodeType::CROSS_JOIN)
            return;

        auto & cross_join_node = join_tree_node->as<CrossJoinNode &>();

        QueryTreeNodes equi_conditions;
        QueryTreeNodes other_conditions;
        ConditionPositions positions;
        extractJoinConditions(where_node, equi_conditions, other_conditions, positions);
        if (equi_conditions.empty())
        {
            checkNotRewritten(cross_join_node.getJoinTypes(), join_tree_node);
            return;
        }

        auto join_graph = buildJoinGraph(
            cross_join_node.getTableExpressions(), cross_join_node.getJoinTypes(), equi_conditions, other_conditions, positions);
        if (join_graph.edges.empty())
        {
            checkNotRewritten(cross_join_node.getJoinTypes(), join_tree_node);
            return;
        }

        auto tables_with_conditions = buildJoinsChain(join_graph);
        auto table_node = rebuildJoins(tables_with_conditions);
        query_node->getJoinTreeNode() = table_node;

        /// WHERE keeps the written order of its conditions, so each one still filters the rows the later ones see.
        std::ranges::stable_sort(other_conditions, {}, [&](const auto & condition) { return positions.at(condition.get()); });
        where_node = makeConjunction(other_conditions);
    }

private:
    [[nodiscard]] bool isEnabled() const { return getSettings()[Setting::cross_to_inner_join_rewrite]; }

    [[nodiscard]] bool forceRewrite(bool is_comma) const
    {
        /// Comma join can be forced to rewrite
        return is_comma && getSettings()[Setting::cross_to_inner_join_rewrite] >= 2;
    }

    void checkNotRewritten(bool is_comma, const QueryTreeNodePtr & join_node)
    {
        if (forceRewrite(is_comma))
        {
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Failed to rewrite '{}' to INNER JOIN: "
                "no equi-join conditions found in WHERE clause. "
                "You may set setting `cross_to_inner_join_rewrite` to `1` to allow slow CROSS JOIN for this case",
                join_node->formatASTForErrorMessage());
        }
    }

    void checkNotRewritten(const CrossJoinNode::JoinTypes & join_types, const QueryTreeNodePtr & join_node)
    {
        for (const auto & item : join_types)
            checkNotRewritten(item.is_comma, join_node);
    }

    QueryTreeNodePtr makeConjunction(const QueryTreeNodes & nodes)
    {
        if (nodes.empty())
            return nullptr;

        if (nodes.size() == 1)
            return nodes.front();

        auto function_node = std::make_shared<FunctionNode>("and");
        function_node->markAsOperator();
        for (const auto & node : nodes)
            function_node->getArguments().getNodes().push_back(node);

        const auto & function = createInternalFunctionAndOverloadResolver();
        function_node->resolveAsFunction(function->build(function_node->getArgumentColumns()));
        return function_node;
    }
};

}

void CrossToInnerJoinPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    CrossToInnerJoinVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
