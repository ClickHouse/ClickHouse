#include <Analyzer/Passes/CrossJoinToExistsPass.h>

#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>

#include <Storages/IStorage.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>

#include <Interpreters/Context.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_cross_join_to_exists;
    extern const SettingsBool optimize_cross_join_to_in;
    extern const SettingsUInt64 optimize_cross_join_to_in_max_rows;
}

namespace
{

/// Whether the result of the aggregate function does not change if each row of its input is repeated several times.
/// Only `min` and `max` for now, with the combinators that keep this property.
bool isAggregateFunctionInsensitiveToDuplicates(const FunctionNode & function_node)
{
    const auto & aggregate_function = function_node.getAggregateFunction();
    if (!aggregate_function)
        return false;

    /// The name of the function, as it is executed: e.g. `max` for `MAX`, `maxOrNull` with `aggregate_functions_null_for_empty`.
    String name = aggregate_function->getName();
    while (auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        const auto & combinator_name = combinator->getName();
        if (combinator_name != "If" && combinator_name != "OrNull" && combinator_name != "OrDefault" && combinator_name != "Distinct")
            return false;

        name.resize(name.size() - combinator_name.size());
    }

    return name == "min" || name == "max";
}

/// Whether the result of the query does not change if each row of its `FROM` is repeated several times.
bool isQueryResultInsensitiveToDuplicates(const QueryNode & query_node, const QueryTreeNodePtr & query_tree_node)
{
    /// A window function sees every row, e.g. `row_number`.
    if (query_node.hasWindow() || query_node.hasQualify() || hasWindowFunctionNodes(query_tree_node))
        return false;

    auto aggregate_function_nodes = collectAggregateFunctionNodes(query_tree_node);
    if (!aggregate_function_nodes.empty())
    {
        for (const auto & aggregate_function_node : aggregate_function_nodes)
            if (!isAggregateFunctionInsensitiveToDuplicates(aggregate_function_node->as<const FunctionNode &>()))
                return false;

        return true;
    }

    /// `GROUP BY` without aggregate functions computes distinct values of the keys.
    return query_node.hasGroupBy() || query_node.isDistinct();
}

/// Whether the query has a function that can return different values for repeated rows, e.g. `rand` or `rowNumberInAllBlocks`.
/// With such a function `DISTINCT` or `max` would see different values in the repeated rows.
/// A non-correlated subquery is executed once, so it is not checked, and neither are the arguments of table functions.
bool hasFunctionNotDeterministicForRows(const QueryTreeNodePtr & node)
{
    QueryTreeNodes nodes_to_visit = {node};
    while (!nodes_to_visit.empty())
    {
        auto current = std::move(nodes_to_visit.back());
        nodes_to_visit.pop_back();

        if (current != node)
        {
            if (current->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
                continue;
            if (const auto * subquery = current->as<QueryNode>(); subquery && !subquery->isCorrelated())
                continue;
            if (const auto * union_node = current->as<UnionNode>(); union_node && !union_node->isCorrelated())
                continue;
        }

        if (const auto * function_node = current->as<FunctionNode>(); function_node && function_node->isOrdinaryCall())
        {
            const auto & function = function_node->getFunction();
            if (!function || function->isStateful() || !function->isDeterministicInScopeOfQuery())
                return true;
        }

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_visit.push_back(child);
    }

    return false;
}

struct ColumnSourcesInfo
{
    std::vector<QueryTreeNodePtr> sources;
    bool has_subquery = false;
};

/// Collect the sources of all columns in the expression, including the columns of the outer queries in correlated subqueries.
void collectColumnSources(const QueryTreeNodePtr & node, ColumnSourcesInfo & info)
{
    QueryTreeNodes nodes_to_visit = {node};
    while (!nodes_to_visit.empty())
    {
        auto current = std::move(nodes_to_visit.back());
        nodes_to_visit.pop_back();

        if (const auto * column_node = current->as<ColumnNode>())
        {
            if (auto source = column_node->getColumnSourceOrNull())
                info.sources.push_back(std::move(source));
        }
        else if (current->getNodeType() == QueryTreeNodeType::QUERY || current->getNodeType() == QueryTreeNodeType::UNION)
        {
            info.has_subquery = true;
        }

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_visit.push_back(child);
    }
}

/// Collect the table expressions inside a table expression of the join tree, to find which entry of the cross join a column comes from.
void collectTableExpressions(const QueryTreeNodePtr & table_expression, std::vector<const IQueryTreeNode *> & result)
{
    result.push_back(table_expression.get());

    if (auto * join_node = table_expression->as<JoinNode>())
    {
        collectTableExpressions(join_node->getLeftTableExpressionNode(), result);
        collectTableExpressions(join_node->getRightTableExpressionNode(), result);
    }
    else if (auto * array_join_node = table_expression->as<ArrayJoinNode>())
    {
        collectTableExpressions(array_join_node->getTableExpressionNode(), result);
    }
    else if (auto * cross_join_node = table_expression->as<CrossJoinNode>())
    {
        for (const auto & child : cross_join_node->getTableExpressions())
            collectTableExpressions(child, result);
    }
}

void collectConjuncts(const QueryTreeNodePtr & node, QueryTreeNodes & conjuncts)
{
    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "and")
    {
        for (const auto & argument : function_node->getArguments().getNodes())
            collectConjuncts(argument, conjuncts);
        return;
    }

    conjuncts.push_back(node);
}

class CrossJoinToExistsVisitor : public InDepthQueryTreeVisitorWithContext<CrossJoinToExistsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CrossJoinToExistsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_cross_join_to_exists])
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        auto & join_tree_node = query_node->getJoinTreeNode();
        if (!join_tree_node)
            return;

        auto * cross_join_node = join_tree_node->as<CrossJoinNode>();
        if (!cross_join_node)
            return;

        if (query_node->hasPrewhere())
            return;

        if (!isQueryResultInsensitiveToDuplicates(*query_node, node) || hasFunctionNotDeterministicForRows(node))
            return;

        const auto & table_expressions = cross_join_node->getTableExpressions();
        const auto & join_types = cross_join_node->getJoinTypes();
        const size_t entries_size = table_expressions.size();

        /// Which entry of the cross join each table expression belongs to.
        std::unordered_map<const IQueryTreeNode *, size_t> table_expression_to_entry;
        for (size_t i = 0; i < entries_size; ++i)
        {
            std::vector<const IQueryTreeNode *> entry_table_expressions;
            collectTableExpressions(table_expressions[i], entry_table_expressions);
            for (const auto * table_expression : entry_table_expressions)
                table_expression_to_entry.emplace(table_expression, i);
        }

        /// The entries that can be replaced with `EXISTS`.
        std::vector<bool> is_candidate(entries_size, false);
        bool has_candidates = false;
        for (size_t i = 0; i < entries_size; ++i)
        {
            is_candidate[i] = canBeReplacedWithExists(table_expressions[i], i == 0 ? JoinLocality::Unspecified : join_types[i - 1].locality);
            has_candidates |= is_candidate[i];
        }

        if (!has_candidates)
            return;

        constexpr size_t no_entry = std::numeric_limits<size_t>::max();

        /// The entry of the cross join of a column source, or `no_entry` if it is something else,
        /// like a table of an outer query or a lambda argument. The candidates that are only equal to the source are marked as used.
        auto find_entry = [&](const QueryTreeNodePtr & source)
        {
            if (auto it = table_expression_to_entry.find(source.get()); it != table_expression_to_entry.end())
                return it->second;

            for (size_t i = 0; i < entries_size; ++i)
                if (is_candidate[i] && source->isEqual(*table_expressions[i]))
                    is_candidate[i] = false;

            return no_entry;
        };

        /// Every expression except `WHERE`: its columns must not come from the replaced entries.
        auto & where_node = query_node->getWhere();
        {
            ColumnSourcesInfo info;
            for (const auto & child : query_node->getChildren())
                if (child && child != where_node)
                    collectColumnSources(child, info);

            for (const auto & source : info.sources)
                if (size_t entry = find_entry(source); entry != no_entry)
                    is_candidate[entry] = false;
        }

        /// The conditions of `WHERE` that use the columns of a single candidate entry can be moved into its subquery.
        /// A condition `a = b`, where `a` uses the columns of one entry and `b` of another, links them.
        /// An entry linked to the others by a single such condition can be replaced with a semi-join `b IN (SELECT a FROM entry)`.
        const bool semi_join_enabled = getSettings()[Setting::optimize_cross_join_to_in];
        std::vector<Link> links;

        QueryTreeNodes conjuncts;
        std::vector<size_t> conjunct_entry;
        if (where_node)
        {
            collectConjuncts(where_node, conjuncts);
            conjunct_entry.resize(conjuncts.size(), no_entry);

            for (size_t i = 0; i < conjuncts.size(); ++i)
            {
                ColumnSourcesInfo info;
                collectColumnSources(conjuncts[i], info);

                std::unordered_set<size_t> entries;
                bool has_other_source = false;
                for (const auto & source : info.sources)
                {
                    size_t entry = find_entry(source);
                    if (entry == no_entry)
                        has_other_source = true;
                    else
                        entries.insert(entry);
                }

                if (entries.size() == 1 && !has_other_source && !info.has_subquery)
                {
                    conjunct_entry[i] = *entries.begin();
                    continue;
                }

                if (semi_join_enabled && entries.size() == 2 && !has_other_source && !info.has_subquery)
                {
                    if (auto link = tryGetLink(conjuncts[i], find_entry))
                    {
                        link->conjunct = i;
                        links.push_back(std::move(*link));
                        continue;
                    }
                }

                for (size_t entry : entries)
                    is_candidate[entry] = false;
            }
        }

        std::vector<size_t> links_count(entries_size, 0);
        for (const auto & link : links)
        {
            ++links_count[link.entries[0]];
            ++links_count[link.entries[1]];
        }

        std::vector<Replacement> replacements(entries_size, Replacement::Keep);
        for (size_t i = 0; i < entries_size; ++i)
            if (is_candidate[i] && links_count[i] == 0)
                replacements[i] = Replacement::Exists;

        /// At least one entry must stay in the join tree.
        if (std::ranges::all_of(replacements, [](Replacement value) { return value == Replacement::Exists; }))
            replacements[0] = Replacement::Keep;

        /// An entry with a single link is replaced with a semi-join, unless the entry on the other side of the link is replaced.
        /// The entries are visited from the last one, to keep the first entries in the join tree, like for `EXISTS`.
        std::vector<size_t> entry_link(entries_size, no_entry);
        std::vector<bool> is_link_partner(entries_size, false);
        for (size_t i = entries_size; i-- > 0;)
        {
            if (!is_candidate[i] || links_count[i] != 1 || is_link_partner[i] || !isSmallEnoughForSemiJoin(table_expressions[i]))
                continue;

            size_t link_index = 0;
            while (links[link_index].entries[0] != i && links[link_index].entries[1] != i)
                ++link_index;

            const auto & link = links[link_index];
            size_t partner = link.entries[0] == i ? link.entries[1] : link.entries[0];
            if (replacements[partner] != Replacement::Keep)
                continue;

            replacements[i] = Replacement::SemiJoin;
            entry_link[i] = link_index;
            is_link_partner[partner] = true;
        }

        if (std::ranges::all_of(replacements, [](Replacement value) { return value == Replacement::Keep; }))
            return;

        QueryTreeNodes kept_table_expressions;
        CrossJoinNode::JoinTypes kept_join_types;
        QueryTreeNodes new_where_conjuncts;
        std::vector<bool> is_conjunct_consumed(conjuncts.size(), false);

        for (size_t i = 0; i < entries_size; ++i)
        {
            if (replacements[i] == Replacement::Keep)
            {
                if (!kept_table_expressions.empty())
                    kept_join_types.push_back(join_types[i - 1]);
                kept_table_expressions.push_back(table_expressions[i]);
                continue;
            }

            QueryTreeNodes subquery_conjuncts;
            for (size_t j = 0; j < conjuncts.size(); ++j)
            {
                if (conjunct_entry[j] == i)
                {
                    subquery_conjuncts.push_back(conjuncts[j]);
                    is_conjunct_consumed[j] = true;
                }
            }

            if (replacements[i] == Replacement::Exists)
            {
                new_where_conjuncts.push_back(buildExists(table_expressions[i], std::move(subquery_conjuncts)));
                continue;
            }

            const auto & link = links[entry_link[i]];
            size_t side = link.entries[0] == i ? 0 : 1;
            is_conjunct_consumed[link.conjunct] = true;
            new_where_conjuncts.push_back(buildSemiJoin(
                table_expressions[i], link.expressions[side], link.expressions[1 - side], link.in_function_names[1 - side], std::move(subquery_conjuncts)));
        }

        for (size_t j = 0; j < conjuncts.size(); ++j)
            if (!is_conjunct_consumed[j])
                new_where_conjuncts.push_back(conjuncts[j]);

        auto new_where_node = makeConjunction(std::move(new_where_conjuncts));

        if (kept_table_expressions.size() == 1)
            join_tree_node = std::move(kept_table_expressions.front());
        else
            join_tree_node = std::make_shared<CrossJoinNode>(std::move(kept_table_expressions), std::move(kept_join_types));

        where_node = std::move(new_where_node);
    }

private:
    enum class Replacement : uint8_t
    {
        Keep,
        Exists,
        SemiJoin,
    };

    /// A condition `expressions[0] = expressions[1]` where each expression uses the columns of a single entry.
    struct Link
    {
        size_t conjunct = 0;
        size_t entries[2] = {0, 0};
        QueryTreeNodePtr expressions[2];
        /// The name of `IN` for each expression as its left argument, e.g. `nullIn` with `transform_null_in`.
        String in_function_names[2];
    };

    /// Whether `IN` with the values of one side matches exactly the rows that `equals` matches.
    /// `equals` converts the arguments to a common type, while `IN` converts the elements of the set to the type of the left argument,
    /// so the types must be the same. Floats are excluded, because the set compares the bits, and `-0.0` differs from `0.0`.
    static bool isTypeSuitableForSemiJoin(const DataTypePtr & type)
    {
        if (type->lowCardinality())
            return false;

        WhichDataType which(removeNullable(type));
        return which.isNativeInteger() || which.isString() || which.isFixedString() || which.isDate() || which.isDate32()
            || which.isDateTime() || which.isUUID() || which.isIPv4() || which.isIPv6();
    }

    /// A large table with a selective filter is better kept in the join: the join order optimizer estimates the filter
    /// and can start from that table, while it does not estimate `IN (subquery)`.
    bool isSmallEnoughForSemiJoin(const QueryTreeNodePtr & table_expression) const
    {
        UInt64 max_rows = getSettings()[Setting::optimize_cross_join_to_in_max_rows];
        if (max_rows == 0)
            return true;

        const auto * table_node = table_expression->as<TableNode>();
        if (!table_node)
            return false;

        auto total_rows = table_node->getStorage()->totalRowsInSnapshot(table_node->getStorageSnapshot(), getContext());
        return total_rows && *total_rows <= max_rows;
    }

    template <typename FindEntry>
    std::optional<Link> tryGetLink(const QueryTreeNodePtr & conjunct, FindEntry & find_entry)
    {
        const auto * function_node = conjunct->as<FunctionNode>();
        if (!function_node || function_node->getFunctionName() != "equals" || function_node->getArguments().getNodes().size() != 2)
            return {};

        Link link;
        for (size_t side = 0; side < 2; ++side)
        {
            const auto & expression = function_node->getArguments().getNodes()[side];

            ColumnSourcesInfo info;
            collectColumnSources(expression, info);
            if (info.sources.empty())
                return {};

            size_t entry = find_entry(info.sources.front());
            if (entry == std::numeric_limits<size_t>::max())
                return {};

            for (const auto & source : info.sources)
                if (find_entry(source) != entry)
                    return {};

            if (!isTypeSuitableForSemiJoin(expression->getResultType()))
                return {};

            auto in_function_name = getInFunctionNameForPassCreatedNode("in", expression->getResultType(), getContext());
            if (!in_function_name)
                return {};

            link.entries[side] = entry;
            link.expressions[side] = expression;
            link.in_function_names[side] = std::move(*in_function_name);
        }

        if (link.entries[0] == link.entries[1])
            return {};

        if (!removeNullable(link.expressions[0]->getResultType())->equals(*removeNullable(link.expressions[1]->getResultType())))
            return {};

        return link;
    }

    /// Build `probe IN (SELECT key FROM table_expression WHERE conjuncts)`.
    QueryTreeNodePtr buildSemiJoin(
        const QueryTreeNodePtr & table_expression,
        const QueryTreeNodePtr & key,
        const QueryTreeNodePtr & probe,
        const String & in_function_name,
        QueryTreeNodes subquery_conjuncts)
    {
        auto subquery_context = Context::createCopy(getContext());
        updateContextForSubqueryExecution(subquery_context);

        auto subquery_node = std::make_shared<QueryNode>(std::move(subquery_context));
        subquery_node->setIsSubquery(true);
        subquery_node->getProjection().getNodes().push_back(key);
        subquery_node->resolveProjectionColumns({NameAndTypePair{"key", key->getResultType()}});
        subquery_node->getJoinTreeNode() = table_expression;
        subquery_node->getWhere() = makeConjunction(std::move(subquery_conjuncts));

        auto in_function_node = std::make_shared<FunctionNode>(in_function_name);
        in_function_node->markAsOperator();
        in_function_node->getArguments().getNodes() = {probe, std::move(subquery_node)};
        resolveOrdinaryFunctionNodeByName(*in_function_node, in_function_name, getContext());

        return in_function_node;
    }

    static bool canBeReplacedWithExists(const QueryTreeNodePtr & table_expression, JoinLocality locality)
    {
        /// `GLOBAL` would need `GLOBAL IN`.
        if (locality == JoinLocality::Global)
            return false;

        switch (table_expression->getNodeType())
        {
            case QueryTreeNodeType::TABLE:
                /// A temporary table can be the table of a recursive CTE, which is read in a special way.
                return table_expression->as<const TableNode &>().getTemporaryTableName().empty();
            case QueryTreeNodeType::TABLE_FUNCTION:
                return true;
            case QueryTreeNodeType::QUERY:
                return !table_expression->as<const QueryNode &>().isCorrelated();
            case QueryTreeNodeType::UNION:
                return !table_expression->as<const UnionNode &>().isCorrelated();
            default:
                return false;
        }
    }

    /// Build `1 IN (SELECT 1 FROM table_expression WHERE conjuncts LIMIT 1)`, as the query analysis does for a non-correlated `EXISTS`.
    QueryTreeNodePtr buildExists(const QueryTreeNodePtr & table_expression, QueryTreeNodes subquery_conjuncts)
    {
        auto constant_data_type = make_intrusive<DataTypeUInt64>();

        /// `UInt64` is not `Nullable`, so a name is always returned.
        auto in_function_name = getInFunctionNameForPassCreatedNode("in", constant_data_type, getContext());

        auto subquery_context = Context::createCopy(getContext());
        updateContextForSubqueryExecution(subquery_context);

        auto subquery_node = std::make_shared<QueryNode>(std::move(subquery_context));
        subquery_node->setIsSubquery(true);
        subquery_node->getProjection().getNodes().push_back(std::make_shared<ConstantNode>(1UL, constant_data_type));
        subquery_node->resolveProjectionColumns({NameAndTypePair{"1", constant_data_type}});
        subquery_node->getJoinTreeNode() = table_expression;
        subquery_node->getWhere() = makeConjunction(std::move(subquery_conjuncts));
        subquery_node->getLimit() = std::make_shared<ConstantNode>(1UL, constant_data_type);

        auto in_function_node = std::make_shared<FunctionNode>(*in_function_name);
        in_function_node->markAsOperator();
        in_function_node->getArguments().getNodes() = {std::make_shared<ConstantNode>(1UL, constant_data_type), std::move(subquery_node)};
        resolveOrdinaryFunctionNodeByName(*in_function_node, *in_function_name, getContext());

        return in_function_node;
    }

    QueryTreeNodePtr makeConjunction(QueryTreeNodes nodes)
    {
        if (nodes.empty())
            return nullptr;

        if (nodes.size() == 1)
            return std::move(nodes.front());

        auto and_function_node = std::make_shared<FunctionNode>("and");
        and_function_node->markAsOperator();
        and_function_node->getArguments().getNodes() = std::move(nodes);
        resolveOrdinaryFunctionNodeByName(*and_function_node, "and", getContext());
        return and_function_node;
    }
};

}

void CrossJoinToExistsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    CrossJoinToExistsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
