#include <Analyzer/Passes/OptimizeGroupByFunctionKeysPass.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/hasNullable.h>
#include <Functions/IFunction.h>
#include <Storages/IStorage.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsBool optimize_group_by_function_keys;
}

namespace
{

/// Whether the expression is calculated from columns and constants only by ordinary deterministic functions,
/// so it gives the same value wherever it is calculated from the same values of the columns.
bool isDeterministicFunctionOfColumns(const QueryTreeNodePtr & expression)
{
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes{expression.get()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        switch (node->getNodeType())
        {
            case QueryTreeNodeType::COLUMN:
                break;
            case QueryTreeNodeType::CONSTANT:
                /// A constant like `hostName()` is calculated again on every server that runs the subquery.
                if (!node->as<const ConstantNode &>().isDeterministic())
                    return false;
                break;
            case QueryTreeNodeType::FUNCTION:
            {
                const auto & function_node = node->as<const FunctionNode &>();
                /// Aggregate and window functions have no ordinary function. `arrayJoin` multiplies the rows.
                /// A function like `shardNum` or `tcpPort` is a constant of a server, not of the query: in a distributed
                /// query it is not replaced by a constant, and every server that runs the subquery calculates its own value.
                /// A function that is deterministic only in the scope of a query depends on where and when it is calculated.
                const auto function = function_node.getFunction();
                if (!function || !function->isDeterministic() || !function->isDeterministicInScopeOfQuery()
                    || function->isStateful() || function->isServerConstant()
                    || function_node.getFunctionName() == "arrayJoin")
                    return false;

                for (const auto & argument : function_node.getArguments().getNodes())
                    nodes.push_back(argument.get());
                break;
            }
            default:
                return false;
        }
    }
    return true;
}

/// The columns of the subquery in an expression of the outer query, outside of its nested subqueries.
class ReplaceSubqueryColumnsVisitor : public InDepthQueryTreeVisitor<ReplaceSubqueryColumnsVisitor>
{
public:
    ReplaceSubqueryColumnsVisitor(const IQueryTreeNode * subquery_, const UnorderedMapWithMemoryTracking<String, QueryTreeNodePtr> & replacements_)
        : subquery(subquery_), replacements(replacements_)
    {
    }

    static bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr & child)
    {
        const auto type = child->getNodeType();
        return type != QueryTreeNodeType::QUERY && type != QueryTreeNodeType::UNION && type != QueryTreeNodeType::TABLE
            && type != QueryTreeNodeType::TABLE_FUNCTION && type != QueryTreeNodeType::JOIN && type != QueryTreeNodeType::CROSS_JOIN
            && type != QueryTreeNodeType::ARRAY_JOIN;
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        const auto * column = node->as<ColumnNode>();
        if (!column || column->getColumnSourceOrNull().get() != subquery)
            return;

        auto it = replacements.find(column->getColumnName());
        if (it == replacements.end())
            return;

        auto replacement = it->second->clone();
        replacement->setAlias(node->getAlias());
        node = std::move(replacement);
    }

private:
    const IQueryTreeNode * subquery;
    const UnorderedMapWithMemoryTracking<String, QueryTreeNodePtr> & replacements;
};

/// Whether the query has a correlated subquery outside of its FROM clause. Such a subquery keeps a list of
/// the columns of the query that it reads, which a replacement of those columns would have to maintain.
bool hasCorrelatedSubquery(const QueryNode & query)
{
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes;
    const auto * join_tree = query.getJoinTreeNode().get();
    for (const auto & child : query.getChildren())
        if (child && child.get() != join_tree)
            nodes.push_back(child.get());

    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        if (const auto * nested_query = node->as<QueryNode>())
        {
            if (nested_query->isCorrelated())
                return true;
            continue;
        }
        if (const auto * nested_union = node->as<UnionNode>())
        {
            if (nested_union->isCorrelated())
                return true;
            continue;
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes.push_back(child.get());
    }
    return false;
}

/// Whether the query adds rows with `WITH FILL`. Such rows have the defaults of the columns
/// that are not filled, in place of the values that the query calculates.
bool hasFill(const QueryNode & query)
{
    if (query.hasInterpolate())
        return true;

    if (!query.hasOrderBy())
        return false;

    for (const auto & sort_node : query.getOrderBy().getNodes())
        if (sort_node->as<const SortNode &>().withFill())
            return true;

    return false;
}

/// A query that reads from such a table is processed by other servers in part, see `IStorage::isRemote`.
bool readsFromRemoteTable(const QueryNode & query)
{
    for (const auto & table_expression : extractTableExpressions(query.getJoinTreeNodeTyped(), false /*add_array_join*/, true /*recursive*/))
    {
        if (const auto * table = table_expression->as<TableNode>())
        {
            if (table->getStorage()->isRemote())
                return true;
        }
        else if (const auto * table_function = table_expression->as<TableFunctionNode>())
        {
            /// A table function without a storage is not known to be local.
            const auto & storage = table_function->getStorage();
            if (!storage || storage->isRemote())
                return true;
        }
    }

    return false;
}

/// Whether two values of the type can be one group although a function tells them apart.
/// The keys `0.` and `-0.` are one group, and so are the NaN values with different bits, but `reinterpretAsUInt64`
/// or `1 / x` of them differ. A value of `Dynamic`, `Variant` or `JSON` can be a floating point number.
bool equalKeysCanDiffer(const DataTypePtr & type)
{
    return hasTypeThatCanContainFloat(type) || hasRuntimeTypedType(type);
}

/** A key that the subquery in FROM calculates from other keys is not seen as a function of them:
  *
  * SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM t) GROUP BY k, x
  *
  * Here `x` is a column of the subquery. It is replaced by its expression over the columns of the subquery
  * that are keys themselves, `k + 1`, everywhere in the query, after which it is a function of other keys
  * and can be removed from the keys. A key that is a constant in the subquery is replaced by the constant.
  * Only a key that becomes redundant is replaced: the others are still calculated once, in the subquery.
  *
  * Queries of this shape come from the query languages that are translated to SQL one operator
  * at a time, where a calculated key is a column of the previous operator (see the Kusto and LogsQL dialects).
  */
void replaceKeysCalculatedInSubquery(QueryNode & query, const Settings & settings)
{
    const auto subquery_node = query.getJoinTreeNode();
    const auto * subquery = subquery_node->as<QueryNode>();
    if (!subquery)
        return;

    /// The rows of totals and of subtotals keep the defaults of the keys in place of the calculated values,
    /// and so do the rows that `WITH FILL` adds: the expression does not describe such rows.
    if (subquery->isGroupByWithTotals() || subquery->isGroupByWithRollup() || subquery->isGroupByWithCube()
        || subquery->isGroupByWithGroupingSets() || hasFill(*subquery) || hasFill(query))
        return;

    /// With its own settings, the subquery can calculate another value from the same arguments than the query does:
    /// the time zone of the session, the format of dates and numbers, the handling of overflows and of NULL.
    if (subquery->hasSettingsChanges())
        return;

    /// And so can another server: a subquery that reads from a `Distributed` table or from the table function `remote`
    /// is calculated there, with the time zone and the default settings of that server, and the query is calculated here.
    if (readsFromRemoteTable(*subquery))
        return;

    /// With parallel replicas, a subquery that reads from a local table is calculated by other servers as well.
    /// A replica gets the setting along with the query and makes the same choice, so the keys that it sends
    /// are the keys that are expected here.
    if (settings[Setting::allow_experimental_parallel_reading_from_replicas] > 0)
        return;

    const auto & projection_columns = subquery->getProjectionColumns();
    const auto & projection_nodes = subquery->getProjection().getNodes();
    if (projection_columns.size() != projection_nodes.size())
        return;

    /// The expression of the subquery for every key that is its column. A name that the subquery has twice is skipped.
    UnorderedMapWithMemoryTracking<String, size_t> name_to_position;
    UnorderedSetWithMemoryTracking<String> ambiguous_names;
    for (size_t i = 0; i < projection_columns.size(); ++i)
        if (!name_to_position.emplace(projection_columns[i].name, i).second)
            ambiguous_names.insert(projection_columns[i].name);

    const auto & group_by_nodes = query.getGroupBy().getNodes();

    /// With `LIMIT` and `ORDER BY` that starts with the keys in their order, the aggregation keeps only the groups
    /// that can get into the result (see `optimizeGroupByTopK`), which is worth more than a smaller set of keys.
    /// It needs the keys that the query is sorted by, so they remain the columns of the subquery.
    size_t num_ranked_keys = 0;
    if (query.hasLimit() && query.hasOrderBy())
    {
        const auto & order_by_nodes = query.getOrderBy().getNodes();
        const size_t size = std::min(group_by_nodes.size(), order_by_nodes.size());

        bool sorted_by_keys = true;
        for (size_t i = 0; i < size && sorted_by_keys; ++i)
            sorted_by_keys = order_by_nodes[i]->as<SortNode &>().getExpression()->isEqualLocal(*group_by_nodes[i], {.compare_aliases = false});

        if (sorted_by_keys)
            num_ranked_keys = size;
    }

    struct Key
    {
        QueryTreeNodePtr node;
        QueryTreeNodePtr expression;
    };
    VectorWithMemoryTracking<Key> keys;

    /// The keys that are plain columns inside the subquery, by that column. The columns are told apart by
    /// their sources, not by the contents of the sources: the two sides of a join of a table with itself differ.
    QueryTreeNodePtrWithLocalHashIgnoreAliasesMap<QueryTreeNodePtr> inner_column_to_key;

    for (size_t i = 0; i < group_by_nodes.size(); ++i)
    {
        const auto & key_node = group_by_nodes[i];
        const auto * column = key_node->as<ColumnNode>();
        if (!column || column->getColumnSourceOrNull().get() != subquery || ambiguous_names.contains(column->getColumnName()))
            continue;

        auto it = name_to_position.find(column->getColumnName());
        if (it == name_to_position.end())
            continue;

        const auto & expression = projection_nodes[it->second];
        if (!expression->getResultType()->equals(*column->getResultType()))
            continue;

        if (expression->as<ColumnNode>())
            inner_column_to_key.emplace(expression, key_node);
        else if (i >= num_ranked_keys)
            keys.push_back({key_node, expression});
    }

    UnorderedMapWithMemoryTracking<String, QueryTreeNodePtr> replacements;
    for (const auto & [key_node, expression] : keys)
    {
        QueryTreeNodePtr replacement;
        if (const auto * constant = expression->as<ConstantNode>())
        {
            if (!constant->isDeterministic())
                continue;
            replacement = expression->clone();
        }
        else if (expression->as<FunctionNode>() && isDeterministicFunctionOfColumns(expression))
        {
            /// Every column that the expression reads has to be a key of the outer query,
            /// of a type whose equal keys are the same value for every function.
            replacement = expression->clone();
            bool all_columns_are_keys = true;

            VectorWithMemoryTracking<QueryTreeNodePtr *> nodes{&replacement};
            while (!nodes.empty() && all_columns_are_keys)
            {
                auto & node = *nodes.back();
                nodes.pop_back();

                if (node->as<ColumnNode>())
                {
                    auto it = inner_column_to_key.find(node);
                    if (it == inner_column_to_key.end() || equalKeysCanDiffer(node->getResultType()))
                    {
                        all_columns_are_keys = false;
                    }
                    else
                    {
                        node = it->second->clone();
                        node->removeAlias();
                    }
                }
                else if (auto * function_node = node->as<FunctionNode>())
                {
                    for (auto & argument : function_node->getArguments().getNodes())
                        nodes.push_back(&argument);
                }
            }

            if (!all_columns_are_keys)
                continue;
        }
        else
        {
            continue;
        }

        replacement->removeAlias();
        replacements.emplace(key_node->as<ColumnNode &>().getColumnName(), std::move(replacement));
    }

    if (replacements.empty() || hasCorrelatedSubquery(query))
        return;

    ReplaceSubqueryColumnsVisitor visitor(subquery, replacements);
    for (auto & child : query.getChildren())
        if (child && child != subquery_node)
            visitor.visit(child);
}

}

class OptimizeGroupByFunctionKeysVisitor : public InDepthQueryTreeVisitorWithContext<OptimizeGroupByFunctionKeysVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeGroupByFunctionKeysVisitor>;
    using Base::Base;

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        if (parent->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
            return false;

        return !child->as<FunctionNode>();
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_group_by_function_keys])
            return;

        /// When group_by_use_nulls = 1 removing keys from GROUP BY can lead
        /// to unexpected types in some functions.
        /// See example in https://github.com/ClickHouse/ClickHouse/pull/61567#issuecomment-2018007887
        if (getSettings()[Setting::group_by_use_nulls])
            return;

        auto * query = node->as<QueryNode>();
        if (!query)
            return;

        if (!query->hasGroupBy())
            return;

        /// Skip when a GROUP BY modifier produces rows where a grouping key is absent from the set
        /// being aggregated: CUBE/ROLLUP subtotals, GROUPING SETS non-member sets, and the WITH
        /// TOTALS row. In such a row the key is output as its column default. Dropping a key that is
        /// a function of other keys makes the output projection recompute it from those keys' totals
        /// defaults (e.g. toString(number) from number = 0 gives '0' instead of the required String
        /// default ''), which changes the result. See #110715.
        if (query->isGroupByWithCube() || query->isGroupByWithRollup()
            || query->isGroupByWithGroupingSets() || query->isGroupByWithTotals())
            return;

        /// `WITH CLUSTER` holds a positional cluster-key index into the resolved GROUP BY list.
        /// Removing or reordering keys here would invalidate it and make the planner fail to
        /// resolve the cluster key. Leave the GROUP BY keys of a cluster query intact, mirroring
        /// the guard already present in `AggregateFunctionOfGroupByKeysPass`.
        if (query->hasGroupByWithCluster())
            return;

        replaceKeysCalculatedInSubquery(*query, getSettings());

        auto & group_by = query->getGroupBy().getNodes();
        removeKeysThatAreFunctionsOfOtherKeys(group_by);
    }
};

void OptimizeGroupByFunctionKeysPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeGroupByFunctionKeysVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
