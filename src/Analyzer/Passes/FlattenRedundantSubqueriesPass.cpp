#include <Analyzer/Passes/FlattenRedundantSubqueriesPass.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>

namespace DB
{
namespace Setting
{
extern const SettingsBool optimize_flatten_redundant_subqueries;
extern const SettingsBool parallel_replicas_for_cluster_engines;
extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
}

namespace
{

/// Whether the outer query can read the table expression of a redundant subquery itself.
bool canBeReadByOuterQuery(const QueryTreeNodePtr & table_expression)
{
    StoragePtr storage;

    switch (table_expression->getNodeType())
    {
        case QueryTreeNodeType::TABLE:
        {
            storage = table_expression->as<const TableNode &>().getStorage();
            break;
        }
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            const auto & table_function_node = table_expression->as<const TableFunctionNode &>();
            if (!table_function_node.isResolved())
                return false;

            storage = table_function_node.getStorage();
            break;
        }
        case QueryTreeNodeType::QUERY:
            return !table_expression->as<const QueryNode &>().isCorrelated();
        case QueryTreeNodeType::UNION:
            return !table_expression->as<const UnionNode &>().isCorrelated();
        default:
            /// `JOIN` and `ARRAY JOIN` change rows.
            return false;
    }

    /// A subquery over a remote table defines which part of the outer query runs on the remote servers:
    /// e.g. `hostName` in the outer query is evaluated on the initiator, and `LIMIT` of the outer query applies to all rows,
    /// even with `distributed_group_by_no_merge`.
    return storage && !storage->isRemote();
}

/// Whether the subquery passes every row of its table expression through, without changing the rows or how they are read.
bool isRedundantSubquery(const QueryNode & subquery)
{
    if (subquery.isMaterialized() || subquery.isRecursiveWith() || subquery.hasSettingsChanges() || subquery.isCorrelated())
        return false;

    if (subquery.isDistinct() || subquery.isLimitWithTies() || subquery.isGroupByWithTotals() || subquery.isGroupByWithRollup()
        || subquery.isGroupByWithCube() || subquery.isGroupByWithGroupingSets() || subquery.isGroupByAll() || subquery.isOrderByAll()
        || subquery.isLimitByAll() || subquery.isLimitAfterAll() || subquery.isShuffle())
        return false;

    if (subquery.hasWith() || subquery.hasPrewhere() || subquery.hasWhere() || subquery.hasGroupBy() || subquery.hasHaving()
        || subquery.hasWindow() || subquery.hasQualify() || subquery.hasOrderBy() || subquery.hasInterpolate()
        || subquery.hasLimitByLimit() || subquery.hasLimitByOffset() || subquery.hasLimitBy() || subquery.hasLimit()
        || subquery.hasLimitAfter() || subquery.hasLimitUntil() || subquery.hasOffset())
        return false;

    return canBeReadByOuterQuery(subquery.getJoinTreeNode());
}

bool haveSameSettings(const Settings & subquery_settings, const Settings & outer_query_settings)
{
    if (subquery_settings == outer_query_settings)
        return true;

    /// The analyzer disables `parallel_replicas_for_cluster_engines` for a query with more than one subquery
    /// (see `TableFunctionsWithClusterAlternativesVisitor`), so it may be disabled for the outer query and not for
    /// the subquery, but never the reverse: the outer query has all subqueries of the subquery. A table expression
    /// is read correctly without its cluster alternative.
    if (outer_query_settings[Setting::parallel_replicas_for_cluster_engines]
        || !subquery_settings[Setting::parallel_replicas_for_cluster_engines])
        return false;

    Settings adjusted_subquery_settings = subquery_settings;
    adjusted_subquery_settings[Setting::parallel_replicas_for_cluster_engines] = false;
    return adjusted_subquery_settings == outer_query_settings;
}

/// Whether the table expression of the subquery is read the same way in the context of the outer query.
/// The context of a subquery is a copy of the context of the outer query, unless the subquery has a `SETTINGS` clause,
/// or it is the inner query of a view inlined by the analyzer (`analyzer_inline_views`): such a query reads its own tables
/// and not the inserted block of a materialized view, and it has the settings of the view. The analyzer may also change
/// some settings of the context of a query, see `haveSameSettings`.
bool haveSameContext(const QueryNode & subquery, const QueryNode & outer_query)
{
    const auto & subquery_context = subquery.getContext();
    const auto & outer_query_context = outer_query.getContext();
    if (subquery_context == outer_query_context)
        return true;

    return subquery_context->isViewInnerQuery() == outer_query_context->isViewInnerQuery()
        && subquery_context->isDistributed() == outer_query_context->isDistributed()
        && subquery_context->getUserID() == outer_query_context->getUserID()
        && subquery_context->getViewSource() == outer_query_context->getViewSource()
        && haveSameSettings(subquery_context->getSettingsRef(), outer_query_context->getSettingsRef());
}

/// The name of a projection column of a redundant subquery to the column of its table expression this projection column is.
using ProjectionColumnToColumnNode = UnorderedMapWithMemoryTracking<std::string, const ColumnNode *>;

/// Returns nothing if a projection column is not a column of the table expression of the subquery.
std::optional<ProjectionColumnToColumnNode> getProjectionColumnToColumnNode(const QueryNode & subquery)
{
    const auto & projection_columns = subquery.getProjectionColumns();
    const auto & projection_nodes = subquery.getProjection().getNodes();
    if (projection_columns.size() != projection_nodes.size())
        return {};

    const auto * table_expression = subquery.getJoinTreeNode().get();

    ProjectionColumnToColumnNode result;
    UnorderedSetWithMemoryTracking<std::string_view> table_expression_column_names;

    for (size_t i = 0; i < projection_nodes.size(); ++i)
    {
        const auto * column_node = projection_nodes[i]->as<ColumnNode>();
        if (!column_node || column_node->getColumnSourceOrNull().get() != table_expression)
            return {};

        if (!column_node->getColumnType()->equals(*projection_columns[i].type))
            return {};

        /// A correlated subquery lists every column of the outer query it uses once, and two projection columns
        /// which are the same column of the table expression would become two equal columns in this list.
        if (!table_expression_column_names.emplace(column_node->getColumnName()).second)
            return {};

        if (!result.emplace(projection_columns[i].name, column_node).second)
            return {};
    }

    return result;
}

/** Replaces the columns that the outer query reads from a flattened subquery with the columns of its table expression.
  * The replacements are collected first and made only if every column can be replaced, so that the query tree
  * is not changed if the subquery cannot be flattened.
  */
class SubqueryColumnsReplacer
{
public:
    SubqueryColumnsReplacer(const IQueryTreeNode * subquery_, const ProjectionColumnToColumnNode & projection_column_to_column_node_)
        : subquery(subquery_)
        , projection_column_to_column_node(projection_column_to_column_node_)
    {}

    /// Collects the replacements in the tree with the root `root`. Returns false if some column cannot be replaced.
    bool collect(QueryTreeNodePtr & root)
    {
        checkStackSize();

        VectorWithMemoryTracking<QueryTreeNodePtr *> nodes_to_visit{&root};

        while (!nodes_to_visit.empty())
        {
            auto * node_place = nodes_to_visit.back();
            nodes_to_visit.pop_back();
            const auto & node = *node_place;

            /// A column node may be shared by several parents, so it is replaced in each of them.
            if (const auto * column_node = node->as<ColumnNode>(); column_node && isColumnOfSubquery(*column_node))
            {
                auto replacement = createReplacement(*column_node);
                if (!replacement)
                    return false;

                replacements.emplace_back(node_place, std::move(replacement));
                continue;
            }

            if (!visited_nodes.emplace(node.get()).second)
                continue;

            if (auto * constant_node = node->as<ConstantNode>();
                constant_node && constant_node->hasSourceExpression() && hasColumnOfSubquery(constant_node->getSourceExpression()))
            {
                /// The source expression of a constant is not its child, and it may be shared with the clones of the constant,
                /// so its copy is changed. It is not read to execute the query, but e.g. `EXPLAIN SYNTAX` shows it.
                auto source_expression = constant_node->getSourceExpression()->clone();

                SubqueryColumnsReplacer source_expression_replacer(subquery, projection_column_to_column_node);
                if (!source_expression_replacer.collect(source_expression))
                    return false;

                source_expression_replacer.apply();
                source_expressions.emplace_back(constant_node, std::move(source_expression));
            }

            /// The arguments of a table function are not expressions of the query.
            if (node->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
                continue;

            for (auto & child : node->getChildren())
            {
                if (child)
                    nodes_to_visit.push_back(&child);
            }
        }

        return true;
    }

    void apply()
    {
        for (auto & [node_place, replacement] : replacements)
            *node_place = std::move(replacement);

        for (auto & [constant_node, source_expression] : source_expressions)
            constant_node->getSourceExpression() = std::move(source_expression);

        replacements.clear();
        source_expressions.clear();
    }

private:
    [[nodiscard]] bool isColumnOfSubquery(const ColumnNode & column_node) const
    {
        return column_node.getColumnSourceOrNull().get() == subquery;
    }

    [[nodiscard]] bool hasColumnOfSubquery(const QueryTreeNodePtr & root) const
    {
        VectorWithMemoryTracking<const IQueryTreeNode *> nodes_to_visit{root.get()};
        UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited;

        while (!nodes_to_visit.empty())
        {
            const auto * node = nodes_to_visit.back();
            nodes_to_visit.pop_back();

            if (!visited.emplace(node).second)
                continue;

            if (const auto * column_node = node->as<ColumnNode>(); column_node && isColumnOfSubquery(*column_node))
                return true;

            if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
                nodes_to_visit.push_back(constant_node->getSourceExpression().get());

            if (node->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
                continue;

            for (const auto & child : node->getChildren())
            {
                if (child)
                    nodes_to_visit.push_back(child.get());
            }
        }

        return false;
    }

    /// Returns nullptr if the column cannot be replaced.
    [[nodiscard]] QueryTreeNodePtr createReplacement(const ColumnNode & column_node) const
    {
        auto it = projection_column_to_column_node.find(column_node.getColumnName());
        if (it == projection_column_to_column_node.end() || column_node.hasExpression())
            return nullptr;

        const auto & table_expression_column_node = *it->second;
        const auto & type = column_node.getColumnType();
        const auto & table_expression_column_type = table_expression_column_node.getColumnType();

        /// The type of the column is not the type of the projection column only if the analyzer made the column Nullable,
        /// e.g. a key of `GROUP BY ROLLUP` with `group_by_use_nulls`. It makes a column of a table Nullable the same way.
        bool same_type = type->equals(*table_expression_column_type);
        if (!same_type && !type->equals(*makeNullableOrLowCardinalityNullableSafe(table_expression_column_type)))
            return nullptr;

        /// The clone keeps the expression of an `ALIAS` column and the storage name and type of a subcolumn.
        auto replacement = table_expression_column_node.clone();
        if (!same_type)
            replacement->as<ColumnNode &>().setColumnType(type);

        if (column_node.hasAlias())
            replacement->setAlias(column_node.getAlias());
        else
            replacement->removeAlias();

        if (column_node.hasOriginalAST())
            replacement->setOriginalAST(column_node.getOriginalAST());

        return replacement;
    }

    const IQueryTreeNode * subquery;
    const ProjectionColumnToColumnNode & projection_column_to_column_node;

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_nodes;
    VectorWithMemoryTracking<std::pair<QueryTreeNodePtr *, QueryTreeNodePtr>> replacements;
    VectorWithMemoryTracking<std::pair<ConstantNode *, QueryTreeNodePtr>> source_expressions;
};

void flattenJoinTreeIfRedundantSubquery(QueryNode & query_node)
{
    /// With parallel replicas, a subquery defines which part of the query runs on the replicas, as for a remote table.
    /// The setting is checked rather than whether parallel replicas are used, so that the query tree is the same
    /// for both plans of automatic parallel replicas, which pairs their table reads.
    if (query_node.getContext()->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas])
        return;

    /// The planner rejects `PREWHERE` over a subquery, and flattening would make the query valid with another meaning:
    /// `PREWHERE` over a table filters the rows as they are read, e.g. before `FINAL` merges them.
    if (query_node.hasPrewhere())
        return;

    /// Keeps the subquery alive until its columns are replaced.
    auto subquery_node = query_node.getJoinTreeNode();
    auto * subquery = subquery_node->as<QueryNode>();
    if (!subquery || !isRedundantSubquery(*subquery) || !haveSameContext(*subquery, query_node))
        return;

    auto projection_column_to_column_node = getProjectionColumnToColumnNode(*subquery);
    if (!projection_column_to_column_node)
        return;

    SubqueryColumnsReplacer replacer(subquery, *projection_column_to_column_node);
    for (auto & child : query_node.getChildren())
    {
        if (child && &child != &query_node.getJoinTreeNode() && !replacer.collect(child))
            return;
    }

    replacer.apply();

    auto table_expression = subquery->getJoinTreeNode();

    /// The table expression takes the unique alias of the subquery (see `createUniqueAliasesIfNecessary`),
    /// so the query is the same as if it were written without the subquery.
    if (subquery_node->hasAlias())
        table_expression->setAlias(subquery_node->getAlias());

    query_node.getJoinTreeNode() = std::move(table_expression);
}

class FlattenRedundantSubqueriesVisitor : public InDepthQueryTreeVisitorWithContext<FlattenRedundantSubqueriesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FlattenRedundantSubqueriesVisitor>;
    using Base::Base;

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr &)
    {
        /// The arguments of a table function, e.g. the query of `view`, are not a part of the query.
        return parent->getNodeType() != QueryTreeNodeType::TABLE_FUNCTION;
    }

    /// Bottom to top, so that the subqueries in `FROM` of a subquery are flattened before the subquery itself.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_flatten_redundant_subqueries])
            return;

        if (auto * query_node = node->as<QueryNode>())
            flattenJoinTreeIfRedundantSubquery(*query_node);
    }
};

}

void FlattenRedundantSubqueriesPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    FlattenRedundantSubqueriesVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}
}
