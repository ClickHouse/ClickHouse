#include <Analyzer/ExpandedCTE.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Common/CurrentThread.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/MaterializedCTE.h>
#include <Storages/IStorage.h>

namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
}

namespace
{

struct ExpansionGroup
{
    VectorWithMemoryTracking<QueryTreeNodePtr> references;
    MaterializedCTEPtr materialization;
    bool eligible = true;
};

ExpandedCTEPtr * getExpansion(const QueryTreeNodePtr & node)
{
    if (auto * query = node->as<QueryNode>())
        return &query->expanded_cte;
    if (auto * union_node = node->as<UnionNode>())
        return &union_node->expanded_cte;
    return nullptr;
}

/// Compare only the computation, not the reference's alias or the different wrappers used by
/// `FROM` and `IN`. A shallow copy keeps all inner aliases and column sources intact.
QueryTreeNodePtr normalizedRoot(const QueryTreeNodePtr & node)
{
    auto result = node->cloneShallow();
    result->removeAlias();
    getExpansion(result)->reset();
    if (auto * query = result->as<QueryNode>())
    {
        query->setIsCTE(false);
        query->setCTEName({});
    }
    else
    {
        auto & union_node = result->as<UnionNode &>();
        union_node.setIsCTE(false);
        union_node.setCTEName({});
    }
    return result;
}

bool compatibleContexts(const Context & lhs, const Context & rhs)
{
    /// Query-tree equality includes explicit `SETTINGS` clauses, but not inherited settings
    /// such as `additional_table_filters`, or the identity executing the query.
    return lhs.getSettingsRef() == rhs.getSettingsRef() && lhs.getCurrentDatabase() == rhs.getCurrentDatabase()
        && lhs.getUserID() == rhs.getUserID() && lhs.getCurrentRoles() == rhs.getCurrentRoles()
        && lhs.isSQLSecurityOverriddenBody() == rhs.isSQLSecurityOverriddenBody() && lhs.isDistributed() == rhs.isDistributed();
}

bool isExecutionBoundary(const QueryTreeNodePtr & node)
{
    if (const auto * query = node->as<QueryNode>())
        return query->isRecursiveWith() || query->isCorrelated();
    if (const auto * union_node = node->as<UnionNode>())
        return union_node->isRecursiveCTE() || union_node->hasRecursiveCTETable() || union_node->isCorrelated();
    return node->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION;
}

/// `parseAdditionalFilterAstIfNeeded` matches aliases of table readers, not subqueries.
/// A reference must not start matching a filter solely because it gained a `TableNode`.
bool matchesReaderFilter(const Context & context, const String & alias)
{
    const auto & filters = context.getSettingsRef()[Setting::additional_table_filters].value;
    return std::ranges::any_of(filters, [&](const Field & filter)
    {
        return filter.safeGet<Tuple>().at(0).safeGet<String>() == alias;
    });
}

/// `isEqualLocal` checks the resolved expressions, projections and column sources, but not
/// inherited context, nested expansion identity, or time zones in `IDataType::equals`.
bool sameComputation(const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
{
    if (!lhs->isEqualLocal(*rhs))
        return false;

    VectorWithMemoryTracking<std::pair<QueryTreeNodePtr, QueryTreeNodePtr>> pending{{lhs, rhs}};
    while (!pending.empty())
    {
        auto [left, right] = std::move(pending.back());
        pending.pop_back();
        if (left == right)
            continue;

        if (const auto * query = left->as<QueryNode>())
        {
            const auto & other = right->as<QueryNode &>();
            if (query->expanded_cte != other.expanded_cte || !compatibleContexts(*query->getContext(), *other.getContext()))
                return false;
            const auto & columns = query->getProjectionColumns();
            for (size_t i = 0; i < columns.size(); ++i)
                if (columns[i].type->getName() != other.getProjectionColumns()[i].type->getName())
                    return false;
        }
        else if (const auto * union_node = left->as<UnionNode>())
        {
            const auto & other = right->as<UnionNode &>();
            if (union_node->expanded_cte != other.expanded_cte || !compatibleContexts(*union_node->getContext(), *other.getContext()))
                return false;
        }
        else if (left->getNodeType() == QueryTreeNodeType::CONSTANT || left->getNodeType() == QueryTreeNodeType::COLUMN
            || (left->as<FunctionNode>() && left->as<FunctionNode>()->isResolved()))
        {
            auto left_type = left->getResultType();
            auto right_type = right->getResultType();
            if (left_type && right_type && left_type->getName() != right_type->getName())
                return false;
        }

        for (size_t i = 0; i < left->getChildren().size(); ++i)
            if (left->getChildren()[i])
                pending.emplace_back(left->getChildren()[i], right->getChildren()[i]);
    }
    return true;
}

bool canMaterialize(const ExpansionGroup & group)
{
    const auto & first = group.references.front();
    const auto & projection = first->as<QueryNode>()
        ? first->as<QueryNode>()->getProjectionColumns()
        : first->as<UnionNode &>().computeProjectionColumns();
    UnorderedSetWithMemoryTracking<std::string_view> names;
    for (const auto & column : projection)
        if (!names.insert(column.name).second)
            return false;

    bool supported = true;
    traverseQueryTree(first, Everything{}, [&](const QueryTreeNodePtr & current)
    {
        /// `Memory` cannot carry the separate totals stream. An opaque view may produce
        /// totals even when the enclosing query has no `WITH TOTALS` clause of its own.
        if (const auto * table = current->as<TableNode>())
            supported &= !table->getStorage()->isView();
        else if (const auto * function = current->as<TableFunctionNode>())
            supported &= !function->getStorage() || !function->getStorage()->isView();
        else if (isQueryOrUnionNode(current))
            supported &= !isExecutionBoundary(current) && !(current->as<QueryNode>() && current->as<QueryNode>()->isGroupByWithTotals());
    });
    if (!supported)
        return false;

    auto computation = normalizedRoot(first);
    for (const auto & reference : group.references)
        if (reference != first && !sameComputation(computation, normalizedRoot(reference)))
            return false;
    return true;
}

}

void materializeExpandedCTEs(QueryTreeNodePtr & node, const ContextPtr & context)
{
    UnorderedMapWithMemoryTracking<ExpandedCTEPtr, ExpansionGroup> groups;
    VectorWithMemoryTracking<ExpandedCTEPtr> post_order;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> seen;
    VectorWithMemoryTracking<ContextPtr> contexts{context};
    size_t boundary_depth = 0;
    traverseQueryTree(node, Everything{}, [&](const QueryTreeNodePtr & current)
    {
        boundary_depth += isExecutionBoundary(current);
        const auto * expansion = getExpansion(current);
        if (!expansion)
            return;

        if (*expansion)
        {
            auto & group = groups[*expansion];
            if (boundary_depth || current == node || matchesReaderFilter(*contexts.back(), current->getOriginalAlias()))
                group.eligible = false;
        }
        contexts.push_back(current->as<QueryNode>() ? current->as<QueryNode>()->getContext() : current->as<UnionNode &>().getContext());
    }, [&](const QueryTreeNodePtr & current)
    {
        boundary_depth -= isExecutionBoundary(current);
        const auto * expansion = getExpansion(current);
        if (!expansion)
            return;
        contexts.pop_back();
        if (!*expansion || !seen.insert(current.get()).second)
            return;

        auto & group = groups.at(*expansion);
        if (group.references.empty())
            post_order.push_back(*expansion);
        group.references.push_back(current);
    });

    /// Establish compatibility within each declaration before considering same-named
    /// siblings. Different declarations can still materialize independently. Canonicalize
    /// children first: identical SQL can depend on different materialized snapshots.
    UnorderedMapWithMemoryTracking<UInt64, VectorWithMemoryTracking<ExpandedCTEPtr>> siblings;
    for (const auto & expansion : post_order)
    {
        CurrentThread::checkIfNotCancelled();
        auto & group = groups.at(expansion);
        if (!group.eligible || (group.references.size() == 1 && !expansion->siblings))
            continue;

        group.eligible = canMaterialize(group);
        if (!group.eligible || !expansion->siblings)
            continue;

        auto computation = normalizedRoot(group.references.front());
        auto & candidates = siblings[computation->getTreeHashLocal().low64];
        for (const auto & candidate : candidates)
        {
            if (candidate->siblings != expansion->siblings)
                continue;
            auto & canonical = groups.at(candidate);
            if (!sameComputation(computation, normalizedRoot(canonical.references.front())))
                continue;

            for (const auto & reference : group.references)
            {
                *getExpansion(reference) = candidate;
                canonical.references.push_back(reference);
            }
            group.references.clear();
            break;
        }
        if (!group.references.empty())
            candidates.push_back(expansion);
    }

    bool any_eligible = false;
    for (auto & [_, group] : groups)
    {
        group.eligible &= group.references.size() >= 2;
        any_eligible |= group.eligible;
        /// An enclosing analyzer must not reconsider rejected copies after inlining this view.
        if (!group.eligible)
            for (const auto & reference : group.references)
                getExpansion(reference)->reset();
    }
    if (!any_eligible)
        return;

    /// `cloneAndReplace` fixes weak column sources but stops at a replacement. Give each
    /// materialized body its own map of immediately nested readers and finish it on leave.
    /// Each portion of the tree is cloned once, regardless of the depth of a chain of CTEs.
    VectorWithMemoryTracking<IQueryTreeNode::ReplacementMap> replacements(1);
    IQueryTreeNode::ReplacementMap prepared;
    traverseQueryTree(node, Everything{}, [&](const QueryTreeNodePtr & current)
    {
        if (const auto * expansion = getExpansion(current); expansion && *expansion)
            replacements.emplace_back();
    }, [&](const QueryTreeNodePtr & current)
    {
        const auto * expansion = getExpansion(current);
        if (!expansion || !*expansion)
            return;

        const auto * source = current->asTableExpression();
        auto & reader = prepared[source];
        if (!reader)
        {
            CurrentThread::checkIfNotCancelled();
            auto body = current->cloneAndReplace(replacements.back());
            body->removeAlias();
            getExpansion(body)->reset();

            auto & group = groups.at(*expansion);
            auto table = std::make_shared<TableNode>((*expansion)->name, std::move(body), context);
            if (group.materialization)
                table->adoptMaterializedCTE(group.materialization, context);
            else
            {
                table->finalizeMaterializedCTE(context);
                group.materialization = table->getMaterializedCTE();
                group.materialization->is_view_expansion = true;
            }
            table->setAlias(current->getAlias());
            table->setOriginalAST(current->getOriginalAST());
            table->setParenthesized(current->isParenthesized());
            reader = std::move(table);
        }
        replacements.pop_back();
        replacements.back().emplace(source, reader);
    });

    node = node->cloneAndReplace(replacements.front());
}

}
