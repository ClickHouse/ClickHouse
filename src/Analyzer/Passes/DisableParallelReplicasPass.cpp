#include <Analyzer/Passes/DisableParallelReplicasPass.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool parallel_replicas_plan_based;
}

/// Plan-based parallel replicas keep the read of a temporary table on the initiator.
static bool canUseParallelReplicas(const ContextPtr & context)
{
    return (context->canUseParallelReplicasOnInitiator() && !context->getSettingsRef()[Setting::parallel_replicas_plan_based])
        || context->canUseParallelReplicasCustomKey();
}

/// Only `Memory` temporary tables are sent to the replicas, other temporary tables and temporary views are not.
static bool isTemporaryTableNotSentToReplicas(const IStorage & storage)
{
    return storage.getStorageID().database_name == DatabaseCatalog::TEMPORARY_DATABASE && !typeid_cast<const StorageMemory *>(&storage);
}

class FindTemporaryTableNotSentToReplicasVisitor : public InDepthQueryTreeVisitorWithContext<FindTemporaryTableNotSentToReplicasVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FindTemporaryTableNotSentToReplicasVisitor>;

    explicit FindTemporaryTableNotSentToReplicasVisitor(ContextPtr context)
        : Base(context)
        , parallel_replicas_possible(canUseParallelReplicas(context))
    {}

    [[nodiscard]] bool found() const { return reads_temporary_table; }

    bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr &) const { return !reads_temporary_table; }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (node->as<QueryNode>() || node->as<UnionNode>())
        {
            parallel_replicas_possible |= canUseParallelReplicas(getContext());
            return;
        }

        if (!parallel_replicas_possible)
            return;

        const auto * table_node = node->as<TableNode>();
        const auto * table_function_node = node->as<TableFunctionNode>();
        if (!table_node && !table_function_node)
            return;

        const auto & storage = table_node ? table_node->getStorage() : table_function_node->getStorage();
        const auto nested_storage = unwrapStorageProxy(storage);
        if (isTemporaryTableNotSentToReplicas(*storage))
        {
            reads_temporary_table = true;
        }
        else if (
            nested_storage->isView() || nested_storage->readsFromOtherTables()
            || (table_function_node && !table_function_node->getUnresolvedArgumentIndexes().empty()))
        {
            /// The tree does not show what such a storage or an unresolved argument reads, it may be any temporary table of the session.
            for (const auto & [_, external_table] : getContext()->getExternalTables())
                reads_temporary_table |= isTemporaryTableNotSentToReplicas(*external_table);
        }
    }

private:
    /// A subquery's own `SETTINGS` can enable parallel replicas that the outer query does not use.
    bool parallel_replicas_possible;
    bool reads_temporary_table = false;
};

class DisableParallelReplicasVisitor : public InDepthQueryTreeVisitorWithContext<DisableParallelReplicasVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<DisableParallelReplicasVisitor>;

    /// With `dry_run`, only records whether some query or union keeps parallel replicas, see `disablesParallelReplicasInWholeTree`.
    /// With `reads_temporary_table_not_sent_`, every query and union loses parallel replicas.
    DisableParallelReplicasVisitor(ContextPtr context, bool dry_run_, bool reads_temporary_table_not_sent_)
        : Base(std::move(context))
        , dry_run(dry_run_)
        , top_level_can_use(getContext()->canUseParallelReplicasOnInitiator())
        , reads_temporary_table_not_sent(reads_temporary_table_not_sent_)
    {
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (dry_run)
        {
            /// The tree shows how a `MergeTree` table is read: with the context of the query around it. Any other
            /// storage is opaque to it, so whether that read uses parallel replicas cannot be told from here.
            StoragePtr storage;
            if (const auto * table_node = node->as<TableNode>())
                storage = table_node->getStorage();
            else if (const auto * table_function_node = node->as<TableFunctionNode>())
                storage = table_function_node->getStorage();
            if (storage && !storage->isMergeTree())
                reads_opaque_storage = true;
        }

        if (is_correlated)
            return;

        if (auto * query_node = node->as<QueryNode>())
        {
            if (query_node->isCorrelated())
                is_correlated = true;
            /// Latched on entry, so that its `FROM` subqueries, which decorrelation may clone, are turned off too.
            else if (!query_based_blocker && evaluatesCorrelatedSubquery(*query_node)
                     && !correlatedSubqueryInputIsAlwaysBuffered(query_node->getContext()))
                query_based_blocker = true;
        }

        if (auto * union_node = node->as<UnionNode>())
            if (union_node->isCorrelated())
                is_correlated = true;
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!is_correlated && !query_based_blocker && !reads_temporary_table_not_sent)
        {
            /// Left before a blocker latched, so it keeps parallel replicas. The flags are never reset, so
            /// every query and union left after that, the root and siblings walked later included, loses them.
            if (node->as<QueryNode>() || node->as<UnionNode>())
                kept_in_some_query = true;
            return;
        }

        if (dry_run)
            return;

        if (auto * query_node = node->as<QueryNode>())
            disable(query_node->getMutableContext());
        if (auto * union_node = node->as<UnionNode>())
            disable(union_node->getMutableContext());
    }

    /// Latched with no query or union left before it, so the pass turns parallel replicas off in every one of them,
    /// and no opaque storage, which might still use them, was read.
    [[nodiscard]] bool disablesEverywhere() const
    {
        return (is_correlated || query_based_blocker || reads_temporary_table_not_sent) && !kept_in_some_query && !reads_opaque_storage;
    }

private:
    static bool evaluatesCorrelatedSubquery(const QueryNode & query_node)
    {
        VectorWithMemoryTracking<const IQueryTreeNode *> nodes;
        for (const auto & child : query_node.getChildren())
            if (child)
                nodes.push_back(child.get());

        while (!nodes.empty())
        {
            const auto * node = nodes.back();
            nodes.pop_back();

            if (const auto * subquery = node->as<QueryNode>())
            {
                if (subquery->isCorrelated())
                    return true;
            }
            else if (const auto * union_node = node->as<UnionNode>())
            {
                if (union_node->isCorrelated())
                    return true;
            }
            else
            {
                for (const auto & child : node->getChildren())
                    if (child)
                        nodes.push_back(child.get());
            }
        }

        return false;
    }

    void disable(const ContextMutablePtr & context) const
    {
        /// The replicas cannot read the temporary table in any mode, so this applies to every query and union.
        if (reads_temporary_table_not_sent)
        {
            context->setSetting("allow_experimental_parallel_reading_from_replicas", String("0"));
            return;
        }

        /// A follower must keep reading the ranges it was assigned.
        if (!context->canUseParallelReplicasOnInitiator())
            return;

        /// Plan-based parallel replicas choose the reads after decorrelation, so a clone reads locally: only a correlated
        /// query or union under a top-level query that can use them is turned off.
        if (context->getSettingsRef()[Setting::parallel_replicas_plan_based] && !(is_correlated && top_level_can_use))
            return;

        context->setSetting("allow_experimental_parallel_reading_from_replicas", String("0"));
    }

    const bool dry_run;
    const bool top_level_can_use;
    /// The query reads a temporary table that is not sent to the replicas, see `FindTemporaryTableNotSentToReplicasVisitor`.
    const bool reads_temporary_table_not_sent;
    bool is_correlated = false;
    /// A query evaluates a correlated subquery whose input decorrelation may clone. Binds query-based parallel replicas only.
    bool query_based_blocker = false;
    bool kept_in_some_query = false;
    bool reads_opaque_storage = false;
};


void DisableParallelReplicasPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    FindTemporaryTableNotSentToReplicasVisitor finder(context);
    finder.visit(query_tree_node);

    DisableParallelReplicasVisitor visitor(context, /*dry_run=*/false, /*reads_temporary_table_not_sent_=*/finder.found());
    visitor.visit(query_tree_node);
}

bool disablesParallelReplicasInWholeTree(const QueryTreeNodePtr & query_tree_node)
{
    /// The same visitor walks the tree in the same order as the pass, so the answer cannot drift from what it does.
    auto node = query_tree_node;
    const auto & context = node->as<QueryNode>() ? node->as<QueryNode &>().getContext() : node->as<UnionNode &>().getContext();
    DisableParallelReplicasVisitor visitor(context, /*dry_run=*/true, /*reads_temporary_table_not_sent_=*/false);
    visitor.visit(node);
    return visitor.disablesEverywhere();
}

}
