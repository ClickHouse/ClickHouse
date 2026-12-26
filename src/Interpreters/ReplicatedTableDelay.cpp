#include <algorithm>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context.h>
#include <Interpreters/ReplicatedTableDelay.h>
#include <Parsers/QueryParameterVisitor.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageView.h>

namespace DB
{

namespace
{

/// Finds the `ReplicatedMergeTree` tables that a storage reads and aggregates their delays.
/// Only storages that forward a read to other local tables are followed: a `View`, a `MaterializedView` and
/// wrappers like `Alias`. Anything else (`Distributed`, `Merge`, `Dictionary`, table functions, ...) is not.
class ReplicatedDelayCollector
{
public:
    explicit ReplicatedDelayCollector(const ContextPtr & context_)
    {
        /// The analyzer needs a query context, which the status request of a remote initiator does not have.
        if (context_->hasQueryContext())
            context = context_;
        else
        {
            auto query_context = Context::createCopy(context_);
            query_context->makeQueryContext();
            context = std::move(query_context);
        }
    }

    ReplicatedTableDelay collect(const StoragePtr & storage)
    {
        visitTable(storage, context);
        return info;
    }

private:
    ContextPtr context;
    ReplicatedTableDelay info;
    UnorderedSetWithMemoryTracking<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> visited_tables;
    /// Each call of a parameterized view is a separate storage with the name of the view and the query with the arguments filled in,
    /// so the calls are told apart by their queries.
    UnorderedSetWithMemoryTracking<String> visited_parameterized_view_calls;

    /// `table_context` is the context in which `table` is read: inside a view, that of the view's query.
    void visitTable(const StoragePtr & table, const ContextPtr & table_context)
    {
        if (!table)
            return;

        auto storage = resolveStorageProxyLoading(table);
        if (!markVisited(storage, table_context))
            return;

        if (const auto replicated = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Skip))
        {
            info.is_replicated = true;
            info.max_absolute_delay = std::max(info.max_absolute_delay, replicated->getAbsoluteDelay());
            info.is_readonly = info.is_readonly || replicated->isTableReadOnly();
            return;
        }

        if (const auto materialized_view = castStorage<StorageMaterializedView>(storage, DeferredTable::Skip))
        {
            visitTable(materialized_view->tryGetTargetTable(), table_context);
            return;
        }

        if (const auto view = castStorage<StorageView>(storage, DeferredTable::Skip))
        {
            visitViewQuery(*view, table_context);
            return;
        }

        /// A proxy that is still there is not a lazily loaded table, but a table function that is resolved lazily.
        if (dynamic_cast<const StorageProxy *>(storage.get()))
            return;

        for (const auto & underlying : storage->getUnderlyingStorages())
            visitTable(underlying, table_context);
    }

    bool markVisited(const StoragePtr & storage, const ContextPtr & table_context)
    {
        const auto view = castStorage<StorageView>(storage, DeferredTable::Skip);
        if (!view || !view->isParameterizedView())
            return visited_tables.insert(storage->getStorageID()).second;

        const auto metadata = storage->getInMemoryMetadataPtr(table_context, /* bypass_metadata_cache */ false);
        const auto query_hash = metadata->getSelectQuery().inner_query->getTreeHash(/* ignore_aliases */ false);
        return visited_parameterized_view_calls.insert(storage->getStorageID().getFullTableName() + '\n' + toString(query_hash)).second;
    }

    void visitViewQuery(const StorageView & view, const ContextPtr & table_context)
    {
        const auto metadata = view.getInMemoryMetadataPtr(table_context, /* bypass_metadata_cache */ false);
        const auto & query = metadata->getSelectQuery().inner_query;

        /// A parameterized view can only be read through a call, which builds a separate storage with the arguments filled in.
        /// The view itself, with its parameters not filled in, is not read.
        if (!analyzeReceiveQueryParams(query).empty())
            return;

        auto view_context = Context::createCopy(StorageView::getViewSubqueryContext(table_context, view.getStorageSnapshot(metadata, table_context)));
        /// Otherwise a scalar subquery is replaced with `__getScalar`, which does not keep the subquery.
        view_context->setSetting("enable_scalar_subquery_optimization", false);
        auto query_tree = buildQueryTree(query->clone(), view_context);

        QueryAnalysisPass(
            /* only_analyze */ true,
            /* positional_arguments_already_resolved */ false,
            /* replaced_storage */ nullptr,
            /* view_source_in_subqueries */ false,
            /* allow_compound_table_identifier_qualification */ view.isQueryTableFunctionArgument())
            .run(query_tree, view_context);

        visitQueryTree(query_tree, view_context);
    }

    void visitQueryTree(const QueryTreeNodePtr & node, const ContextPtr & view_context)
    {
        if (const auto * table = node->as<TableNode>())
        {
            visitTable(table->getStorage(), view_context);
            return;
        }

        /// A call of a parameterized view is a table function whose storage is the view with the arguments filled in.
        if (const auto * table_function = node->as<TableFunctionNode>())
        {
            visitTable(table_function->getStorage(), view_context);
            return;
        }

        /// With `only_analyze`, a scalar subquery is replaced with a placeholder constant that keeps the subquery as its source.
        if (const auto * constant = node->as<ConstantNode>(); constant && constant->getSourceExpression())
            visitQueryTree(constant->getSourceExpression(), view_context);

        for (const auto & child : node->getChildren())
            if (child)
                visitQueryTree(child, view_context);
    }
};

}

ReplicatedTableDelay getReplicatedDelay(const StoragePtr & storage, ContextPtr context)
{
    return ReplicatedDelayCollector(context).collect(storage);
}

}
