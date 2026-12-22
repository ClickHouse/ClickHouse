#include <algorithm>
#include <queue>
#include <unordered_set>

#include <Analyzer/Utils.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ReplicatedTableDelay.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageView.h>
#include <TableFunctions/TableFunctionFactory.h>

namespace DB
{

namespace
{

/// Calls of parameterized views in a query, such as `pv(x = 1)`.
/// They are written as table functions, so they are not among the referential dependencies of a view in `DatabaseCatalog`.
void collectParameterizedViewCalls(const ASTPtr & ast, const ContextPtr & context, std::vector<StoragePtr> & result)
{
    if (!ast)
        return;

    if (const auto * table_expression = ast->as<ASTTableExpression>())
    {
        const auto * function = table_expression->table_function ? table_expression->table_function->as<ASTFunction>() : nullptr;
        if (function && !TableFunctionFactory::instance().isTableFunctionName(function->name))
        {
            auto [database_name, table_name] = extractDatabaseAndTableNameForParameterizedView(function->name, function->isCompoundName(), context);
            auto storage = table_name.empty() ? nullptr : DatabaseCatalog::instance().tryGetTable({database_name, table_name}, context);
            if (const auto view = castStorage<StorageView>(storage ? resolveStorageProxyLoading(storage) : nullptr, DeferredTable::Skip);
                view && view->isParameterizedView())
                result.push_back(storage);
        }
    }

    for (const auto & child : ast->children)
        collectParameterizedViewCalls(child, context, result);
}

/// The tables that `storage` reads as data sources. Only storages that forward a read to other
/// local tables are expanded: a `View`, a `MaterializedView` and wrappers like `Alias`.
/// Anything else (`Distributed`, `Merge`, `Dictionary`, table functions, ...) is not followed.
std::vector<StoragePtr> getStoragesRead(const StoragePtr & storage, const ContextPtr & context)
{
    if (const auto materialized_view = castStorage<StorageMaterializedView>(storage, DeferredTable::Skip))
        return {materialized_view->tryGetTargetTable()};

    if (castStorage<StorageView>(storage, DeferredTable::Skip))
    {
        const auto & catalog = DatabaseCatalog::instance();
        std::vector<StoragePtr> result;
        for (const auto & dependency : catalog.getReferentialDependencies(storage->getStorageID()))
            result.push_back(catalog.tryGetTable(dependency, context));
        const auto metadata = storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache */ false);
        collectParameterizedViewCalls(metadata->getSelectQuery().inner_query, context, result);
        return result;
    }

    /// A proxy that is still there is not a lazily loaded table (see `enqueue` below), but, for example,
    /// a table function, which must not be executed to find what it reads.
    if (dynamic_cast<const StorageProxy *>(storage.get()))
        return {};

    return storage->getUnderlyingStorages();
}

}

ReplicatedTableDelay getReplicatedDelay(const StoragePtr & storage, ContextPtr context)
{
    ReplicatedTableDelay info;
    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> visited;
    std::queue<StoragePtr> queue;

    /// A lazily loaded table is loaded to report its delay, but a table function is not executed:
    /// it can take as long as its remote source answers, and the initiator of a distributed query
    /// asks for the delay while it connects, before every query to the table.
    auto enqueue = [&](const StoragePtr & table)
    {
        if (!table)
            return;
        auto resolved = resolveStorageProxyLoading(table);
        if (visited.insert(resolved->getStorageID()).second)
            queue.push(std::move(resolved));
    };

    enqueue(storage);
    while (!queue.empty())
    {
        auto current = queue.front();
        queue.pop();

        if (const auto replicated = castStorage<StorageReplicatedMergeTree>(current, DeferredTable::Skip))
        {
            info.is_replicated = true;
            info.max_absolute_delay = std::max(info.max_absolute_delay, replicated->getAbsoluteDelay());
            info.is_readonly = info.is_readonly || replicated->isTableReadOnly();
            continue;
        }

        for (const auto & table : getStoragesRead(current, context))
            enqueue(table);
    }

    return info;
}

}
