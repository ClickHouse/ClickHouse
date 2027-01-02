#include <Storages/getEffectiveRowPolicyFilter.h>

#include <Access/Common/RowPolicyDefs.h>
#include <Common/Exception.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Storages/IStorage.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
}

namespace
{

/// The visited set terminates the walk: a storage contributes its policies once, even if the chain of underlying storages loops.
void collectRowPolicyFilters(
    const IStorage & storage, const StorageID & storage_id, const ContextPtr & context, RowPolicyFilterPtr & result, NameSet & visited)
{
    /// A synthetic data source is not a table of the catalog, and it may borrow the name of one,
    /// so the row policies of that name have nothing to do with the rows it produces.
    if (storage.isSyntheticDataSource())
        return;

    if (!storage_id.hasDatabase() || !visited.emplace(storage_id.getFullTableName()).second)
        return;

    result = combineRowPolicyFilters(
        std::move(result),
        context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER));

    for (const auto & underlying : storage.getUnderlyingStorages())
        if (underlying)
            collectRowPolicyFilters(*underlying, underlying->getStorageID(), context, result, visited);
}

}

RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context)
{
    return getRowPolicyFilterForStorage(storage, storage.getStorageID(), context);
}

RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context)
{
    RowPolicyFilterPtr result;
    NameSet visited;
    collectRowPolicyFilters(storage, storage_id, context, result, visited);
    return result;
}

RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context)
{
    return getEffectiveRowPolicyFilter(storage, storage.getStorageID(), context);
}

RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context)
{
    auto filter = getRowPolicyFilterForStorage(storage, storage_id, context);
    if (!filter || filter->isAlwaysTrue())
        return nullptr;
    return filter;
}

bool isReadRestrictedByRowPolicies(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context)
{
    try
    {
        return getEffectiveRowPolicyFilter(storage, storage_id, context) != nullptr;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            return true;
        throw;
    }
}

ContextMutablePtr makeContextForRowPolicyFilter(const ContextPtr & context, const String & database)
{
    auto policy_context = Context::createCopy(context);
    policy_context->isolateExternalTables();
    /// Unchecked: a policy on a table function is `ON _table_function.<name>`, which is not a database of the catalog.
    policy_context->setCurrentDatabaseUnchecked(database);
    if (policy_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        policy_context->setSetting("enable_case_insensitive_syntax", false);
    return policy_context;
}

}
