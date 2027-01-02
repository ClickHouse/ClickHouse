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
    const IStorage & storage,
    const StorageID & storage_id,
    const ContextPtr & context,
    RowPolicyFilterPtr & result,
    NameSet & visited,
    RowPolicyFilterPtr * own_filter)
{
    /// A synthetic data source is not a table of the catalog, and it may borrow the name of one,
    /// so the row policies of that name have nothing to do with the rows it produces.
    if (storage.isSyntheticDataSource())
        return;

    if (!storage_id.hasDatabase() || !visited.emplace(storage_id.getFullTableName()).second)
        return;

    auto filter = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
    if (own_filter)
        *own_filter = filter;
    result = combineRowPolicyFilters(std::move(result), std::move(filter));

    for (const auto & underlying : storage.getUnderlyingStorages())
        if (underlying)
            collectRowPolicyFilters(*underlying, underlying->getStorageID(), context, result, visited, /*own_filter=*/ nullptr);
}

}

RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context, RowPolicyFilterPtr * own_filter)
{
    return getRowPolicyFilterForStorage(storage, storage.getStorageID(), context, own_filter);
}

RowPolicyFilterPtr getRowPolicyFilterForStorage(
    const IStorage & storage, const StorageID & storage_id, const ContextPtr & context, RowPolicyFilterPtr * own_filter)
{
    if (own_filter)
        *own_filter = nullptr;
    RowPolicyFilterPtr result;
    NameSet visited;
    collectRowPolicyFilters(storage, storage_id, context, result, visited, own_filter);
    return result;
}

RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context, RowPolicyFilterPtr * own_filter)
{
    return getEffectiveRowPolicyFilter(storage, storage.getStorageID(), context, own_filter);
}

RowPolicyFilterPtr getEffectiveRowPolicyFilter(
    const IStorage & storage, const StorageID & storage_id, const ContextPtr & context, RowPolicyFilterPtr * own_filter)
{
    auto filter = getRowPolicyFilterForStorage(storage, storage_id, context, own_filter);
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

ContextPtr makeContextForRowPolicyFilter(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        return context;

    auto policy_context = Context::createCopy(context);
    policy_context->setSetting("enable_case_insensitive_syntax", false);
    return policy_context;
}

}
