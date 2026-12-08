#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTableProxy.h>

#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB
{

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge = 1;
    extern const StorageActionBlockType PartsFetch = 2;
    extern const StorageActionBlockType PartsSend = 3;
    extern const StorageActionBlockType ReplicationQueue = 4;
    extern const StorageActionBlockType DistributedSend = 5;
    extern const StorageActionBlockType PartsTTLMerge = 6;
    extern const StorageActionBlockType PartsMove = 7;
    extern const StorageActionBlockType PullReplicationLog = 8;
    extern const StorageActionBlockType Cleanup = 9;
    extern const StorageActionBlockType ViewRefresh = 10;
    extern const StorageActionBlockType VirtualPartsUpdate = 11;
    extern const StorageActionBlockType ReduceBlockingParts = 12;
    extern const StorageActionBlockType ViewRefreshPause = 13;
    extern const StorageActionBlockType StreamConsume = 14;
}


ActionLocksManager::ActionLocksManager(ContextPtr context_) : WithContext(context_->getGlobalContext())
{
}

namespace
{

/// The key a lock for `table` is held under. A lazily loaded table is a `StorageTableProxy` until the
/// database replaces it with the loaded storage, so `SYSTEM STOP ...` and `SYSTEM START ...` may see
/// different objects for the same table. Both address the loaded storage. A proxy that has not been
/// loaded holds no lock here: it keeps the stopped actions itself and takes the locks when it is loaded.
StoragePtr lockOwner(const StoragePtr & table)
{
    if (const auto * proxy = dynamic_cast<const StorageTableProxy *>(table.get()))
        if (auto loaded = proxy->getLoadedTable())
            return loaded;
    return table;
}

const IStorage * lockKey(const StoragePtr & table)
{
    return lockOwner(table).get();
}

/// Whether the locks held under the key of `owner` are to be released: the table was dropped or destroyed.
bool isGone(const std::weak_ptr<IStorage> & owner)
{
    auto table = owner.lock();
    return !table || table->is_dropped;
}

/// The table that `getActionLock` of `table` takes the lock from, if it is a lazily loaded table that has not been
/// loaded yet. That is the table itself, or the table a wrapper forwards the lock to: the inner table of a materialized
/// view or the target of an `Alias`, which are deferred while the wrapper is not. Does not load anything.
std::shared_ptr<StorageTableProxy> findUnloadedActionLockProvider(StoragePtr table)
{
    /// A chain of aliases can be of any length, so only a cycle ends the walk, not a depth bound.
    UnorderedSetWithMemoryTracking<const IStorage *> visited;
    while (table && visited.insert(table.get()).second)
    {
        if (auto proxy = std::dynamic_pointer_cast<StorageTableProxy>(table))
        {
            table = proxy->getLoadedTable();
            if (!table)
                return proxy;
        }

        if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(table.get()))
        {
            if (!materialized_view->hasInnerTable())
                return nullptr;
            table = materialized_view->tryGetTargetTable();
        }
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()))
            table = alias->tryGetTargetTable();
        else
            return nullptr;
    }
    return nullptr;
}

}

void ActionLocksManager::add(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        add(table, action_type);
}

void ActionLocksManager::add(const StoragePtr & table, StorageActionBlockType action_type)
{
    /// A table that is not loaded has no lock to give. It takes the lock when it is loaded, before it starts.
    /// If a materialized view or an `Alias` forwards the lock to such a table, the lock is held under the key
    /// of the wrapper, so that `SYSTEM START` of the wrapper releases it.
    if (auto provider = findUnloadedActionLockProvider(table))
    {
        StoragePtr owner = provider == table ? nullptr : lockOwner(table);
        if (provider->addPendingActionLock(action_type, owner) && !owner)
            return;
    }

    /// For a wrapper, this is still called for its own part of the action, e.g. to stop the refreshes of a view.
    ActionLock action_lock = table->getActionLock(action_type);

    if (!action_lock.expired())
    {
        auto owner = lockOwner(table);
        std::lock_guard lock(mutex);
        addLockUnlocked(owner, action_type, std::move(action_lock));
    }
}

void ActionLocksManager::addLockUnlocked(const StoragePtr & owner, StorageActionBlockType action_type, ActionLock action_lock)
{
    auto & owner_locks = storage_locks[owner.get()];
    /// The key is the address of the table, which may be reused by another table after the previous one was destroyed.
    /// The locks of the previous one are not to be released by `SYSTEM START` of the new one.
    if (owner_locks.owner.lock() != owner)
        owner_locks = OwnerLocks{.owner = owner, .locks = {}};
    owner_locks.locks[action_type] = std::move(action_lock);
}

void ActionLocksManager::remove(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        remove(table, action_type);
}

void ActionLocksManager::remove(const StoragePtr & table, StorageActionBlockType action_type)
{
    /// Before `lockKey`: if the table is loaded concurrently, either the pending lock is dropped here,
    /// or it has been taken on the loaded storage, which `lockKey` returns then.
    if (auto provider = findUnloadedActionLockProvider(table))
        provider->removePendingActionLock(action_type, provider == table ? nullptr : lockKey(table));

    const auto * key = lockKey(table);
    std::lock_guard lock(mutex);

    if (auto it = storage_locks.find(key); it != storage_locks.end())
        it->second.locks.erase(action_type);
}

void ActionLocksManager::takeLocksOfLoadedLazyTable(const StoragePtr & table, const PendingActionLocks & pending)
{
    auto manager = Context::getGlobalContextInstance()->getActionLocksManager();
    for (const auto & [key, weak_owner] : pending)
    {
        const auto & [action_type, owner_key] = key;
        StoragePtr owner = table;
        if (owner_key)
        {
            /// A wrapper that was dropped after `SYSTEM STOP` cannot be named in `SYSTEM START` anymore.
            owner = weak_owner.lock();
            if (!owner || owner->is_dropped)
                continue;
        }

        ActionLock action_lock = table->getActionLock(action_type);
        if (action_lock.expired())
            continue;
        std::lock_guard lock(manager->mutex);
        manager->addLockUnlocked(owner, action_type, std::move(action_lock));
    }
}

void ActionLocksManager::cleanExpired()
{
    std::lock_guard lock(mutex);

    for (auto it_storage = storage_locks.begin(); it_storage != storage_locks.end();)
    {
        auto & locks = it_storage->second.locks;
        if (isGone(it_storage->second.owner))
            locks.clear();
        for (auto it_lock = locks.begin(); it_lock != locks.end();)
        {
            if (it_lock->second.expired())
                it_lock = locks.erase(it_lock);
            else
                ++it_lock;
        }

        if (locks.empty())
            it_storage = storage_locks.erase(it_storage);
        else
            ++it_storage;
    }
}

}
