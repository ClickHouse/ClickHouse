#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTableProxy.h>

#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>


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
/// An `Alias` forwards the lock to its target, and the alias object itself may be transient
/// (an `Overlay` database creates a new `StorageAlias` on every lookup), so the key is the target.
StoragePtr lockOwner(const StoragePtr & table)
{
    StoragePtr storage = table;
    /// A chain of aliases can be of any length, so only a cycle ends the walk, not a depth bound.
    UnorderedSetWithMemoryTracking<const IStorage *> visited;
    while (visited.insert(storage.get()).second)
    {
        StoragePtr next;
        if (const auto * proxy = dynamic_cast<const StorageTableProxy *>(storage.get()))
            next = proxy->getLoadedTable();
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()); alias && !alias->isTargetInExternalDatabase())
            next = alias->tryGetTargetTable();

        if (!next)
            break;
        storage = std::move(next);
    }
    return storage;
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
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()); alias && !alias->isTargetInExternalDatabase())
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
    /// If a materialized view forwards the lock to such a table, the lock is held under the key of the view,
    /// so that `SYSTEM START` of the view releases it. The lock is held under the key of the target of an `Alias`.
    if (auto provider = findUnloadedActionLockProvider(table))
    {
        StoragePtr owner = lockOwner(table);
        if (owner == provider)
            owner = nullptr;
        if (provider->addPendingActionLock(action_type, owner))
        {
            has_pending_locks.store(true, std::memory_order_relaxed);
            if (!owner)
                return;
        }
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
    {
        const auto * owner_key = lockKey(table);
        provider->removePendingActionLock(action_type, owner_key == provider.get() ? nullptr : owner_key);
    }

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
        StoragePtr owner;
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
        /// The loaded table may be an `Alias` itself, then the lock is held under the key of its target.
        if (!owner)
            owner = lockOwner(table);
        std::lock_guard lock(manager->mutex);
        manager->addLockUnlocked(owner, action_type, std::move(action_lock));
    }
}

bool ActionLocksManager::hasAny(const StoragePtr & table) const
{
    if (auto provider = findUnloadedActionLockProvider(table); provider && !provider->getPendingActionTypes().empty())
        return true;

    const auto * key = lockKey(table);
    std::lock_guard lock(mutex);

    auto it = storage_locks.find(key);
    if (it == storage_locks.end())
        return false;

    for (const auto & [_, action_lock] : it->second.locks)
        if (!action_lock.expired())
            return true;

    return false;
}

VectorWithMemoryTracking<StorageActionBlockType> ActionLocksManager::getActionTypes(const StoragePtr & table) const
{
    VectorWithMemoryTracking<StorageActionBlockType> result;
    if (auto provider = findUnloadedActionLockProvider(table))
        result = provider->getPendingActionTypes();

    const auto * key = lockKey(table);
    std::lock_guard lock(mutex);

    auto it = storage_locks.find(key);
    if (it == storage_locks.end())
        return result;

    for (const auto & [action_type, action_lock] : it->second.locks)
        if (!action_lock.expired() && std::find(result.begin(), result.end(), action_type) == result.end())
            result.push_back(action_type);

    return result;
}

bool ActionLocksManager::hasAny() const
{
    if (has_pending_locks.load(std::memory_order_relaxed))
        return true;

    std::lock_guard lock(mutex);

    for (const auto & [_, owner_locks] : storage_locks)
        for (const auto & type_and_lock : owner_locks.locks)
            if (!type_and_lock.second.expired())
                return true;

    return false;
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
