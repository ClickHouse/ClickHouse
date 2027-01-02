#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageTableProxy.h>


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
/// loaded cannot hold a lock: taking one loads the table.
/// An `Alias` forwards the lock to its target, and the alias object itself may be transient
/// (an `Overlay` database creates a new `StorageAlias` on every lookup), so the key is the target.
StoragePtr lockKey(const StoragePtr & table)
{
    StoragePtr storage = table;
    /// Bounded, because aliases may form a cycle.
    for (size_t depth = 0; depth < 100; ++depth)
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

}

void ActionLocksManager::add(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        add(table, action_type);
}

void ActionLocksManager::add(const StoragePtr & table, StorageActionBlockType action_type)
{
    ActionLock action_lock = table->getActionLock(action_type);

    if (!action_lock.expired())
    {
        const auto key = lockKey(table);
        std::lock_guard lock(mutex);
        auto & entry = storage_locks[key.get()];
        entry.storage = key;
        entry.locks[action_type] = std::move(action_lock);
    }
}

void ActionLocksManager::remove(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        remove(table, action_type);
}

void ActionLocksManager::remove(const StoragePtr & table, StorageActionBlockType action_type)
{
    const auto key = lockKey(table);
    std::lock_guard lock(mutex);

    if (auto it = storage_locks.find(key.get()); it != storage_locks.end())
    {
        it->second.locks.erase(action_type);
        if (it->second.locks.empty())
            storage_locks.erase(it);
    }
}

bool ActionLocksManager::hasAny(const StoragePtr & table) const
{
    const auto key = lockKey(table);
    std::lock_guard lock(mutex);

    auto it = storage_locks.find(key.get());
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
    const auto key = lockKey(table);
    std::lock_guard lock(mutex);

    auto it = storage_locks.find(key.get());
    if (it == storage_locks.end())
        return result;

    for (const auto & [action_type, action_lock] : it->second.locks)
        if (!action_lock.expired())
            result.push_back(action_type);

    return result;
}

VectorWithMemoryTracking<StoragePtr> ActionLocksManager::getStoragesWithLocks() const
{
    VectorWithMemoryTracking<StoragePtr> result;
    std::lock_guard lock(mutex);

    for (const auto & [_, entry] : storage_locks)
    {
        for (const auto & type_and_lock : entry.locks)
        {
            if (!type_and_lock.second.expired())
            {
                if (auto storage = entry.storage.lock())
                    result.push_back(std::move(storage));
                break;
            }
        }
    }

    return result;
}

void ActionLocksManager::cleanExpired()
{
    std::lock_guard lock(mutex);

    for (auto it_storage = storage_locks.begin(); it_storage != storage_locks.end();)
    {
        auto & entry = it_storage->second;
        auto & locks = entry.locks;
        for (auto it_lock = locks.begin(); it_lock != locks.end();)
        {
            if (it_lock->second.expired())
                it_lock = locks.erase(it_lock);
            else
                ++it_lock;
        }

        if (locks.empty())
        {
            it_storage = storage_locks.erase(it_storage);
        }
        else
        {
            /// A weak pointer to a destroyed storage keeps its memory if it was created by `make_shared`.
            if (entry.storage.expired())
                entry.storage.reset();
            ++it_storage;
        }
    }
}

}
