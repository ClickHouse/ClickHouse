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
/// The returned storage is also the owner of the entry: when it expires, `cleanExpired` drops the entry,
/// even if the blocker it holds belongs to a longer-lived table, such as the inner table of a `MaterializedView`.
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

    const auto key = lockKey(table);
    std::lock_guard lock(mutex);

    /// The address of an expired owner may be reused by a new storage: discard the locks of the old one.
    auto it = storage_locks.find(key.get());
    if (it != storage_locks.end() && !it->second.belongsTo(key))
        storage_locks.erase(it);

    if (!action_lock.expired())
    {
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

    auto it = storage_locks.find(key.get());
    if (it == storage_locks.end())
        return;

    if (!it->second.belongsTo(key))
    {
        /// The entry belongs to an expired storage whose address was reused.
        storage_locks.erase(it);
        return;
    }

    it->second.locks.erase(action_type);
    if (it->second.locks.empty())
        storage_locks.erase(it);
}

bool ActionLocksManager::hasAny(const StoragePtr & table) const
{
    const auto key = lockKey(table);
    std::lock_guard lock(mutex);

    auto it = storage_locks.find(key.get());
    if (it == storage_locks.end() || !it->second.belongsTo(key))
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
    if (it == storage_locks.end() || !it->second.belongsTo(key))
        return result;

    for (const auto & [action_type, action_lock] : it->second.locks)
        if (!action_lock.expired())
            result.push_back(action_type);

    return result;
}

bool ActionLocksManager::hasAny() const
{
    std::lock_guard lock(mutex);

    for (const auto & [_, entry] : storage_locks)
        for (const auto & type_and_lock : entry.locks)
            if (!type_and_lock.second.expired())
                return true;

    return false;
}

void ActionLocksManager::cleanExpired()
{
    std::lock_guard lock(mutex);

    for (auto it_storage = storage_locks.begin(); it_storage != storage_locks.end();)
    {
        if (it_storage->second.storage.expired())
        {
            it_storage = storage_locks.erase(it_storage);
            continue;
        }

        auto & locks = it_storage->second.locks;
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
