#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTableProxy.h>
#include <Common/typeid_cast.h>

#include <unordered_set>
#include <vector>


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


namespace
{

/// The storage a lock for `table` is held under. A lazily loaded table is a `StorageTableProxy` until the
/// database replaces it with the loaded storage, so `SYSTEM STOP ...` and `SYSTEM START ...` may see
/// different objects for the same table. Both address the loaded storage. A proxy that has not been
/// loaded cannot hold a lock: taking one loads the table.
StoragePtr lockKey(const StoragePtr & table)
{
    if (const auto * proxy = dynamic_cast<const StorageTableProxy *>(table.get()))
        if (auto loaded = proxy->getLoadedTable())
            return loaded;
    return table;
}

/// Forwarding storages return the action locks of the storage they resolve to, so the lock
/// belongs to that storage rather than to the one it was requested from.
/// Each target is checked with `may_resolve` (when set) before it is looked up, and the walk stops at the
/// first one that is not allowed: the lookup may load the target or reach an external database, which the
/// caller is not allowed to make it do. The lookup runs with `lookup_context`, the caller's context, rather
/// than with the forwarding storage's own global one, so that the source access checks of the target's
/// database (for example, `READ ON URL` for a `URL` database) apply to the caller.
/// The actions on the refresher of a materialized view (`ViewRefresh`, `ViewRefreshPause`) belong to the view
/// itself rather than to its inner table: the view is the one that resumes the refresher when the action is
/// released, so the walk does not go past it for them.
StoragePtr resolveActionLockOwner(
    StoragePtr table,
    StorageActionBlockType action_type,
    const ActionLocksManager::OwnerReleaseCheck & may_resolve,
    const ContextPtr & lookup_context)
{
    const bool view_owns_action = action_type == ActionLocks::ViewRefresh || action_type == ActionLocks::ViewRefreshPause;

    /// A chain of forwarding storages may be of any length, and every hop of it is checked. Remember the
    /// visited storages to stop on a cycle of aliases.
    std::unordered_set<const IStorage *> visited;
    while (table && visited.insert(table.get()).second)
    {
        const auto * alias = typeid_cast<const StorageAlias *>(table.get());
        const auto * view = alias ? nullptr : typeid_cast<const StorageMaterializedView *>(table.get());
        if (!alias && !(view && view->hasInnerTable() && !view_owns_action))
            break;

        const StorageID target_id = alias ? alias->getTargetTableId() : view->getTargetTableId();
        if (may_resolve && !may_resolve(target_id))
            break;

        StoragePtr next = DatabaseCatalog::instance().tryGetTable(target_id, lookup_context);
        if (!next)
            break;

        /// The target of a materialized view follows its renames, so the lookup may see another target than
        /// the one checked above.
        const auto next_id = next->getStorageID();
        if (next_id.database_name != target_id.database_name || next_id.table_name != target_id.table_name)
            break;

        table = std::move(next);
    }
    return table;
}

/// The storage a chain of aliases resolves to, or the storage itself when it is not an alias. Null when an
/// alias in the chain has no target or names a target that `may_resolve` (when set) does not allow: the lookup
/// may load the target or reach an external database, which the caller is not allowed to make it do. Each
/// target is looked up with `lookup_context`, the caller's context, rather than with the alias's own global
/// one, so that the source access checks of the target's database (for example, `READ ON URL` for a `URL`
/// database) apply to the caller, as when the target is named directly.
/// The result is never an alias: the caller asks it for the lock, and `StorageAlias::getActionLock` would
/// resolve the rest of the chain on its own, with neither the check nor the caller's context. So the chain is
/// followed to its end whatever its length, and a cycle of aliases, which resolves to no storage, gives null.
StoragePtr resolveAliases(
    StoragePtr table, const ActionLocksManager::OwnerReleaseCheck & may_resolve, const ContextPtr & lookup_context)
{
    std::unordered_set<const IStorage *> visited;
    while (table)
    {
        const auto * alias = typeid_cast<const StorageAlias *>(table.get());
        if (!alias)
            break;
        if (!visited.insert(table.get()).second)
            return nullptr;
        const StorageID target_id = alias->getTargetTableId();
        if (may_resolve && !may_resolve(target_id))
            return nullptr;
        table = DatabaseCatalog::instance().tryGetTable(target_id, lookup_context);
    }
    return table;
}

}

ActionLocksManager::ActionLocksManager(ContextPtr context_) : WithContext(context_->getGlobalContext())
{
}

void ActionLocksManager::add(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        add(table, action_type, getContext());
}

void ActionLocksManager::add(
    const StoragePtr & requested_table,
    StorageActionBlockType action_type,
    const ContextPtr & lookup_context,
    const OwnerReleaseCheck & may_resolve)
{
    /// Take the lock and determine its owner from one resolution of the aliases. `StorageAlias::getActionLock`
    /// resolves its target by name on its own, so asking the alias for the lock and resolving the owner
    /// separately could pair the lock with another storage: if `EXCHANGE TABLES t AND oldt` lands between
    /// the two lookups for an alias to `t`, the lock is taken on the storage now named `oldt` while the
    /// storage now named `t` is recorded as its owner, and `SYSTEM START MERGES oldt` does not release it.
    /// A materialized view is asked for the lock itself, because it also stops or pauses its refresher for
    /// the corresponding lock types, and it reports the inner table it took the lock on: the inner table of a
    /// non-`APPEND` refreshable view is bound by name, so resolving it again could see another storage.
    const auto lock_source = resolveAliases(requested_table, may_resolve, lookup_context);
    if (!lock_source)
        return;

    ActionLock action_lock;
    StoragePtr owner;
    if (auto * view = typeid_cast<StorageMaterializedView *>(lock_source.get()))
        action_lock = view->getActionLock(action_type, owner);
    else
        action_lock = lock_source->getActionLock(action_type);

    if (action_lock.expired())
        return;

    if (!owner)
        owner = lock_source;

    /// Taking the lock has loaded a lazily loaded table, so the keys address the loaded storages.
    const auto table = lockKey(requested_table);
    owner = lockKey(owner);
    const auto source = lockKey(lock_source);

    std::lock_guard lock(mutex);

    /// Allocate every node first. An exception here leaves at most empty nodes, which every reader skips
    /// and `cleanExpired` removes, so both indexes stay consistent.
    auto & locks = storage_locks[table.get()];
    size_t * owned_count = owner != table ? &owned_storages[owner.get()][table.get()] : nullptr;
    auto [it_lock, inserted] = locks.try_emplace(action_type);

    /// Nothing below throws. Count the new owner before unlinking the replaced one: when they are the same,
    /// the count does not drop to zero and `owned_count` stays valid.
    if (owned_count)
        ++*owned_count;
    if (!inserted)
        unlinkOwner(table.get(), it_lock->second.owner);

    it_lock->second.lock = std::move(action_lock);
    it_lock->second.owner = owner.get();
    it_lock->second.owner_storage = owner;
    it_lock->second.source = source.get();
    it_lock->second.source_storage = source;
}

void ActionLocksManager::remove(const StorageID & table_id, StorageActionBlockType action_type)
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        remove(table, action_type);
}

void ActionLocksManager::remove(
    const StoragePtr & requested_table,
    StorageActionBlockType action_type,
    const ContextPtr & resolve_forwarding_target_context,
    const OwnerReleaseCheck & may_release_owner)
{
    const auto table = lockKey(requested_table);

    /// The blocker behind a lock taken through a forwarding storage belongs to the storage it resolved to,
    /// so `SYSTEM START` on either of them has to release it. The owner is the one recorded when the lock
    /// was taken, so a forwarding storage that holds a lock is not resolved again here: its target may be
    /// unavailable. Only a forwarding storage without a lock of this type is resolved, and only on request:
    /// `SYSTEM STOP MERGES t` followed by `SYSTEM START MERGES alias_to_t` has to release the lock on `t`.
    StoragePtr owner;
    StoragePtr source;
    if (auto recorded_owner = tryGetRecordedOwner(table.get(), action_type, &source))
        owner = std::move(*recorded_owner);
    else if (resolve_forwarding_target_context)
        owner = lockKey(resolveActionLockOwner(table, action_type, may_release_owner, resolve_forwarding_target_context));

    if (owner == table)
        owner.reset();

    /// Releasing the locks of another storage needs the caller's permission on that storage too: having
    /// the access to an `Alias` must not be enough to release a `SYSTEM STOP` taken on its target.
    /// The check runs outside of `mutex`, and the owner it approved is compared with the recorded one below.
    if (owner && may_release_owner && !may_release_owner(owner->getStorageID()))
        owner.reset();

    /// The lock kept for this table can also be released with the access that was enough to take it: the
    /// access to the storage it was taken through. For a materialized view, that is the view rather than its
    /// inner table, so a user granted `SYSTEM MERGES` on the view can resume the merges it stopped.
    if (source && source != table && may_release_owner && !may_release_owner(source->getStorageID()))
        source.reset();

    bool owner_released = false;
    /// The owners of the locks released through their source, notified below.
    std::vector<StoragePtr> owners_to_notify;

    {
        std::lock_guard lock(mutex);

        StorageRawPtr recorded_owner_ptr = nullptr;
        if (auto it = storage_locks.find(table.get()); it != storage_locks.end())
        {
            if (auto it_lock = it->second.find(action_type); it_lock != it->second.end())
            {
                recorded_owner_ptr = it_lock->second.owner;
                /// The lock taken through a forwarding storage holds the blocker of its owner, so destroying
                /// it releases the owner. Do that only when the owner is this storage itself, when the caller
                /// is allowed to release the owner (the check above), or when the owner no longer exists.
                /// Otherwise a user granted only the alias could resume merges on its target.
                const bool release_through_source = source && it_lock->second.source == source.get();
                if (recorded_owner_ptr == table.get()
                    || (owner && recorded_owner_ptr == owner.get())
                    || release_through_source
                    || it_lock->second.owner_storage.expired())
                {
                    if (release_through_source && recorded_owner_ptr != table.get())
                        if (auto owner_storage = it_lock->second.owner_storage.lock())
                            owners_to_notify.push_back(std::move(owner_storage));
                    eraseLock(it, it_lock);
                }
            }
        }

        /// The locks taken through forwarding storages that resolved to this table.
        removeOwnedLocks(table.get(), action_type);
        /// The locks taken through this table on the storage it forwards to: `SYSTEM STOP MERGES alias_to_mv`
        /// blocks the inner table of `mv` with the access to `mv`, so `SYSTEM START MERGES mv` releases it.
        removeSourcedLocks(table.get(), action_type, owners_to_notify);

        /// A concurrent `SYSTEM STOP` may have replaced the lock with one owned by another storage,
        /// which the check above did not approve.
        if (owner && (!recorded_owner_ptr || recorded_owner_ptr == owner.get()))
        {
            /// The lock held on the owner itself, and the ones taken through other forwarding storages.
            if (auto it = storage_locks.find(owner.get()); it != storage_locks.end())
                if (auto it_lock = it->second.find(action_type); it_lock != it->second.end())
                    eraseLock(it, it_lock);
            removeOwnedLocks(owner.get(), action_type);
            /// `SYSTEM STOP MERGES a1` and `SYSTEM START MERGES a2` for two aliases to the same materialized view.
            removeSourcedLocks(owner.get(), action_type, owners_to_notify);
            owner_released = true;
        }
    }

    /// The callers notify the storage they were given; when the blocker belongs to another storage,
    /// notify it as well, so that it resumes the released action.
    if (owner_released)
        owner->onActionLockRemove(action_type);
    for (const auto & owner_to_notify : owners_to_notify)
        if (owner_to_notify != owner || !owner_released)
            owner_to_notify->onActionLockRemove(action_type);
}

bool ActionLocksManager::has(const StorageID & table_id, StorageActionBlockType action_type) const
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        return has(table, action_type);
    return false;
}

bool ActionLocksManager::has(const StoragePtr & table, StorageActionBlockType action_type) const
{
    return hasImpl(lockKey(table).get(), action_type);
}

bool ActionLocksManager::hasAny(const StorageID & table_id) const
{
    if (auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext()))
        return hasAny(table);
    return false;
}

bool ActionLocksManager::hasAny(const StoragePtr & table) const
{
    return hasImpl(lockKey(table).get(), std::nullopt);
}

bool ActionLocksManager::hasImpl(StorageRawPtr table, std::optional<StorageActionBlockType> action_type) const
{
    std::lock_guard lock(mutex);

    /// With `owner`, only the locks owned by it count.
    auto has_lock = [&](StorageRawPtr storage, StorageRawPtr owner)
    {
        auto it = storage_locks.find(storage);
        if (it == storage_locks.end())
            return false;

        for (const auto & [type, entry] : it->second)
            if ((!action_type || type == *action_type) && (!owner || entry.owner == owner) && !entry.lock.expired())
                return true;
        return false;
    };

    if (has_lock(table, nullptr))
        return true;

    if (auto it_owned = owned_storages.find(table); it_owned != owned_storages.end())
        for (const auto & [storage, count] : it_owned->second)
            if (count && has_lock(storage, table))
                return true;

    return false;
}

std::optional<StoragePtr> ActionLocksManager::tryGetRecordedOwner(StorageRawPtr table, StorageActionBlockType action_type, StoragePtr * source) const
{
    std::lock_guard lock(mutex);
    auto it = storage_locks.find(table);
    if (it == storage_locks.end())
        return std::nullopt;
    auto it_lock = it->second.find(action_type);
    if (it_lock == it->second.end())
        return std::nullopt;
    if (source)
        *source = it_lock->second.source_storage.lock();
    if (it_lock->second.owner == table)
        return StoragePtr{};
    /// Null when the owner no longer exists, so its locks are left to `cleanExpired`.
    return it_lock->second.owner_storage.lock();
}

void ActionLocksManager::unlinkOwner(StorageRawPtr storage, StorageRawPtr owner) noexcept
{
    if (owner == storage)
        return;

    auto it_owned = owned_storages.find(owner);
    if (it_owned == owned_storages.end())
        return;

    if (auto it_count = it_owned->second.find(storage); it_count != it_owned->second.end() && --it_count->second == 0)
        it_owned->second.erase(it_count);

    if (it_owned->second.empty())
        owned_storages.erase(it_owned);
}

void ActionLocksManager::eraseLock(StorageLocks::iterator it, Locks::iterator it_lock) noexcept
{
    unlinkOwner(it->first, it_lock->second.owner);
    it->second.erase(it_lock);
}

void ActionLocksManager::removeOwnedLocks(StorageRawPtr owner, StorageActionBlockType action_type)
{
    auto it_owned = owned_storages.find(owner);
    if (it_owned == owned_storages.end())
        return;

    /// `eraseLock` modifies the index being iterated, so take the storages out of it first.
    std::vector<StorageRawPtr> storages;
    storages.reserve(it_owned->second.size());
    for (const auto & [storage, count] : it_owned->second)
        storages.push_back(storage);

    for (StorageRawPtr storage : storages)
    {
        auto it = storage_locks.find(storage);
        if (it == storage_locks.end())
            continue;
        if (auto it_lock = it->second.find(action_type); it_lock != it->second.end() && it_lock->second.owner == owner)
            eraseLock(it, it_lock);
    }
}

void ActionLocksManager::removeSourcedLocks(StorageRawPtr source, StorageActionBlockType action_type, std::vector<StoragePtr> & owners_to_notify)
{
    /// Find the locks first and erase them afterwards, so an exception from the allocations leaves every lock
    /// in place. Erasing a lock does not invalidate the iterators to the other storages.
    std::vector<std::pair<StorageLocks::iterator, Locks::iterator>> found;
    for (auto it = storage_locks.begin(); it != storage_locks.end(); ++it)
    {
        if (it->first == source)
            continue;
        auto it_lock = it->second.find(action_type);
        if (it_lock == it->second.end() || it_lock->second.source != source || it_lock->second.owner == source)
            continue;
        /// The recorded source may have been destroyed and its address taken by another storage.
        if (it_lock->second.source_storage.lock().get() != source)
            continue;
        found.emplace_back(it, it_lock);
        if (auto owner_storage = it_lock->second.owner_storage.lock())
            owners_to_notify.push_back(std::move(owner_storage));
    }

    for (const auto & [it, it_lock] : found)
        eraseLock(it, it_lock);
}

void ActionLocksManager::cleanExpired()
{
    std::lock_guard lock(mutex);

    for (auto it_storage = storage_locks.begin(); it_storage != storage_locks.end();)
    {
        auto & locks = it_storage->second;
        for (auto it_lock = locks.begin(); it_lock != locks.end();)
        {
            if (it_lock->second.lock.expired())
                eraseLock(it_storage, it_lock++);
            else
                ++it_lock;
        }

        if (locks.empty())
            it_storage = storage_locks.erase(it_storage);
        else
            ++it_storage;
    }

    /// The empty nodes an `add` that threw may have left.
    for (auto it_owned = owned_storages.begin(); it_owned != owned_storages.end();)
    {
        std::erase_if(it_owned->second, [](const auto & storage_and_count) { return storage_and_count.second == 0; });
        if (it_owned->second.empty())
            it_owned = owned_storages.erase(it_owned);
        else
            ++it_owned;
    }
}

}
