#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ActionLock.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <utility>
#include <unordered_map>


namespace DB
{

/// Holds ActionLocks for tables
/// Does not store pointers to tables
class ActionLocksManager : WithContext
{
public:
    explicit ActionLocksManager(ContextPtr context);

    /// Add new lock for a table if it has not been already added
    void add(const StorageID & table_id, StorageActionBlockType action_type);
    void add(const StoragePtr & table, StorageActionBlockType action_type);

    /// Removes a lock for a table if it exists
    void remove(const StorageID & table_id, StorageActionBlockType action_type);
    void remove(const StoragePtr & table, StorageActionBlockType action_type);

    /// Returns true if there is a non-expired lock of any type for a table, including the actions that a `SYSTEM STOP`
    /// stopped while the table (or the table a wrapper forwards the lock to) was a lazily loaded table not loaded yet.
    bool hasAny(const StoragePtr & table) const;

    /// Returns the types of the non-expired locks for a table, including the pending ones as in `hasAny`
    VectorWithMemoryTracking<StorageActionBlockType> getActionTypes(const StoragePtr & table) const;

    /// Returns true if there is a non-expired lock of any type for any table. Also true if a `SYSTEM STOP` was ever
    /// recorded for a lazily loaded table that was not loaded, because such a table keeps the stopped actions itself.
    bool hasAny() const;

    /// Removes the locks of tables that do not exist anymore, and the locks held under the key of a table that
    /// was dropped or destroyed, e.g. the locks that a materialized view took on its inner table. Otherwise nothing could
    /// release the latter, because `SYSTEM START` does not find the dropped table.
    void cleanExpired();

    /// The actions that a `SYSTEM STOP` stopped before a lazily loaded table was loaded, each with the key to hold its
    /// lock under: the materialized view that forwards the lock to the table, or nullptr for the table itself.
    /// The value is that wrapper, so that its lock is not taken if it has been dropped in the meantime.
    using PendingActionLocks = MapWithMemoryTracking<std::pair<StorageActionBlockType, const IStorage *>, std::weak_ptr<IStorage>>;

    /// Takes the `pending` locks on `table`, the storage a `StorageTableProxy` has just built and not started yet,
    /// in the manager of the global context.
    static void takeLocksOfLoadedLazyTable(const StoragePtr & table, const PendingActionLocks & pending);

private:
    using StorageRawPtr = const IStorage *;
    using Locks = std::unordered_map<size_t, ActionLock>;
    /// The locks held under the key of `owner`: the table that `SYSTEM STOP` was applied to.
    struct OwnerLocks
    {
        std::weak_ptr<IStorage> owner;
        Locks locks;
    };
    using StorageLocks = std::unordered_map<StorageRawPtr, OwnerLocks>;

    /// Requires `mutex` to be locked.
    void addLockUnlocked(const StoragePtr & owner, StorageActionBlockType action_type, ActionLock action_lock);

    mutable std::mutex mutex;
    StorageLocks storage_locks;

    /// Whether `add` has ever recorded a pending lock in a `StorageTableProxy`, see `hasAny`.
    std::atomic<bool> has_pending_locks{false};
};

}
