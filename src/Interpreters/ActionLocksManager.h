#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ActionLock.h>
#include <Common/SetWithMemoryTracking.h>
#include <base/types.h>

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

    /// Removes all locks of non-existing tables
    void cleanExpired();

    /// The actions that a `SYSTEM STOP` stopped before a lazily loaded table was loaded, each with the key to hold its
    /// lock under: the materialized view or `Alias` that forwards the lock to the table, or nullptr for the table itself.
    using PendingActionLocks = SetWithMemoryTracking<std::pair<StorageActionBlockType, const IStorage *>>;

    /// Takes the `pending` locks on `table`, the storage a `StorageTableProxy` has just built and not started yet,
    /// in the manager of the global context.
    static void takeLocksOfLoadedLazyTable(const StoragePtr & table, const PendingActionLocks & pending);

private:
    using StorageRawPtr = const IStorage *;
    using Locks = std::unordered_map<size_t, ActionLock>;
    using StorageLocks = std::unordered_map<StorageRawPtr, Locks>;

    mutable std::mutex mutex;
    StorageLocks storage_locks;
};

}
