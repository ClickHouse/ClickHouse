#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ActionLock.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <mutex>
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

    /// Add a new global lock
    void add(StorageActionBlockType action_type, ActionLock && action_lock);

    /// Removes a lock for a table if it exists
    void remove(const StorageID & table_id, StorageActionBlockType action_type);
    void remove(const StoragePtr & table, StorageActionBlockType action_type);

    /// Remove a global lock if it exists
    void remove(StorageActionBlockType action_type);

    /// Returns true if there is a non-expired lock of any type for a table
    bool hasAny(const StoragePtr & table) const;

    /// Returns the types of the non-expired locks for a table
    VectorWithMemoryTracking<StorageActionBlockType> getActionTypes(const StoragePtr & table) const;

    /// Returns true if there is a non-expired lock of any type for any table
    bool hasAny() const;

    /// Removes all locks of non-existing tables
    void cleanExpired();

private:
    using StorageRawPtr = const IStorage *;
    using Locks = std::unordered_map<size_t, ActionLock>;
    using StorageLocks = std::unordered_map<StorageRawPtr, Locks>;

    mutable std::mutex mutex;
    StorageLocks storage_locks;
    Locks global_locks;
};

}
