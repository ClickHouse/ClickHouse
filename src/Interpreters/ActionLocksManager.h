#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ActionLock.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <mutex>
#include <unordered_map>


namespace DB
{

/// Holds ActionLocks for tables
/// Does not keep the tables alive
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

    /// Returns true if there is a non-expired lock of any type for a table
    bool hasAny(const StoragePtr & table) const;

    /// Returns the types of the non-expired locks for a table
    VectorWithMemoryTracking<StorageActionBlockType> getActionTypes(const StoragePtr & table) const;

    /// Returns the storages with a non-expired lock of any type. The lock of a lazily loaded table or an `Alias`
    /// is held under the storage behind it.
    [[nodiscard]] VectorWithMemoryTracking<StoragePtr> getStoragesWithLocks() const;

    /// Removes all locks of non-existing tables
    void cleanExpired();

private:
    using StorageRawPtr = const IStorage *;
    using Locks = std::unordered_map<size_t, ActionLock>;

    struct StorageEntry
    {
        std::weak_ptr<IStorage> storage;
        Locks locks;
    };
    using StorageLocks = std::unordered_map<StorageRawPtr, StorageEntry>;

    mutable std::mutex mutex;
    StorageLocks storage_locks;
};

}
