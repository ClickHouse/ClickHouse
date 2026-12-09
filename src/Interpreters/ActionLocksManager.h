#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ActionLock.h>
#include <base/types.h>

#include <functional>
#include <mutex>
#include <optional>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>


namespace DB
{

/// Holds ActionLocks for tables
/// Does not store pointers to tables
class ActionLocksManager : WithContext
{
public:
    explicit ActionLocksManager(ContextPtr context);

    using OwnerReleaseCheck = std::function<bool(const StorageID & owner_id)>;

    /// Add new lock for a table if it has not been already added.
    /// A lock requested through an `Alias` is taken on the storage the alias resolves to. Each target is checked
    /// with `may_resolve` (when set) before it is looked up, and no lock is taken when a target is not allowed:
    /// blocking the target needs the caller's access there, and the lookup may reach an external database on
    /// behalf of the user. The target is looked up with `lookup_context` (the caller's query context), so the
    /// source access checks of the target's database apply to the caller, as when the target is named directly.
    void add(const StorageID & table_id, StorageActionBlockType action_type);
    void add(
        const StoragePtr & requested_table,
        StorageActionBlockType action_type,
        const ContextPtr & lookup_context,
        const OwnerReleaseCheck & may_resolve = {});

    /// Removes a lock for a table if it exists.
    /// Also removes the locks of the same type held on the storage the lock resolved to, when it was taken
    /// through a forwarding storage (`Alias`, a materialized view with an inner table), and the locks taken
    /// through forwarding storages that resolved to the specified table.
    /// With `resolve_forwarding_target_context`, a forwarding storage that holds no lock of this type is resolved
    /// to its current target, whose locks are removed as well. This reaches the target's database, so it is
    /// meant for a `SYSTEM START` of one explicitly named table, not for the loop over all tables. The target
    /// is looked up with that context (the caller's query context), so the source access checks of the
    /// target's database apply to the caller, as when the target is named directly.
    /// The locks of a storage other than the specified one are removed only if `may_release_owner` (when set)
    /// allows it for that storage: the caller checks its access there. When a forwarding storage is resolved,
    /// each target it names is checked before it is looked up, and the resolution stops at the first target
    /// that is not allowed: the lookup may reach an external database on behalf of the user.
    void remove(const StorageID & table_id, StorageActionBlockType action_type);
    void remove(
        const StoragePtr & requested_table,
        StorageActionBlockType action_type,
        const ContextPtr & resolve_forwarding_target_context = nullptr,
        const OwnerReleaseCheck & may_release_owner = {});

    /// Checks whether there is a lock for specified table and action_type.
    /// Also counts a lock taken through a forwarding storage (`Alias`, a materialized view with an inner table)
    /// that resolved to the specified table.
    bool has(const StorageID & table_id, StorageActionBlockType action_type) const;
    bool has(const StoragePtr & table, StorageActionBlockType action_type) const;

    /// Checks whether there is a lock for specified table and any action_type
    bool hasAny(const StorageID & table_id) const;
    bool hasAny(const StoragePtr & table) const;

    /// Removes all locks of non-existing tables
    void cleanExpired();

private:
    using StorageRawPtr = const IStorage *;

    struct LockEntry
    {
        ActionLock lock;
        /// The storage that owns the blocker behind `lock`: differs from the storage the lock is kept for
        /// when it was taken through a forwarding storage. Only compared, never dereferenced.
        StorageRawPtr owner = nullptr;
        /// The same storage, recorded when the lock was taken, to notify it on removal without
        /// resolving the forwarding storage again (its target may be remote and unavailable).
        std::weak_ptr<IStorage> owner_storage;
        /// The storage the caller was authorized on when the lock was taken: the requested storage itself, or
        /// the storage a chain of aliases resolved to. It differs from `owner` for a materialized view, whose
        /// inner table is blocked with the grant on the view, so the grant on the view releases it as well.
        /// Only compared, never dereferenced.
        StorageRawPtr source = nullptr;
        std::weak_ptr<IStorage> source_storage;
    };

    /// The locks of one storage by action type. Each lock keeps its own owner: the target of a forwarding
    /// storage can change between two `SYSTEM STOP`s, while the earlier lock still blocks the earlier target.
    using Locks = std::unordered_map<size_t, LockEntry>;
    using StorageLocks = std::unordered_map<StorageRawPtr, Locks>;
    /// For every owner, the storages other than the owner itself that keep locks owned by it, with the number
    /// of such locks. An entry with a zero count (left by an `add` that threw) is allowed and means nothing.
    using OwnedStorages = std::unordered_map<StorageRawPtr, std::unordered_map<StorageRawPtr, size_t>>;

    bool hasImpl(StorageRawPtr table, std::optional<StorageActionBlockType> action_type) const;
    /// The owner of the lock of this type recorded for `table`: `std::nullopt` without such a lock,
    /// null when `table` owns the lock itself or the owner no longer exists.
    /// `source` is set to the recorded source of the lock, null when it no longer exists.
    std::optional<StoragePtr> tryGetRecordedOwner(StorageRawPtr table, StorageActionBlockType action_type, StoragePtr * source = nullptr) const;
    void unlinkOwner(StorageRawPtr storage, StorageRawPtr owner) noexcept;
    void eraseLock(StorageLocks::iterator it, Locks::iterator it_lock) noexcept;
    void removeOwnedLocks(StorageRawPtr owner, StorageActionBlockType action_type);
    /// Removes the locks of this type kept for other storages that were taken through `source` (the storage a
    /// chain of aliases resolved to, a materialized view whose inner table owns the lock), so the access to
    /// `source` releases them, as it was enough to take them. Appends the owners to notify to `owners_to_notify`.
    void removeSourcedLocks(StorageRawPtr source, StorageActionBlockType action_type, std::vector<StoragePtr> & owners_to_notify);

    mutable std::mutex mutex;
    StorageLocks storage_locks;
    OwnedStorages owned_storages;
};

}
