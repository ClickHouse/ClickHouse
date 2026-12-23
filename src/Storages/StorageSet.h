#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

#include <functional>
#include <mutex>
#include <unordered_set>


namespace DB
{

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class Set;
using SetPtr = std::shared_ptr<Set>;


/** Common part of StorageSet and StorageJoin.
  */
class StorageSetOrJoinBase : public StorageWithCommonVirtualColumns
{
    friend class SetOrJoinSink;

public:
    static VirtualColumnsDescription createVirtuals();

    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool async_insert) override;

    bool storesDataOnDisk() const override { return true; }
    /// With `persistent = 0` the table keeps its data only in memory, like `Memory`.
    bool hasUnreplicatedTableDataOnDisk() const override { return persistent; }
    Strings getDataPaths() const override { return {path}; }
    Disks getDataDisks() const override { return {disk}; }

    /// Throw if the query behind `context` cannot update the live state, for example because it is
    /// reading from this table. Checked before the staged backup of an `INSERT` is published.
    virtual void checkInsertIsPossible(ContextPtr /*context*/) const {}

protected:
    StorageSetOrJoinBase(
        DiskPtr disk_,
        const String & relative_path_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        bool persistent_);

    DiskPtr disk;
    String path;
    bool persistent;

    std::atomic<UInt64> increment = 0;    /// For the backup file names.

    /// Serializes the operations that publish or roll back committed backups: an `INSERT`
    /// publishing its staged backup, the rollback of a failed `INSERT`, and (for `Join`)
    /// mutations and truncation. Without it, the rollback of one failed insert could swap
    /// the live state while another insert is still replaying its own committed backup,
    /// so that insert would apply the same rows twice.
    mutable std::mutex mutate_mutex;

    /// Promoted backups of failed `INSERT`s that could neither be removed nor moved out of the
    /// table directory. They must not be replayed, so `forEachBackupBlock` skips them. Guarded by
    /// `mutate_mutex`.
    std::unordered_set<String> discarded_backups;

    /// Called under `mutate_mutex`, in the same critical section that promoted the backup of an
    /// `INSERT` which then failed: removes the backup, or quarantines it if it cannot be removed,
    /// so that no later publish, rollback, or restart replays its rows.
    void discardPromotedBackup(const String & file_name) noexcept;

    /// Called under `mutate_mutex` when the promoted backup of a failed `INSERT` could not be
    /// removed. Moves it back to `tmp/`, which is never replayed (also not on restart), and if
    /// that fails as well, excludes it from replays for the lifetime of the table object.
    void quarantineDiscardedBackup(const String & file_name) noexcept;

    /// Restore from backup.
    void restore();

    /// The table was attached while its disk was read-only and kept no metadata across the restart
    /// (a `borrow_from_cache` disk whose cache is not registered yet), so the table directory could
    /// not be recreated then. The table is attached empty, and the directory is recreated by
    /// `createTableDirectoryIfNeeded` before the first write. Guarded by `table_directory_mutex`.
    bool table_directory_is_missing = false;
    mutable std::mutex table_directory_mutex;

    /// Recreate the table directory if it is missing (see `table_directory_is_missing`). Throws if
    /// the disk is still read-only, so writes are rejected until it becomes writable.
    void createTableDirectoryIfNeeded();

    /// Called after the table directory was (re)created by the caller, for example by `TRUNCATE`.
    void markTableDirectoryCreated();

    /// Read every committed backup in insertion order, optionally skipping one file by name. The
    /// caller owns the destination state, so it can keep an update private until it has been
    /// built successfully.
    void forEachBackupBlock(const std::function<void(const Block &)> & callback, const String & exclude_file_name = {}) const;

    /// Read the blocks of a single backup file in insertion order.
    void forEachBlockInBackupFile(const String & file_path, const std::function<void(const Block &)> & callback) const;

    /// Apply the just-promoted backup file of an `INSERT` to the live state, with the strong
    /// exception guarantee: on failure the live state has been restored to what it was before.
    /// Called under `mutate_mutex`; on failure the caller discards the backup file
    /// (`discardPromotedBackup`) before leaving the critical section, so a failed `INSERT` never
    /// publishes any rows.
    virtual void publishBackup(const String & backup_file_path, ContextPtr context) = 0;

    void restoreFromFile(const String & file_path, ContextPtr context = nullptr);

private:
    /// Insert the block into the state.
    virtual void insertBlock(const Block & block, ContextPtr context) = 0;
    /// Call after all blocks were inserted.
    virtual void finishInsert() = 0;
    virtual size_t getSize(ContextPtr context) const = 0;
};


/** Lets you save the set for later use on the right side of the IN statement.
  * When inserted into a table, the data will be inserted into the set,
  *  and also written to a file-backup, for recovery after a restart.
  * Reading from the table is not possible directly - it is possible to specify only the right part of the IN statement.
  */
class StorageSet final : public StorageSetOrJoinBase
{
public:
    StorageSet(
        DiskPtr disk_,
        const String & relative_path_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        bool persistent_);

    String getName() const override { return "Set"; }

    /// Access the insides.
    SetPtr getSet() const;

    /// `IN` consumes the prebuilt set as a whole, so require `SELECT` on every column before checking
    /// its row policy. The engine has no read path that could apply a non-trivial policy.
    void checkNoRowPolicy(const ContextPtr & context) const;

    void truncate(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, TableExclusiveLockHolder &) override;

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;

    /// `read` is not supported, but the number of rows is known exactly, so a bare `count` can still
    /// be answered from `totalRows` instead of failing. `StorageJoin` does the same.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

private:
    /// Allows to concurrently truncate the set and work (read/fill) the existing set.
    mutable std::mutex mutex;
    SetPtr set TSA_GUARDED_BY(mutex);

    /// Set when a persistent `INSERT` failed while it was updating `set` and the state could not be rebuilt
    /// from the committed backups either. `set` then has rows of the failed `INSERT`, so it is not handed
    /// out until the next `INSERT` rebuilds it.
    bool live_state_lost TSA_GUARDED_BY(mutex) = false;

    /// Builds a new state from the committed backups, skipping one file by name. Called under `mutate_mutex`.
    SetPtr buildFromBackups(const String & exclude_file_name, ContextPtr context) const;

    void insertBlock(const Block & block, ContextPtr) override;
    void finishInsert() override;
    size_t getSize(ContextPtr) const override;
    void publishBackup(const String & backup_file_path, ContextPtr context) override;
};

/// The `StorageSet` behind a chain of `StorageAlias` wrappers, shared because the caller holds only the wrapper, or nullptr.
/// With a `context`, each alias needs `SHOW_TABLES` on its target before it is resolved, and if the chain ends in a set,
/// what `checkNoRowPolicy` requires of the target, which the caller still checks.
std::shared_ptr<StorageSet> getSetStorageFromTable(const StoragePtr & storage, const ContextPtr & context = nullptr);

}
