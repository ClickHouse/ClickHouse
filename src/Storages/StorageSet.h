#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class Set;
using SetPtr = std::shared_ptr<Set>;

class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;

class ReadBuffer;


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

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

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

    /// Held by the changes of a `Join` (mutations, `TRUNCATE`, `OPTIMIZE`), and by `BACKUP` and `RESTORE`. A mutation
    /// replaces the data files and the data in memory with what it read before it, so the rows a restore adds meanwhile
    /// would be lost, and a backup listing the files meanwhile could miss them.
    mutable std::mutex mutate_mutex;

    /// Restore from backup.
    void restore();

private:
    /// The `<number>.bin` files under `path`, in the order they were written.
    std::vector<std::pair<UInt64, String>> listDataFiles() const;
    void restoreFromFile(const String & file_path);
    void restoreFromBuffer(ReadBuffer & in, const String & source);
    void restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup);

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

    void insertBlock(const Block & block, ContextPtr) override;
    void finishInsert() override;
    size_t getSize(ContextPtr) const override;
};

/// The `StorageSet` behind a chain of `StorageAlias` wrappers, shared because the caller holds only the wrapper, or nullptr.
/// With a `context`, each alias needs `SHOW_TABLES` on its target before it is resolved, and if the chain ends in a set,
/// what `checkNoRowPolicy` requires of the target, which the caller still checks.
std::shared_ptr<StorageSet> getSetStorageFromTable(const StoragePtr & storage, const ContextPtr & context = nullptr);

}
