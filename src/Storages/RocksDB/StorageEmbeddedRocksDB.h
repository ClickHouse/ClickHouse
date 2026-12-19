#pragma once

#include <memory>
#include <Interpreters/IKeyValueEntity.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/RocksDB/EmbeddedRocksDBBulkSink.h>
#include <Storages/RocksDB/EmbeddedRocksDBSink.h>
#include <Storages/RocksDB/RocksDBSettings.h>
#include <rocksdb/status.h>
#include <Common/MultiVersion.h>
#include <Common/PODArray_fwd.h>
#include <Common/SharedMutex.h>


namespace rocksdb
{
class DB;
class Statistics;
}


namespace DB
{

class Context;
class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;

/// Wrapper for rocksdb storage.
/// Operates with rocksdb data structures via rocksdb API (holds pointer to rocksdb::DB inside for that).
/// Storage supports single or multi-column primary keys. For multi-column keys, all columns are serialized
/// sequentially in the order they appear in the PRIMARY KEY definition (e.g., PRIMARY KEY(a, b, c) -> serialize a, then b, then c).
/// Values are serialized into raw strings to store in rocksdb.
class StorageEmbeddedRocksDB final : public StorageWithCommonVirtualColumns, public IKeyValueEntity, WithContext
{
    friend class EmbeddedRocksDBSink;
    friend class EmbeddedRocksDBBulkSink;
    friend class ReadFromEmbeddedRocksDB;
    friend class EmbeddedRocksDBBackup;

    static VirtualColumnsDescription createVirtuals();

public:
    StorageEmbeddedRocksDB(
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata,
        LoadingStrictnessLevel mode,
        ContextPtr context_,
        std::unique_ptr<RocksDBSettings> settings_,
        Names primary_keys_,
        Int32 ttl_ = 0,
        String rocksdb_dir_ = "",
        bool read_only_ = false);

    ~StorageEmbeddedRocksDB() override;

    std::string getName() const override { return "EmbeddedRocksDB"; }

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr
    write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool async_insert) override;
    void truncate(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, TableExclusiveLockHolder &) override;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    void mutate(const MutationCommands &, ContextPtr) override;
    void drop() override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;
    void alter(const AlterCommands & params, ContextPtr query_context, AlterLockHolder &, DDLGuardPtr &) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    bool storesDataOnDisk() const override { return true; }
    bool supportsParallelInsert() const override { return true; }
    bool isInsertOrderSensitive() const override { return true; }
    Strings getDataPaths() const override { return {rocksdb_dir}; }

    std::shared_ptr<rocksdb::Statistics> getRocksDBStatistics() const;
    std::vector<rocksdb::Status> multiGet(const std::vector<rocksdb::Slice> & slices_keys, std::vector<String> & values) const;
    Names getPrimaryKey() const override { return primary_keys; }

    Chunk getByKeys(const ColumnsWithTypeAndName & keys, const Names &, PaddedPODArray<UInt8> & null_map, IColumn::Offsets & /* out_offsets */) const override;

    Block getSampleBlock(const Names &) const override;

    /// Return chunk with data for given serialized keys.
    /// If in_out_null_map is passed, it should mark rows to skip on input (0 = skip, 1 = process).
    /// On output, it will be updated with 1/0 depending on key was/wasn't found. Result chunk may contain default values.
    /// If in_out_null_map is not passed, not found rows are excluded from result chunk.
    Block getBySerializedKeys(const std::vector<std::string> & keys, PaddedPODArray<UInt8> * in_out_null_map, const Block & sample_block) const;

    bool supportsDelete() const override { return true; }

    /// To turn on the optimization optimize_trivial_approximate_count_query=1 should be set for a query.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;

    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;

    const std::vector<size_t> & getPrimaryKeyPos() const { return primary_key_pos; }

    const std::vector<size_t> & getValueColumnPos() const { return value_column_pos; }

    const DataTypes & getPrimaryKeyTypes() const { return primary_key_types; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr /* context */) const override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void backupWithoutData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void finalizeRestoreFromBackup() override;

    /// A snapshot: `ALTER ... MODIFY SETTING` installs a new version (`setSettings`) and frees the old one once no snapshot
    /// holds it, so hold it while reading.
    MultiVersion<RocksDBSettings>::Version getSettings() const { return storage_settings.get(); }

    void setSettings(std::unique_ptr<RocksDBSettings> && settings_) { storage_settings.set(std::move(settings_)); }

private:
    SinkToStoragePtr getSink(ContextPtr context, const StorageMetadataPtr & metadata_snapshot);

    /// Identifier used to elect a single owner among tables sharing one rocksdb_dir for backup/restore.
    String backupElectionId() const;

    /// Canonical description of the on-disk byte layout (physical columns in order + primary-key order).
    /// Restore rejects a backup whose fingerprint differs, so raw bytes are never replayed into a table
    /// whose schema would decode them incorrectly.
    String backupSchemaFingerprint() const;

    /// Runs (only on the elected owner) the read_only / non-empty checks and then replays the shared data.
    void restoreDataOwner(const BackupPtr & backup, const String & data_path_in_backup, bool allow_non_empty_tables);
    void restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup);

    LoggerPtr log;

    MultiVersion<RocksDBSettings> storage_settings;
    const Names primary_keys;
    std::vector<size_t> primary_key_pos;
    DataTypes primary_key_types;
    std::vector<size_t> value_column_pos;

    /// Shared, not unique: a full scan iterates outside rocksdb_ptr_mx, and RocksDB requires every
    /// iterator to be released before its database is closed, so the reading source keeps the handle
    /// it took the iterator from alive even if the table replaces rocksdb_ptr meanwhile.
    using RocksDBPtr = std::shared_ptr<rocksdb::DB>;
    RocksDBPtr rocksdb_ptr TSA_GUARDED_BY(rocksdb_ptr_mx);

    mutable SharedMutex rocksdb_ptr_mx;
    /// Set when a rename left the table without a usable handle: the data is on disk
    /// but this object cannot serve it. Reads must refuse rather than report zero rows.
    bool handle_unusable TSA_GUARDED_BY(rocksdb_ptr_mx) = false;
    /// True when the directory was derived from the table's location instead of being given
    /// explicitly in the engine arguments. Only such a directory may be moved on rename.
    const bool implicit_path;
    String rocksdb_dir;
    Int32 ttl;
    bool read_only;

    void initDB() TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// initDB() plus a fault-injection point that only rename() can trip.
    void initDBForRename() TSA_NO_THREAD_SAFETY_ANALYSIS;
    void throwIfHandleUnusable() const TSA_REQUIRES_SHARED(rocksdb_ptr_mx);
};
}
