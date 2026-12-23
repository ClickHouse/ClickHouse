#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/KeeperPathOwner.h>

#include <QueryPipeline/Pipe.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/PODArray_fwd.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <Backups/IBackup.h>
#include <Backups/WithRetries.h>

#include <span>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_STATE;
}

// KV store using (Zoo|CH)Keeper
class StorageKeeperMap final : public StorageWithCommonVirtualColumns, public IKeyValueEntity, WithContext
{
    friend class ReadFromKeeperMap;
public:
    StorageKeeperMap(
        ContextPtr context_,
        const StorageID & table_id,
        const StorageInMemoryMetadata & metadata,
        bool attach,
        bool fresh_definition,
        std::string_view primary_key_,
        const std::string & root_path_,
        UInt64 keys_limit_,
        bool override_metadata,
        const KeeperPathClaim & keeper_path_claim = {});

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context_,
        QueryProcessingStage::Enum /*processed_stage*/,
        size_t max_block_size,
        size_t num_streams) override;

    static VirtualColumnsDescription createVirtuals();

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;
    void drop() override;

    std::string getName() const override { return "KeeperMap"; }
    Names getPrimaryKey() const override { return {primary_key}; }

    Chunk getByKeys(const ColumnsWithTypeAndName & keys, const Names &, PaddedPODArray<UInt8> & null_map, IColumn::Offsets & /* out_offsets */) const override;
    Chunk getBySerializedKeys(
        std::span<const std::string> keys, PaddedPODArray<UInt8> * null_map, bool with_version, const ContextPtr & local_context) const;

    Block getSampleBlock(const Names &) const override;

    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    /// The node that the table registers itself with in Keeper has the name of the table, and the name tells who uses
    /// the path of the table. These two are for a rename of the table, see `NamesOfRenamedTablesInKeeper`.
    ///
    /// Before the rename: removes the name from the node. Throws if the node cannot be written.
    void withdrawNameInKeeper() const;
    /// After the rename, or instead of it if the table is not renamed (`is_renamed` is false): writes the name
    /// that the table has. Does not throw: a write that has failed is repeated when the table is used.
    void updateNameInKeeper(bool is_renamed) const;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    void mutate(const MutationCommands & commands, ContextPtr context) override;

    bool supportsDelete() const override { return true; }

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    zkutil::ZooKeeperPtr getClient() const;
    const std::string & dataPath() const;
    std::string fullPathForKey(std::string_view key) const;

    UInt64 keysLimit() const;

    template <bool throw_on_error>
    void checkTable(const ContextPtr & local_context) const
    {
        auto current_table_status = getTableStatus(local_context);
        if (table_status == TableStatus::UNKNOWN)
        {
            static constexpr auto error_msg = "Failed to activate table because of connection issues. It will be activated "
                                                          "once a connection is established and metadata is verified";
            if constexpr (throw_on_error)
                throw Exception(ErrorCodes::INVALID_STATE, error_msg);
            else
            {
                LOG_ERROR(log, error_msg);
                return;
            }
        }

        if (current_table_status != TableStatus::VALID)
        {
            static constexpr auto error_msg
                = "Failed to activate table because of invalid metadata in ZooKeeper. Please DROP/DETACH table";
            if constexpr (throw_on_error)
                throw Exception(ErrorCodes::INVALID_STATE, error_msg);
            else
            {
                LOG_ERROR(log, error_msg);
                return;
            }
        }
    }

    static void dropTableFromZooKeeper(zkutil::ZooKeeperPtr zookeeper, const String & path_prefix_, String zk_root_path_, const String & uuid, LoggerPtr logger);

    /// Path of the table in Keeper: `path_prefix` without trailing slashes, followed by `zk_root_path` (starts with '/').
    static String getRootPathWithPrefix(const String & path_prefix, const String & zk_root_path);

private:
    bool dropTableData(zkutil::ZooKeeperPtr zookeeper, const zkutil::EphemeralNodeHolder::Ptr & metadata_drop_lock);

    static bool dropTableData(
        zkutil::ZooKeeperPtr zookeeper,
        const zkutil::EphemeralNodeHolder::Ptr & metadata_drop_lock,
        const String & zk_data_path_,
        const String & zk_metadata_path_,
        const String & zk_dropped_path_,
        const String & zk_dropped_lock_version_path_,
        const String & zk_root_path_,
        LoggerPtr logger);

    enum class TableStatus : uint8_t
    {
        UNKNOWN,
        INVALID_METADATA,
        INVALID_KEEPER_STRUCTURE,
        VALID
    };

    TableStatus getTableStatus(const ContextPtr & context) const;

    bool isMetadataStringCompatible(
        const std::string & zk_metadata_string,
        const std::string & local_metadata_string,
        bool throw_on_error) const;

    void restoreDataImpl(
        const BackupPtr & backup,
        const String & data_path_in_backup,
        std::shared_ptr<WithRetries> with_retries,
        bool allow_non_empty_tables);

    std::string zk_root_path;
    std::string primary_key;

    std::string zk_data_path;
    std::string zk_metadata_path;
    std::string zk_tables_path;

    std::string table_unique_id;
    std::string zk_table_path;

    std::string zk_dropped_path;
    std::string zk_dropped_lock_path;
    /// used for safe concurrent access to ephemeral dropped lock node
    std::string zk_dropped_lock_version_path;

    std::string zookeeper_name;

    std::string metadata_string;

    uint64_t keys_limit{0};

    mutable std::mutex zookeeper_mutex;
    mutable zkutil::ZooKeeperPtr zookeeper_client{nullptr};

    mutable std::mutex init_mutex;

    /// The name of the table in its node in Keeper is written under this mutex, so that the last write has the last name.
    mutable std::mutex name_in_keeper_mutex;
    /// The last write of the name has failed. It is repeated when the table is used.
    mutable std::atomic<bool> name_in_keeper_is_outdated{false};
    /// The name that the table is going to be renamed to, for a table that is being created with a temporary name
    /// (see `KeeperPathClaim`). It is the name of the table in Keeper until the table is renamed.
    mutable String published_table_name TSA_GUARDED_BY(name_in_keeper_mutex);
    /// The table is being renamed: its node in Keeper is written without the name, see `withdrawNameInKeeper`.
    mutable bool name_in_keeper_is_withdrawn TSA_GUARDED_BY(name_in_keeper_mutex) = false;

    /// Writes the name that the users know the table by to the node of the table in Keeper, if the node has another one.
    /// It is also called when the table is checked in Keeper for the first time, and when the table is used
    /// after a write that has failed. Does not throw.
    void writeNameToKeeper() const TSA_REQUIRES(name_in_keeper_mutex);
    void writeNameToKeeperOrThrow() const TSA_REQUIRES(name_in_keeper_mutex);

    mutable TableStatus table_status{TableStatus::UNKNOWN};

    LoggerPtr log;
};

}
