#pragma once

#include <Backups/IBackupOrRestoreCoordination.h>
#include <Core/Types.h>


namespace DB
{
enum class UserDefinedSQLObjectType : uint8_t;
class ASTCreateQuery;
struct ZooKeeperRetriesInfo;

/// Replicas use this class to coordinate what they're reading from a backup while executing RESTORE ON CLUSTER.
/// There are two implementation of this interface: RestoreCoordinationLocal and RestoreCoordinationOnCluster.
/// RestoreCoordinationLocal is used while executing RESTORE without ON CLUSTER and performs coordination in memory.
/// RestoreCoordinationOnCluster is used while executing RESTORE with ON CLUSTER and performs coordination via ZooKeeper.
class IRestoreCoordination : public IBackupOrRestoreCoordination
{
public:
    ~IRestoreCoordination() override = default;

    virtual void startup() {}

    /// Sets the current stage and waits for other hosts to come to this stage too.
    virtual Strings setStage(const String & new_stage, const String & message, bool sync) = 0;

    /// Starts creating a shared database. Returns false if there is another host which is already creating this database.
    virtual bool acquireCreatingSharedDatabase(const String & database_name) = 0;

    /// Starts creating a table in a replicated database. Returns false if there is another host which is already creating this table.
    virtual bool acquireCreatingTableInReplicatedDatabase(const String & database_zk_path, const String & table_name) = 0;

    /// Sets that this replica is going to restore a partition in a replicated table.
    /// The function returns false if this partition is being already restored by another replica.
    virtual bool acquireInsertingDataIntoReplicatedTable(const String & table_zk_path) = 0;

    /// Sets that this replica is going to restore a ReplicatedAccessStorage.
    /// The function returns false if this access storage is being already restored by another replica.
    virtual bool acquireReplicatedAccessStorage(const String & access_storage_zk_path) = 0;

    /// Sets that this replica is going to restore replicated user-defined functions.
    /// The function returns false if user-defined function at a specified zk path are being already restored by another replica.
    virtual bool acquireReplicatedSQLObjects(const String & loader_zk_path, UserDefinedSQLObjectType object_type) = 0;

    /// Adds the directory in the backup from which this host would restore user-defined SQL objects into a replicated
    /// (Keeper) storage. The storage is shared by the hosts using it, so the one host which acquires the restore
    /// (see acquireReplicatedSQLObjects) restores the directories added by every host sharing it: the directories hold
    /// different objects when the backup was taken from hosts with storages not shared the same way, e.g. a local
    /// storage on every host.
    virtual void addReplicatedSQLObjectsDir(const String & loader_zk_path, UserDefinedSQLObjectType object_type, const String & dir_path) = 0;

    /// Returns all the directories added for the given storage by addReplicatedSQLObjectsDir.
    [[nodiscard]] virtual Strings getReplicatedSQLObjectsDirs(const String & loader_zk_path, UserDefinedSQLObjectType object_type) const = 0;

    /// Whether the initiating host of the RESTORE ON CLUSTER query requires the rights restoring user-defined types
    /// needs (`CREATE TYPE`, and `DROP TYPE` to replace existing ones) of the initiating user before dispatching the
    /// query. An internal restore must not restore the types when the initiator predates that check, because the
    /// dispatched query may be executed with full access (see `restoreUserDefinedTypes`).
    [[nodiscard]] virtual bool doesInitiatorCheckUserDefinedTypesRestoreRights() const = 0;

    /// Sets that this replica is going to restore replicated workload entities (WORKLOAD and RESOURCE).
    /// The function returns false if workload entities at a specified zk path are being already restored by another replica.
    virtual bool acquireReplicatedWorkloadEntities(const String & loader_zk_path) = 0;

    /// Sets that this replica is going to restore the named collections of a replicated (Keeper) storage.
    /// The function returns false if the collections of this storage are being already restored by another replica.
    virtual bool acquireReplicatedNamedCollections(const String & replication_id) = 0;

    /// Adds the directory in the backup from which this host would restore the named collections into
    /// a replicated (Keeper) storage. The storage is shared by the hosts using it, so the one host
    /// which acquires the restore (see acquireReplicatedNamedCollections) restores the directories
    /// added by every host sharing it: the directories hold different collections when the backup was
    /// taken from hosts with storages not shared the same way, e.g. a local storage on every host.
    virtual void addReplicatedNamedCollectionsDir(const String & replication_id, const String & dir_path) = 0;

    /// Returns all the directories added for the given storage by addReplicatedNamedCollectionsDir.
    [[nodiscard]] virtual Strings getReplicatedNamedCollectionsDirs(const String & replication_id) const = 0;

    /// Whether the initiating host of the RESTORE ON CLUSTER query requires the right restoring
    /// named collections needs (`CREATE NAMED COLLECTION`) of the initiating user before
    /// dispatching the query. An internal restore must not restore the collections when the
    /// initiator predates that check, because the dispatched query may be executed with full
    /// access (see `restoreNamedCollections`).
    [[nodiscard]] virtual bool doesInitiatorCheckNamedCollectionsRestoreRights() const = 0;

    /// Sets that this replica is going to restore the SQL-defined handlers (`CREATE HANDLER`) of a replicated (Keeper) storage.
    /// The function returns false if the handlers of this storage are being already restored by another replica.
    virtual bool acquireReplicatedSQLDefinedHandlers(const String & replication_id) = 0;

    /// Adds the directory in the backup from which this host would restore the SQL-defined handlers into a replicated
    /// (Keeper) storage. The storage is shared by the hosts using it, so the one host which acquires the restore
    /// (see `acquireReplicatedSQLDefinedHandlers`) restores the directories added by every host sharing it: the
    /// directories hold different handlers when the backup was taken from hosts with storages not shared the same
    /// way, e.g. a local storage on every host.
    virtual void addReplicatedSQLDefinedHandlersDir(const String & replication_id, const String & dir_path) = 0;

    /// Returns all the directories added for the given storage by `addReplicatedSQLDefinedHandlersDir`.
    [[nodiscard]] virtual Strings getReplicatedSQLDefinedHandlersDirs(const String & replication_id) const = 0;

    /// Whether the initiating host of the RESTORE ON CLUSTER query requires what restoring SQL-defined handlers needs
    /// (a user with full access, as `CREATE HANDLER ... ON CLUSTER` does) of the initiating user before dispatching
    /// the query. An internal restore must not restore the handlers when the initiator predates that check, because
    /// the dispatched query may be executed with full access (see `restoreSQLDefinedHandlers`).
    [[nodiscard]] virtual bool doesInitiatorCheckSQLDefinedHandlersRestoreRights() const = 0;

    /// Sets that this table is going to restore data into Keeper for all KeeperMap tables defined on root_zk_path.
    /// The function returns false if data for this specific root path is already being restored by another table.
    virtual bool acquireInsertingDataForKeeperMap(const String & root_zk_path, const String & table_unique_id) = 0;

    /// Registers an EmbeddedRocksDB table sharing rocksdb_dir with the given election_id. When a writable
    /// table shares the directory with read_only siblings, only the writable table replays the shared RocksDB.
    virtual void addRocksDBTable(const String & rocksdb_dir, const String & election_id) = 0;

    /// Returns the election_id of the elected owner for rocksdb_dir. The caller replays the shared data only
    /// when it is the owner, or when the owner is not a writable table (an all-read_only group has no common
    /// live view, so each table restores its own). Must be called only after all tables sharing the directory
    /// have registered via addRocksDBTable().
    [[nodiscard]] virtual String getRocksDBDataOwnerElectionId(const String & rocksdb_dir) const = 0;

    /// Generates a new UUID for a table. The same UUID must be used for a replicated table on each replica,
    /// (because otherwise the macro "{uuid}" in the ZooKeeper path will not work correctly).
    virtual void generateUUIDForTable(ASTCreateQuery & create_query) = 0;

    [[nodiscard]] virtual ZooKeeperRetriesInfo getOnClusterInitializationKeeperRetriesInfo() const = 0;
};

}
