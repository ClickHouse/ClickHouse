#pragma once

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsMetadataStorage.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <boost/noncopyable.hpp>
#include <boost/multi_index_container.hpp>
#include <boost/multi_index/hashed_index.hpp>
#include <boost/multi_index/composite_key.hpp>
#include <boost/multi_index/mem_fun.hpp>

namespace DB
{
class ASTCreateNamedCollectionQuery;
class ASTDropNamedCollectionQuery;
class ASTAlterNamedCollectionQuery;

struct NamedCollectionDatabaseDependency
{
    String collection_name;
    String database_name;
};

struct NamedCollectionDependency
{
    String collection_name;
    StorageID table_id;

    NamedCollectionDependency(const String & collection_name_, const StorageID & table_id_)
        : collection_name(collection_name_), table_id(table_id_) {}

    [[nodiscard]] const String & getCollectionName() const { return collection_name; }
    [[nodiscard]] const String & getDatabaseName() const { return table_id.database_name; }
    [[nodiscard]] const String & getTableName() const { return table_id.table_name; }
    [[nodiscard]] UUID getUUID() const { return table_id.uuid; }
};

struct Collection {};
struct TableUUID {};
struct TableName {};

using NamedCollectionDependencies = boost::multi_index_container<
    NamedCollectionDependency,
    boost::multi_index::indexed_by<
        boost::multi_index::hashed_non_unique<
            boost::multi_index::tag<Collection>,
            boost::multi_index::const_mem_fun<NamedCollectionDependency, const String &, &NamedCollectionDependency::getCollectionName>
        >,
        boost::multi_index::hashed_non_unique<
            boost::multi_index::tag<TableUUID>,
            boost::multi_index::const_mem_fun<NamedCollectionDependency, UUID, &NamedCollectionDependency::getUUID>,
            std::hash<UUID>
        >,
        /// For non-Atomic databases where tables don't have UUIDs
        boost::multi_index::hashed_non_unique<
            boost::multi_index::tag<TableName>,
            boost::multi_index::composite_key<
                NamedCollectionDependency,
                boost::multi_index::const_mem_fun<NamedCollectionDependency, const String &, &NamedCollectionDependency::getDatabaseName>,
                boost::multi_index::const_mem_fun<NamedCollectionDependency, const String &, &NamedCollectionDependency::getTableName>
            >
        >
    >
>;

class NamedCollectionFactory : boost::noncopyable
{
public:
    static NamedCollectionFactory & instance();

    ~NamedCollectionFactory();

    /// Every read of a collection checks `NAMED COLLECTION ON <name>` in `context` before the lookup, so a missing
    /// grant is reported before whether the collection exists. An object authorized when it was created (a table
    /// loaded in the background, a disk of the server configuration) is loaded with the global context.
    NamedCollectionPtr get(const std::string & collection_name, const ContextPtr & context);
    NamedCollectionPtr tryGet(const std::string & collection_name, const ContextPtr & context);

    /// Whether a snapshot obtained from `get` is still the loaded version. Does not load any collection.
    bool isCurrent(const NamedCollection & collection) const;

    /// The check of `get` and `tryGet`, for an object which uses a collection without reading it now (a reused disk).
    /// An empty name is refused.
    static void checkAccess(const std::string & collection_name, const ContextPtr & context);

    /// The collections that `context` may see with `SHOW NAMED COLLECTIONS`.
    NamedCollectionsMap getAllVisible(const ContextPtr & context);

    /// Where a collection is defined. Reads no value of the collection.
    std::optional<NamedCollection::SourceId> tryGetSourceId(const std::string & collection_name);

    void reloadFromConfig(const Poco::Util::AbstractConfiguration & config);

    void reloadFromSQL();

    void createFromSQL(const ASTCreateNamedCollectionQuery & query);

    void removeFromSQL(const ASTDropNamedCollectionQuery & query, bool check_dependencies);

    void updateFromSQL(const ASTAlterNamedCollectionQuery & query);

    bool usesReplicatedStorage();

    /// Properties of the metadata storage needed by BACKUP and RESTORE
    /// (see Common/NamedCollections/NamedCollectionsBackup.cpp).
    struct MetadataStorageProperties
    {
        bool is_encrypted = false;
        bool is_replicated = false;
        /// Only set when `is_replicated` is true: identifies the shared storage for backup coordination.
        std::string replication_id;
    };
    /// Never loads the key of an encrypted storage: BACKUP and RESTORE ask for these properties
    /// before knowing whether they carry any collection, and a backup or restore carrying none
    /// must not depend on the key being loadable.
    MetadataStorageProperties getMetadataStorageProperties();

#if CLICKHOUSE_CLOUD && USE_SSL
    /// Describes the key of the metadata storage, which must be encrypted (see
    /// `MetadataStorageProperties::is_encrypted`), see
    /// NamedCollectionsMetadataStorage::getEncryptionKeyInfo. Loads the key if it is not loaded
    /// yet, so this must be asked only when the key is needed anyway.
    NamedCollectionsEncryptionKeyInfo getEncryptionKeyInfo();
#endif

    /// Stored bytes of the SQL-created collections, exactly as the metadata storage holds them,
    /// keyed by the collection name. Never decrypts anything.
    std::map<std::string, std::string> getRawEntriesForBackup();

    /// Appends a message authentication code to stored bytes exported into a backup, see
    /// NamedCollectionsMetadataStorage::authenticateStoredForBackup.
    std::string authenticateStoredEntryForBackup(const std::string & stored);

    /// Turns the bytes of a backup entry back into the `CREATE NAMED COLLECTION` statement, see
    /// NamedCollectionsMetadataStorage::decryptStoredFromBackup.
    std::string decryptStoredEntryFromBackup(const std::string & data);

    void loadIfNot();

    void shutdown();

    void addDependency(const String & collection_name, const StorageID & table_id);
    void removeDependencies(const StorageID & table_id);
    void renameDependencies(const StorageID & from_table_id, const StorageID & to_table_id);
    std::vector<StorageID> getDependents(const String & collection_name) const;

    /// Register before validating the definition. If creation fails, the weak reference expires automatically.
    /// On `DROP` or `DETACH`, unregister at shutdown even if a query still holds the database.
    std::shared_ptr<const NamedCollectionDatabaseDependency>
    addDatabaseDependency(const String & collection_name, const String & database_name);
    void removeDatabaseDependency(const std::shared_ptr<const NamedCollectionDatabaseDependency> & dependency);

protected:
    /// Not checked: only for the checked accessors above and for tests.
    bool exists(const std::string & collection_name) const;
    NamedCollectionPtr get(const std::string & collection_name) const;
    NamedCollectionPtr tryGet(const std::string & collection_name) const;
    NamedCollectionsMap getAll() const;

    mutable NamedCollectionsMap loaded_named_collections;
    mutable std::mutex mutex;
    NamedCollectionDependencies dependencies;
    VectorWithMemoryTracking<std::weak_ptr<const NamedCollectionDatabaseDependency>> database_dependencies;

    const LoggerPtr log = getLogger("NamedCollectionFactory");

    bool loaded = false;
    std::atomic<bool> shutdown_called = false;
    std::unique_ptr<NamedCollectionsMetadataStorage> metadata_storage;
    BackgroundSchedulePoolTaskHolder update_task;

    bool loadIfNot(std::lock_guard<std::mutex> & lock);

    bool exists(
        const std::string & collection_name,
        std::lock_guard<std::mutex> & lock) const;

    /// A collection missing from `loaded_named_collections` may still be in the metadata storage:
    /// created through another server sharing the storage and not picked up by the background
    /// update yet, or an entry which cannot be decrypted (see `NamedCollectionsMetadataStorage::getAll`).
    enum class StoredEntry
    {
        none,
        loaded, /// Readable, and in `loaded_named_collections` now.
        unreadable,
    };

    /// Loads a collection missing from `loaded_named_collections` if the storage holds it and it is readable.
    StoredEntry loadIfInStorage(const std::string & collection_name, std::lock_guard<std::mutex> & lock);

    MutableNamedCollectionPtr getMutable(const std::string & collection_name, std::lock_guard<std::mutex> & lock) const;

    void add(const std::string & collection_name, MutableNamedCollectionPtr collection, std::lock_guard<std::mutex> & lock);

    void add(NamedCollectionsMap collections, std::lock_guard<std::mutex> & lock);

    void update(NamedCollectionsMap collections, std::lock_guard<std::mutex> & lock);

    void remove(const std::string & collection_name, std::lock_guard<std::mutex> & lock);

    bool removeIfExists(const std::string & collection_name, std::lock_guard<std::mutex> & lock);

    MutableNamedCollectionPtr tryGet(const std::string & collection_name, std::lock_guard<std::mutex> & lock) const;

    void removeById(NamedCollection::SourceId id, std::lock_guard<std::mutex> & lock);

    void loadFromConfig(
        const Poco::Util::AbstractConfiguration & config,
        std::lock_guard<std::mutex> & lock);

    void loadFromSQL(std::lock_guard<std::mutex> & lock);

    void updateFunc();
};

}
