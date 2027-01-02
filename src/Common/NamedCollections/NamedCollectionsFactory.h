#pragma once

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsMetadataStorage.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <boost/noncopyable.hpp>
#include <boost/multi_index_container.hpp>
#include <boost/multi_index/hashed_index.hpp>
#include <boost/multi_index/composite_key.hpp>
#include <boost/multi_index/mem_fun.hpp>

#include <set>
#include <tuple>

namespace DB
{
class ASTCreateNamedCollectionQuery;
class ASTDropNamedCollectionQuery;
class ASTAlterNamedCollectionQuery;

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

    /// The check of `get` and `tryGet`, for an object which uses a collection without reading it now (a reused disk).
    /// An empty name is refused.
    static void checkAccess(const std::string & collection_name, const ContextPtr & context);

    /// Like `exists`, but also finds a collection which is only in the metadata storage: created through
    /// another server sharing the storage and not picked up by the background update yet (it is loaded
    /// then), or an entry which cannot be decrypted. This is the existence `DROP NAMED COLLECTION` acts on.
    bool existsInStorage(const std::string & collection_name);

    /// The collections that `context` may see with `SHOW NAMED COLLECTIONS`.
    NamedCollectionsMap getAllVisible(const ContextPtr & context);

    /// Where a collection is defined. Reads no value of the collection.
    std::optional<NamedCollection::SourceId> tryGetSourceId(const std::string & collection_name);

    void reloadFromConfig(const Poco::Util::AbstractConfiguration & config);

    void reloadFromSQL();

    void createFromSQL(const ASTCreateNamedCollectionQuery & query);

    void removeFromSQL(const ASTDropNamedCollectionQuery & query);
    /// Removes the collection only when no active or detached dependency was registered while the
    /// factory mutex was held. This serializes the final drop check with named-collection lookup
    /// and dependency registration during CREATE and ATTACH.
    bool removeFromSQLIfNoDependencies(const ASTDropNamedCollectionQuery & query);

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

#if CLICKHOUSE_CLOUD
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
    NamedCollectionPtr getAndAddDependency(const String & collection_name, bool throw_unknown_collection, const StorageID & table_id);
    /// For a `StorageID` without a UUID (a table of an `Ordinary` database, or a database engine) it does
    /// not allocate, so the cleanup of a failed `CREATE DATABASE` can call it during stack unwinding.
    void removeDependencies(const StorageID & table_id);
    /// Removes one exact entry: the collection and the whole `StorageID` (database, table, UUID) must
    /// match. The stale-entry cleanup of `DROP NAMED COLLECTION` uses it because the proof of staleness
    /// it holds - the `DDLGuard` of the recorded table name - covers only that exact entry: erasing
    /// everything under the entry's UUID could remove the live dependency of an in-flight
    /// `CREATE TABLE ... UUID` that reuses the UUID under a different table name.
    void removeDependency(const String & collection_name, const StorageID & table_id);
    /// Removes the entries of every collection recorded for exactly this `StorageID` (database, table and
    /// UUID). A `CREATE TABLE` or `ATTACH TABLE` that fails before the table is committed to the catalog
    /// uses it to drop the entries it registered while the engine arguments were resolved: the query holds
    /// the `DDLGuard` of the table name, so every entry under the exact name and UUID is its own. Entries
    /// recorded under the same UUID with another name (a concurrent `CREATE TABLE ... UUID` reusing it) are
    /// left alone. Does not allocate, so it can be called during stack unwinding.
    void removeDependenciesOfFailedCreate(const StorageID & table_id);
    /// Like `removeDependenciesOfFailedCreate`, but records the removed entries as dependencies of a
    /// detached table (see `markDependenciesDetached`). `UNDROP TABLE` uses it: it moves the metadata of the
    /// dropped table back into the database before attaching it, and a failed attach leaves that metadata
    /// behind, so the next server start attaches it and needs the collections.
    void markDependenciesOfFailedCreateDetached(const StorageID & table_id);
    /// A change of the names (and UUIDs) the active entries of a table are recorded under, allocated in
    /// advance. The change follows a `RENAME TABLE`, which publishes the new name and can throw after that
    /// (e.g. while the dependency graph of the catalog is restored): if the entries of a table without a
    /// UUID stayed under the old name on that path, the stale-entry cleanup of `DROP NAMED COLLECTION`
    /// would prune them as the leftovers of a failed create and drop a collection the renamed table still
    /// uses. So every new entry is allocated before the rename, and the commit after it only moves them in.
    class PreparedDependencyReplacement
    {
        friend class NamedCollectionFactory;
        /// The current value of an entry and the new one.
        std::vector<std::pair<NamedCollectionDependency, NamedCollectionDependency>> active;
        /// The positions of the entries found by the commit; reserved in advance, so filling it does not allocate.
        std::vector<NamedCollectionDependencies::index<TableName>::type::iterator> found;
        /// The detached entries to erase, as keys of `detached_dependencies` and of `detached_dependencies_by_table`.
        std::vector<std::tuple<String, String, String>> erased_detached_by_collection;
        std::vector<std::tuple<String, String, String>> erased_detached_by_table;
    };
    /// Prepares the change that follows a `RENAME TABLE`: moves the entries recorded under the exact old
    /// name to the new one. An `EXCHANGE` passes `exchange = true`, which swaps the entries of the two names.
    /// `from_table_has_uuid` and `to_table_has_uuid` tell whether the table under the old name (and, for an
    /// `EXCHANGE`, under the new one) was identified by a UUID before the rename. Such a table records its
    /// entries with that UUID, so an entry without a UUID under its name is not its own - it is the
    /// registration of a dictionary defined in the configuration files with the same qualified name,
    /// which the loader keeps under that name - and it stays where it is. A table without a UUID records
    /// its entries exactly like such a dictionary, so the caller tells which of them belong to the dictionary:
    /// `from_dictionary_collections` and `to_dictionary_collections` list the collections whose entries
    /// without a UUID under the old name (and, for an `EXCHANGE`, under the new one) stay where they are.
    /// The detached entries recorded under the renamed names are erased by the commit.
    PreparedDependencyReplacement prepareRenameDependencies(
        const StorageID & from_table_id,
        const StorageID & to_table_id,
        bool exchange,
        bool from_table_has_uuid,
        bool to_table_has_uuid,
        const std::vector<String> & from_dictionary_collections,
        const std::vector<String> & to_dictionary_collections);
    /// A `RENAME TABLE` that moves a table between an `Ordinary` and an `Atomic` database changes the
    /// identity the dependency is keyed by: the move into `Atomic` assigns a fresh UUID to the table and
    /// the move out of it drops the UUID, while the rename interpreter only knows the names. Prepares the
    /// re-keying of the entries of the moved table to its new `StorageID`, so that a later `DETACH`,
    /// `DROP` or `RENAME` still finds them. For a table without a UUID, `dictionary_collections` lists the
    /// collections whose entries without a UUID under its name belong to a dictionary defined in the
    /// configuration files with the same qualified name (see `prepareRenameDependencies`): they stay where they are.
    PreparedDependencyReplacement prepareRekeyDependencies(
        const StorageID & from_table_id, const StorageID & to_table_id, const std::vector<String> & dictionary_collections);
    /// Applies a prepared change. An entry that is gone meanwhile is skipped. Does not allocate and does not throw.
    void commitDependencyReplacement(PreparedDependencyReplacement & prepared) noexcept;
    std::vector<StorageID> getDependents(const String & collection_name) const;
    /// Whether any collection has a dependency recorded for exactly this `StorageID` - the database,
    /// the table name and the UUID all have to match. It tells apart a table that was renamed after
    /// its dependency was registered (its entries keep the old name, and no entry carries the current
    /// one) from a `CREATE TABLE ... UUID` that reused the UUID of a failed create under a different
    /// name (the committed table has its own entries, recorded under its current name).
    bool hasDependencyRegisteredFor(const StorageID & table_id) const;

    /// `DETACH TABLE` moves the dependencies of the table here: a detached table is not in
    /// `DatabaseCatalog`, but the metadata it is attached from still references the collections, so they
    /// must not be dropped. An entry is removed only when the table is dropped, detached permanently, or
    /// renamed (all of which require the table to have been attached back first), and when its database
    /// is dropped. `ATTACH` itself does not remove the entry: the dependencies are registered again while
    /// the engine arguments are resolved, but the attach can still fail after that, leaving the table
    /// detached. The `DROP NAMED COLLECTION` check does not prune the entries of tables that exist in
    /// `DatabaseCatalog` either: the table's existence there is racy against in-flight `ATTACH`/`DETACH`
    /// and proves nothing about whether the drop validated the live dependency.
    /// The list is kept in memory only, which is consistent across a restart: a plainly detached table
    /// is attached again at the next start (its dependencies are registered normally), and a permanently
    /// detached table does not record entries at all - it is not loaded at startup, so a dropped
    /// collection cannot break the start. The list is deliberately imprecise: an entry may keep refusing
    /// the drop after the table was attached back (until the table is dropped or renamed) or after the
    /// detached table itself is gone.
    void markDependenciesDetached(const StorageID & table_id);
    /// Records a dependency of a detached table directly, for metadata whose dependencies were never
    /// registered as active ones. `UNDROP TABLE` uses it for the metadata it moves back into the database:
    /// the attach that follows can fail or be cancelled before it registers anything (e.g. while the
    /// collection does not exist), leaving that metadata behind. Returns whether the entry was not
    /// recorded yet.
    bool addDetachedDependency(const String & collection_name, const String & database_name, const String & table_name);
    /// Entries of a detached table allocated in advance, so that recording them later does not allocate.
    /// A query that is about to make a change which, if the query fails after it, leaves metadata behind
    /// for the next server start to attach (moving the metadata of a dropped table back on `UNDROP TABLE`,
    /// removing the permanent-detach flag on a short `ATTACH TABLE`, publishing a table moved by
    /// `RENAME TABLE` while its source metadata still exists) prepares the entries before the change, and
    /// records them with `commitDetachedDependencies` once the change is done or the query fails after it.
    /// Otherwise an allocation failure while recording them on the failure path would leave the metadata
    /// referencing a collection that `DROP NAMED COLLECTION` is allowed to drop.
    class PreparedDetachedDependencies
    {
        friend class NamedCollectionFactory;
        std::set<std::tuple<String, String, String>> by_collection;
        std::set<std::tuple<String, String, String>> by_table;
    };
    /// The entries of the given collections for the table `database_name`.`table_name`.
    PreparedDetachedDependencies prepareDetachedDependencies(
        const std::vector<String> & collection_names, const String & database_name, const String & table_name);
    /// The entries for the collections of the active dependencies of the table, found like
    /// `markDependenciesDetached` finds them and recorded under the current name of the table, together with
    /// the entries of `additional_collection_names` (e.g. the collections the stored definition of the table
    /// references, for a table that registers no active dependencies, such as a never-loaded dictionary).
    PreparedDetachedDependencies prepareDetachedDependenciesOf(
        const StorageID & table_id, const std::vector<String> & additional_collection_names = {});
    /// Records the prepared entries. Does not allocate: the nodes of the prepared entries are moved in.
    void commitDetachedDependencies(PreparedDetachedDependencies & prepared);
    /// Removes a single entry added by `addDetachedDependency`.
    void removeDetachedDependency(const String & collection_name, const String & database_name, const String & table_name);
    /// The detached tables that referenced the collection when they were detached.
    std::vector<StorageID> getDetachedDependents(const String & collection_name) const;
    /// `DROP TABLE` and `DETACH TABLE ... PERMANENTLY` remove the metadata the entry stands for.
    void removeDetachedDependencies(const StorageID & table_id);
    /// `DROP DATABASE` drops the detached tables of the database too: forget about them.
    void removeDetachedDependencies(const String & database_name);
    /// Follows a `RENAME DATABASE`: moves every entry recorded under the old database name to the new
    /// one - those of the database engine itself, of the attached tables of the database, and of its
    /// detached tables, whose metadata moves along with the database. The tables keep their UUIDs, but
    /// the recorded names must follow as well: they are what tells the entries of a live table apart from
    /// the leftovers of a failed `CREATE TABLE ... UUID` that reused its UUID (`hasDependencyRegisteredFor`).
    /// The change is split in two, like `prepareDetachedDependencies` and `commitDetachedDependencies`:
    /// `RENAME DATABASE` can publish the new name and then fail, and the entries have to follow the
    /// published name on that path too. So every entry under the new name is allocated before the rename,
    /// and the commit that runs after it only moves them in and erases the old ones, which cannot throw.
    class PreparedDatabaseRename
    {
        friend class NamedCollectionFactory;
        /// The active entries of the database: the current value and the renamed one.
        std::vector<std::pair<NamedCollectionDependency, NamedCollectionDependency>> active;
        /// The positions of the entries found by the commit; reserved in advance, so filling it does not allocate.
        std::vector<NamedCollectionDependencies::index<TableName>::type::iterator> found;
        /// The detached entries under the new database name.
        PreparedDetachedDependencies renamed_detached;
        /// The detached entries under the old database name, as keys of `detached_dependencies` and of
        /// `detached_dependencies_by_table`, so that erasing them does not allocate.
        std::vector<std::tuple<String, String, String>> old_detached_by_collection;
        std::vector<std::tuple<String, String, String>> old_detached_by_table;
    };
    PreparedDatabaseRename prepareDatabaseRenameDependencies(const String & from_database_name, const String & to_database_name);
    /// The same for `EXCHANGE DATABASES`: the entries of the two databases swap their database names.
    PreparedDatabaseRename prepareDatabaseExchangeDependencies(const String & first_database_name, const String & second_database_name);
    /// Does not allocate and does not throw.
    void commitDatabaseRenameDependencies(PreparedDatabaseRename & prepared) noexcept;

protected:
    /// Not checked: only for the checked accessors above and for tests.
    bool exists(const std::string & collection_name) const;
    NamedCollectionPtr get(const std::string & collection_name) const;
    NamedCollectionPtr tryGet(const std::string & collection_name) const;
    NamedCollectionsMap getAll() const;

    mutable NamedCollectionsMap loaded_named_collections;
    mutable std::mutex mutex;
    NamedCollectionDependencies dependencies;
    /// (collection name, database name, table name) of the dependencies of detached tables.
    std::set<std::tuple<String, String, String>> detached_dependencies;
    /// The same entries as (database name, table name, collection name), so that removing the entries of
    /// one table or one database visits only them instead of scanning every detached entry.
    /// Both sets are modified only through `insertDetachedDependency` and `eraseDetachedDependency`.
    std::set<std::tuple<String, String, String>> detached_dependencies_by_table;

    bool insertDetachedDependency(const String & collection_name, const String & database_name, const String & table_name);
    void eraseDetachedDependency(const String & collection_name, const String & database_name, const String & table_name);
    /// The entries of the table, or of the whole database when `table_name` is `nullptr`.
    std::vector<std::tuple<String, String, String>> findDetachedDependenciesByTable(
        const String & database_name, const String * table_name) const;
    void eraseDetachedDependenciesByTable(const String & database_name, const String * table_name);

    /// Adds the entries recorded under `from_database_name` to `prepared`, renamed to `to_database_name`. The caller holds `mutex`.
    void appendDatabaseRenameDependencies(
        PreparedDatabaseRename & prepared, const String & from_database_name, const String & to_database_name);

    /// Replaces each entry found with the new value paired with it, see the implementation for why it does not throw.
    void replacePreparedDependencies(
        std::vector<std::pair<NamedCollectionDependency, NamedCollectionDependency>> & replacements,
        std::vector<NamedCollectionDependencies::index<TableName>::type::iterator> & found) noexcept;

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
