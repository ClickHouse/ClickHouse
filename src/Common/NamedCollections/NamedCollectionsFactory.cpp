#include <Core/Settings.h>
#include <base/sleep.h>
#include <Common/FieldVisitorToString.h>
#include <Common/quoteString.h>
#include <Common/NamedCollections/NamedCollectionConfiguration.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/NamedCollections/NamedCollectionsMetadataStorage.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/UUID.h>
#include <Access/ContextAccess.h>
#include <algorithm>
#include <Interpreters/Context.h>
#include <Common/FailPoint.h>

namespace CurrentMetrics
{
    extern const Metric NamedCollection;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int NAMED_COLLECTION_DOESNT_EXIST;
    extern const int NAMED_COLLECTION_ALREADY_EXISTS;
    extern const int NAMED_COLLECTION_IS_IMMUTABLE;
    extern const int LOGICAL_ERROR;
    extern const int TOO_MANY_NAMED_COLLECTIONS;
    extern const int DATA_ENCRYPTION_ERROR;
    extern const int FAULT_INJECTED;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char named_collections_replicated_update_pause[];
    extern const char named_collection_detached_dependency_insert_fail[];
    extern const char named_collection_detached_dependency_index_insert_fail[];
}


NamedCollectionFactory & NamedCollectionFactory::instance()
{
    static NamedCollectionFactory instance;
    return instance;
}

NamedCollectionFactory::~NamedCollectionFactory()
{
    shutdown();
}

void NamedCollectionFactory::shutdown()
{
    /// Stop the update task without holding `mutex`: the task locks it, and `deactivate` waits for the task.
    shutdown_called = true;
    if (update_task)
        update_task->deactivate();

    /// The factory is a process-wide singleton, but its metadata storage belongs to the global context which is
    /// being shut down. Return to the initial state, so that the next use loads the collections again (from the
    /// next global context, if the process creates one) instead of using the destroyed metadata storage.
    std::lock_guard lock(mutex);
    update_task = {};
    metadata_storage.reset();
    loaded_named_collections.clear();
    CurrentMetrics::set(CurrentMetrics::NamedCollection, 0);
    dependencies.clear();
    /// The detached tables belong to the databases of the global context as well.
    detached_dependencies.clear();
    detached_dependencies_by_table.clear();
    loaded = false;
    shutdown_called = false;
}

bool NamedCollectionFactory::exists(const std::string & collection_name) const
{
    std::lock_guard lock(mutex);
    return exists(collection_name, lock);
}

bool NamedCollectionFactory::existsInStorage(const std::string & collection_name)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return loadIfInStorage(collection_name, lock) != StoredEntry::none;
}

NamedCollectionPtr NamedCollectionFactory::get(const std::string & collection_name) const
{
    std::lock_guard lock(mutex);
    auto collection = tryGet(collection_name, lock);
    if (!collection)
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "There is no named collection `{}`",
            collection_name);
    }
    return collection;
}

NamedCollectionPtr NamedCollectionFactory::tryGet(const std::string & collection_name) const
{
    std::lock_guard lock(mutex);
    return tryGet(collection_name, lock);
}

NamedCollectionsMap NamedCollectionFactory::getAll() const
{
    std::lock_guard lock(mutex);
    return loaded_named_collections;
}

void NamedCollectionFactory::checkAccess(const std::string & collection_name, const ContextPtr & context)
{
    /// The grant on an empty name is the grant on every collection.
    if (collection_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a named collection is empty");
    context->checkAccess(AccessType::NAMED_COLLECTION, collection_name);
}

NamedCollectionPtr NamedCollectionFactory::get(const std::string & collection_name, const ContextPtr & context)
{
    checkAccess(collection_name, context);
    loadIfNot();
    return get(collection_name);
}

NamedCollectionPtr NamedCollectionFactory::tryGet(const std::string & collection_name, const ContextPtr & context)
{
    checkAccess(collection_name, context);
    loadIfNot();
    return tryGet(collection_name);
}

NamedCollectionsMap NamedCollectionFactory::getAllVisible(const ContextPtr & context)
{
    loadIfNot();
    auto collections = getAll();
    const auto access = context->getAccess();
    std::erase_if(collections, [&](const auto & entry) { return !access->isGranted(AccessType::SHOW_NAMED_COLLECTIONS, entry.first); });
    return collections;
}

std::optional<NamedCollection::SourceId> NamedCollectionFactory::tryGetSourceId(const std::string & collection_name)
{
    loadIfNot();
    if (auto collection = tryGet(collection_name))
        return collection->getSourceId();
    return std::nullopt;
}

bool NamedCollectionFactory::exists(const std::string & collection_name, std::lock_guard<std::mutex> &) const
{
    return loaded_named_collections.contains(collection_name);
}

NamedCollectionFactory::StoredEntry NamedCollectionFactory::loadIfInStorage(const std::string & collection_name, std::lock_guard<std::mutex> & lock)
{
    if (exists(collection_name, lock))
        return StoredEntry::loaded;

    if (!metadata_storage->exists(collection_name))
        return StoredEntry::none;

    MutableNamedCollectionPtr collection;
    try
    {
        collection = metadata_storage->get(collection_name);
    }
    catch (const Coordination::Exception & e)
    {
        /// Removed through another server between the check and the read.
        if (e.code == Coordination::Error::ZNONODE)
            return StoredEntry::none;
        throw;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::DATA_ENCRYPTION_ERROR)
            return StoredEntry::unreadable;
        throw;
    }

    add(collection_name, collection, lock);
    return StoredEntry::loaded;
}

MutableNamedCollectionPtr NamedCollectionFactory::tryGet(
    const std::string & collection_name,
    std::lock_guard<std::mutex> &) const
{
    auto it = loaded_named_collections.find(collection_name);
    if (it == loaded_named_collections.end())
        return nullptr;
    return it->second;
}

MutableNamedCollectionPtr NamedCollectionFactory::getMutable(
    const std::string & collection_name,
    std::lock_guard<std::mutex> & lock) const
{
    auto collection = tryGet(collection_name, lock);
    if (!collection)
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "There is no named collection `{}`",
            collection_name);
    }
    if (!collection->isMutable())
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_IS_IMMUTABLE,
            "Cannot get collection `{}` for modification, "
            "because collection was defined as immutable",
            collection_name);
    }
    return collection;
}

void NamedCollectionFactory::add(
    const std::string & collection_name,
    MutableNamedCollectionPtr collection,
    std::lock_guard<std::mutex> &)
{
    auto [it, inserted] = loaded_named_collections.emplace(collection_name, collection);
    if (!inserted)
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_ALREADY_EXISTS,
            "A named collection `{}` already exists",
            collection_name);
    }
    CurrentMetrics::set(CurrentMetrics::NamedCollection, loaded_named_collections.size());
}

void NamedCollectionFactory::add(NamedCollectionsMap collections, std::lock_guard<std::mutex> & lock)
{
    for (const auto & [collection_name, collection] : collections)
        add(collection_name, collection, lock);
}

void NamedCollectionFactory::remove(const std::string & collection_name, std::lock_guard<std::mutex> & lock)
{
    bool removed = removeIfExists(collection_name, lock);
    if (!removed)
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "There is no named collection `{}`",
            collection_name);
    }
}

bool NamedCollectionFactory::removeIfExists(
    const std::string & collection_name,
    std::lock_guard<std::mutex> & lock)
{
    auto collection = tryGet(collection_name, lock);
    if (!collection)
        return false;

    if (!collection->isMutable())
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_IS_IMMUTABLE,
            "Cannot get collection `{}` for modification, "
            "because collection was defined as immutable",
            collection_name);
    }
    loaded_named_collections.erase(collection_name);
    CurrentMetrics::set(CurrentMetrics::NamedCollection, loaded_named_collections.size());
    return true;
}

void NamedCollectionFactory::removeById(NamedCollection::SourceId id, std::lock_guard<std::mutex> &)
{
    std::erase_if(
        loaded_named_collections,
        [&](const auto & value) { return value.second->getSourceId() == id; });
    CurrentMetrics::set(CurrentMetrics::NamedCollection, loaded_named_collections.size());
}

namespace
{
    constexpr auto NAMED_COLLECTIONS_CONFIG_PREFIX = "named_collections";

    std::vector<std::string> listCollections(const Poco::Util::AbstractConfiguration & config)
    {
        Poco::Util::AbstractConfiguration::Keys collections_names;
        config.keys(NAMED_COLLECTIONS_CONFIG_PREFIX, collections_names);
        return collections_names;
    }

    MutableNamedCollectionPtr getCollection(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & collection_name)
    {
        const auto collection_prefix = fmt::format("{}.{}", NAMED_COLLECTIONS_CONFIG_PREFIX, collection_name);
        std::queue<std::string> enumerate_input;
        std::set<std::string, std::less<>> enumerate_result;

        enumerate_input.push(collection_prefix);
        NamedCollectionConfiguration::listKeys(config, std::move(enumerate_input), enumerate_result, -1);

        /// Collection does not have any keys. (`enumerate_result` == <collection_path>).
        const bool collection_is_empty = enumerate_result.size() == 1
            && *enumerate_result.begin() == collection_prefix;

        std::set<std::string, std::less<>> keys;
        if (!collection_is_empty)
        {
            /// Skip collection prefix and add +1 to avoid '.' in the beginning.
            for (const auto & path : enumerate_result)
                keys.emplace(path.substr(collection_prefix.size() + 1));
        }

        return NamedCollectionFromConfig::create(
            config, collection_name, collection_prefix, keys);
    }

    NamedCollectionsMap getNamedCollections(const Poco::Util::AbstractConfiguration & config)
    {
        NamedCollectionsMap result;
        for (const auto & collection_name : listCollections(config))
        {
            if (result.contains(collection_name))
            {
                throw Exception(
                    ErrorCodes::NAMED_COLLECTION_ALREADY_EXISTS,
                    "Found duplicate named collection `{}`",
                    collection_name);
            }
            result.emplace(collection_name, getCollection(config, collection_name));
        }
        return result;
    }
}

void NamedCollectionFactory::loadIfNot()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
}

bool NamedCollectionFactory::loadIfNot(std::lock_guard<std::mutex> & lock)
{
    if (loaded)
        return false;

    auto context = Context::getGlobalContextInstance();
    metadata_storage = NamedCollectionsMetadataStorage::create(context);

    loadFromConfig(context->getConfigRefSlow(), lock);
    loadFromSQL(lock);

    if (metadata_storage->isReplicated())
    {
        update_task = context->getSchedulePool()->createTask(StorageID::createEmpty(), "NamedCollectionsMetadataStorage", [this]{ updateFunc(); });
        update_task->activate();
        update_task->schedule();
    }

    loaded = true;
    return true;
}

void NamedCollectionFactory::loadFromConfig(const Poco::Util::AbstractConfiguration & config, std::lock_guard<std::mutex> & lock)
{
    auto collections = getNamedCollections(config);
    LOG_TEST(log, "Loaded {} collections from config", collections.size());
    add(std::move(collections), lock);
}

void NamedCollectionFactory::reloadFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    std::lock_guard lock(mutex);
    if (loadIfNot(lock))
        return;

    auto collections = getNamedCollections(config);
    LOG_TEST(log, "Loaded {} collections from config", collections.size());

    removeById(NamedCollection::SourceId::CONFIG, lock);
    add(std::move(collections), lock);
}

void NamedCollectionFactory::loadFromSQL(std::lock_guard<std::mutex> & lock)
{
    auto collections = metadata_storage->getAll();
    LOG_TEST(log, "Loaded {} collections from sql", collections.size());
    add(std::move(collections), lock);
}

void NamedCollectionFactory::createFromSQL(const ASTCreateNamedCollectionQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    const auto stored = loadIfInStorage(query.collection_name, lock);
    if (stored == StoredEntry::loaded)
    {
        if (query.if_not_exists)
            return;

        if (!query.or_replace)
            throw Exception(
                ErrorCodes::NAMED_COLLECTION_ALREADY_EXISTS,
                "A named collection `{}` already exists",
                query.collection_name);

        /// Throws NAMED_COLLECTION_IS_IMMUTABLE before the metadata write if the existing collection comes from the server config.
        getMutable(query.collection_name, lock);

        loaded_named_collections[query.collection_name] = metadata_storage->createOrReplace(query);
        return;
    }

    if (stored == StoredEntry::unreadable)
    {
        /// A named collection all the same, so it is not created again. It cannot be read back, so
        /// nothing but the key it was encrypted with tells what overwriting it would lose: it is not
        /// replaced either, only dropped.
        if (query.if_not_exists)
            return;

        throw Exception(
            ErrorCodes::NAMED_COLLECTION_ALREADY_EXISTS,
            "A named collection `{}` already exists in the storage, but could not be loaded, see the server log. "
            "Configure the encryption key it was written with to load it, or drop it",
            query.collection_name);
    }

    /// `max_named_collection_num_to_throw` is enforced here, under the mutex, rather than in
    /// `InterpreterCreateNamedCollectionQuery`, so that every path adding a new collection is
    /// covered - in particular RESTORE, which calls this function directly. Only this branch adds
    /// a collection: the skip and the replacement above do not increase the count and stay allowed
    /// at the limit.
    if (UInt64 limit = Context::getGlobalContextInstance()->getMaxNamedCollectionNumToThrow();
        limit > 0 && loaded_named_collections.size() >= limit)
        throw Exception(ErrorCodes::TOO_MANY_NAMED_COLLECTIONS,
                        "Too many named collections. The limit (server configuration parameter `max_named_collection_num_to_throw`) "
                        "is set to {}, the current number is {}", limit, loaded_named_collections.size());

    if (query.or_replace)
        add(query.collection_name, metadata_storage->createOrReplace(query), lock);
    else
        add(query.collection_name, metadata_storage->create(query), lock);
}

void NamedCollectionFactory::removeFromSQL(const ASTDropNamedCollectionQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    const auto stored = loadIfInStorage(query.collection_name, lock);
    if (stored == StoredEntry::none)
    {
        if (query.if_exists)
            return;

        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "Cannot remove collection `{}`, because it doesn't exist",
            query.collection_name);
    }

    metadata_storage->remove(query.collection_name);
    /// An unreadable entry is not loaded; dropping it is the way to get rid of it.
    if (stored == StoredEntry::loaded)
        remove(query.collection_name, lock);
}

bool NamedCollectionFactory::removeFromSQLIfNoDependencies(const ASTDropNamedCollectionQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    /// The collection may be only in the storage, see `removeFromSQL`.
    const auto stored = loadIfInStorage(query.collection_name, lock);
    if (query.if_exists && stored == StoredEntry::none)
        return true;

    const auto detached_it = detached_dependencies.lower_bound(std::make_tuple(query.collection_name, String{}, String{}));
    if (dependencies.get<Collection>().find(query.collection_name) != dependencies.get<Collection>().end()
        || (detached_it != detached_dependencies.end() && std::get<0>(*detached_it) == query.collection_name))
        return false;

    if (stored == StoredEntry::none)
    {
        if (query.if_exists)
            return true;

        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "Cannot remove collection `{}`, because it doesn't exist",
            query.collection_name);
    }

    metadata_storage->remove(query.collection_name);
    /// An unreadable entry is not loaded; dropping it is the way to get rid of it.
    if (stored == StoredEntry::loaded)
        remove(query.collection_name, lock);
    return true;
}

void NamedCollectionFactory::updateFromSQL(const ASTAlterNamedCollectionQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    auto collection_name = query.collection_name;
    if (!exists(collection_name, lock))
    {
        if (query.if_exists)
            return;

        throw Exception(
            ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST,
            "Cannot update collection `{}`, because it doesn't exist",
            collection_name);
    }
    auto updated_collection_ptr = metadata_storage->update(query);

    auto it = loaded_named_collections.find(collection_name);
    if (it == loaded_named_collections.end())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The named collection {} unexpectedly does not exist.",
            collection_name);
    }

    if (!it->second->isMutable())
    {
        throw Exception(
            ErrorCodes::NAMED_COLLECTION_IS_IMMUTABLE,
            "Cannot get collection `{}` for modification, "
            "because collection was defined as immutable",
            collection_name);
    }
    it->second = updated_collection_ptr;
}

void NamedCollectionFactory::reloadFromSQL()
{
    std::lock_guard lock(mutex);
    if (loadIfNot(lock))
        return;

    auto collections = metadata_storage->getAll();
    removeById(NamedCollection::SourceId::SQL, lock);
    add(std::move(collections), lock);
}

bool NamedCollectionFactory::usesReplicatedStorage()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return metadata_storage->isReplicated();
}

NamedCollectionFactory::MetadataStorageProperties NamedCollectionFactory::getMetadataStorageProperties()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    MetadataStorageProperties properties;
    properties.is_encrypted = metadata_storage->isEncrypted();
    properties.is_replicated = metadata_storage->isReplicated();
    if (properties.is_replicated)
        properties.replication_id = metadata_storage->getReplicationId();
    return properties;
}

#if CLICKHOUSE_CLOUD
NamedCollectionsEncryptionKeyInfo NamedCollectionFactory::getEncryptionKeyInfo()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    auto key_info = metadata_storage->getEncryptionKeyInfo();
    if (!key_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The metadata storage for named collections is not encrypted");
    return std::move(*key_info);
}
#endif

std::map<std::string, std::string> NamedCollectionFactory::getRawEntriesForBackup()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    /// The metadata storage holds exactly the SQL-created collections; the config-defined ones
    /// exist only in memory and must be neither backed up nor restored.
    return metadata_storage->getAllRaw();
}

std::string NamedCollectionFactory::authenticateStoredEntryForBackup(const std::string & stored)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return metadata_storage->authenticateStoredForBackup(stored);
}

std::string NamedCollectionFactory::decryptStoredEntryFromBackup(const std::string & data)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return metadata_storage->decryptStoredFromBackup(data);
}

void NamedCollectionFactory::updateFunc()
{
    LOG_TRACE(log, "Named collections background updating thread started");

    while (!shutdown_called.load())
    {
        try
        {
            if (metadata_storage->waitUpdate())
            {
                /// Lets a test hold this replica's loaded collections stale while another server
                /// modifies the shared storage.
                FailPointInjection::pauseFailPoint(FailPoints::named_collections_replicated_update_pause);
                reloadFromSQL();
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (Coordination::isHardwareError(e.code))
            {
                LOG_INFO(log, "Lost ZooKeeper connection, will try to connect again: {}",
                        DB::getCurrentExceptionMessage(true));

                sleepForSeconds(1);
            }
            else
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
                chassert(false);
            }
            continue;
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            chassert(false);
            continue;
        }
    }

    LOG_TRACE(log, "Named collections background updating thread finished");
}

namespace
{

/// The entries registered for a table of an `Atomic` database. They are found by the UUID, which the
/// table keeps across a `RENAME` while the name stored next to the entry goes stale. A UUID can also
/// be reused by `CREATE TABLE ... UUID` after a failed create, which can leave an entry of a table
/// that never came to exist under another name: the entries of the current name are preferred,
/// because they certainly belong to this table. Only when the table has no entry under its current
/// name can an entry of another name be its own - one registered before a rename.
template <typename Index>
std::vector<typename Index::iterator> findEntriesByUUID(Index & idx, const StorageID & table_id)
{
    std::vector<typename Index::iterator> entries_of_this_name;
    std::vector<typename Index::iterator> all_entries;

    auto range = idx.equal_range(table_id.uuid);
    for (auto it = range.first; it != range.second; ++it)
    {
        all_entries.push_back(it);
        if (it->table_id.database_name == table_id.database_name && it->table_id.table_name == table_id.table_name)
            entries_of_this_name.push_back(it);
    }

    return entries_of_this_name.empty() ? all_entries : entries_of_this_name;
}

/// The entry of exactly this collection and table, if registered. Looked up by the name of the table,
/// not by the collection: a collection can be used by many tables, and scanning all of its dependents
/// on every registration would make loading many tables that share one collection quadratic.
template <typename Index>
typename Index::iterator findDependency(Index & idx, const String & collection_name, const StorageID & table_id)
{
    auto range = idx.equal_range(std::make_tuple(table_id.database_name, table_id.table_name));
    for (auto it = range.first; it != range.second; ++it)
    {
        if (it->collection_name == collection_name && it->table_id.uuid == table_id.uuid)
            return it;
    }
    return idx.end();
}

/// A dependency of a database engine is recorded with an empty table name, and the accessors of
/// `StorageID` reject such an identifier, so it cannot be formatted the usual way.
String getDependencyNameForLogs(const StorageID & table_id)
{
    if (table_id.table_name.empty())
        return fmt::format("database {}", backQuoteIfNeed(table_id.database_name));
    return table_id.getNameForLogs();
}

}

void NamedCollectionFactory::addDependency(const String & collection_name, const StorageID & table_id)
{
    std::lock_guard lock(mutex);
    LOG_TRACE(log, "Adding dependency: collection={}, dependent={}", collection_name, getDependencyNameForLogs(table_id));

    /// The same dependency can be registered more than once for one table - a lazily loaded table
    /// registers it from its metadata and again when its proxy is materialized - and a duplicate would
    /// only make the same table be listed twice in the error message of `DROP NAMED COLLECTION`.
    auto & idx = dependencies.get<TableName>();
    if (findDependency(idx, collection_name, table_id) != idx.end())
        return;

    dependencies.emplace(collection_name, table_id);

    /// The detached entry of the table, if any, is deliberately not removed here: the dependencies are
    /// registered while the engine arguments are resolved, and the `ATTACH` can still fail after that,
    /// leaving the table detached. The entry is removed only when the table is dropped, detached
    /// permanently, or renamed.
}

NamedCollectionPtr NamedCollectionFactory::getAndAddDependency(
    const String & collection_name,
    bool throw_unknown_collection,
    const StorageID & table_id)
{
    std::lock_guard lock(mutex);
    auto collection = tryGet(collection_name, lock);
    if (!collection)
    {
        if (throw_unknown_collection)
            throw Exception(ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST, "There is no named collection `{}`", collection_name);
        return nullptr;
    }

    auto & idx = dependencies.get<TableName>();
    if (findDependency(idx, collection_name, table_id) != idx.end())
        return collection;

    dependencies.emplace(collection_name, table_id);
    return collection;
}

void NamedCollectionFactory::removeDependencies(const StorageID & table_id)
{
    std::lock_guard lock(mutex);

    if (table_id.hasUUID())
    {
        auto & idx = dependencies.get<TableUUID>();
        for (auto it : findEntriesByUUID(idx, table_id))
            idx.erase(it);
    }
    else
    {
        /// Remove by name for non-Atomic databases (Ordinary, etc.) which don't have UUIDs.
        /// We only remove entries that have Nil UUIDs - entries with UUIDs belong to Atomic
        /// databases and must be removed via the UUID index (handled in the if branch above).
        /// Erased while iterating, without collecting the entries first: the cleanup of a failed
        /// `CREATE DATABASE` calls this during stack unwinding, where an allocation must not throw.
        /// The entries of one key are adjacent in a hashed index, and erasing one of them invalidates
        /// neither the iterator returned by `erase` nor the end of the range.
        auto & idx = dependencies.get<TableName>();
        auto range = idx.equal_range(std::tie(table_id.database_name, table_id.table_name));
        for (auto it = range.first; it != range.second;)
        {
            if (it->table_id.uuid == UUIDHelpers::Nil)
                it = idx.erase(it);
            else
                ++it;
        }
    }
}

void NamedCollectionFactory::removeDependency(const String & collection_name, const StorageID & table_id)
{
    std::lock_guard lock(mutex);

    auto & idx = dependencies.get<TableName>();
    if (auto it = findDependency(idx, collection_name, table_id); it != idx.end())
        idx.erase(it);
}

void NamedCollectionFactory::removeDependenciesOfFailedCreate(const StorageID & table_id)
{
    std::lock_guard lock(mutex);

    /// Erased while iterating, like in `removeDependencies`: this runs during stack unwinding.
    auto & idx = dependencies.get<TableName>();
    auto range = idx.equal_range(std::tie(table_id.database_name, table_id.table_name));
    for (auto it = range.first; it != range.second;)
    {
        if (it->table_id.uuid == table_id.uuid)
        {
            LOG_TRACE(log, "Removing dependency of a failed create: collection={}, dependent={}",
                it->collection_name, getDependencyNameForLogs(it->table_id));
            it = idx.erase(it);
        }
        else
            ++it;
    }
}

void NamedCollectionFactory::markDependenciesOfFailedCreateDetached(const StorageID & table_id)
{
    std::lock_guard lock(mutex);

    auto & idx = dependencies.get<TableName>();
    auto range = idx.equal_range(std::make_tuple(table_id.database_name, table_id.table_name));

    std::vector<decltype(range.first)> to_erase;
    for (auto it = range.first; it != range.second; ++it)
    {
        if (it->table_id.uuid == table_id.uuid)
            to_erase.push_back(it);
    }

    /// The detached entries are recorded before the active ones are erased, so that an exception from the
    /// allocation of a detached entry leaves the collection protected by the active ones.
    for (auto it : to_erase)
    {
        LOG_TRACE(log, "Marking dependency of a failed attach as detached: collection={}, dependent={}",
            it->collection_name, getDependencyNameForLogs(it->table_id));
        insertDetachedDependency(it->collection_name, table_id.database_name, table_id.table_name);
    }

    for (auto it : to_erase)
        idx.erase(it);
}

NamedCollectionFactory::PreparedDependencyReplacement NamedCollectionFactory::prepareRenameDependencies(
    const StorageID & from_table_id,
    const StorageID & to_table_id,
    bool exchange,
    bool from_table_has_uuid,
    bool to_table_has_uuid,
    const std::vector<String> & from_dictionary_collections,
    const std::vector<String> & to_dictionary_collections)
{
    std::lock_guard lock(mutex);

    PreparedDependencyReplacement prepared;

    /// Only an attached table can be renamed, so a detached entry recorded under its name is a leftover
    /// of an earlier detach: erase it, the metadata file under the old name is gone after the rename.
    /// An `EXCHANGE` renames both tables, so the same holds for the other name.
    auto add_erased_detached = [&](const StorageID & table_id)
    {
        for (const auto & [database_name, table_name, collection_name] : findDetachedDependenciesByTable(table_id.database_name, &table_id.table_name))
        {
            prepared.erased_detached_by_collection.emplace_back(collection_name, database_name, table_name);
            prepared.erased_detached_by_table.emplace_back(database_name, table_name, collection_name);
        }
    };
    add_erased_detached(from_table_id);
    if (exchange)
        add_erased_detached(to_table_id);

    /// The rename interpreter passes StorageIDs without UUIDs.
    /// If either ID has a UUID, it's not a standard rename operation, so nothing else to do.
    if (from_table_id.hasUUID() || to_table_id.hasUUID())
        return prepared;

    /// Move the entries recorded under the exact old name to the new one. For a table of an `Ordinary`
    /// database (no UUID in the entry) the name is the identity itself. For a table of an `Atomic`
    /// database the identity is the UUID, which the rename keeps, but the recorded name still
    /// disambiguates a `CREATE TABLE ... UUID` that reused the UUID of a failed create (see the
    /// stale-dependency cleanup of `DROP NAMED COLLECTION`), so it must follow the rename: an entry
    /// under another name than the table's current one is exactly the leftover of such a failed create.
    /// An entry of a different table under the same name cannot be moved by mistake: a live entry
    /// carries its table's current name, and the rename source name has no other live owner.
    /// An `EXCHANGE` swaps the entries of the two names in one step, so that the entries of each table
    /// follow it to its new name, and the leftovers of failed creates under a name follow that name -
    /// they keep being recorded under another name than the current one of the table with their UUID.
    ///
    /// A single table can depend on several named collections, so all the entries of the name are
    /// re-recorded with the new one.
    ///
    /// An entry without a UUID under the name of a table with a UUID is not the table's own: it is the
    /// registration of a dictionary defined in the configuration files whose `<database>` and name happen
    /// to match. The loader keeps identifying that dictionary by the name from its definition, and
    /// `DROP NAMED COLLECTION` validates the entry against that definition only under that name, so the
    /// entry must not follow the rename of an unrelated table. A table without a UUID records the same
    /// entries as such a dictionary, so the caller lists the collections that only the dictionary uses.
    const auto & name_idx = dependencies.get<TableName>();
    auto take_entries = [&](const StorageID & old_name, const StorageID & new_name, bool table_has_uuid, const std::vector<String> & dictionary_collections)
    {
        auto range = name_idx.equal_range(std::tie(old_name.database_name, old_name.table_name));
        for (auto it = range.first; it != range.second; ++it)
        {
            if (!it->table_id.hasUUID()
                && (table_has_uuid
                    || std::find(dictionary_collections.begin(), dictionary_collections.end(), it->collection_name)
                        != dictionary_collections.end()))
                continue;
            prepared.active.emplace_back(*it, NamedCollectionDependency(it->collection_name, StorageID{new_name.database_name, new_name.table_name, it->table_id.uuid}));
        }
    };

    take_entries(from_table_id, to_table_id, from_table_has_uuid, from_dictionary_collections);
    if (exchange)
        take_entries(to_table_id, from_table_id, to_table_has_uuid, to_dictionary_collections);

    prepared.found.reserve(prepared.active.size());
    return prepared;
}

NamedCollectionFactory::PreparedDependencyReplacement NamedCollectionFactory::prepareRekeyDependencies(
    const StorageID & from_table_id, const StorageID & to_table_id, const std::vector<String> & dictionary_collections)
{
    std::lock_guard lock(mutex);

    PreparedDependencyReplacement prepared;

    /// The table is identified by its UUID while it belongs to an `Atomic` database and by its name
    /// while it belongs to an `Ordinary` one, so exactly one of the two lookups can find the entries.
    if (from_table_id.hasUUID())
    {
        auto & uuid_idx = dependencies.get<TableUUID>();
        for (auto it : findEntriesByUUID(uuid_idx, from_table_id))
            prepared.active.emplace_back(*it, NamedCollectionDependency(it->collection_name, to_table_id));
    }
    else
    {
        /// Like in `removeDependencies`: entries with UUIDs belong to tables of `Atomic` databases.
        /// The entries of the collections that only a same-name configuration dictionary references are
        /// the dictionary's: the loader keeps identifying it by the old name, so they must not follow the table.
        const auto & name_idx = dependencies.get<TableName>();
        auto range = name_idx.equal_range(std::tie(from_table_id.database_name, from_table_id.table_name));
        for (auto it = range.first; it != range.second; ++it)
        {
            if (it->table_id.uuid == UUIDHelpers::Nil
                && std::find(dictionary_collections.begin(), dictionary_collections.end(), it->collection_name)
                    == dictionary_collections.end())
                prepared.active.emplace_back(*it, NamedCollectionDependency(it->collection_name, to_table_id));
        }
    }

    prepared.found.reserve(prepared.active.size());
    return prepared;
}

void NamedCollectionFactory::commitDependencyReplacement(PreparedDependencyReplacement & prepared) noexcept
{
    std::lock_guard lock(mutex);

    /// Erasing by key does not allocate.
    for (const auto & key : prepared.erased_detached_by_collection)
        detached_dependencies.erase(key);
    for (const auto & key : prepared.erased_detached_by_table)
        detached_dependencies_by_table.erase(key);

    replacePreparedDependencies(prepared.active, prepared.found);
}

bool NamedCollectionFactory::hasDependencyRegisteredFor(const StorageID & table_id) const
{
    std::lock_guard lock(mutex);

    const auto & idx = dependencies.get<TableName>();
    auto range = idx.equal_range(std::make_tuple(table_id.database_name, table_id.table_name));

    for (auto it = range.first; it != range.second; ++it)
    {
        if (it->table_id.uuid == table_id.uuid)
            return true;
    }

    return false;
}

std::vector<StorageID> NamedCollectionFactory::getDependents(const String & collection_name) const
{
    std::lock_guard lock(mutex);
    std::vector<StorageID> result;

    const auto & idx = dependencies.get<Collection>();
    auto range = idx.equal_range(collection_name);

    for (auto it = range.first; it != range.second; ++it)
        result.push_back(it->table_id);

    return result;
}

void NamedCollectionFactory::markDependenciesDetached(const StorageID & table_id)
{
    std::lock_guard lock(mutex);
    LOG_TRACE(log, "Marking dependencies of {} as detached", getDependencyNameForLogs(table_id));

    auto & name_idx = dependencies.get<TableName>();
    std::vector<NamedCollectionDependencies::index<TableName>::type::iterator> to_erase;

    if (table_id.hasUUID())
    {
        auto & uuid_idx = dependencies.get<TableUUID>();
        for (auto it : findEntriesByUUID(uuid_idx, table_id))
            to_erase.push_back(dependencies.project<TableName>(it));
    }
    else
    {
        /// Like in `removeDependencies`: entries with UUIDs belong to tables of `Atomic` databases and
        /// are handled through the UUID index above.
        auto range = name_idx.equal_range(std::make_tuple(table_id.database_name, table_id.table_name));
        for (auto it = range.first; it != range.second; ++it)
        {
            if (it->table_id.uuid == UUIDHelpers::Nil)
                to_erase.push_back(it);
        }
    }

    /// The current names, not the ones stored in the dependency (which go stale on `RENAME`), and not
    /// the UUID: the entry is removed when a table with this name is attached, and the metadata file the
    /// detached table would be attached from is named after the current name.
    /// The detached entries are recorded before the active ones are erased, so that an exception from the
    /// allocation of a detached entry leaves the collection protected by the active ones.
    for (auto it : to_erase)
        insertDetachedDependency(it->collection_name, table_id.database_name, table_id.table_name);

    for (auto it : to_erase)
        name_idx.erase(it);
}

std::vector<StorageID> NamedCollectionFactory::getDetachedDependents(const String & collection_name) const
{
    std::lock_guard lock(mutex);
    std::vector<StorageID> result;

    for (auto it = detached_dependencies.lower_bound(std::make_tuple(collection_name, String{}, String{}));
         it != detached_dependencies.end() && std::get<0>(*it) == collection_name;
         ++it)
    {
        const auto & database_name = std::get<1>(*it);
        const auto & table_name = std::get<2>(*it);
        /// An entry of a detached database engine has no table name.
        if (table_name.empty())
            result.push_back(StorageID::createDatabaseOnly(database_name));
        else
            result.push_back(StorageID{database_name, table_name});
    }

    return result;
}

bool NamedCollectionFactory::addDetachedDependency(const String & collection_name, const String & database_name, const String & table_name)
{
    std::lock_guard lock(mutex);
    LOG_TRACE(log, "Adding dependency of a detached table: collection={}, dependent={}.{}",
        collection_name, backQuoteIfNeed(database_name), backQuoteIfNeed(table_name));
    return insertDetachedDependency(collection_name, database_name, table_name);
}

NamedCollectionFactory::PreparedDetachedDependencies NamedCollectionFactory::prepareDetachedDependencies(
    const std::vector<String> & collection_names, const String & database_name, const String & table_name)
{
    /// The allocations of the entries happen here, so the failpoint simulating their failure applies here too.
    fiu_do_on(FailPoints::named_collection_detached_dependency_insert_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of recording a dependency of a detached table");
    });

    PreparedDetachedDependencies prepared;
    for (const auto & collection_name : collection_names)
    {
        prepared.by_collection.emplace(collection_name, database_name, table_name);
        prepared.by_table.emplace(database_name, table_name, collection_name);
    }
    return prepared;
}

NamedCollectionFactory::PreparedDetachedDependencies NamedCollectionFactory::prepareDetachedDependenciesOf(
    const StorageID & table_id, const std::vector<String> & additional_collection_names)
{
    std::vector<String> collection_names = additional_collection_names;
    {
        std::lock_guard lock(mutex);
        if (table_id.hasUUID())
        {
            auto & uuid_idx = dependencies.get<TableUUID>();
            for (auto it : findEntriesByUUID(uuid_idx, table_id))
                collection_names.push_back(it->collection_name);
        }
        else
        {
            /// Like in `markDependenciesDetached`.
            const auto & name_idx = dependencies.get<TableName>();
            auto range = name_idx.equal_range(std::make_tuple(table_id.database_name, table_id.table_name));
            for (auto it = range.first; it != range.second; ++it)
            {
                if (it->table_id.uuid == UUIDHelpers::Nil)
                    collection_names.push_back(it->collection_name);
            }
        }
    }
    return prepareDetachedDependencies(collection_names, table_id.database_name, table_id.table_name);
}

void NamedCollectionFactory::commitDetachedDependencies(PreparedDetachedDependencies & prepared)
{
    std::lock_guard lock(mutex);
    /// `merge` moves the nodes without allocating and leaves the entries which are recorded already in
    /// `prepared`. An entry is either in both sets or in neither, so both merges move the same entries.
    detached_dependencies.merge(prepared.by_collection);
    detached_dependencies_by_table.merge(prepared.by_table);
}

void NamedCollectionFactory::removeDetachedDependency(const String & collection_name, const String & database_name, const String & table_name)
{
    std::lock_guard lock(mutex);
    eraseDetachedDependency(collection_name, database_name, table_name);
}

void NamedCollectionFactory::removeDetachedDependencies(const StorageID & table_id)
{
    std::lock_guard lock(mutex);
    eraseDetachedDependenciesByTable(table_id.database_name, &table_id.table_name);
}

void NamedCollectionFactory::removeDetachedDependencies(const String & database_name)
{
    std::lock_guard lock(mutex);
    eraseDetachedDependenciesByTable(database_name, nullptr);
}

NamedCollectionFactory::PreparedDatabaseRename NamedCollectionFactory::prepareDatabaseRenameDependencies(
    const String & from_database_name, const String & to_database_name)
{
    std::lock_guard lock(mutex);

    PreparedDatabaseRename prepared;
    appendDatabaseRenameDependencies(prepared, from_database_name, to_database_name);
    prepared.found.reserve(prepared.active.size());
    return prepared;
}

NamedCollectionFactory::PreparedDatabaseRename NamedCollectionFactory::prepareDatabaseExchangeDependencies(
    const String & first_database_name, const String & second_database_name)
{
    std::lock_guard lock(mutex);

    /// Both directions are collected from the entries as they are now, before either is applied, so
    /// that the commit swaps them: the entries moved to the second name are not taken for its own ones.
    PreparedDatabaseRename prepared;
    appendDatabaseRenameDependencies(prepared, first_database_name, second_database_name);
    appendDatabaseRenameDependencies(prepared, second_database_name, first_database_name);
    prepared.found.reserve(prepared.active.size());
    return prepared;
}

void NamedCollectionFactory::appendDatabaseRenameDependencies(
    PreparedDatabaseRename & prepared, const String & from_database_name, const String & to_database_name)
{
    const auto & name_idx = dependencies.get<TableName>();
    for (const auto & dependency : name_idx)
    {
        /// Only databases of the `Atomic` family can be renamed, and every table and DDL dictionary in them
        /// has a UUID. An entry with a table name but without a UUID belongs to a dictionary defined in
        /// the configuration files, whose `<database>` merely happens to match: the dictionary is not
        /// part of the database, the loader keeps it under its original name, so its entry must stay.
        /// An entry without a table name belongs to the database engine itself and follows the rename.
        const bool belongs_to_database = dependency.table_id.hasUUID() || dependency.table_id.table_name.empty();
        if (dependency.table_id.database_name == from_database_name && belongs_to_database)
        {
            prepared.active.emplace_back(dependency, dependency);
            prepared.active.back().second.table_id.database_name = to_database_name;
        }
    }

    /// (database name, table name, collection name), as in `detached_dependencies_by_table`.
    const auto renamed = findDetachedDependenciesByTable(from_database_name, nullptr);
    if (!renamed.empty())
    {
        /// The allocations of the entries happen here, so the failpoint simulating their failure applies here too.
        fiu_do_on(FailPoints::named_collection_detached_dependency_insert_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of recording a dependency of a detached table");
        });
    }

    prepared.old_detached_by_collection.reserve(prepared.old_detached_by_collection.size() + renamed.size());
    prepared.old_detached_by_table.reserve(prepared.old_detached_by_table.size() + renamed.size());
    for (const auto & [database_name, table_name, collection_name] : renamed)
    {
        prepared.renamed_detached.by_collection.emplace(collection_name, to_database_name, table_name);
        prepared.renamed_detached.by_table.emplace(to_database_name, table_name, collection_name);
        prepared.old_detached_by_collection.emplace_back(collection_name, database_name, table_name);
        prepared.old_detached_by_table.emplace_back(database_name, table_name, collection_name);
    }
}

void NamedCollectionFactory::commitDatabaseRenameDependencies(PreparedDatabaseRename & prepared) noexcept
{
    std::lock_guard lock(mutex);

    LOG_TRACE(log, "Renaming {} dependencies and {} dependencies of detached tables of a database",
        prepared.active.size(), prepared.old_detached_by_table.size());

    /// The exclusive `DDLGuard` of the database, which `RENAME DATABASE` holds from the preparation to
    /// here, excludes the table-level DDL that could add or remove the entries of the database meanwhile.
    replacePreparedDependencies(prepared.active, prepared.found);

    /// The old entries are erased before the renamed ones are moved in: for an `EXCHANGE`, the old keys of
    /// one direction can be equal to the renamed keys of the other one (two detached tables with the same
    /// name using the same collection), and these must survive.
    for (const auto & key : prepared.old_detached_by_collection)
        detached_dependencies.erase(key);
    for (const auto & key : prepared.old_detached_by_table)
        detached_dependencies_by_table.erase(key);
    /// `merge` moves the nodes without allocating, see `commitDetachedDependencies`.
    detached_dependencies.merge(prepared.renamed_detached.by_collection);
    detached_dependencies_by_table.merge(prepared.renamed_detached.by_table);
}

bool NamedCollectionFactory::insertDetachedDependency(const String & collection_name, const String & database_name, const String & table_name)
{
    /// An entry recorded already (e.g. by `commitDetachedDependencies`) needs no allocation.
    if (detached_dependencies.contains(std::make_tuple(collection_name, database_name, table_name)))
        return false;

    fiu_do_on(FailPoints::named_collection_detached_dependency_insert_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of recording a dependency of a detached table");
    });

    const auto [it, inserted] = detached_dependencies.emplace(collection_name, database_name, table_name);
    if (!inserted)
        return false;

    /// Both indexes have to hold the entry, otherwise the cleanup, which finds the entries through
    /// `detached_dependencies_by_table`, would miss it.
    try
    {
        fiu_do_on(FailPoints::named_collection_detached_dependency_index_insert_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of indexing a dependency of a detached table");
        });
        detached_dependencies_by_table.emplace(database_name, table_name, collection_name);
    }
    catch (...)
    {
        detached_dependencies.erase(it);
        throw;
    }
    return true;
}

void NamedCollectionFactory::replacePreparedDependencies(
    std::vector<std::pair<NamedCollectionDependency, NamedCollectionDependency>> & replacements,
    std::vector<NamedCollectionDependencies::index<TableName>::type::iterator> & found) noexcept
{
    /// The caller holds `mutex` and the `DDLGuard` of the names, which excludes the DDL that could add the
    /// entries of these names meanwhile. An entry that is gone anyway (e.g. pruned by the stale-entry
    /// cleanup of `DROP NAMED COLLECTION`) is skipped.
    /// All the entries are found before any of them is replaced: an `EXCHANGE` moves entries to a name
    /// whose own entries are looked up as well, and a moved entry must not be taken for one of those.
    /// `found` is reserved for every entry, and the lookup by references to the strings does not allocate.
    auto & name_idx = dependencies.get<TableName>();
    found.clear();
    for (const auto & [old_dependency, new_dependency] : replacements)
    {
        auto it = name_idx.end();
        auto range = name_idx.equal_range(std::tie(old_dependency.table_id.database_name, old_dependency.table_id.table_name));
        for (auto candidate = range.first; candidate != range.second; ++candidate)
        {
            if (candidate->collection_name == old_dependency.collection_name && candidate->table_id.uuid == old_dependency.table_id.uuid)
            {
                it = candidate;
                break;
            }
        }
        found.push_back(it);
    }

    /// The new values are allocated in advance, so replacing moves them in without allocating: the indexes
    /// are non-unique, so `replace` cannot be refused, and it does not invalidate the iterators of the
    /// other entries.
    for (size_t i = 0; i < replacements.size(); ++i)
    {
        if (found[i] != name_idx.end())
            name_idx.replace(found[i], std::move(replacements[i].second));
    }
}

void NamedCollectionFactory::eraseDetachedDependency(const String & collection_name, const String & database_name, const String & table_name)
{
    detached_dependencies.erase(std::make_tuple(collection_name, database_name, table_name));
    detached_dependencies_by_table.erase(std::make_tuple(database_name, table_name, collection_name));
}

std::vector<std::tuple<String, String, String>> NamedCollectionFactory::findDetachedDependenciesByTable(
    const String & database_name, const String * table_name) const
{
    std::vector<std::tuple<String, String, String>> result;
    for (auto it = detached_dependencies_by_table.lower_bound(std::make_tuple(database_name, table_name ? *table_name : String{}, String{}));
         it != detached_dependencies_by_table.end() && std::get<0>(*it) == database_name && (!table_name || std::get<1>(*it) == *table_name);
         ++it)
    {
        result.push_back(*it);
    }
    return result;
}

void NamedCollectionFactory::eraseDetachedDependenciesByTable(const String & database_name, const String * table_name)
{
    for (const auto & [entry_database_name, entry_table_name, collection_name] : findDetachedDependenciesByTable(database_name, table_name))
        eraseDetachedDependency(collection_name, entry_database_name, entry_table_name);
}

}
