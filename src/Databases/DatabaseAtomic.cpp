#include <base/pathToString.h>
#include <filesystem>
#include <thread>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseMetadataDiskSettings.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/IDiskTransaction.h>
#include <Disks/IStoragePolicy.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/Context.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <base/isSharedPtrUnique.h>
#include <Common/PoolId.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/atomicRename.h>
#include <Common/logger_useful.h>
#include <Common/AsyncLoader.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Interpreters/ProcessList.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool check_referential_table_dependencies;
    extern const SettingsBool check_table_dependencies;
    extern const SettingsBool fsync_metadata;
}

namespace FailPoints
{
    extern const char rename_database_after_dependency_check[];
}

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int DATABASE_NOT_EMPTY;
    extern const int NOT_IMPLEMENTED;
    extern const int FILE_ALREADY_EXISTS;
    extern const int INCORRECT_QUERY;
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int UNFINISHED;
    extern const int CORRUPTED_DATA;
}


namespace DatabaseMetadataDiskSetting
{
extern const DatabaseMetadataDiskSettingsString disk;
}

namespace
{

constexpr auto exchange_tmp_suffix = ".tmp_exchange";
constexpr auto exchange_record_suffix = ".exchange";
constexpr auto exchange_record_header = "exchange v1";

/// The two metadata files of an exchange and their contents after it.
struct ExchangeRecord
{
    String old_path;
    String new_path;
    String old_path_content;
    String new_path_content;
};

/// `dir/a.sql` -> `dir/.a.sql.exchange`: listings of metadata directories skip names starting with a dot.
String exchangeRecordPath(const String & metadata_file_path)
{
    const fs::path path = pathFromString(metadata_file_path);
    return pathToGenericString(path.parent_path() / pathFromString("." + pathToGenericString(path.filename()) + exchange_record_suffix));
}

String serializeExchangeRecord(const ExchangeRecord & record)
{
    WriteBufferFromOwnString out;
    writeString(exchange_record_header, out);
    writeChar('\n', out);
    for (const auto * field : {&record.old_path, &record.new_path, &record.old_path_content, &record.new_path_content})
    {
        writeEscapedString(*field, out);
        writeChar('\n', out);
    }
    return out.str();
}

std::optional<ExchangeRecord> parseExchangeRecord(const String & content)
{
    ReadBufferFromString in(content);
    ExchangeRecord record;
    try
    {
        if (!checkString(exchange_record_header, in) || !checkChar('\n', in))
            return {};
        for (auto * field : {&record.old_path, &record.new_path, &record.old_path_content, &record.new_path_content})
        {
            readEscapedString(*field, in);
            if (!checkChar('\n', in))
                return {};
        }
    }
    catch (const Exception &)
    {
        return {};
    }
    if (!in.eof() || record.old_path.empty() || record.new_path.empty())
        return {};
    return record;
}

/// Best effort: a leftover record is skipped by every listing and acted on only together with its temporary file.
void tryRemoveExchangeRecord(const DiskPtr & disk, const String & path, const LoggerPtr & log, const String * only_if_content = nullptr)
{
    try
    {
        if (only_if_content && (!disk->existsFile(path) || readMetadataFile(disk, path) != *only_if_content))
            return;
        disk->removeFileIfExists(path);
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot remove {}", path));
    }
}

bool mayExist(const DiskPtr & disk, const String & path) noexcept
{
    try
    {
        return disk->existsFile(path);
    }
    catch (...)
    {
        /// Ok: an unknown answer counts as "may exist".
        return true;
    }
}

Strings writeExchangeRecords(const DiskPtr & disk, const String & old_path, const String & new_path, ContextPtr local_context)
{
    const bool fsync = local_context->getSettingsRef()[Setting::fsync_metadata];
    const String old_content = readMetadataFile(disk, old_path);
    const String new_content = readMetadataFile(disk, new_path);
    const String record = serializeExchangeRecord(
        {.old_path = old_path, .new_path = new_path, .old_path_content = new_content, .new_path_content = old_content});

    /// A copy in the other database's directory, in case that database is loaded first.
    Strings record_paths{exchangeRecordPath(old_path)};
    if (pathFromString(old_path).parent_path() != pathFromString(new_path).parent_path())
        record_paths.push_back(exchangeRecordPath(new_path));
    for (const auto & path : record_paths)
        writeMetadataFile(disk, path + ".tmp", record, fsync);
    for (const auto & path : record_paths)
        disk->replaceFile(path + ".tmp", path);
    return record_paths;
}

}

class AtomicDatabaseTablesSnapshotIterator final : public DatabaseTablesSnapshotIterator
{
public:
    explicit AtomicDatabaseTablesSnapshotIterator(DatabaseTablesSnapshotIterator && base) noexcept
        : DatabaseTablesSnapshotIterator(std::move(base))
    {
    }
    [[nodiscard]] UUID uuid() const override { return table()->getStorageID().uuid; }
};

DatabaseAtomic::DatabaseAtomic(
    const String & name_,
    String metadata_path_,
    UUID uuid,
    const String & logger_name,
    ContextPtr context_,
    DatabaseMetadataDiskSettings database_metadata_disk_settings_)
    : DatabaseOrdinary(
        name_,
        metadata_path_,
        pathToGenericString(DatabaseCatalog::getStoreDirPath() / ""),
        logger_name,
        context_,
        std::move(database_metadata_disk_settings_))
    , path_to_table_symlinks(DatabaseCatalog::getDataDirPath(name_) / "")
    , path_to_metadata_symlink(DatabaseCatalog::getMetadataDirPath(name_))
    , db_uuid(uuid)
{
    chassert(db_uuid != UUIDHelpers::Nil);
}

DatabaseAtomic::DatabaseAtomic(
    const String & name_, String metadata_path_, UUID uuid, ContextPtr context_, DatabaseMetadataDiskSettings database_metadata_disk_settings_)
    : DatabaseAtomic(name_, std::move(metadata_path_), uuid, "DatabaseAtomic (" + name_ + ")", context_, std::move(database_metadata_disk_settings_))
{
}

bool DatabaseAtomic::supportsAtomicTableReplacement() const
{
    return true;
}

void DatabaseAtomic::createDirectories()
{
    std::lock_guard lock(mutex);
    createDirectoriesUnlocked();
}

void DatabaseAtomic::createDirectoriesUnlocked()
{
    auto db_disk = getDisk();

    DatabaseOnDisk::createDirectoriesUnlocked();
    db_disk->createDirectories(pathToGenericString(DatabaseCatalog::getMetadataDirPath()));
    if (db_disk->isSymlinkSupported())
        db_disk->createDirectories(pathToGenericString(path_to_table_symlinks));
    tryCreateMetadataSymlink();
}

String DatabaseAtomic::getTableDataPath(const String & table_name) const
{
    std::lock_guard lock(mutex);
    auto it = table_name_to_path.find(table_name);
    if (it == table_name_to_path.end())
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} not found in database {}", table_name, database_name);
    chassert(it->second != data_path && !it->second.empty());
    return it->second;
}

String DatabaseAtomic::getTableDataPath(const ASTCreateQuery & query) const
{
    auto tmp = data_path + DatabaseCatalog::getPathForUUID(query.uuid);
    chassert(tmp != data_path && !tmp.empty());
    return tmp;
}

void DatabaseAtomic::drop(ContextPtr)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::drop");
    waitDatabaseStarted();
    {
        std::lock_guard lock(mutex);
        chassert(tables.empty());
    }

    auto db_disk = getDisk();
    try
    {
        if (db_disk->isSymlinkSupported() && !db_disk->isReadOnly())
        {
            db_disk->removeFileIfExists(pathToGenericString(path_to_metadata_symlink));
            db_disk->removeRecursive(pathToGenericString(path_to_table_symlinks));
        }
    }
    catch (...)
    {
        LOG_WARNING(log, getCurrentExceptionMessageAndPattern(/* with_stacktrace */ true));
    }
    if (!db_disk->isReadOnly())
        db_disk->removeRecursive(getMetadataPath());
}

void DatabaseAtomic::attachTable(ContextPtr /* context_ */, const String & name, const StoragePtr & table, const String & relative_table_path)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::attachTable");
    chassert(relative_table_path != data_path && !relative_table_path.empty());
    DetachedTables not_in_use;
    std::lock_guard lock(mutex);
    createDirectoriesUnlocked();
    not_in_use = cleanupDetachedTables();
    auto table_id = table->getStorageID();
    assertDetachedTableNotInUse(table_id.uuid);
    DatabaseOrdinary::attachTableUnlocked(name, table);
    table_name_to_path.emplace(std::make_pair(name, relative_table_path));
}

StoragePtr DatabaseAtomic::detachTable(ContextPtr /* context */, const String & name)
{
    ensurePopulated();

    // it is important to call the destructors of not_in_use without
    // locked mutex to avoid potential deadlock.
    DetachedTables not_in_use;
    StoragePtr detached_table;
    {
        std::lock_guard lock(mutex);
        assertNoUnfinishedExchangeUnlocked();
        detached_table = DatabaseOrdinary::detachTableUnlocked(name);
        table_name_to_path.erase(name);
        detached_tables.emplace(detached_table->getStorageID().uuid, detached_table);
        not_in_use = cleanupDetachedTables();
    }

    if (!not_in_use.empty())
    {
        not_in_use.clear();
        LOG_DEBUG(log, "Finished removing not used detached tables");
    }

    return detached_table;
}

void DatabaseAtomic::dropTable(ContextPtr local_context, const String & table_name, bool sync)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::dropTable");
    waitDatabaseStarted();
    auto table = tryGetTable(table_name, local_context);
    /// Remove the inner table (if any) to avoid deadlock
    /// (due to attempt to execute DROP from the worker thread)
    if (table)
        table->dropInnerTableIfAny(sync, local_context);
    else
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist", backQuote(getDatabaseName()), backQuote(table_name));

    dropTableImpl(local_context, table_name, sync);
}

void DatabaseAtomic::dropTableImpl(ContextPtr local_context, const String & table_name, bool sync)
{
    String table_metadata_path = getObjectMetadataPath(table_name);
    String table_metadata_path_drop;
    StoragePtr table;
    auto db_disk = getDisk();
    {
        std::lock_guard lock(mutex);
        assertNoUnfinishedExchangeUnlocked();
        table = getTableUnlocked(table_name);
        table_metadata_path_drop = DatabaseCatalog::instance().getPathForDroppedMetadata(table->getStorageID());

        db_disk->createDirectories(pathToGenericString(pathFromString(table_metadata_path_drop).parent_path()));

        auto txn = local_context->getZooKeeperMetadataTransaction();
        if (txn && !local_context->isInternalSubquery())
            txn->commit();      /// Commit point (a sort of) for Replicated database

        /// NOTE: replica will be lost if server crashes before the following rename
        /// We apply changes in ZooKeeper before applying changes in local metadata file
        /// to reduce probability of failures between these operations
        /// (it's more likely to lost connection, than to fail before applying local changes).
        /// TODO better detection and recovery

        db_disk->replaceFile(table_metadata_path, table_metadata_path_drop); /// Mark table as dropped
        DatabaseOrdinary::detachTableUnlocked(table_name);  /// Should never throw
        table_name_to_path.erase(table_name);
        snapshot_detached_tables.erase(table_name);
    }

    if (table->storesDataOnDisk())
        tryRemoveSymlink(table_name);

    /// Notify DatabaseCatalog that table was dropped. It will remove table data in background.
    /// Cleanup is performed outside of database to allow easily DROP DATABASE without waiting for cleanup to complete.
    DatabaseCatalog::instance().enqueueDroppedTableCleanup(table->getStorageID(), table, db_disk, table_metadata_path_drop, sync);
}

ASTPtr DatabaseAtomic::tryGetCreateQueryOfTableFailedToLoad(const String & name) const
{
    LoadTaskPtr task;
    {
        std::lock_guard lock(mutex);
        auto it = load_table.find(name);
        if (it == load_table.end())
            return nullptr;
        task = it->second;
    }

    waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task, /*no_throw*/ true);

    {
        std::lock_guard lock(mutex);
        if (tables.contains(name))
            return nullptr;
    }

    auto create_query = getCreateQueryFromMetadata(name, /*throw_on_error*/ true);
    chassert(create_query->as<const ASTCreateQuery &>().uuid != UUIDHelpers::Nil);
    return create_query;
}

void DatabaseAtomic::dropTableFailedToLoad(ContextPtr /*context*/, const String & table_name, bool /*sync*/)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::dropTableFailedToLoad");
    waitDatabaseStarted();
    auto create_query = tryGetCreateQueryOfTableFailedToLoad(table_name);
    if (!create_query)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist", backQuote(getDatabaseName()), backQuote(table_name));

    StorageID table_id(getDatabaseName(), table_name, create_query->as<const ASTCreateQuery &>().uuid);
    chassert(DatabaseCatalog::instance().hasUUIDMapping(table_id.uuid));

    String table_metadata_path = getObjectMetadataPath(table_name);
    String table_metadata_path_drop = DatabaseCatalog::instance().getPathForDroppedMetadata(table_id);
    auto db_disk = getDisk();
    {
        std::lock_guard lock(mutex);
        assertNoUnfinishedExchangeUnlocked();
        db_disk->createDirectories(pathToGenericString(pathFromString(table_metadata_path_drop).parent_path()));
        db_disk->replaceFile(table_metadata_path, table_metadata_path_drop); /// Mark table as dropped
        eraseAsyncLoadState(table_name);
    }

    tryRemoveSymlink(table_name);

    /// No delay: a table that cannot be loaded cannot be undropped either.
    DatabaseCatalog::instance().enqueueDroppedTableCleanup(table_id, nullptr, db_disk, table_metadata_path_drop, /*ignore_delay*/ true);
}

void DatabaseAtomic::detachTableFailedToLoad(ContextPtr query_context, const String & table_name, bool permanently)
{
    if (permanently)
        waitDatabaseStarted();
    auto create_query = tryGetCreateQueryOfTableFailedToLoad(table_name);
    if (!create_query)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist", backQuote(getDatabaseName()), backQuote(table_name));

    SnapshotDetachedTable snapshot{
        .database = getDatabaseName(),
        .table = table_name,
        .uuid = create_query->as<const ASTCreateQuery &>().uuid,
        .metadata_path = getObjectMetadataPath(table_name),
        .is_permanently = false};
    {
        std::lock_guard lock(mutex);
        assertNoUnfinishedExchangeUnlocked();
        snapshot_detached_tables.emplace(table_name, std::move(snapshot));
        eraseAsyncLoadState(table_name);
    }

    if (permanently)
        markTableDetachedPermanently(query_context, table_name);
}

void DatabaseAtomic::renameTable(ContextPtr local_context, const String & table_name, IDatabase & to_database,
                                 const String & to_table_name, bool exchange, bool dictionary)
    TSA_NO_THREAD_SAFETY_ANALYSIS   /// TSA does not support conditional locking
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::renameTable");
    if (!typeidEquals(typeid(*this), typeid(to_database)))
    {
        if (typeid_cast<DatabaseOrdinary *>(&to_database))
        {
            /// Allow moving tables between Atomic and Ordinary (with table lock)
            DatabaseOnDisk::renameTable(local_context, table_name, to_database, to_table_name, exchange, dictionary);
            return;
        }

        if (!allowMoveTableToOtherDatabaseEngine(to_database))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Moving tables between databases of different engines is not supported");
    }

    std::string message;
    if (exchange && !supportsAtomicRename(&message))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "RENAME EXCHANGE is not supported because exchanging files is not supported by the OS ({})", message);

    createDirectories();
    waitDatabaseStarted();

    auto & other_db = dynamic_cast<DatabaseAtomic &>(to_database);
    bool inside_database = this == &other_db;

    ensurePopulated();
    if (!inside_database)
        other_db.ensurePopulated();

    if (!inside_database)
    {
        other_db.createDirectories();
        other_db.waitDatabaseStarted();
    }

    String old_metadata_path = getObjectMetadataPath(table_name);
    String new_metadata_path = to_database.getObjectMetadataPath(to_table_name);

    auto detach = [](DatabaseAtomic & db, const String & table_name_, bool has_symlink) TSA_REQUIRES(db.mutex)
    {
        auto it = db.table_name_to_path.find(table_name_);
        String table_data_path_saved;
        /// Path can be not set for DDL dictionaries, but it does not matter for StorageDictionary.
        if (it != db.table_name_to_path.end())
            table_data_path_saved = it->second;
        chassert(!table_data_path_saved.empty());
        db.tables.erase(table_name_);
        db.table_name_to_path.erase(table_name_);
        /// This path bypasses detachTableUnlocked, so clear stale async-load names
        /// here too, otherwise getAllTableNames keeps suggesting the old name (#91777).
        db.eraseAsyncLoadState(table_name_);
        if (has_symlink)
            db.tryRemoveSymlink(table_name_);
        return table_data_path_saved;
    };

    /// The symlink is created after the database mutexes are released (see `create_symlink`), as in `commitCreateTable`.
    auto attach = [](DatabaseAtomic & db, const String & table_name_, const String & table_data_path_, const StoragePtr & table_) TSA_REQUIRES(db.mutex)
    {
        db.tables.emplace(table_name_, table_);
        if (table_data_path_.empty())
            return;
        db.table_name_to_path.emplace(table_name_, table_data_path_);
    };

    /// Asking a lazily loaded table for its data paths loads it, and loading a table can resolve other tables of
    /// the same database (e.g. a subquery in a `TTL` expression), which needs the database mutex again.
    auto create_symlink = [](DatabaseAtomic & db, const String & table_data_path_, const StoragePtr & table_)
    {
        if (!table_data_path_.empty() && table_->storesDataOnDisk())
            db.tryCreateSymlink(table_);
    };

    auto assert_can_move_mat_view = [inside_database](const StoragePtr & table_)
    {
        if (inside_database)
            return;
        if (const auto * mv = dynamic_cast<const StorageMaterializedView *>(table_.get()))
            if (mv->hasInnerTable())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot move MaterializedView with inner table to other database");
        if (const auto * ts = dynamic_cast<const StorageTimeSeries *>(table_.get()))
            if (ts->hasInnerTables())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot move TimeSeries table with inner tables to other database");
    };

    String table_data_path;
    String other_table_data_path;

    if (inside_database && table_name == to_table_name)
        return;

    std::unique_lock<std::mutex> db_lock;
    std::unique_lock<std::mutex> other_db_lock;
    if (inside_database)
        db_lock = std::unique_lock{mutex};
    else if (this < &other_db)
    {
        db_lock = std::unique_lock{mutex};
        other_db_lock = std::unique_lock{other_db.mutex};
    }
    else
    {
        other_db_lock = std::unique_lock{other_db.mutex};
        db_lock = std::unique_lock{mutex};
    }

    assertNoUnfinishedExchangeUnlocked();
    if (!inside_database)
        other_db.assertNoUnfinishedExchangeUnlocked();

    if (!exchange)
        other_db.checkMetadataFilenameAvailabilityUnlocked(to_table_name);

    StoragePtr table = getTableUnlocked(table_name);

    if (dictionary && !table->isDictionary())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Use RENAME/EXCHANGE TABLE (instead of RENAME/EXCHANGE DICTIONARY) for tables");

    StorageID old_table_id = table->getStorageID();
    StorageID new_table_id = {other_db.database_name, to_table_name, old_table_id.uuid};
    table->checkTableCanBeRenamed({new_table_id});
    assert_can_move_mat_view(table);
    StoragePtr other_table;
    StorageID other_table_new_id = StorageID::createEmpty();
    if (exchange)
    {
        other_table = other_db.getTableUnlocked(to_table_name);
        if (dictionary && !other_table->isDictionary())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Use RENAME/EXCHANGE TABLE (instead of RENAME/EXCHANGE DICTIONARY) for tables");
        other_table_new_id = {database_name, table_name, other_table->getStorageID().uuid};
        other_table->checkTableCanBeRenamed(other_table_new_id);
        assert_can_move_mat_view(other_table);
    }

    /// Check the destination `max_tables` quota only after the source table has been resolved
    /// and validated, so that a full destination does not mask `UNKNOWN_TABLE` and other
    /// source-side errors. An exchange does not change the number of tables.
    if (!inside_database && !exchange)
        other_db.checkTablesLimitUnlocked();

    auto db_disk = getDisk();
    const bool exchange_with_records = exchange && dynamic_cast<const DiskObjectStorage *>(db_disk.get());
    Strings exchange_records;
    /// Before the commit point, so that nothing is added between it and the moves.
    if (exchange_with_records)
        exchange_records = writeExchangeRecords(db_disk, old_metadata_path, new_metadata_path, local_context);

    /// Table renaming actually begins here
    auto txn = local_context->getZooKeeperMetadataTransaction();
    if (txn && !local_context->isInternalSubquery())
        txn->commit();     /// Commit point (a sort of) for Replicated database

    /// NOTE: replica will be lost if server crashes before the following rename
    /// TODO better detection and recovery
    if (exchange_with_records)
        exchangeMetadataFiles(other_db, db_disk, old_metadata_path, new_metadata_path, exchange_records);
    else if (exchange)
        db_disk->renameExchange(old_metadata_path, new_metadata_path);
    else
        db_disk->moveFile(old_metadata_path, new_metadata_path);

    /// After metadata was successfully moved, the following methods should not throw (if they do, it's a logical error)
    table_data_path = detach(*this, table_name, table->storesDataOnDisk());
    if (exchange)
        other_table_data_path = detach(other_db, to_table_name, other_table->storesDataOnDisk());

    table->renameInMemory(new_table_id);
    if (exchange)
        other_table->renameInMemory(other_table_new_id);

    if (!inside_database)
    {
        DatabaseCatalog::instance().updateUUIDMapping(old_table_id.uuid, other_db.shared_from_this(), table);
        if (exchange)
            DatabaseCatalog::instance().updateUUIDMapping(other_table->getStorageID().uuid, shared_from_this(), other_table);
    }

    attach(other_db, to_table_name, table_data_path, table);
    if (exchange)
        attach(*this, table_name, other_table_data_path, other_table);

    if (db_lock)
        db_lock.unlock();
    if (other_db_lock)
        other_db_lock.unlock();

    create_symlink(other_db, table_data_path, table);
    if (exchange)
        create_symlink(*this, other_table_data_path, other_table);
}

void DatabaseAtomic::exchangeMetadataFiles(
    DatabaseAtomic & other_db, const DiskPtr & disk, const String & old_path, const String & new_path, const Strings & record_paths)
{
    const String tmp_path = old_path + exchange_tmp_suffix;
    try
    {
        auto transaction = disk->createTransaction();
        transaction->moveFile(old_path, tmp_path);
        transaction->moveFile(new_path, old_path);
        transaction->moveFile(tmp_path, new_path);
        transaction->commit();
    }
    catch (...)
    {
        if (mayExist(disk, tmp_path))
        {
            unfinished_exchange = fmt::format("{} and {}", old_path, new_path);
            other_db.unfinished_exchange = unfinished_exchange;
        }
        throw;
    }

    for (const auto & path : record_paths)
        tryRemoveExchangeRecord(disk, path, log);
}

void DatabaseAtomic::commitCreateTable(const ASTCreateQuery & query, const StoragePtr & table,
                                       const String & table_metadata_tmp_path, const String & table_metadata_path,
                                       const String & statement, ContextPtr query_context)
{
    auto db_disk = getDisk();

    createDirectories();
    DetachedTables not_in_use;
    auto table_data_path = getTableDataPath(query);
    try
    {
        std::lock_guard lock{mutex};
        if (query.getDatabase() != database_name)
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database was renamed to `{}`, cannot create table in `{}`",
                            database_name, query.getDatabase());
        assertNoUnfinishedExchangeUnlocked();
        /// Do some checks before renaming file from .tmp to .sql
        not_in_use = cleanupDetachedTables();
        assertDetachedTableNotInUse(query.uuid);
        chassert(DatabaseCatalog::instance().hasUUIDMapping(query.uuid));

        auto txn = query_context->getZooKeeperMetadataTransaction();
        if (txn && !query_context->isInternalSubquery())
            txn->commit();     /// Commit point (a sort of) for Replicated database

        /// NOTE: replica will be lost if server crashes before the following renameNoReplace(...)
        /// TODO better detection and recovery

        /// It throws if `table_metadata_path` already exists (it's possible if table was detached)
        if (table_metadata_tmp_path.empty())
        {
            if (db_disk->existsFileOrDirectory(table_metadata_path))
                throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "File {} already exists", table_metadata_path);
            writeMetadataFile(db_disk, table_metadata_path, statement, query_context->getSettingsRef()[Setting::fsync_metadata]); /// Commit point (a sort of)
        }
        else
        {
            db_disk->moveFile(table_metadata_tmp_path, table_metadata_path); /// Commit point (a sort of)
        }
        attachTableUnlocked(query.getTable(), table);   /// Should never throw
        table_name_to_path.emplace(query.getTable(), table_data_path);
    }
    catch (...)
    {
        if (!table_metadata_tmp_path.empty())
            db_disk->removeFileIfExists(table_metadata_tmp_path);
        throw;
    }
    if (table->storesDataOnDisk())
        tryCreateSymlink(table);
}

void DatabaseAtomic::commitAlterTable(const StorageID & table_id, const String & table_metadata_tmp_path, const String & table_metadata_path,
                                      const String & /*statement*/, ContextPtr query_context)
{
    auto db_disk = getDisk();

    bool check_file_exists = true;
    SCOPE_EXIT({
        if (check_file_exists)
            db_disk->removeFileIfExists(table_metadata_tmp_path);
    });

    std::lock_guard lock{mutex};
    assertNoUnfinishedExchangeUnlocked();
    auto actual_table_id = getTableUnlocked(table_id.table_name)->getStorageID();

    if (table_id.uuid != actual_table_id.uuid)
        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "Cannot alter table because it was renamed");

    auto txn = query_context->getZooKeeperMetadataTransaction();
    if (txn && !query_context->isInternalSubquery())
        txn->commit();      /// Commit point (a sort of) for Replicated database

    /// NOTE: replica will be lost if server crashes before the following rename
    /// TODO better detection and recovery

    check_file_exists = db_disk->renameExchangeIfSupported(table_metadata_tmp_path, table_metadata_path);
    if (!check_file_exists)
        db_disk->replaceFile(table_metadata_tmp_path, table_metadata_path);
}

void DatabaseAtomic::assertDetachedTableNotInUse(const UUID & uuid)
{
    /// Without this check the following race is possible since table RWLocks are not used:
    /// 1. INSERT INTO table ...;
    /// 2. DETACH TABLE table; (INSERT still in progress, it holds StoragePtr)
    /// 3. ATTACH TABLE table; (new instance of Storage with the same UUID is created, instances share data on disk)
    /// 4. INSERT INTO table ...; (both Storage instances writes data without any synchronization)
    /// To avoid it, we remember UUIDs of detached tables and does not allow ATTACH table with such UUID until detached instance still in use.
    if (detached_tables.contains(uuid))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Cannot attach table with UUID {}, "
                        "because it was detached but still used by some query. Retry later.", uuid);
}

void DatabaseAtomic::assertNoUnfinishedExchangeUnlocked() const
{
    if (!unfinished_exchange.empty())
        throw Exception(ErrorCodes::UNFINISHED, "An exchange of {} in database {} failed and was not rolled back; restart the server to finish it",
                        unfinished_exchange, backQuote(database_name));
}

void DatabaseAtomic::setDetachedTableNotInUseForce(const UUID & uuid)
{
    std::lock_guard lock{mutex};
    detached_tables.erase(uuid);
}

DatabaseAtomic::DetachedTables DatabaseAtomic::cleanupDetachedTables()
{
    DetachedTables not_in_use;
    if (detached_tables.empty())
        return not_in_use;
    auto it = detached_tables.begin();
    LOG_DEBUG(log, "There are {} detached tables. Start searching non used tables.", detached_tables.size());
    while (it != detached_tables.end())
    {
        if (isSharedPtrUnique(it->second))
        {
            not_in_use.emplace(it->first, it->second);
            it = detached_tables.erase(it);
        }
        else
            ++it;
    }
    LOG_DEBUG(log, "Found {} non used tables in detached tables.", not_in_use.size());
    /// It should be destroyed in caller with released database mutex
    return not_in_use;
}

void DatabaseAtomic::assertCanBeDetached(bool cleanup)
{
    if (cleanup)
    {
        DetachedTables not_in_use;
        {
            std::lock_guard lock(mutex);
            not_in_use = cleanupDetachedTables();
        }
    }
    std::lock_guard lock(mutex);
    if (!detached_tables.empty())
        throw Exception(ErrorCodes::DATABASE_NOT_EMPTY, "Database {} cannot be detached, because some tables are still in use. "
                        "Retry later.", backQuoteIfNeed(database_name));
}

DatabaseTablesIteratorPtr
DatabaseAtomic::getTablesIterator(ContextPtr local_context, const IDatabase::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    auto base_iter = DatabaseOrdinary::getTablesIterator(local_context, filter_by_table_name, skip_not_loaded);
    return std::make_unique<AtomicDatabaseTablesSnapshotIterator>(std::move(typeid_cast<DatabaseTablesSnapshotIterator &>(*base_iter)));
}

UUID DatabaseAtomic::tryGetTableUUID(const String & table_name) const
{
    if (auto table = tryGetTable(table_name, getContext()))
        return table->getStorageID().uuid;
    return UUIDHelpers::Nil;
}

void DatabaseAtomic::beforeLoadingMetadata(ContextMutablePtr /*context*/, LoadingStrictnessLevel mode)
{
    auto db_disk = getDisk();

    if (mode != LoadingStrictnessLevel::FORCE_RESTORE)
        return;

    if (!db_disk->isSymlinkSupported())
        return;

    // When `db_disk` is a `DiskLocal` object, `existsDirectory` will return false if the input path is a symlink.
    // So we use `existsFileOrDirectory` here to check if the symlink exists.
    if (!db_disk->existsFileOrDirectory(pathToGenericString(path_to_table_symlinks)))
        return;

    /// Recreate symlinks to table data dirs in case of force restore, because some of them may be broken
    for (const auto it = db_disk->iterateDirectory(pathToGenericString(path_to_table_symlinks)); it->isValid(); it->next())
    {
        auto table_path = pathFromString(it->path());
        if (table_path.filename().empty())
            table_path = table_path.parent_path();
        if (!db_disk->isSymlink(pathToGenericString(table_path)))
        {
            throw Exception(
                ErrorCodes::ABORTED, "'{}' is not a symlink. Atomic database should contains only symlinks.", pathToGenericString(table_path));
        }

        db_disk->removeFileIfExists(pathToGenericString(table_path));
    }
}

void DatabaseAtomic::loadTablesMetadata(ContextPtr local_context, ParsedTablesMetadata & metadata, bool is_startup)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::loadTablesMetadata");
    finishInterruptedExchanges();
    DatabaseOrdinary::loadTablesMetadata(local_context, metadata, is_startup);
}

void DatabaseAtomic::finishInterruptedExchanges() const
{
    auto db_disk = getDisk();
    const String metadata_dir = getMetadataPath();
    if (db_disk->isReadOnly() || !db_disk->existsDirectory(metadata_dir))
        return;

    const String record_file_suffix = String(".sql") + exchange_record_suffix;
    Strings record_files;
    Strings record_tmp_files;
    for (const auto it = db_disk->iterateDirectory(metadata_dir); it->isValid(); it->next())
    {
        const String file_name = it->name();
        if (!file_name.starts_with('.'))
            continue;
        if (file_name.ends_with(record_file_suffix))
            record_files.push_back(pathToGenericString(pathFromString(metadata_dir) / pathFromString(file_name)));
        else if (file_name.ends_with(record_file_suffix + ".tmp"))
            record_tmp_files.push_back(pathToGenericString(pathFromString(metadata_dir) / pathFromString(file_name)));
    }

    /// A record is complete before its exchange begins, so a leftover temporary one belongs to an exchange that did not begin.
    for (const auto & record_tmp_file : record_tmp_files)
        tryRemoveExchangeRecord(db_disk, record_tmp_file, log);

    const bool fsync = getContext()->getSettingsRef()[Setting::fsync_metadata];
    for (const auto & record_file : record_files)
    {
        const String content = readMetadataFile(db_disk, record_file);
        const auto record = parseExchangeRecord(content);
        if (!record || (record_file != exchangeRecordPath(record->old_path) && record_file != exchangeRecordPath(record->new_path)))
        {
            LOG_WARNING(log, "{} is not an exchange record, leaving it as is", record_file);
            continue;
        }

        /// A copy is acted on only while the record at the first file's path is the same.
        const String primary_file = exchangeRecordPath(record->old_path);
        if (record_file != primary_file && (!db_disk->existsFile(primary_file) || readMetadataFile(db_disk, primary_file) != content))
        {
            tryRemoveExchangeRecord(db_disk, record_file, log);
            continue;
        }

        /// The temporary file exists only between the first and the last move.
        const String tmp_path = record->old_path + exchange_tmp_suffix;
        if (db_disk->existsFile(tmp_path))
        {
            for (const auto & path : {record->old_path, record->new_path})
            {
                if (db_disk->existsFile(path))
                {
                    const String current = readMetadataFile(db_disk, path);
                    if (current != record->old_path_content && current != record->new_path_content)
                        throw Exception(ErrorCodes::CORRUPTED_DATA,
                            "Cannot finish the interrupted exchange of {} and {} recorded in {}: {} has neither of the recorded contents, "
                            "temporary file {} is left as is", record->old_path, record->new_path, record_file, path, tmp_path);
                }
            }

            writeMetadataFile(db_disk, record->old_path + ".tmp", record->old_path_content, fsync);
            db_disk->replaceFile(record->old_path + ".tmp", record->old_path);
            writeMetadataFile(db_disk, record->new_path + ".tmp", record->new_path_content, fsync);
            db_disk->replaceFile(record->new_path + ".tmp", record->new_path);
            db_disk->removeFile(tmp_path);
            LOG_WARNING(log, "Finished the interrupted exchange of {} and {}", record->old_path, record->new_path);
        }

        tryRemoveExchangeRecord(db_disk, primary_file, log);
        const String copy_file = exchangeRecordPath(record->new_path);
        if (copy_file != primary_file)
            tryRemoveExchangeRecord(db_disk, copy_file, log, &content);
    }
}

LoadTaskPtr DatabaseAtomic::startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode)
{
    auto db_disk = getDisk();

    auto base = DatabaseOrdinary::startupDatabaseAsync(async_loader, std::move(startup_after), mode);
    auto job = makeLoadJob(
        base->goals(),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup Atomic database {}", getDatabaseName()),
        [this, mode, db_disk](AsyncLoader &, const LoadJobPtr &)
        {
            if (mode != LoadingStrictnessLevel::FORCE_RESTORE)
                return;
            NameToPathMap table_names;
            {
                std::lock_guard lock{mutex};
                table_names = table_name_to_path;
            }
            if (db_disk->isSymlinkSupported())
                db_disk->createDirectories(pathToGenericString(path_to_table_symlinks));
            for (const auto & table : table_names)
            {
                /// All tables in database should be loaded at this point
                StoragePtr table_ptr = tryGetTable(table.first, getContext());
                if (table_ptr)
                {
                    if (table_ptr->storesDataOnDisk())
                        tryCreateSymlink(table_ptr, true);
                }
                else
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is not loaded before database startup", table.first);
            }
        });
    std::scoped_lock lock(mutex);
    return startup_atomic_database_task = makeLoadTask(async_loader, {job});
}

void DatabaseAtomic::waitDatabaseStarted() const
{
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        task = startup_atomic_database_task;
    }
    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task, false);
}

void DatabaseAtomic::stopLoading()
{
    LoadTaskPtr stop_atomic_database;
    {
        std::scoped_lock lock(mutex);
        stop_atomic_database.swap(startup_atomic_database_task);
    }
    stop_atomic_database.reset();
    DatabaseOrdinary::stopLoading();
}

void DatabaseAtomic::tryCreateSymlink(const StoragePtr & table, bool if_data_path_exist)
{
    auto db_disk = getDisk();

    if (!db_disk->isSymlinkSupported())
        return;

    if (table->getDataPaths().empty())
        return;

    const auto table_data_path = pathFromString(table->getDataPaths().front()).lexically_normal();

    try
    {
        String table_name = table->getStorageID().getTableName();

        if (!table->storesDataOnDisk())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} doesn't have data path to create symlink", table_name);

        String link = pathToGenericString(path_to_table_symlinks / escapeForFileName(table_name));

        LOG_DEBUG(
            log,
            "Trying to create a symlink for table {}, data_path {}, link {}",
            table->getStorageID().getNameForLogs(),
            table_data_path,
            link);

        /// If it already points where needed.
        if (db_disk->equivalentNoThrow(pathToGenericString(table_data_path), link))
            return;

        if (if_data_path_exist && !db_disk->existsFileOrDirectory(data_path))
            return;

        db_disk->createDirectorySymlink(pathToGenericString(table_data_path), link);
    }
    catch (...)
    {
        LOG_WARNING(log, getCurrentExceptionMessageAndPattern(/* with_stacktrace */ true));
    }
}

void DatabaseAtomic::tryRemoveSymlink(const String & table_name)
{
    auto db_disk = getDisk();

    if (!db_disk->isSymlinkSupported())
        return;

    try
    {
        String path = pathToGenericString(path_to_table_symlinks / escapeForFileName(table_name));
        db_disk->removeFileIfExists(path);
    }
    catch (...)
    {
        LOG_WARNING(log, getCurrentExceptionMessageAndPattern(/* with_stacktrace */ true));
    }
}

void DatabaseAtomic::tryCreateMetadataSymlink()
{
    auto db_disk = getDisk();
    if (!db_disk->isSymlinkSupported())
        return;

    /// Symlinks in data/db_name/ directory and metadata/db_name/ are not used by ClickHouse,
    /// it's needed only for convenient introspection.
    chassert(path_to_metadata_symlink != metadata_path);
    if (db_disk->existsFileOrDirectory(pathToGenericString(path_to_metadata_symlink)))
    {
        if (!db_disk->isSymlink(pathToGenericString(path_to_metadata_symlink)))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Directory {} already exists", path_to_metadata_symlink);
    }
    else
    {
        try
        {
            /// fs::exists could return false for broken symlink
            if (db_disk->isSymlinkNoThrow(pathToGenericString(path_to_metadata_symlink)))
                db_disk->removeFileIfExists(pathToGenericString(path_to_metadata_symlink));

            LOG_DEBUG(
                log,
                "Creating directory symlink, path_to_metadata_symlink: {}, metadata_path: {}",
                path_to_metadata_symlink,
                metadata_path);

            db_disk->createDirectorySymlink(metadata_path, pathToGenericString(path_to_metadata_symlink));
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }
}

void DatabaseAtomic::checkTablesBeforeRenamingDatabaseUnlocked(
    ContextPtr query_context, const String & new_database_name, const Strings & exchanged_table_names) const
{
    /// A longer database name leaves less room for the table name in the dropped-metadata file
    /// name metadata_dropped/{db}.{table}.{uuid}.sql, so a rename can leave a table that cannot
    /// be dropped. Detached tables are checked too, because ATTACH does not re-check the length.
    for (const auto & table : tables)
        checkTableNameLengthUnlocked(new_database_name, table.first, getContext());
    for (const auto & detached_table : snapshot_detached_tables)
        checkTableNameLengthUnlocked(new_database_name, detached_table.first, getContext());

    /// The `renameInMemory` loop only notifies the storages, it does not ask them whether the new
    /// database name is acceptable. Detached tables are not asked: no storage object exists for them here.
    for (const auto & table : tables)
        table.second->checkTableCanBeRenamedByDatabaseRename(new_database_name);

    bool check_ref_deps = query_context->getSettingsRef()[Setting::check_referential_table_dependencies];
    bool check_loading_deps = !check_ref_deps && query_context->getSettingsRef()[Setting::check_table_dependencies];
    if (check_ref_deps || check_loading_deps)
    {
        /// A name that a table of the exchanged database takes stays occupied, as in `EXCHANGE TABLES`.
        for (const auto & table : tables)
            if (!std::ranges::binary_search(exchanged_table_names, table.first))
                DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed({database_name, table.first}, check_ref_deps, check_loading_deps);
    }
}

Strings DatabaseAtomic::getTableNamesUnlocked() const
{
    Strings table_names;
    table_names.reserve(tables.size());
    for (const auto & table : tables)
        table_names.push_back(table.first);
    return table_names;
}

void DatabaseAtomic::renameInMemoryUnlocked(const String & new_name)
{
    database_name = new_name;

    onDatabaseRenamed();

    for (auto & table : tables)
    {
        auto table_id = table.second->getStorageID();
        table_id.database_name = database_name;
        table.second->renameInMemory(table_id);
    }

    for (auto & [detached_table_name, snapshot] : snapshot_detached_tables)
    {
        snapshot.database = database_name;
    }

    path_to_metadata_symlink = DatabaseCatalog::getMetadataDirPath(new_name);
    path_to_table_symlinks = DatabaseCatalog::getDataDirPath(new_name) / "";
}

void DatabaseAtomic::tryRemoveMetadataSymlink()
{
    try
    {
        auto db_disk = getDisk();
        if (db_disk->isSymlinkSupported())
            db_disk->removeFileIfExists(pathToGenericString(path_to_metadata_symlink));
    }
    catch (...)
    {
        LOG_WARNING(log, getCurrentExceptionMessageAndPattern(/* with_stacktrace */ true));
    }
}

void DatabaseAtomic::renameDatabase(ContextPtr query_context, const String & new_name)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::renameDatabase");
    /// CREATE, ATTACH, DROP, DETACH and RENAME DATABASE must hold DDLGuard
    createDirectories();
    waitDatabaseStarted();
    std::lock_guard lock(mutex);
    checkTablesBeforeRenamingDatabaseUnlocked(query_context, new_name);
    Strings table_names = getTableNamesUnlocked();

    /// The rename re-keys every table of the database under the new name in the server-wide dependency
    /// graph, which can close a cycle - the simplest case being a table `db.t = Alias(<new name>, t)`,
    /// accepted at `CREATE` because the target database did not exist yet and thus becoming a
    /// self-reference. Refuse such a rename before anything is modified, the same way `RENAME TABLE`
    /// refuses it for a single table. The check is done here, under `mutex` and the exclusive database
    /// DDL lock held by the caller, so that it sees exactly the set of tables that is about to be
    /// re-keyed below: no table can be created, attached or dropped in between.
    DatabaseCatalog::instance().checkDatabaseCanBeRenamedWithNoCyclicDependencies(database_name, new_name, table_names);

    /// Lets a test hold the rename between the dependency check and the catalog rewrite, to prove
    /// that a concurrent `CREATE TABLE` cannot slip a new table into the database at this point, and
    /// that a concurrent `CREATE TABLE` in another database cannot close a cycle that this check missed.
    FailPointInjection::pauseFailPoint(FailPoints::rename_database_after_dependency_check);

    tryRemoveMetadataSymlink();

    auto old_metadata_file_path = DatabaseCatalog::getMetadataFilePath(database_name);
    auto new_metadata_file_path = DatabaseCatalog::getMetadataFilePath(new_name);
    auto default_db_disk = getContext()->getDatabaseDisk();
    default_db_disk->moveFile(pathToGenericString(old_metadata_file_path), pathToGenericString(new_metadata_file_path));

    /// `updateDatabaseName` repeats the cycle check under the same lock as the rewrite, because DDL in
    /// other databases is not excluded by our locks and may have added a dependency edge since the
    /// check above. If it refuses the rename, the catalog is untouched; put the metadata file back.
    try
    {
        DatabaseCatalog::instance().updateDatabaseName(database_name, new_name, table_names);
    }
    catch (...)
    {
        default_db_disk->moveFile(pathToGenericString(new_metadata_file_path), pathToGenericString(old_metadata_file_path));
        tryCreateMetadataSymlink();
        throw;
    }

    auto old_path_to_table_symlinks = pathToGenericString(path_to_table_symlinks);
    renameInMemoryUnlocked(new_name);

    auto db_disk = getDisk();
    if (db_disk->isSymlinkSupported())
    {
        db_disk->moveDirectory(old_path_to_table_symlinks, pathToGenericString(path_to_table_symlinks));
        tryCreateMetadataSymlink();
    }
}

void DatabaseAtomic::exchangeDatabase(ContextPtr query_context, IDatabase & other_database)
    TSA_NO_THREAD_SAFETY_ANALYSIS   /// Not every standard library annotates a lock of two mutexes
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseAtomic::exchangeDatabase");

    if (!typeidEquals(typeid(*this), typeid(other_database)))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Exchanging databases of different engines is not supported");
    auto & other = static_cast<DatabaseAtomic &>(other_database);

    std::string message;
    if (!supportsAtomicRename(&message))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXCHANGE DATABASES is not supported because exchanging files is not supported by the OS ({})", message);

    auto db_disk = getDisk();
    if (db_disk != other.getDisk())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Exchanging databases stored on different disks is not supported");

    createDirectories();
    other.createDirectories();
    waitDatabaseStarted();
    other.waitDatabaseStarted();

    /// A table that is not loaded cannot tell whether it can be exchanged, see `checkTableCanBeRenamedByDatabaseRename`.
    /// The caller holds the exclusive DDL locks of both databases, so no table is added after this.
    for (const auto * database : {this, &other})
        for (auto it = database->getTablesIterator(query_context, {}, /*skip_not_loaded=*/ false); it->isValid(); it->next())
            resolveStorageProxyLoading(it->table());

    std::scoped_lock lock(mutex, other.mutex);

    /// The same checks as in `renameDatabase`, with the same locks held by the caller for both databases.
    String name = database_name;
    String other_name = other.database_name;
    Strings table_names = getTableNamesUnlocked();
    Strings other_table_names = other.getTableNamesUnlocked();
    checkTablesBeforeRenamingDatabaseUnlocked(query_context, other_name, other_table_names);
    other.checkTablesBeforeRenamingDatabaseUnlocked(query_context, name, table_names);
    DatabaseCatalog::DatabaseRenames renames{
        {name, other_name, std::move(table_names)}, {other_name, name, std::move(other_table_names)}};
    DatabaseCatalog::instance().checkDatabasesCanBeRenamedWithNoCyclicDependencies(renames);

    /// The metadata files do not contain the database names, so exchanging them is the whole persistent change.
    auto metadata_file_path = pathToGenericString(DatabaseCatalog::getMetadataFilePath(name));
    auto other_metadata_file_path = pathToGenericString(DatabaseCatalog::getMetadataFilePath(other_name));
    auto default_db_disk = getContext()->getDatabaseDisk();
    /// The symlinks are for introspection only. They are created again below.
    tryRemoveMetadataSymlink();
    other.tryRemoveMetadataSymlink();
    try
    {
        default_db_disk->renameExchange(metadata_file_path, other_metadata_file_path);

        /// `renameDatabases` repeats the cycle check. If it refuses, the catalog is untouched. Put the metadata files back.
        try
        {
            DatabaseCatalog::instance().renameDatabases(renames, /* keep_source_view_dependencies= */ true);
        }
        catch (...)
        {
            default_db_disk->renameExchange(metadata_file_path, other_metadata_file_path);
            throw;
        }
    }
    catch (...)
    {
        tryCreateMetadataSymlink();
        other.tryCreateMetadataSymlink();
        throw;
    }

    renameInMemoryUnlocked(other_name);
    other.renameInMemoryUnlocked(name);

    if (db_disk->isSymlinkSupported())
    {
        /// The exchange is done. The symlinks are for convenience only.
        try
        {
            db_disk->renameExchange(pathToGenericString(path_to_table_symlinks), pathToGenericString(other.path_to_table_symlinks));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot exchange the directories with symlinks to tables");
        }
        tryCreateMetadataSymlink();
        other.tryCreateMetadataSymlink();
    }
}

void DatabaseAtomic::waitDetachedTableNotInUse(const UUID & uuid, std::function<void()> throw_if_cancelled)
{
    /// Table is in use while its shared_ptr counter is greater than 1.
    /// We cannot trigger condvar on shared_ptr destruction, so it's busy wait.
    LOG_DEBUG(log, "Waiting for detached table {} to be no longer in use", toString(uuid));

    unsigned iterations = 0;
    while (!DatabaseCatalog::instance().isShuttingDown())
    {
        bool found = true;
        int64_t use_count = 0;
        bool log_slow_wait = false;
        DetachedTables not_in_use;
        {
            std::lock_guard lock{mutex};
            not_in_use = cleanupDetachedTables();
            if (!detached_tables.contains(uuid))
            {
                found = false;
            }
            else if (iterations > 0 && iterations % 100 == 0)
            {
                auto it = detached_tables.find(uuid);
                if (it != detached_tables.end() && it->second)
                    use_count = it->second.use_count();
                log_slow_wait = true;
            }
        }
        /// not_in_use destroyed here (after lock released) — StoragePtrs freed without holding mutex

        if (!found)
        {
            LOG_DEBUG(log, "Detached table {} is no longer in use", toString(uuid));
            return;
        }

        /// Check cancellation after verifying the table is still tracked.
        /// This ordering avoids throwing a cancellation exception when
        /// the wait has already completed.
        if (throw_if_cancelled)
            throw_if_cancelled();

        if (log_slow_wait)
            LOG_INFO(log, "Still waiting for detached table {} to be no longer in use (use_count={}, elapsed ~{}s)",
                toString(uuid), use_count, iterations / 10);

        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        ++iterations;
    }

    /// Server is shutting down. Do one final cleanup pass — the table may have
    /// become free just before or during shutdown.
    bool still_tracked = false;
    {
        DetachedTables not_in_use;
        {
            std::lock_guard lock{mutex};
            not_in_use = cleanupDetachedTables();
            still_tracked = detached_tables.contains(uuid);
        }
    }

    if (!still_tracked)
    {
        LOG_DEBUG(log, "Detached table {} is no longer in use (resolved during shutdown)", toString(uuid));
        return;
    }

    throw Exception(ErrorCodes::UNFINISHED,
        "Did not finish waiting for detached table {} to be no longer in use "
        "because the server is shutting down", uuid);
}

void DatabaseAtomic::checkDetachedTableNotInUse(const UUID & uuid)
{
    DetachedTables not_in_use;
    std::lock_guard lock{mutex};
    not_in_use = cleanupDetachedTables();
    assertDetachedTableNotInUse(uuid);
}

void registerDatabaseAtomic(DatabaseFactory & factory);

void registerDatabaseAtomic(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        if (args.database_name.ends_with(DatabaseReplicated::BROKEN_REPLICATED_TABLES_SUFFIX))
            args.context->addOrUpdateWarningMessage(
                Context::WarningType::MAYBE_BROKEN_TABLES,
                PreformattedMessage::create(
                    "The database {} is probably created during recovering a lost replica. If it has no tables, it can be deleted. If it "
                    "has tables, it worth to check why they were considered broken.",
                    backQuoteIfNeed(args.database_name)));

        DatabaseMetadataDiskSettings database_metadata_disk_settings;
        auto * engine_define = args.create_query.storage;
        chassert(engine_define);
        database_metadata_disk_settings.loadFromQuery(
            *engine_define, args.context, args.isLoadingFromExistingMetadata(), /* stored_definition */ args.create_query.attach_short_syntax);

        return make_shared<DatabaseAtomic>(
            args.database_name, args.metadata_path, args.uuid, args.context, database_metadata_disk_settings);
    };
    factory.registerDatabase("Atomic", create_fn, SecretArgumentsSpec{}, /*features=*/{.supports_settings = true, .has_builtin_setting_fn = DatabaseMetadataDiskSettings::hasBuiltin}, Documentation{
        .description = R"DOCS_MD(
The `Atomic` engine supports non-blocking [`DROP TABLE`](#drop-detach-table) and [`RENAME TABLE`](#rename-table) queries, and atomic [`EXCHANGE TABLES`](#exchange-tables) queries. The `Atomic` database engine is used by default in open-source ClickHouse.

<Note>
On ClickHouse Cloud, the [`Shared` database engine](/products/cloud/features/infrastructure/shared-catalog#shared-database-engine) is used by default and also supports
the above mentioned operations.
</Note>

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE test [ENGINE = Atomic] [SETTINGS name = value, ...];
```

`ENGINE = Atomic` may be omitted, because it is the default. A `SETTINGS` clause may hold both settings
of the database engine (such as [`disk`](#metadata-disk) or [`max_tables`](#limiting-the-number-of-tables))
and ordinary query settings; each name is dispatched to whichever of the two it belongs to.

## Specifics and recommendations {#specifics-and-recommendations}

### Table UUID {#table-uuid}

Each table in the `Atomic` database has a persistent [UUID](/reference/data-types/uuid) and stores its data in the following directory:

```text
/clickhouse_path/store/xxx/xxxyyyyy-yyyy-yyyy-yyyy-yyyyyyyyyyyy/
```

Where `xxxyyyyy-yyyy-yyyy-yyyy-yyyyyyyyyyyy` is the UUID of the table.

By default, the UUID is generated automatically. However, users can explicitly specify the UUID when creating a table, though this is not recommended.

For example:

```sql
CREATE TABLE name UUID '28f1c61c-2970-457a-bffe-454156ddcfef' (n UInt64) ENGINE = ...;
```

<Note>
You can use the [show_table_uuid_in_table_create_query_if_not_nil](/reference/settings/session-settings/show#show_table_uuid_in_table_create_query_if_not_nil) setting to display the UUID with the `SHOW CREATE` query.
</Note>

### RENAME TABLE {#rename-table}

[`RENAME`](/reference/statements/rename) queries do not modify the UUID or move table data. These queries execute immediately and do not wait for other queries that are using the table to complete.

### DROP/DETACH TABLE {#drop-detach-table}

When using `DROP TABLE`, no data is removed. The `Atomic` engine just marks the table as dropped by moving it's metadata to `/clickhouse_path/metadata_dropped/` and notifies the background thread. The delay before the final table data deletion is specified by the [`database_atomic_delay_before_drop_table_sec`](/reference/settings/server-settings/settings/other#database_atomic_delay_before_drop_table_sec) setting.
You can specify synchronous mode using `SYNC` modifier. Use the [`database_atomic_wait_for_drop_and_detach_synchronously`](/reference/settings/session-settings/database#database_atomic_wait_for_drop_and_detach_synchronously) setting to do this. In this case `DROP` waits for running `SELECT`, `INSERT` and other queries which are using the table to finish. The table will be removed when it's not in use.

### EXCHANGE TABLES/DICTIONARIES {#exchange-tables}

The [`EXCHANGE`](/reference/statements/exchange) query swaps tables or dictionaries atomically. For instance, instead of this non-atomic operation:

```sql title="Non-atomic"
RENAME TABLE new_table TO tmp, old_table TO new_table, tmp TO old_table;
```
you can use an atomic one:

```sql title="Atomic"
EXCHANGE TABLES new_table AND old_table;
```

### ReplicatedMergeTree in atomic database {#replicatedmergetree-in-atomic-database}

For [`ReplicatedMergeTree`](/reference/engines/table-engines/mergetree-family/replication) tables, it is recommended not to specify the engine parameters for the path in ZooKeeper and the replica name. In this case, the configuration parameters [`default_replica_path`](/reference/settings/server-settings/settings/default-replica#default_replica_path) and [`default_replica_name`](/reference/settings/server-settings/settings/default-replica#default_replica_name) will be used. If you want to specify engine parameters explicitly, it is recommended to use the `{uuid}` macros. This ensures that unique paths are automatically generated for each table in ZooKeeper.

### Metadata disk {#metadata-disk}
When `disk` is specified in `SETTINGS`, the disk is used to store table metadata files.
It can name a disk from the server configuration, or define one inline with the `disk` function,
the same way a single table does:

```sql
CREATE DATABASE db SETTINGS disk = 'db_disk';
CREATE DATABASE db SETTINGS disk = disk(type = 'local', path = '/var/lib/clickhouse-disks/db_disk');
```

If unspecified, the disk defined in `database_disk.disk` is used by default.

The same `SETTINGS` clause works for `ATTACH DATABASE`, which is how a database whose metadata files
live on another disk is attached to a server. `Atomic` requires the `UUID` of the database to be given
explicitly in that case:

```sql
ATTACH DATABASE db UUID '28f1c61c-2970-457a-bffe-454156ddcfef'
SETTINGS disk = disk(type = 'local', path = '/var/lib/clickhouse-disks/db_disk');
```

### Limiting the number of tables {#limiting-the-number-of-tables}

The `max_tables` setting limits how many tables the database may contain. `0` (the default) means unlimited. Every table-like object counts toward the limit: an ordinary table, a view, a materialized view, and a dictionary created with `CREATE DICTIONARY`. When the limit is reached, `CREATE TABLE`, `CREATE DICTIONARY` and `ATTACH TABLE` throw a `TOO_MANY_TABLES` exception.

```sql
CREATE DATABASE db ENGINE = Atomic SETTINGS max_tables = 100;
```

The limit can be changed for an existing database with `ALTER DATABASE`:

```sql
ALTER DATABASE db MODIFY SETTING max_tables = 200;
```

Lowering the limit below the current number of tables does not drop any tables. It only prevents new ones from being created until the count drops below the limit again.

`CREATE OR REPLACE TABLE` briefly creates the replacement under a temporary name before swapping it in, so replacing a table while the database is exactly at `max_tables` fails with `TOO_MANY_TABLES` even though the final table count would not grow. Moving an object into the database with `RENAME TABLE` or `RENAME DICTIONARY` is also subject to the limit.

A materialized view created without a `TO` clause has a hidden inner table that counts toward the limit as a table of its own.

The limit is checked before an operation starts, so it is best-effort: concurrent queries can push the database slightly over it.

The setting is available for the on-disk database engines that keep their tables in memory and their metadata in local `.sql` files: `Atomic` and `Ordinary`. It is not supported by the `Replicated` engine.

## See also {#see-also}

- [system.databases](/reference/system-tables/databases) system table
)DOCS_MD",
        .syntax = "ENGINE = Atomic",
        .related = {"Replicated", "Ordinary"}});
}

}
