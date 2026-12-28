#include <base/pathToString.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseMemory.h>
#include <Databases/DatabasesCommon.h>
#include <Disks/IDisk.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/quoteString.h>
#include <Storages/IStorage.h>
#include <Core/UUID.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_ALREADY_EXISTS;
}

static ASTPtr parseCreateQuery(std::string_view query)
{
    ParserCreateQuery parser;
    return parseQueryFromText(parser, query);
}

DatabaseMemory::DatabaseMemory(const String & name_, ContextPtr context_)
    : DatabaseWithOwnTablesBase(name_, "DatabaseMemory(" + name_ + ")", context_)
    , data_path(pathToGenericString(DatabaseCatalog::getDataDirPath(name_) / ""))
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseMemory::DatabaseMemory");
    /// Temporary database should not have any data at the moment of its creation.
    /// In case of starting up after sudden server shutdown, remove the database folder of the temporary database.
    if (name_ == DatabaseCatalog::TEMPORARY_DATABASE)
        removeDataPath(context_);
}

void DatabaseMemory::createTable(
    ContextPtr /*context*/,
    const String & table_name,
    const StoragePtr & table,
    const ASTPtr & query)
{
    ensurePopulated();
    std::lock_guard lock{mutex};

    /// A detached table keeps its definition and dependencies under its name, only a short `ATTACH` may reuse it.
    const auto * create_query = query ? query->as<ASTCreateQuery>() : nullptr;
    if (!create_query || !create_query->attach_short_syntax)
        checkMetadataFilenameAvailabilityUnlocked(table_name);

    attachTableUnlocked(table_name, table);

    /// Clean the query from temporary flags.
    ASTPtr query_to_store = query;
    if (query)
    {
        query_to_store = query->clone();
        auto * create = query_to_store->as<ASTCreateQuery>();
        if (!create)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Query '{}' is not CREATE query", query->formatForErrorMessage());
        cleanupObjectDefinitionFromTemporaryFlags(*create);
    }

    create_queries.emplace(table_name, query_to_store ? query_to_store->formatWithSecretsOneLine<SecretString>() : SecretString());
}

void DatabaseMemory::dropTable(
    ContextPtr /*context*/,
    const String & table_name,
    bool /*sync*/)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseMemory::dropTable");
    ensurePopulated();
    StoragePtr table;
    {
        std::lock_guard lock{mutex};
        table = detachTableUnlocked(table_name);
    }
    try
    {
        /// Remove table without lock since
        /// - it does not require it
        /// - it may cause lock-order-inversion if underlying storage need to resolve tables
        table->drop();

        if (table->storesDataOnDisk())
        {
            auto metdata_disk = getDisk();
            metdata_disk->removeRecursive(getTableDataPath(table_name));
        }
    }
    catch (...)
    {
        std::lock_guard lock{mutex};
        attachTableUnlocked(table_name, table);
        throw;
    }

    std::lock_guard lock{mutex};
    table->is_dropped = true;
    create_queries.erase(table_name);
    snapshot_detached_tables.erase(table_name);
    UUID table_uuid = table->getStorageID().uuid;
    if (table_uuid != UUIDHelpers::Nil)
        DatabaseCatalog::instance().removeUUIDMappingFinally(table_uuid);
}

ASTPtr DatabaseMemory::getCreateDatabaseQueryImpl() const
{
    auto create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(database_name);
    create_query->set(create_query->storage, make_intrusive<ASTStorage>());
    auto engine = makeASTFunction(getEngineName());
    engine->setNoEmptyArgs(true);
    create_query->storage->set(create_query->storage->engine, engine);

    if (!comment.empty())
        create_query->set(create_query->comment, make_intrusive<ASTLiteral>(comment));

    return create_query;
}

ASTPtr DatabaseMemory::getCreateTableQueryImpl(const String & table_name, ContextPtr, bool throw_on_error) const
{
    ensurePopulated();
    std::lock_guard lock{mutex};
    auto it = create_queries.find(table_name);
    if (it == create_queries.end() || it->second.empty())
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "There is no metadata of table {} in database {}", table_name, database_name);
        return {};
    }
    ASTPtr create_query = parseCreateQuery(it->second);
    rewriteStoredDataTypes(create_query->as<ASTCreateQuery &>());
    return create_query;
}

void DatabaseMemory::checkMetadataFilenameAvailability(const String & table_name) const
{
    ensurePopulated();
    std::lock_guard lock{mutex};
    checkMetadataFilenameAvailabilityUnlocked(table_name);
}

void DatabaseMemory::checkMetadataFilenameAvailabilityUnlocked(const String & table_name) const
{
    if (snapshot_detached_tables.contains(table_name))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists (detached)",
                        backQuote(database_name), backQuote(table_name));
}

UUID DatabaseMemory::tryGetTableUUID(const String & table_name) const
{
    if (auto table = tryGetTable(table_name, getContext()))
        return table->getStorageID().uuid;
    return UUIDHelpers::Nil;
}

void DatabaseMemory::removeDataPath(ContextPtr)
{
    /// This method is called in two cases:
    /// 1. During startup for the temporary database (_temporary_and_external_tables) to clean up
    ///    stale directories from previous server sessions (e.g., after crash or Ctrl+C).
    ///    Temporary tables with disk-based engines (like MergeTree) may leave behind files that
    ///    need to be removed.
    /// 2. On explicit DROP DATABASE to remove all data.
    ///
    /// We must use removeRecursive() instead of removeDirectoryIfExists() because the directory
    /// may contain files from temporary tables. Using removeDirectoryIfExists()
    /// would fail or throw an exception if the directory is not empty.
    auto db_disk = getDisk();
    db_disk->removeRecursive(data_path);
}

void DatabaseMemory::drop(ContextPtr local_context)
{
    /// Remove data on explicit DROP DATABASE
    removeDataPath(local_context);
}

void DatabaseMemory::alterTable(ContextPtr local_context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, const bool validate_new_create_query)
{
    ensurePopulated();
    ASTPtr create_query;
    {
        std::lock_guard lock{mutex};
        auto it = tables.find(table_id.table_name);
        if (it == tables.end() || (table_id.uuid != UUIDHelpers::Nil && it->second->getStorageID().uuid != table_id.uuid))
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} doesn't exist", table_id.getNameForLogs());

        auto it_query = create_queries.find(table_id.table_name);
        if (it_query == create_queries.end() || it_query->second.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot alter: There is no metadata of table {}", table_id.getNameForLogs());

        create_query = parseCreateQuery(it_query->second);
    }

    /// Apply metadata changes to the cloned AST without holding a lock to avoid possible deadlock
    /// (i.e. when ALTER contains IN (table)).
    applyMetadataChangesToCreateQuery(create_query, metadata, local_context, validate_new_create_query);

    /// The create query of the table has been just changed, we need to update dependencies too.
    /// Unqualified names in the stored definition are resolved against the database that owns the table
    /// (as on the metadata loading path), not against the current database of the session that issued
    /// the `ALTER`, so that a metadata-only `ALTER` does not move the dependencies of the table.
    /// Temporary objects belong to no database, so their names are resolved against the current database
    /// of the session, as on the `CREATE` path (`getDatabaseForUnqualifiedNames` in `InterpreterCreateQuery`).
    /// The column expressions and the arguments of the table engine are not stored qualified and are evaluated in the context
    /// of a query, so they are resolved against the current database, as on the `CREATE` path (`addTableDependencies` in `InterpreterCreateQuery`).
    const bool is_temporary_database = getDatabaseName() == DatabaseCatalog::TEMPORARY_DATABASE;
    const String database_for_unqualified_names = is_temporary_database ? local_context->getCurrentDatabase() : table_id.database_name;
    auto ref_dependencies = getDependenciesFromCreateQuery(
        local_context->getGlobalContext(), table_id.getQualifiedName(), create_query, database_for_unqualified_names, /*can_throw*/false,
        /*validate_current_database*/true, /*max_expanded_ast_elements*/0, /*execution_database*/local_context->getCurrentDatabase());
    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(
        local_context->getGlobalContext(), table_id.getQualifiedName(), create_query, database_for_unqualified_names, /*can_throw*/false,
        /*execution_database*/local_context->getCurrentDatabase());
    DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(table_id.getQualifiedName(), ref_dependencies.dependencies, loading_dependencies);

    {
        std::lock_guard lock{mutex};
        create_queries[table_id.table_name] = create_query->formatWithSecretsOneLine<SecretString>();
    }

    /// Temporary views live in the temporary database (`DatabaseMemory`). Their sources must never be
    /// registered in the global `plain_view_dependencies` graph, otherwise a metadata-only `ALTER`
    /// (e.g. `MODIFY COMMENT`) on a temporary view would make permanent source tables report the
    /// session-local `_temporary_and_external_tables._tmp_<uuid>` object in `system.tables.dependencies_*`.
    /// This mirrors the guard on the `CREATE` path in `InterpreterCreateQuery`.
    auto plain_view_dependencies = is_temporary_database ? TableNamesSet{} : ref_dependencies.plain_view_dependencies;

    DatabaseCatalog::instance().updateDependencies(table_id, ref_dependencies.dependencies, loading_dependencies, ref_dependencies.mv_from_dependency ? TableNamesSet{ref_dependencies.mv_from_dependency->getQualifiedName()} : TableNamesSet{}, plain_view_dependencies);
}

std::vector<std::pair<ASTPtr, StoragePtr>> DatabaseMemory::getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const
{
    /// We need a special processing for the temporary database.
    if (getDatabaseName() != DatabaseCatalog::TEMPORARY_DATABASE)
        return DatabaseWithOwnTablesBase::getTablesForBackup(filter, local_context);

    std::vector<std::pair<ASTPtr, StoragePtr>> res;

    /// `this->tables` for the temporary database doesn't contain real names of tables.
    /// That's why we need to call Context::getExternalTables() and then resolve those names using tryResolveStorageID() below.
    auto external_tables = local_context->getExternalTables();

    for (const auto & [table_name, storage] : external_tables)
    {
        if (!filter(table_name))
            continue;

        auto storage_id = local_context->tryResolveStorageID(StorageID{"", table_name}, Context::ResolveExternal);
        if (!storage_id)
        {
            LOG_WARNING(log, "Couldn't resolve the name of temporary table {}", backQuoteIfNeed(table_name));
            continue;
        }

        /// Here `storage_id.table_name` looks like looks like "_tmp_ab9b15a3-fb43-4670-abec-14a0e9eb70f1"
        /// it's not the real name of the table.
        auto create_table_query = tryGetCreateTableQuery(storage_id.table_name, local_context);
        if (!create_table_query)
        {
            LOG_WARNING(log, "Couldn't get a create query for temporary table {}", backQuoteIfNeed(table_name));
            continue;
        }

        auto * create = create_table_query->as<ASTCreateQuery>();
        if (create->getTable() != table_name)
        {
            /// Probably the database has been just renamed. Use the older name for backup to keep the backup consistent.
            LOG_WARNING(log, "Got a create query with unexpected name {} for temporary table {}",
                        backQuoteIfNeed(create->getTable()), backQuoteIfNeed(table_name));
            create_table_query = create_table_query->clone();
            create = create_table_query->as<ASTCreateQuery>();
            create->setTable(table_name);
        }

        chassert(storage);
        storage->applyMetadataChangesToCreateQueryForBackup(create_table_query);
        res.emplace_back(create_table_query, storage);
    }

    return res;
}

void registerDatabaseMemory(DatabaseFactory & factory);
void registerDatabaseMemory(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        return make_shared<DatabaseMemory>(
            args.database_name,
            args.context);
    };
    factory.registerDatabase("Memory", create_fn, SecretArgumentsSpec{}, {}, Documentation{
        .description = R"DOCS_MD(
The `Memory` database engine keeps its metadata and table definitions only in memory. It is intended for temporary databases: the database and its tables are lost when the server stops or restarts.

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE temporary_data
ENGINE = Memory;
```

## Usage {#usage}

Create and use tables as in an [`Atomic`](/reference/engines/database-engines/atomic) database:

```sql
CREATE TABLE temporary_data.events
(
    id UInt64,
    name String
)
ENGINE = Memory;

INSERT INTO temporary_data.events VALUES (1, 'started');
```

Do not use this engine for data or definitions that must survive a restart. Use `Atomic`, the default open-source database engine, for persistent database metadata.

## See also {#see-also}

- [Atomic database engine](/reference/engines/database-engines/atomic)
- [`Memory` table engine](/reference/engines/table-engines/special/memory)
)DOCS_MD",
        .syntax = "ENGINE = Memory",
        .related = {"Atomic"}});
}

}
