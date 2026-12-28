#include <Access/ContextAccess.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/System/StorageSystemDatabases.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_DATABASE;
}


ColumnsDescription StorageSystemDatabases::getColumnsDescription()
{
    auto description = ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "Database name."},
        {"engine", make_intrusive<DataTypeString>(), "Database engine."},
        {"data_path", make_intrusive<DataTypeString>(), "Data path."},
        {"metadata_path", make_intrusive<DataTypeString>(), "Metadata path."},
        {"uuid", make_intrusive<DataTypeUUID>(), "Database UUID."},
        {"engine_full", make_intrusive<DataTypeString>(), "Parameters of the database engine."},
        {"comment", make_intrusive<DataTypeString>(), "Database comment."},
        {"is_external", make_intrusive<DataTypeUInt8>(), "Database is external (i.e. PostgreSQL/DataLakeCatalog)."},
        {"rows", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Current number of active rows counted toward the database's `max_rows` setting. "
            "NULL for engines that do not track it (e.g. remote and data-lake catalogs), for databases with `lazy_load_tables` "
            "and while the database is loading, "
            "and NULL unless the current user has `SHOW TABLES` on the whole database: "
            "the total covers every table, so it is hidden from users with partial grants."},
    };

    description.setAliases({
        {"database", make_intrusive<DataTypeString>(), "name"}
    });

    return description;
}

static String getEngineFull(const ContextPtr & ctx, const DatabasePtr & database)
{
    DDLGuardPtr guard;
    while (true)
    {
        String name = database->getDatabaseName();
        guard = DatabaseCatalog::instance().getDDLGuard(name, "", nullptr);

        /// Ensure that the database was not renamed before we acquired the lock
        auto locked_database = DatabaseCatalog::instance().tryGetDatabase(name);

        if (locked_database.get() == database.get())
            break;

        /// Database was dropped
        if (name == database->getDatabaseName())
            return {};

        guard.reset();
        LOG_TRACE(getLogger("StorageSystemDatabases"), "Failed to lock database {} ({}), will retry", name, database->getUUID());
    }

    ASTPtr ast = database->getCreateDatabaseQuery();
    auto * ast_create = ast->as<ASTCreateQuery>();

    if (!ast_create || !ast_create->storage)
        return {};

    String engine_full = format({ctx, *ast_create->storage});
    static const char * const extra_head = " ENGINE = ";

    if (startsWith(engine_full, extra_head))
        engine_full = engine_full.substr(strlen(extra_head));

    return engine_full;
}

Block StorageSystemDatabases::getFilterSampleBlock() const
{
    /// Must list every column of the block passed to filterBlockWithPredicate in getFilteredDatabases.
    return {
        { {}, make_intrusive<DataTypeString>(), "name" },
        { {}, make_intrusive<DataTypeString>(), "engine" },
        { {}, make_intrusive<DataTypeUUID>(), "uuid" },
    };
}

static ColumnPtr getFilteredDatabases(const Databases & databases, const ActionsDAG::Node * predicate, ContextPtr context)
{
    MutableColumnPtr name_column = ColumnString::create();
    MutableColumnPtr engine_column = ColumnString::create();
    MutableColumnPtr uuid_column = ColumnUUID::create();

    for (const auto & [database_name, database] : databases)
    {
        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            continue; /// We don't want to show the internal database for temporary tables in system.tables

        name_column->insert(database_name);
        engine_column->insert(database->getEngineName());
        uuid_column->insert(database->getUUID());
    }

    Block block
    {
        ColumnWithTypeAndName(std::move(name_column), make_intrusive<DataTypeString>(), "name"),
        ColumnWithTypeAndName(std::move(engine_column), make_intrusive<DataTypeString>(), "engine"),
        ColumnWithTypeAndName(std::move(uuid_column), make_intrusive<DataTypeUUID>(), "uuid")
    };
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);
    return block.getByPosition(0).column;
}

void StorageSystemDatabases::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    const auto access = context->getAccess();
    const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_DATABASES);
    /// `rows` sums every counted table in the database, so it must not be shown to a user who can see only some of
    /// the tables: partial grants like `GRANT SELECT(x) ON db.t` already make the database visible here, and the exact
    /// database-wide total would let such a user infer the sizes of hidden tables by subtraction.
    const bool need_to_check_access_for_rows = !access->isGranted(AccessType::SHOW_TABLES);
    /// Data lake catalogs and remote databases are always shown in `system.databases` regardless of system-table settings.
    /// Listing a database name is purely local metadata and never requires expensive calls to an external service.
    /// The settings only guard operations like `system.tables` / `system.columns` that enumerate a database's contents.
    const auto databases = DatabaseCatalog::instance().getDatabases(
        GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});
    ColumnPtr filtered_databases_column = getFilteredDatabases(databases, predicate, context);

    for (size_t i = 0; i < filtered_databases_column->size(); ++i)
    {
        auto database_name = filtered_databases_column->getDataAt(i);

        if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, database_name))
            continue;

        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            continue; /// filter out the internal database for temporary tables in system.databases, asynchronous metric "NumberOfDatabases" behaves the same way

        auto database_it = databases.find(database_name);
        if (database_it == databases.end())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", database_name);
        const auto & database = database_it->second;

        size_t src_index = 0;
        size_t res_index = 0;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database_name);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database->getEngineName());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(context->getPath() + database->getDataPath());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database->getMetadataPath());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database->getUUID());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(getEngineFull(context, database));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database->getDatabaseComment());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(database->isExternal());
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            const bool rows_visible = !need_to_check_access_for_rows || access->isGranted(AccessType::SHOW_TABLES, database_name);
            std::optional<UInt64> rows;
            if (rows_visible)
                rows = database->getCurrentRowCount();
            if (rows)
                res_columns[res_index]->insert(*rows);
            else
                res_columns[res_index]->insertDefault();
            ++res_index;
        }
        ++src_index;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDatabases) }
