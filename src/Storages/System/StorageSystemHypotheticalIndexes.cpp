#include <Storages/System/StorageSystemHypotheticalIndexes.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIndexDeclaration.h>

namespace DB
{

ColumnsDescription StorageSystemHypotheticalIndexes::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database",    make_intrusive<DataTypeString>(), "Database name"},
        {"table",       make_intrusive<DataTypeString>(), "Table name"},
        {"name",        make_intrusive<DataTypeString>(), "Index name"},
        {"type",        make_intrusive<DataTypeString>(), "Index type (minmax, set, bloom_filter, etc)"},
        {"type_full",   make_intrusive<DataTypeString>(), "Index type expression with arguments, e.g. bloom_filter(0.01)"},
        {"expression",  make_intrusive<DataTypeString>(), "Index expression"},
        {"granularity", make_intrusive<DataTypeUInt64>(), "Index granularity"},
    };
}

void StorageSystemHypotheticalIndexes::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & store = context->getHypotheticalObjectStore();
    auto entries = store.getAll();

    const auto access = context->getAccess();
    const bool check_access = !access->isGranted(AccessType::SHOW_TABLES);

    for (const auto & entry : entries)
    {
        /// Hide entries whose table no longer exists (DROP TABLE).
        /// A table keeps its UUID when it is renamed, so its current name is taken from the catalog by the UUID.
        /// A temporary table is not renamed, and it is not in the map of UUIDs of the catalog:
        /// the store has just forgotten the entries of the temporary tables that no longer exist.
        String database_name = entry.table_id.getDatabaseName();
        String table_name = entry.table_id.getTableName();
        if (entry.table_id.uuid != UUIDHelpers::Nil && database_name != DatabaseCatalog::TEMPORARY_DATABASE)
        {
            auto [db, storage] = DatabaseCatalog::instance().tryGetByUUID(entry.table_id.uuid);
            if (!db || !storage)
                continue;
            database_name = db->getDatabaseName();
            table_name = storage->getStorageID().getTableName();
        }

        /// a session entry outlives the grants it was made under, so hide it once the table it
        /// points at is no longer visible, including after the table is renamed
        if (check_access && !access->isGranted(AccessType::SHOW_TABLES, database_name, table_name))
            continue;

        size_t col = 0;
        res_columns[col]->insert(database_name);
        ++col;
        res_columns[col]->insert(table_name);
        ++col;
        res_columns[col]->insert(entry.index.name);
        ++col;
        res_columns[col]->insert(entry.index.type);
        ++col;

        auto * declaration = entry.index.definition_ast ? entry.index.definition_ast->as<ASTIndexDeclaration>() : nullptr;
        auto index_type_ast = declaration ? declaration->getType() : nullptr;
        if (index_type_ast)
        {
            res_columns[col]->insert(index_type_ast->formatForLogging());
            ++col;
        }
        else
        {
            res_columns[col]->insertDefault();
            ++col;
        }

        if (auto expression = entry.index.expression_list_ast)
        {
            res_columns[col]->insert(expression->formatForLogging());
            ++col;
        }
        else
        {
            res_columns[col]->insertDefault();
            ++col;
        }

        res_columns[col]->insert(entry.index.granularity);
        ++col;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemHypotheticalIndexes) }
