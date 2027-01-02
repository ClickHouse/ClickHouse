#include <Storages/System/StorageSystemHypotheticalProjections.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTSetQuery.h>
#include <Core/Field.h>

namespace DB
{

ColumnsDescription StorageSystemHypotheticalProjections::getColumnsDescription()
{
    auto projection_type_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Normal",    static_cast<UInt8>(ProjectionDescription::Type::Normal)},
            {"Aggregate", static_cast<UInt8>(ProjectionDescription::Type::Aggregate)}
        });

    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Database name"},
        {"table",    make_intrusive<DataTypeString>(), "Table name"},
        {"name",     make_intrusive<DataTypeString>(), "Projection name"},
        {"type",     std::move(projection_type_datatype), "Projection type"},
        {"sorting_key", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Projection sorting key"},
        {"query",    make_intrusive<DataTypeString>(), "Projection SELECT query, empty for the INDEX ... TYPE ... form"},
        {"definition", make_intrusive<DataTypeString>(), "Full projection declaration as written"},
        {"settings", make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()),
                     "Projection settings from WITH SETTINGS"},
    };
}

void StorageSystemHypotheticalProjections::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & store = context->getHypotheticalObjectStore();
    auto entries = store.getAllProjections();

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
        res_columns[col]->insert(entry.projection.name);
        ++col;
        res_columns[col]->insert(entry.projection.type);
        ++col;

        Array sorting_key;
        for (const auto & column : entry.projection.metadata->getSortingKeyColumns())
            sorting_key.push_back(column);
        res_columns[col]->insert(sorting_key);
        ++col;

        const auto * declaration = entry.projection.definition_ast
            ? entry.projection.definition_ast->as<ASTProjectionDeclaration>()
            : nullptr;
        if (declaration && declaration->query)
        {
            res_columns[col]->insert(declaration->query->formatForLogging());
            ++col;
        }
        else
        {
            res_columns[col]->insertDefault();
            ++col;
        }

        /// the query column is empty for the INDEX form, so always expose the whole declaration
        if (entry.projection.definition_ast)
        {
            res_columns[col]->insert(entry.projection.definition_ast->formatForLogging());
            ++col;
        }
        else
        {
            res_columns[col]->insertDefault();
            ++col;
        }

        Map settings_map;
        if (declaration && declaration->with_settings)
        {
            for (const auto & change : declaration->with_settings->changes)
            {
                Tuple pair;
                pair.push_back(change.name);
                pair.push_back(fieldToString(change.value));
                settings_map.push_back(std::move(pair));
            }
        }
        res_columns[col]->insert(settings_map);
        ++col;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemHypotheticalProjections) }
