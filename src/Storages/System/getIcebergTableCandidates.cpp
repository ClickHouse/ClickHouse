#include <Storages/System/getIcebergTableCandidates.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/VirtualColumnUtils.h>

namespace DB
{

Block getIcebergTableCandidates(const ActionsDAG::Node * predicate, const ContextPtr & context)
{
    const auto access = context->getAccess();
    const bool check_databases = !access->isGranted(AccessType::SHOW_DATABASES);
    const bool check_tables = !access->isGranted(AccessType::SHOW_TABLES);

    const auto & catalog = DatabaseCatalog::instance();
    auto filter_databases = [&]()
    {
        /// The first block only has `database`. Extract names from conditions like
        /// `(database, table) IN ((db, t))` too, before listing tables in each database.
        const auto database_name_filter = extractNameFilter(predicate, "database", context);
        MutableColumnPtr database_names = ColumnString::create();
        for (const auto & [name, db] : catalog.getDatabases({.with_datalake_catalogs = true, .with_remote_databases = false}))
        {
            if (name == DatabaseCatalog::TEMPORARY_DATABASE || (check_databases && !access->isGranted(AccessType::SHOW_DATABASES, name)))
                continue;
            if (!database_name_filter || database_name_filter(name))
                database_names->insert(name);
        }

        Block databases_block{{std::move(database_names), make_intrusive<DataTypeString>(), "database"}};
        VirtualColumnUtils::filterBlockWithPredicate(predicate, databases_block, context);
        return databases_block;
    };

    const auto databases_block = filter_databases();
    const auto & filtered_databases = assert_cast<const ColumnString &>(*databases_block.getByName("database").column);

    const TablesFilter tables_filter = extractTablesFilter(predicate, "table", context);
    MutableColumnPtr database_column = ColumnString::create();
    MutableColumnPtr table_column = ColumnString::create();
    for (size_t i = 0; i < filtered_databases.size(); ++i)
    {
        const auto database_name = filtered_databases.getDataAt(i);
        DatabasePtr database = catalog.tryGetDatabase(database_name);
        if (!database)
            continue;

        for (const auto & table_details : database->getLightweightTablesIteratorWithHint(context, {}, /*skip_not_loaded=*/true, tables_filter))
        {
            if (check_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, table_details.name))
                continue;
            database_column->insert(database_name);
            table_column->insert(table_details.name);
        }
    }

    Block filtered_block{
        {std::move(database_column), make_intrusive<DataTypeString>(), "database"},
        {std::move(table_column), make_intrusive<DataTypeString>(), "table"},
    };
    VirtualColumnUtils::filterBlockWithPredicate(predicate, filtered_block, context);
    return filtered_block;
}

}
