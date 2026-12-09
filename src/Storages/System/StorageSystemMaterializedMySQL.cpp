#include <Storages/System/StorageSystemMaterializedMySQL.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#if USE_MYSQL

#include <Access/ContextAccess.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/MySQL/DatabaseMaterializedMySQL.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>


namespace DB
{

namespace
{

/// The text which is shown instead of a message to the users who are not allowed to read all the rows of all the tables
/// of the database: a message can have the names of the tables, the definitions of their columns and the statements
/// from the binary log with the values of the rows.
constexpr auto hidden_text = "(it is shown to the users who are allowed to read all the rows of all the tables of the database)";

/// Whether the user is allowed to see the messages of the database (see `DatabaseMaterializedMySQL::replicationMessagesAreVisible`).
bool messagesAreVisible(const ContextAccessWrapper & access, const String & database, const MaterializedMySQLDatabaseInfo & info)
{
    Names tables;
    tables.reserve(info.tables.size());
    for (const auto & table : info.tables)
        tables.push_back(table.name);
    return DatabaseMaterializedMySQL::replicationMessagesAreVisible(access, database, tables);
}

/// Calls the function for every database with the `MaterializedMySQL` engine which the user is allowed to see.

template <typename F>
void forEachDatabase(ContextPtr context, F && function)
{
    const auto access = context->getAccess();
    const bool show_databases_granted = access->isGranted(AccessType::SHOW_DATABASES);

    for (const auto & [name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        const auto * materialized_mysql = typeid_cast<const DatabaseMaterializedMySQL *>(database.get());
        if (!materialized_mysql)
            continue;
        if (!show_databases_granted && !access->isGranted(AccessType::SHOW_DATABASES, name))
            continue;
        function(name, materialized_mysql->getReplicationInfo());
    }
}

}

ColumnsDescription StorageSystemMaterializedMySQLDatabases::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "The name of the database."},
        {"status", std::make_shared<DataTypeString>(),
            "The state of the replication: `Starting`, `Connecting`, `Snapshot` (the tables are read from MySQL), "
            "`Replicating`, `Failed` (an error has happened, the replication will be started again) or `Stopped`."},
        {"mysql_host", std::make_shared<DataTypeString>(), "The host of the MySQL server."},
        {"mysql_port", std::make_shared<DataTypeUInt16>(), "The port of the MySQL server."},
        {"mysql_database", std::make_shared<DataTypeString>(), "The name of the database in MySQL."},
        {"mysql_version", std::make_shared<DataTypeString>(), "The version of the MySQL server."},
        {"use_gtid", std::make_shared<DataTypeUInt8>(),
            "Whether the position of the replication is a set of global transaction identifiers (otherwise it is a position in the files of the binary log)."},
        {"position", std::make_shared<DataTypeString>(),
            "The position of the binary log of MySQL up to which the changes are in the tables, except the tables of `broken_tables`."},
        {"last_event_time", std::make_shared<DataTypeDateTime>(),
            "The time, by the clock of the MySQL server, of the last change from the binary log which is in the tables."},
        {"last_synchronized_time", std::make_shared<DataTypeDateTime>(),
            "The last time when everything which was read from the binary log was in the tables. "
            "It does not change while `broken_tables` is not empty."},
        {"broken_tables", std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()),
            "The tables whose replication has stopped (the tables with the `broken` status in `system.materialized_mysql_tables`): "
            "they do not have the changes up to `position`. Only the tables which the user is allowed to see are listed."},
        {"events_read", std::make_shared<DataTypeUInt64>(), "The number of the events which were read from the binary log since the start of the server."},
        {"bytes_read", std::make_shared<DataTypeUInt64>(), "The size of the events which were read from the binary log since the start of the server."},
        {"transactions", std::make_shared<DataTypeUInt64>(), "The number of the transactions which were read from the binary log since the start of the server."},
        {"rows_written", std::make_shared<DataTypeUInt64>(), "The number of the rows which were written to the tables from the binary log since the start of the server."},
        {"ignored_statements", std::make_shared<DataTypeUInt64>(),
            "The number of the statements from the binary log which could change the replicated tables and were not applied: "
            "the statements which change the rows and are written as statements, and the statements which could not be interpreted."},
        {"last_error", std::make_shared<DataTypeString>(),
            "The message of the last error of the replication. It can have the names of the tables and the statements "
            "from the binary log with the values of the rows, so it is shown to the users who have `SELECT` on the database and no row policy "
            "on it or on its tables."},
        {"last_error_time", std::make_shared<DataTypeDateTime>(), "The time of the last error of the replication."},
    };
}

void StorageSystemMaterializedMySQLDatabases::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool show_tables_granted = access->isGranted(AccessType::SHOW_TABLES);

    forEachDatabase(context, [&](const String & name, const MaterializedMySQLDatabaseInfo & info)
    {
        size_t index = 0;
        res_columns[index++]->insert(name);
        res_columns[index++]->insert(info.status);
        res_columns[index++]->insert(info.mysql_host);
        res_columns[index++]->insert(info.mysql_port);
        res_columns[index++]->insert(info.mysql_database);
        res_columns[index++]->insert(info.mysql_version);
        res_columns[index++]->insert(info.use_gtid);
        res_columns[index++]->insert(info.position);
        res_columns[index++]->insert(static_cast<UInt64>(info.last_event_time));
        res_columns[index++]->insert(static_cast<UInt64>(info.last_synchronized_time));

        /// The messages of the errors can have the names of the tables and the values of the rows.
        const bool messages_are_visible = messagesAreVisible(*access, name, info);

        /// The tables which the user is allowed to see, as in `system.materialized_mysql_tables`.
        Array broken_tables;
        for (const auto & table : info.tables)
            if (table.status == "broken" && (show_tables_granted || access->isGranted(AccessType::SHOW_TABLES, name, table.name)))
                broken_tables.push_back(table.name);
        res_columns[index++]->insert(broken_tables);

        res_columns[index++]->insert(info.events_read);
        res_columns[index++]->insert(info.bytes_read);
        res_columns[index++]->insert(info.transactions);
        res_columns[index++]->insert(info.rows_written);
        res_columns[index++]->insert(info.ignored_statements);
        res_columns[index++]->insert(messages_are_visible || info.last_error.empty() ? info.last_error : String(hidden_text));
        res_columns[index++]->insert(static_cast<UInt64>(info.last_error_time));
    });
}

ColumnsDescription StorageSystemMaterializedMySQLTables::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "The name of the database."},
        {"table", std::make_shared<DataTypeString>(), "The name of the table."},
        {"status", std::make_shared<DataTypeString>(),
            "The state of the replication of the table: `replicating`, `snapshot` (the table is to be read from MySQL), "
            "`broken` (the replication of the table has stopped, see `message`) or `skipped` (the table cannot be replicated, see `message`)."},
        {"message", std::make_shared<DataTypeString>(),
            "Why the table is broken or skipped, or why it is read from MySQL again. It can name other tables and have "
            "the statements from the binary log with the values of the rows, so it is shown to the users who have `SELECT` "
            "on the database and no row policy on it or on its tables."},
        {"rows_read", std::make_shared<DataTypeUInt64>(),
            "The number of the rows which the last reading of the whole table from MySQL has read since the start of the server: "
            "it grows while the table is in the `snapshot` state."},
        {"rows_written", std::make_shared<DataTypeUInt64>(), "The number of the rows which were written to the table from the binary log since the start of the server."},
    };
}

void StorageSystemMaterializedMySQLTables::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool show_tables_granted = access->isGranted(AccessType::SHOW_TABLES);

    forEachDatabase(context, [&](const String & name, const MaterializedMySQLDatabaseInfo & info)
    {
        const bool messages_are_visible = messagesAreVisible(*access, name, info);

        for (const auto & table : info.tables)
        {
            if (!show_tables_granted && !access->isGranted(AccessType::SHOW_TABLES, name, table.name))
                continue;

            size_t index = 0;
            res_columns[index++]->insert(name);
            res_columns[index++]->insert(table.name);
            res_columns[index++]->insert(table.status);
            /// The reason can name other tables: in the statement which has stopped the table, or in itself
            /// (the other table of an exchange of a partition). The statement can have the values of the rows.
            res_columns[index++]->insert(messages_are_visible || table.message.empty() ? table.message : String(hidden_text));
            res_columns[index++]->insert(table.rows_read);
            res_columns[index++]->insert(table.rows_written);
        }
    });
}

}

/// Register the source file of these system tables for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMaterializedMySQLDatabases) }
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMaterializedMySQLTables) }

#endif
