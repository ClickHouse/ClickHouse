#include <Storages/System/StorageSystemHandlers.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ParserCreateHandlerQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandler.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersBackup.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>


namespace DB
{

ColumnsDescription StorageSystemHandlers::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "Name of the handler."},
        {"protocol", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Composable protocol the handler is restricted to, or NULL if the handler is active on all HTTP endpoints (the built-in `http`/`https` ports and every HTTP-type composable protocol listener)."},
        {"url_match_type", make_intrusive<DataTypeString>(), "How the URL is matched: exact, prefix or regexp."},
        {"url", make_intrusive<DataTypeString>(), "The URL pattern that the handler matches."},
        {"methods", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Allowed HTTP methods."},
        {"type", make_intrusive<DataTypeString>(), "The handler type (only `query` is supported)."},
        {"query", make_intrusive<DataTypeString>(), "The SQL query executed by the handler. Secrets are hidden unless the user is allowed to see them."},
        {"create_query", make_intrusive<DataTypeString>(), "The CREATE HANDLER statement. Secrets are hidden unless the user is allowed to see them."},
    };
}

StorageSystemHandlers::StorageSystemHandlers(const StorageID & table_id_)
    : IStorageSystemOneBlock(table_id_, getColumnsDescription())
{
}

void StorageSystemHandlers::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// A handler's query and create_query can embed credentials (e.g. for table functions), so reading
    /// system.handlers is gated by the SHOW HANDLERS privilege, mirroring system.named_collections.
    if (!context->getAccess()->isGranted(AccessType::SHOW_HANDLERS))
        return;

    auto handlers = SQLDefinedHandlersFactory::instance().getAll();
    if (!handlers)
        return;

    for (const auto & [name, handler] : *handlers)
    {
        size_t col = 0;
        res_columns[col]->insert(name);
        ++col;

        if (handler->protocol)
        {
            res_columns[col]->insert(*handler->protocol);
            ++col;
        }
        else
        {
            res_columns[col]->insertDefault();
            ++col;
        }

        String match_type;
        switch (handler->url_match_type)
        {
            case SQLDefinedHandler::URLMatchType::Exact: match_type = "exact"; break;
            case SQLDefinedHandler::URLMatchType::Prefix: match_type = "prefix"; break;
            case SQLDefinedHandler::URLMatchType::Regexp: match_type = "regexp"; break;
        }
        res_columns[col]->insert(match_type);
        ++col;
        res_columns[col]->insert(handler->url);
        ++col;

        Array methods_array;
        methods_array.reserve(handler->methods.size());
        for (const auto & method : handler->methods)
            methods_array.push_back(method);
        res_columns[col]->insert(methods_array);
        ++col;

        res_columns[col]->insert(handler->type);
        ++col;

        /// The stored statement keeps secrets in clear text (it must be re-executable). Re-parse it and
        /// re-format it with secret hiding driven by the user's privileges and settings, so a user without
        /// the secret-display grant sees masked credentials - exactly as in SHOW CREATE TABLE.
        ///
        /// Parse with unlimited depth and backtracks (`0` disables the limit) rather than the reader's
        /// session `max_parser_depth` / `max_parser_backtracks`: the stored statement is the server's own
        /// canonical, already-validated output, so a handler created under raised session limits must remain
        /// readable in `system.handlers` regardless of the reading session's limits. `parseQuery` still
        /// guards against stack overflow via `checkStackSize`.
        ParserCreateHandlerQuery parser(handler->create_statement.data() + handler->create_statement.size());
        auto ast = parseQuery(
            parser,
            handler->create_statement,
            "in handler " + name,
            0,
            0,
            0);
        const auto & create_query = ast->as<const ASTCreateHandlerQuery &>();

        res_columns[col]->insert(format({context, *create_query.query}));
        ++col;
        res_columns[col]->insert(format({context, *ast}));
        ++col;
    }
}

void StorageSystemHandlers::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    backupSQLDefinedHandlers(backup_entries_collector, data_path_in_backup);
}

void StorageSystemHandlers::restoreDataFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    restoreSQLDefinedHandlers(restorer, data_path_in_backup);
}

}
