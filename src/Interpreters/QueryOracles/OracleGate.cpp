#include <Interpreters/QueryOracles/OracleGate.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/IStorage.h>

namespace DB
{

StoragePtr resolveSingleTableStorage(const ASTSelectQuery & select, const ContextPtr & context)
{
    const auto tables = select.tables();
    if (!tables || tables->children.size() != 1)
        return nullptr;

    const auto * elem = tables->children[0]->as<ASTTablesInSelectQueryElement>();
    if (!elem || elem->table_join || elem->array_join || !elem->table_expression)
        return nullptr;

    const auto * te = elem->table_expression->as<ASTTableExpression>();
    if (!te || te->subquery || te->table_function || !te->database_and_table_name)
        return nullptr;

    const auto * tid = te->database_and_table_name->as<ASTTableIdentifier>();
    if (!tid)
        return nullptr;

    try
    {
        /// Resolve the name as the read does: an unqualified name finds a temporary table of the
        /// session before a table of the current database.
        const StorageID resolved = context->tryResolveStorageID(StorageID{tid->getDatabaseName(), tid->getTableName()});
        if (!resolved)
            return nullptr;
        return DatabaseCatalog::instance().tryGetTable(resolved, context);
    }
    catch (...)
    {
        /// Ok: fail-close: an unusable probe result means the oracle cannot evaluate, so skip.
        return nullptr;
    }
}

}
