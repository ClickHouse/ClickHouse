#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterDropNamedCollectionQuery.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Parsers/ASTDropNamedCollectionQuery.h>
#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/quoteString.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool check_named_collection_dependencies;
}

namespace ErrorCodes
{
    extern const int NAMED_COLLECTION_IS_USED;
}

BlockIO InterpreterDropNamedCollectionQuery::execute()
{
    auto current_context = getContext();

    const auto updated_query = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    const auto & query = updated_query->as<const ASTDropNamedCollectionQuery &>();

    current_context->checkAccess(AccessType::DROP_NAMED_COLLECTION, query.collection_name);

    if (!query.cluster.empty())
    {
        DDLQueryOnClusterParams params;
        return executeDDLQueryOnCluster(updated_query, current_context, params);
    }

    if (current_context->getSettingsRef()[Setting::check_named_collection_dependencies])
    {
        /// Dependencies are registered when a table is constructed, which happens in its load job
        /// with the asynchronous loading of databases. Wait for all tables to be loaded, otherwise
        /// a table that is still loading would not be found as a dependent. The startup of a database
        /// ignores the failures of its tables, so a broken table does not prevent the drop.
        for (const auto & [_, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{}))
            database->waitDatabaseStarted();

        auto dependents = NamedCollectionFactory::instance().getDependents(query.collection_name);
        if (!dependents.empty())
        {
            /// Filter out tables that no longer exist (e.g. from failed CREATE TABLE).
            /// Dependencies are registered during table configuration parsing, before the table
            /// is fully created. If CREATE TABLE fails after that point, a stale dependency remains.
            std::vector<String> dependent_names;
            dependent_names.reserve(dependents.size());
            for (const auto & dep : dependents)
            {
                if (DatabaseCatalog::instance().isTableExist(dep, current_context))
                    dependent_names.push_back(dep.getFullTableName());
                else
                    NamedCollectionFactory::instance().removeDependencies(dep);
            }

            if (!dependent_names.empty())
            {
                throw Exception(
                    ErrorCodes::NAMED_COLLECTION_IS_USED,
                    "Named collection `{}` is used by tables: {}",
                    query.collection_name,
                    fmt::join(dependent_names, ", "));
            }
        }

        /// The definition of a database refers to the collection by name and is stored in its metadata, so the
        /// database could not be loaded after the collection is dropped.
        std::vector<String> dependent_databases;
        for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(
                 GetDatabasesOptions{.with_datalake_catalogs = true}))
            if (database->getUsedNamedCollectionName() == query.collection_name)
                dependent_databases.push_back(backQuote(database_name));

        if (!dependent_databases.empty())
        {
            throw Exception(
                ErrorCodes::NAMED_COLLECTION_IS_USED,
                "Named collection `{}` is used by databases: {}",
                query.collection_name,
                fmt::join(dependent_databases, ", "));
        }
    }

    NamedCollectionFactory::instance().removeFromSQL(query);

    return {};
}

void registerInterpreterDropNamedCollectionQuery(InterpreterFactory & factory);
void registerInterpreterDropNamedCollectionQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropNamedCollectionQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterDropNamedCollectionQuery", create_fn);
}

}
