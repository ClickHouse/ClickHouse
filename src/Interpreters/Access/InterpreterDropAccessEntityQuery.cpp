#include <Interpreters/Access/InterpreterDropAccessEntityQuery.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>
#include <Common/quoteString.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/MaskingPolicy.h>
#include <Access/DefinerDependencies.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <IO/WriteHelpers.h>
#include <Parsers/Access/ASTDropAccessEntityQuery.h>
#include <Parsers/Access/ASTRowPolicyName.h>
#include <Storages/IStorage.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int HAVE_DEPENDENT_OBJECTS;
    extern const int SUPPORT_IS_DISABLED;
}


BlockIO InterpreterDropAccessEntityQuery::execute()
{
    const auto updated_query_ptr = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    auto & query = updated_query_ptr->as<ASTDropAccessEntityQuery &>();

    /// Masking policies are available only in ClickHouse Cloud. Reject `DROP MASKING POLICY` outright in
    /// open-source builds (including the `IF EXISTS` and `ON CLUSTER` forms), consistently with `CREATE`,
    /// `ALTER` and `SHOW CREATE MASKING POLICY`, instead of silently no-op'ing (`IF EXISTS`) or reporting
    /// a confusing `UNKNOWN_MASKING_POLICY` error from the always-empty open-source access storage.
    if (query.type == AccessEntityType::MASKING_POLICY)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Masking Policies are available only in ClickHouse Cloud");

    auto & access_control = getContext()->getAccessControl();
    getContext()->checkAccess(getRequiredAccess());

    /// Must be done before replication: a DDL worker resolves a bare table name in its own current database.
    query.replaceEmptyDatabase(getContext()->getCurrentDatabase());

    if (query.type == AccessEntityType::ROLE || query.type == AccessEntityType::SETTINGS_PROFILE)
    {
        /// Before `ON CLUSTER`: the hosts run the query without the user.
        const IAccessStorage * storage = &access_control;
        MultipleAccessStorage::ConstStoragePtr storage_ptr;
        if (!query.storage_name.empty())
        {
            storage_ptr = access_control.findStorageByName(query.storage_name);
            storage = storage_ptr.get();
        }
        if (storage)
            getContext()->checkSettingsConstraintsForRemoval(storage->find(query.type, query.names->toStrings()));
    }

    if (!query.cluster.empty())
        return executeDDLQueryOnCluster(updated_query_ptr, getContext());

    auto do_drop = [&](const Strings & names, const String & storage_name)
    {
        IAccessStorage * storage = &access_control;
        MultipleAccessStorage::StoragePtr storage_ptr;
        if (!storage_name.empty())
        {
            storage_ptr = access_control.getStorageByName(storage_name);
            storage = storage_ptr.get();
        }

        if (query.if_exists)
            access_control.tryRemove(storage->find(query.type, names));
        else
            access_control.remove(storage->getIDs(query.type, names));
    };

    if (query.type == AccessEntityType::USER)
    {
        /// Definer dependencies are registered when a table is constructed, which happens in its load job
        /// with the asynchronous loading of databases. Wait for all tables to be loaded, otherwise
        /// a view that is still loading would not be found as a dependent. The startup of a database
        /// ignores the failures of its tables, so a broken table does not prevent the drop.
        for (const auto & [_, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{}))
            database->waitDatabaseStarted();

        /// The definers of SQL-defined HTTP handlers are registered when the handlers are loaded, which happens lazily.
        /// With replicated storage, a handler stored on another replica is registered only by the background reload,
        /// so re-read the handlers to see it.
        SQLDefinedHandlersFactory::instance().loadLatest();

        auto & definer_dependencies = DefinerDependencies::instance();
        for (const auto & name : query.names->toStrings())
        {
            std::vector<String> objects;
            for (const auto & uuid : definer_dependencies.getObjectsForDefiner(name))
            {
                auto & catalog = DatabaseCatalog::instance();
                if (const auto table = catalog.tryGetByUUID(uuid).second)
                    objects.push_back(table->getStorageID().getNameForLogs());
                else if (catalog.hasUUIDMapping(uuid))
                    /// A detached table.
                    objects.push_back(toString(uuid));
                /// Otherwise the object is gone and the dependency is stale.
            }
            for (const auto & handler : definer_dependencies.getHandlersForDefiner(name))
                objects.push_back("handler " + backQuoteIfNeed(handler));
            if (!objects.empty())
                throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS, "User `{}` is used as a definer of {}.", name, toString(objects));
        }
    }

    if (query.type == AccessEntityType::ROW_POLICY)
        do_drop(query.row_policy_names->toStrings(), query.storage_name);
    else if (query.type == AccessEntityType::MASKING_POLICY)
        do_drop(Strings{query.masking_policy_name->toString()}, query.storage_name);
    else
        do_drop(query.names->toStrings(), query.storage_name);

    return {};
}


AccessRightsElements InterpreterDropAccessEntityQuery::getRequiredAccess() const
{
    const auto & query = query_ptr->as<const ASTDropAccessEntityQuery &>();
    AccessRightsElements res;
    switch (query.type)
    {
        case AccessEntityType::USER:
        {
            for (const auto & name : query.names->toStrings())
                res.emplace_back(AccessType::DROP_USER, name);
            return res;
        }
        case AccessEntityType::ROLE:
        {
            for (const auto & name : query.names->toStrings())
                res.emplace_back(AccessType::DROP_ROLE, name);
            return res;
        }
        case AccessEntityType::SETTINGS_PROFILE:
        {
            res.emplace_back(AccessType::DROP_SETTINGS_PROFILE);
            return res;
        }
        case AccessEntityType::ROW_POLICY:
        {
            if (query.row_policy_names)
            {
                for (const auto & row_policy_name : query.row_policy_names->full_names)
                    res.emplace_back(AccessType::DROP_ROW_POLICY, row_policy_name.database, row_policy_name.table_name);
            }
            return res;
        }
        case AccessEntityType::QUOTA:
        {
            res.emplace_back(AccessType::DROP_QUOTA);
            return res;
        }
        case AccessEntityType::MASKING_POLICY:
        {
            res.emplace_back(AccessType::DROP_MASKING_POLICY);
            return res;
        }
        case AccessEntityType::MAX:
            break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{}: type is not supported by DROP query", toString(query.type));
}

void registerInterpreterDropAccessEntityQuery(InterpreterFactory & factory);
void registerInterpreterDropAccessEntityQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDropAccessEntityQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterDropAccessEntityQuery", create_fn);
}

}
