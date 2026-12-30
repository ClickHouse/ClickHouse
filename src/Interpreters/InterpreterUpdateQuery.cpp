#include <Interpreters/InterpreterUpdateQuery.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/ContextAccess.h>
#include <Databases/IDatabase.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/MutationCommands.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TABLE_IS_READ_ONLY;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int QUERY_IS_PROHIBITED;
}

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool enable_lightweight_update;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

InterpreterUpdateQuery::InterpreterUpdateQuery(ASTPtr query_ptr_, ContextPtr context_)
    : WithContext(context_), query_ptr(std::move(query_ptr_))
{
}

static MutationCommand createMutationCommand(const ASTUpdateQuery & update_query)
{
    auto alter_query = make_intrusive<ASTAlterCommand>();

    alter_query->type = ASTAlterCommand::UPDATE;
    alter_query->set(alter_query->predicate, update_query.predicate);
    alter_query->set(alter_query->update_assignments, update_query.assignments);

    if (update_query.partition)
        alter_query->set(alter_query->partition, update_query.partition);

    auto mutation_command = MutationCommand::parse(*alter_query);
    if (!mutation_command)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Failed to convert query '{}' to mutation command. It's a bug", update_query.formatForErrorMessage());

    return *mutation_command;
}

BlockIO InterpreterUpdateQuery::execute()
{
    const auto & settings = getContext()->getSettingsRef();
    if (!settings[Setting::enable_lightweight_update])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Lightweight updates are not allowed. Set 'enable_lightweight_update = 1' to allow them");

    FunctionNameNormalizer::visit(query_ptr.get());
    auto & update_query = query_ptr->as<ASTUpdateQuery &>();

    AccessRightsElements required_access;
    required_access.emplace_back(AccessType::ALTER_UPDATE, update_query.getDatabase(), update_query.getTable());

    const ASTs expressions_evaluated
        = InterpreterAlterQuery::getExpressionsEvaluatedByUpdate(update_query.assignments->children, update_query.predicate);

    if (!update_query.cluster.empty())
    {
        /// Don't let `UPDATE t SET public = secret` copy a column the user can't read into one they can.
        /// The hosts of `ON CLUSTER` may have other columns than this host, so its table is not consulted.
        const Names columns_read = getColumnsReadByExpressionsOverTable(
            expressions_evaluated, StorageID(update_query.getDatabase(), update_query.getTable()), nullptr, getContext());
        if (!columns_read.empty())
            required_access.emplace_back(AccessType::SELECT, update_query.getDatabase(), update_query.getTable(), columns_read);

        DDLQueryOnClusterParams params;
        params.access_to_check = std::move(required_access);
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    if (getContext()->getGlobalContext()->getServerSettings()[ServerSetting::disable_insertion_and_mutation])
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Update queries are prohibited");

    getContext()->checkAccess(required_access);
    auto table_id = getContext()->resolveStorageID(update_query, Context::ResolveOrdinary);
    update_query.setDatabase(table_id.database_name);

    /// First check table storage for validations.
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());

    /// Don't let `UPDATE t SET public = secret` copy a column the user can't read into one they can.
    const Names columns_read = getColumnsReadByExpressionsOverTable(expressions_evaluated, table_id, table, getContext());
    if (!columns_read.empty())
        getContext()->checkAccess(AccessType::SELECT, table_id, columns_read);

    if (table->isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is read-only");

    if (auto supports = table->supportsLightweightUpdate(); !supports)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight updates are not supported. {}", supports.error().text);

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    if (database->shouldReplicateQuery(getContext(), query_ptr))
    {
        /// The other replicas evaluate a partition value without the user, see `rejectPartitionValuesInReplicatedDatabase`.
        rejectPartitionValuesInReplicatedDatabase(*query_ptr, table_id);
        auto guard = DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, database.get());
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), {}, std::move(guard));
    }

    /// Add the default database to the table identifiers of the update expressions, e.g. on the right side of `IN`,
    /// as the other mutation paths do. A separate visitor per expression: the two expressions have separate scopes.
    if (update_query.predicate)
    {
        AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
        ASTPtr predicate = update_query.predicate->ptr();
        visitor.visit(predicate);
    }
    if (update_query.assignments)
    {
        AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
        ASTPtr assignments = update_query.assignments->ptr();
        visitor.visit(assignments);
    }

    MutationCommands commands;
    commands.emplace_back(createMutationCommand(update_query));

    auto table_lock = table->lockForShare(getContext()->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);

    BlockIO res;
    res.pipeline = table->updateLightweight(commands, getContext());
    res.pipeline.addStorageHolder(table);

    /// The patch part is committed while the pipeline runs, so the share lock must outlive this
    /// function: otherwise a concurrent DROP can clear the data parts index under the sink.
    QueryPlanResourceHolder update_resources;
    update_resources.table_locks.emplace_back(std::move(table_lock));
    res.pipeline.addResources(std::move(update_resources));

    return res;
}

void registerInterpreterUpdateQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterUpdateQuery>(args.query, args.context);
    };

    factory.registerInterpreter("InterpreterUpdateQuery", create_fn);
}

}
