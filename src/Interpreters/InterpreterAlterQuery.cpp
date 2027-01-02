#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/Common/AccessRightsElement.h>
#include <Access/EnabledRowPolicies.h>
#include <Backups/BackupsWorker.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/IDatabase.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Access/RowPolicyAlterColumns.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/MutationsDateTimeLiteralVisitor.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Storages/AlterCommands.h>
#include <Storages/IndicesDescription.h>
#include <Storages/IStorage.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/PartitionCommands.h>
#include <Storages/SelectQueryDescription.h>
#include <Storages/StorageKeeperMap.h>
#include <Storages/StorageProxy.h>

#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <boost/range/algorithm_ext/push_back.hpp>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsBool allow_statistics;
    extern const SettingsBool fsync_metadata;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsAlterUpdateMode alter_update_mode;
    extern const SettingsBool enable_lightweight_update;
    extern const SettingsTimezone session_timezone;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_QUERY;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
    extern const int QUERY_IS_PROHIBITED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// A setting that sends the table's data elsewhere copies the data as it is stored, so nothing can filter the rows
/// that a row policy hides. It reads only the query and the access entities,
/// not the table, so it runs on the initiator. The database is resolved only for such a setting, so that other queries
/// do not need a current database.
void checkNoRowPolicyForExport(const ASTAlterQuery & alter, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type != ASTAlterCommand::MODIFY_SETTING || !command.settings_changes)
            continue;

        const auto & changes = command.settings_changes->as<ASTSetQuery &>().changes;
        if (StorageFactory::instance().getExportAccessOfAnyEngine(changes).empty())
            continue;

        const String database = context->resolveDatabase(alter.getDatabase());
        auto row_policy_filter = context->getRowPolicyFilter(database, alter.getTable(), RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot change the settings of table {}.{} that send its data elsewhere because a row policy applies to it. "
                "The data is copied as it is stored, so its rows cannot be filtered",
                backQuoteIfNeed(database), backQuoteIfNeed(alter.getTable()));
    }
}

/// The storage analyzes the new query of `MODIFY QUERY` in `AlterCommands::apply`, which checks the access of
/// the user to what the query reads: the view is going to read it without the user. But the statement may
/// be applied by a host that works without the submitting user (a host of a `Replicated` database, or a host
/// of `ON CLUSTER` that does not run as the initiating user), and the analysis there checks nothing.
/// So the query is analyzed here as the submitting user, before the statement is handed over.
void checkModifiedQueryPermissions(
    const ASTAlterQuery & alter, const StoragePtr & table, const String & database_name, const ContextPtr & context)
{
    /// The steps are the ones of `AlterCommands::apply`, so that a query gets the same answer here and there.
    bool refreshable = false;
    if (table)
    {
        /// Bypass the per-query snapshot cache: a snapshot cached here would be returned to `alter` and to the reads after it.
        auto metadata = table->getInMemoryMetadataPtr(/*bypass_metadata_cache=*/ true);
        refreshable = metadata->refresh != nullptr;
    }

    /// The names that are left without a database, such as the name of a parameterized view,
    /// are looked up in the database of the view (see `StorageMaterializedView::alter`).
    ContextMutablePtr view_database_context;

    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type == ASTAlterCommand::MODIFY_REFRESH)
            refreshable = true;
        if (command.type != ASTAlterCommand::MODIFY_QUERY || !command.select)
            continue;

        if (!view_database_context)
        {
            view_database_context = Context::createCopy(context);
            view_database_context->setCurrentDatabase(database_name);
        }

        /// The query gets to the storage with its CTEs expanded, and after that with the database of the view
        /// added to the names of the tables that have none. The order matters: the name of a CTE inside its own
        /// body is the name of a table.
        auto select = command.select->clone();
        if (auto * select_with_union = select->as<ASTSelectWithUnionQuery>())
            ApplyWithSubqueryVisitor::visit(*select_with_union);

        AddDefaultDatabaseVisitor visitor(context, database_name);
        visitor.visit(select);

        SelectQueryDescription::getSelectQueryFromASTForMatView(select->clone(), refreshable, view_database_context);
        if (view_database_context->getSettingsRef()[Setting::allow_experimental_analyzer])
            InterpreterSelectQueryAnalyzer::getSampleBlock(select, view_database_context);
        else
            InterpreterSelectWithUnionQuery::getSampleBlock(
                select, view_database_context, /*is_subquery=*/ false, /*is_create_parameterized_view=*/ refreshable);
    }
}

/// A `Replicated`-database host applies the statement without the submitting user. `ON CLUSTER` does
/// not reach this: it is refused unless its hosts run as the initiating user.
void checkAddedIndexPermissions(const ASTAlterQuery & alter, const StoragePtr & table, const ContextPtr & context)
{
    if (!table)
        return;

    bool adds_transform = false;
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type != ASTAlterCommand::ADD_INDEX || !command.index_decl)
            continue;

        if (const auto * declaration = command.index_decl->as<ASTIndexDeclaration>())
            if (hasTextIndexPreOrPostProcessor(*declaration))
                adds_transform = true;
    }

    /// Against the schema the whole statement produces: a command of the same statement can change what
    /// an alias in a transform expands to. Transforms only, so other statements get no extra analysis.
    if (!adds_transform)
        return;

    AlterCommands commands;
    for (const auto & child : alter.command_list->children)
    {
        const auto * command_ast = child->as<ASTAlterCommand>();
        if (command_ast->type == ASTAlterCommand::EXECUTE_COMMAND)
            continue;
        if (auto command = AlterCommand::parse(command_ast))
            commands.emplace_back(std::move(*command));
    }

    /// The same sequence as `executeToTable`: `apply` relies on the checks before it, and it authorizes
    /// the added indices as the user.
    StorageInMemoryMetadata metadata = table->getInMemoryMetadata();
    commands.validate(table, context);
    commands.prepare(metadata);
    table->checkAlterIsPossible(commands, context);
    /// As the storages do before `apply`: an explicit `ADD STATISTICS` replaces an implicit one.
    removeImplicitStatistics(metadata.columns);
    commands.apply(metadata, context);
}

/// `SAMPLE ... OFFSET` filters rows by the sampling key, so the key needs `SELECT` on what it reads; an unbound name may read anything.
void addRequiredSelectForSamplingKey(
    AccessRightsElements & required_access,
    const ASTAlterCommand & command,
    const String & database,
    const String & table,
    const StoragePtr & storage,
    const ContextPtr & context)
{
    RequiredSourceColumnsVisitor::Data data;
    RequiredSourceColumnsVisitor(data).visit(command.sample_by->ptr());
    const NameSet names = data.requiredColumns();
    if (names.empty())
        return;

    StorageMetadataPtr metadata;
    if (storage)
        metadata = storage->getInMemoryMetadataPtr();

    Names columns(names.begin(), names.end());
    const bool bound = metadata && std::ranges::all_of(columns, [&](const String & name)
        { return metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name).has_value(); });
    if (!bound)
    {
        required_access.emplace_back(AccessType::SELECT, database, table);
        return;
    }

    /// A subcolumn is checked as its column: a grant on the column does not cover the name of the subcolumn.
    for (auto & name : columns)
        name = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name)->getNameInStorage();

    std::ranges::sort(columns);
    required_access.emplace_back(
        AccessType::SELECT, database, table,
        metadata->getColumns().getColumnNamesForSelectAccessCheck(columns, context, StorageID(database, table)));
}

}

InterpreterAlterQuery::InterpreterAlterQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_)
{
}


BlockIO InterpreterAlterQuery::execute()
{
    FunctionNameNormalizer::visit(query_ptr.get());
    const auto & alter = query_ptr->as<ASTAlterQuery &>();
    if (alter.alter_object == ASTAlterQuery::AlterObjectType::DATABASE)
    {
        return executeToDatabase(alter);
    }
    if (alter.alter_object == ASTAlterQuery::AlterObjectType::TABLE)
    {
        return executeToTable(alter);
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown alter object type");
}

BlockIO InterpreterAlterQuery::executeToTable(const ASTAlterQuery & alter)
{
    ASTSelectWithUnionQuery * modify_query = nullptr;

    for (auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (command_ast->sql_security)
            InterpreterCreateQuery::processSQLSecurityOption(getContext(), command_ast->sql_security->as<ASTSQLSecurity &>());
        else if (command_ast->type == ASTAlterCommand::MODIFY_QUERY)
            modify_query = command_ast->select->as<ASTSelectWithUnionQuery>();
    }

    BlockIO res;
    const auto & settings = getContext()->getSettingsRef();

    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(query_ptr, getContext());

    auto table_id = getContext()->tryResolveStorageID(alter);
    StoragePtr table;

    if (table_id)
    {
        query_ptr->as<ASTAlterQuery &>().setDatabase(table_id.database_name);
        /// Not resolved: `StorageProxy::alter` is what refreshes the metadata a lazily loaded table reports.
        table = DatabaseCatalog::instance().tryGetTable(table_id, getContext());
    }

    if (!alter.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))
    {
        if (table && castStorage<StorageKeeperMap>(table, DeferredTable::Load))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mutations with ON CLUSTER are not allowed for KeeperMap tables");

        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess();
        params.additional_access_check = [captured_query_ptr = query_ptr, table, context = getContext()](bool throw_if_unresolved)
        {
            /// `throw_if_unresolved` means the hosts do not run the query as this user.
            if (!throw_if_unresolved)
                return;

            const auto & captured_alter = captured_query_ptr->as<const ASTAlterQuery &>();
            for (const auto & child : captured_alter.command_list->children)
            {
                const auto & command = child->as<const ASTAlterCommand &>();
                if (command.type != ASTAlterCommand::ADD_INDEX || !command.index_decl)
                    continue;
                if (const auto * declaration = command.index_decl->as<ASTIndexDeclaration>())
                    rejectTextIndexTransformWithoutInitiatorUser(*declaration);
            }

            /// The hosts would analyze the new query of a view with full access, so it is analyzed here as the user.
            const auto default_database = captured_alter.getDatabase().empty() ? context->getCurrentDatabase() : captured_alter.getDatabase();
            checkModifiedQueryPermissions(captured_alter, table, default_database, context);
        };
        /// The hosts run the entry without the user, so the row policy is checked here before the entry is enqueued.
        checkNoRowPolicyForExport(alter, getContext());
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    getContext()->checkAccess(getRequiredAccess(table));
    checkNoRowPolicyForExport(alter, getContext());

    if (!table_id)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(alter.getDatabase()));

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);

    checkAddedIndexPermissions(alter, table, getContext());
    checkModifiedQueryPermissions(alter, table, table_id.database_name, getContext());

    if (database->shouldReplicateQuery(getContext(), query_ptr))
    {
        /// The other replicas evaluate a partition value without the user, see `rejectPartitionValuesInReplicatedDatabase`.
        rejectPartitionValuesInReplicatedDatabase(*query_ptr, table_id);
        auto guard = DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, database.get());
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), {}, std::move(guard));
    }

#if CLICKHOUSE_CLOUD
    if (SharedDatabaseCatalog::shouldReplicateQuery(getContext(), query_ptr))
    {
        return SharedDatabaseCatalog::instance().tryExecuteDDLQuery(query_ptr, getContext());
    }
#endif

    if (!table)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Could not find table: {}", table_id.table_name);

    checkStorageSupportsTransactionsIfNeeded(table, getContext());
    if (table->isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is read-only");

#if CLICKHOUSE_CLOUD
    if (alter.isUnlockSnapshot())
    {
        ContextPtr context = getContext();
        auto & backups_worker = context->getBackupsWorker();
        backups_worker.unlockSnapshot(query_ptr, context);
        return res;
    }
#endif

    auto table_lock = table->lockForShare(getContext()->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);

    if (modify_query)
    {
        // Expand CTE before filling default database
        ApplyWithSubqueryVisitor::visit(*modify_query);
    }

    /// Add default database to table identifiers that we can encounter in e.g. default expressions, mutation expression, etc.
    AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
    ASTPtr command_list_ptr = alter.command_list->ptr();
    visitor.visit(command_list_ptr);

    AlterCommands alter_commands;
    PartitionCommands partition_commands;
    MutationCommands mutation_commands;
    std::vector<const ASTAlterCommand *> execute_commands;

    for (const auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (command_ast->type == ASTAlterCommand::EXECUTE_COMMAND)
        {
            execute_commands.push_back(command_ast);
        }
        else if (auto alter_command = AlterCommand::parse(command_ast))
        {
            alter_commands.emplace_back(std::move(*alter_command));
        }
        else if (auto partition_command = PartitionCommand::parse(command_ast))
        {
            partition_commands.emplace_back(std::move(*partition_command));
        }
        else if (auto mut_command = MutationCommand::parse(*command_ast))
        {
            if (mut_command->type == MutationCommand::UPDATE || mut_command->type == MutationCommand::DELETE)
            {
                /// TODO: add a check for result query size.
                auto rewritten_command_ast = replaceNonDeterministicToScalars(*command_ast, getContext());
                if (rewritten_command_ast)
                {
                    auto * new_alter_command = rewritten_command_ast->as<ASTAlterCommand>();
                    mut_command = MutationCommand::parse(*new_alter_command);
                    if (!mut_command)
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Alter command '{}' is rewritten to invalid command '{}'",
                            command_ast->formatForErrorMessage(), rewritten_command_ast->formatForErrorMessage());
                }
            }

            /// When session_timezone is set, string literals compared to DateTime columns
            /// must be wrapped with explicit timezone to avoid misinterpretation in the
            /// background mutation thread which lacks the session context.
            const auto & session_tz = settings[Setting::session_timezone].value;
            if (!session_tz.empty())
            {
                const auto & source_ast = *mut_command->ast->as<ASTAlterCommand>();
                auto tz_rewritten_ast = rewriteDateTimeLiteralsWithTimezone(
                    source_ast, table->getInMemoryMetadata().columns, session_tz);
                if (tz_rewritten_ast)
                {
                    auto * tz_alter_command = tz_rewritten_ast->as<ASTAlterCommand>();
                    mut_command = MutationCommand::parse(*tz_alter_command);
                    if (!mut_command)
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Alter command '{}' is rewritten to invalid command '{}'",
                            source_ast.formatForErrorMessage(), tz_rewritten_ast->formatForErrorMessage());
                }
            }

            mutation_commands.emplace_back(std::move(*mut_command));
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong parameter type in ALTER query");

        if (!settings[Setting::allow_statistics] && (
            command_ast->type == ASTAlterCommand::ADD_STATISTICS ||
            command_ast->type == ASTAlterCommand::DROP_STATISTICS ||
            command_ast->type == ASTAlterCommand::MATERIALIZE_STATISTICS))
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Alter table with statistic is disabled. Turn on allow_statistics");
    }

    if (typeid_cast<DatabaseReplicated *>(database.get()))
    {
        int command_types_count = !mutation_commands.empty() + !partition_commands.empty() + !alter_commands.empty();
        bool mixed_settings_amd_metadata_alter = alter_commands.hasNonReplicatedAlterCommand() && !alter_commands.areNonReplicatedAlterCommands();
        if (1 < command_types_count || mixed_settings_amd_metadata_alter)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "For Replicated databases it's not allowed "
                                                         "to execute ALTERs of different types (replicated and non replicated) in single query");
    }

    /// Check for conflicts between RENAME COLUMN and UPDATE/DELETE operations.
    /// If a column is both renamed and used in UPDATE/DELETE in the same ALTER, we must fail early
    /// to ensure atomicity - otherwise RENAME would succeed but UPDATE/DELETE would fail,
    /// leaving the table in an unexpected state. See issue #70678.
    if (!alter_commands.empty() && mutation_commands.hasNonEmptyMutationCommands())
    {
        NameSet columns_to_rename;
        for (const auto & command : alter_commands)
            if (command.type == AlterCommand::RENAME_COLUMN)
                columns_to_rename.insert(command.column_name);

        if (!columns_to_rename.empty())
        {
            /// Check UPDATE columns
            NameSet updated_columns = mutation_commands.getAllUpdatedColumns();
            for (const auto & column_name : columns_to_rename)
            {
                if (updated_columns.contains(column_name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot UPDATE column {} and RENAME it in the same ALTER query. "
                        "Please split into separate ALTER statements.",
                        backQuote(column_name));
            }

            /// Check DELETE/UPDATE predicates for references to renamed columns
            for (const auto & command : mutation_commands)
            {
                if (command.predicate)
                {
                    auto identifiers = IdentifiersCollector::collect(command.predicate);
                    for (const auto * identifier : identifiers)
                    {
                        auto column_name = IdentifierSemantic::getColumnName(*identifier);
                        if (column_name && columns_to_rename.contains(*column_name))
                        {
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Cannot use column {} in {} predicate and RENAME it in the same ALTER query. "
                                "Please split into separate ALTER statements.",
                                backQuote(*column_name),
                                command.type == MutationCommand::DELETE ? "DELETE" : "UPDATE");
                        }
                    }
                }
            }
        }
    }

    if (mutation_commands.hasNonEmptyMutationCommands() || !partition_commands.empty())
    {
        if (getContext()->getServerSettings()[ServerSetting::disable_insertion_and_mutation]
            && table_id.getDatabaseName() != DatabaseCatalog::SYSTEM_DATABASE)
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Mutations are prohibited");
    }

    if (mutation_commands.hasAnyUpdateCommand())
    {
        auto supports_lightweight_update = [&] -> std::expected<void, PreformattedMessage>
        {
            if (!settings[Setting::enable_lightweight_update])
                return std::unexpected(PreformattedMessage::create("Lightweight updates are not allowed. Set 'enable_lightweight_update = 1' to allow them"));

            if (!alter_commands.empty() || !partition_commands.empty() || !mutation_commands.hasOnlyUpdateCommands())
                return std::unexpected(PreformattedMessage::create("Query has non UPDATE commands"));

            return table->supportsLightweightUpdate();
        }();

        auto alter_update_mode = settings[Setting::alter_update_mode];
        if (!supports_lightweight_update && alter_update_mode == AlterUpdateMode::LIGHTWEIGHT_FORCE)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Setting alter_update_mode='{}' but cannot execute query '{}' as a lightweight update. {}",
                alter_update_mode.toString(), query_ptr->formatForErrorMessage(), supports_lightweight_update.error().text);
        }
        else if (supports_lightweight_update && alter_update_mode != AlterUpdateMode::HEAVY)
        {
            LOG_DEBUG(getLogger("InterpreterAlterQuery"), "Will execute query '{}' as a lightweight update", query_ptr->formatForErrorMessage());
            res.pipeline = table->updateLightweight(mutation_commands, getContext());
            res.pipeline.addStorageHolder(table);

            /// The patch part is committed while the pipeline runs, so the share lock must outlive this
            /// function: otherwise a concurrent DROP can clear the data parts index under the sink.
            QueryPlanResourceHolder update_resources;
            update_resources.table_locks.emplace_back(std::move(table_lock));
            res.pipeline.addResources(std::move(update_resources));

            return res;
        }
    }

    if (!alter_commands.empty())
    {
        auto alter_lock = table->lockForAlter(settings[Setting::lock_acquire_timeout]);
        StorageInMemoryMetadata metadata = table->getInMemoryMetadata();
        alter_commands.validate(table, getContext());
        alter_commands.prepare(metadata);
        table->checkAlterIsPossible(alter_commands, getContext());
        checkRowPoliciesBeforeAlter(table->getStorageID(), metadata.getColumns(), alter_commands, getContext());
        table->alter(alter_commands, getContext(), alter_lock);
    }

    /// Get newest metadata_snapshot after execute ALTER command, in order to
    /// support like materialize index in the same ALTER query that creates it.
    auto metadata_snapshot = table->getInMemoryMetadataPtr();

    if (mutation_commands.hasNonEmptyMutationCommands())
    {
        for (const auto & command : mutation_commands)
        {
            /// Check it after alter finished, so we can add TTL and materialize TTL in the same ALTER query.
            if (command.type == MutationCommand::MATERIALIZE_TTL && !metadata_snapshot->hasAnyTTL())
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Cannot MATERIALIZE TTL as there is no TTL set for table {}", table->getStorageID().getNameForLogs());
        }

        table->checkMutationIsPossible(mutation_commands, settings);
        MutationsInterpreter::Settings mutation_settings(false);
        MutationsInterpreter(table, metadata_snapshot, mutation_commands, getContext(), mutation_settings).validate();
        table->mutate(mutation_commands, getContext());
    }

    if (!partition_commands.empty())
    {
        table->checkAlterPartitionIsPossible(partition_commands, metadata_snapshot, settings, getContext());
        auto partition_commands_pipe = table->alterPartition(metadata_snapshot, partition_commands, getContext());
        if (!partition_commands_pipe.empty())
            res.pipeline = QueryPipeline(std::move(partition_commands_pipe));
    }

    for (const auto * execute_command : execute_commands)
    {
        ASTPtr args_ast = execute_command->execute_args ? execute_command->execute_args->ptr() : nullptr;
        auto execute_pipe = table->executeCommand(execute_command->execute_command_name, args_ast, getContext());
        if (!execute_pipe.empty())
            res.pipeline = QueryPipeline(std::move(execute_pipe));
    }

    return res;
}


BlockIO InterpreterAlterQuery::executeToDatabase(const ASTAlterQuery & alter)
{
    BlockIO res;
    getContext()->checkAccess(getRequiredAccess());
    DatabasePtr database = DatabaseCatalog::instance().getDatabase(alter.getDatabase());
    AlterCommands alter_commands;

    for (const auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (auto alter_command = AlterCommand::parse(command_ast))
            alter_commands.emplace_back(std::move(*alter_command));
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong parameter type in ALTER DATABASE query");
    }

    if (!alter.cluster.empty())
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess();
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

#if CLICKHOUSE_CLOUD
    bool managed_by_shared_catalog = SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::isDatabaseEngineSupported(database->getEngineName());
    if (managed_by_shared_catalog && !getContext()->getClientInfo().is_shared_catalog_internal)
    {
        return SharedDatabaseCatalog::instance().tryExecuteDDLQuery(query_ptr, getContext());
    }
#endif

    if (!alter_commands.empty())
    {
        /// Only ALTER SETTING and ALTER COMMENT is supported.
        for (const auto & command : alter_commands)
        {
            if (command.type != AlterCommand::MODIFY_DATABASE_SETTING && command.type != AlterCommand::MODIFY_DATABASE_COMMENT)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported alter type for database engines");
        }

        for (const auto & command : alter_commands)
        {
            if (command.ignore)
                continue;

            switch (command.type)
            {
                case AlterCommand::MODIFY_DATABASE_SETTING:
                    database->applySettingsChanges(command.settings_changes, getContext());
                    break;
                case AlterCommand::MODIFY_DATABASE_COMMENT:
                    database->alterDatabaseComment(command, getContext());
                    break;
                default:
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported alter command");
            }
        }
    }

    return res;
}

ASTs InterpreterAlterQuery::getExpressionsEvaluatedByUpdate(const ASTs & assignments, const ASTPtr & predicate)
{
    /// `_row_exists = 0` (what `DELETE FROM` becomes) reads nothing. The predicate is always checked.
    ASTs expressions;
    for (const ASTPtr & assignment_ast : assignments)
        expressions.push_back(assignment_ast->as<const ASTAssignment &>().expression());
    if (predicate)
        expressions.push_back(predicate);
    return expressions;
}

ASTs InterpreterAlterQuery::getExpressionsEvaluatedByCommand(const ASTAlterCommand & command)
{
    switch (command.type)
    {
        case ASTAlterCommand::ADD_COLUMN:
        case ASTAlterCommand::MODIFY_COLUMN:
        {
            if (!command.col_decl)
                return {};
            const auto & declaration = command.col_decl->as<const ASTColumnDeclaration &>();
            return {declaration.getDefaultExpression(), declaration.getTTL()};
        }
        case ASTAlterCommand::UPDATE:
        {
            return getExpressionsEvaluatedByUpdate(
                command.update_assignments->children, command.predicate ? command.predicate->ptr() : nullptr);
        }
        case ASTAlterCommand::DELETE:
        {
            if (!command.predicate)
                return {};
            return {command.predicate->ptr()};
        }
        case ASTAlterCommand::MODIFY_TTL:
        {
            ASTs expressions;
            if (!command.ttl)
                return expressions;
            for (const auto & child : command.ttl->children)
            {
                const auto * element = child->as<ASTTTLElement>();
                if (!element)
                {
                    expressions.push_back(child);
                    continue;
                }
                expressions.push_back(element->ttl());
                expressions.push_back(element->where());
                expressions.insert(expressions.end(), element->group_by_key.begin(), element->group_by_key.end());
                for (const auto & assignment_ast : element->group_by_assignments)
                    expressions.push_back(assignment_ast->as<const ASTAssignment &>().expression());
            }
            return expressions;
        }
        default:
            return {};
    }
}

AccessRightsElements InterpreterAlterQuery::getRequiredAccess(const StoragePtr & storage) const
{
    AccessRightsElements required_access;
    const auto & alter = query_ptr->as<ASTAlterQuery &>();

    /// The grants of some settings depend on the engine. A table that is not loaded yet is a stand-in without its name.
    const StoragePtr resolved_storage = storage ? resolveStorageProxyLoading(storage) : nullptr;
    const String engine = resolved_storage ? resolved_storage->getName() : String{};

    /// The expressions of the commands need `SELECT` on the columns they read, otherwise e.g. `ADD COLUMN c ALIAS secret`
    /// exposes a column the user cannot read. A column added by an earlier command of this `ALTER` does not exist yet
    /// and is not read; `ADD COLUMN IF NOT EXISTS` does not count, the column may exist. The hosts of `ON CLUSTER` may
    /// have other columns than this host, so its table is not consulted then.
    NameSet columns_added_by_statement;
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<ASTAlterCommand &>();
        boost::range::push_back(required_access, getRequiredAccessForCommand(
            command, alter.getDatabase(), alter.getTable(), engine));

        if (command.type == ASTAlterCommand::MODIFY_SAMPLE_BY)
        {
            /// The hosts of `ON CLUSTER` may apply the key without the user, depending on their own server settings.
            if (alter.cluster.empty())
                addRequiredSelectForSamplingKey(
                    required_access, command, alter.getDatabase(), alter.getTable(), resolved_storage, getContext());
            else
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable());
        }

        if (const ASTs expressions = getExpressionsEvaluatedByCommand(command); !expressions.empty())
        {
            const Names columns_read = getColumnsReadByExpressionsOverTable(
                expressions, StorageID(alter.getDatabase(), alter.getTable()), storage, getContext(), columns_added_by_statement);
            if (!columns_read.empty())
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable(), columns_read);
        }

        if (command.type == ASTAlterCommand::ADD_COLUMN && !command.if_not_exists && command.col_decl)
            columns_added_by_statement.insert(command.col_decl->as<const ASTColumnDeclaration &>().name);
    }
    return required_access;
}


AccessRightsElements InterpreterAlterQuery::getRequiredAccessForCommand(
    const ASTAlterCommand & command, const String & database, const String & table, const String & engine)
{
    AccessRightsElements required_access;

    auto column_name = [&]() -> String { return getIdentifierName(command.column); };
    auto column_name_from_col_decl = [&]() -> std::string_view { return command.col_decl->as<ASTColumnDeclaration &>().name; };
    auto column_names_from_update_assignments = [&]() -> std::vector<std::string_view>
    {
        std::vector<std::string_view> column_names;
        for (const ASTPtr & assignment_ast : command.update_assignments->children)
            column_names.emplace_back(assignment_ast->as<const ASTAssignment &>().column_name);
        return column_names;
    };

    switch (command.type)
    {
        case ASTAlterCommand::UPDATE:
        {
            required_access.emplace_back(AccessType::ALTER_UPDATE, database, table, column_names_from_update_assignments());
            break;
        }
        case ASTAlterCommand::ADD_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_COLUMN, database, table, column_name_from_col_decl());
            break;
        }
        case ASTAlterCommand::DROP_COLUMN:
        {
            if (command.clear_column)
                required_access.emplace_back(AccessType::ALTER_CLEAR_COLUMN, database, table, column_name());
            else
                required_access.emplace_back(AccessType::ALTER_DROP_COLUMN, database, table, column_name());
            break;
        }
        case ASTAlterCommand::MODIFY_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_COLUMN, database, table, column_name_from_col_decl());
            break;
        }
        case ASTAlterCommand::COMMENT_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_COMMENT_COLUMN, database, table, column_name());
            break;
        }
        case ASTAlterCommand::MATERIALIZE_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_MATERIALIZE_COLUMN, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_ORDER_BY:
        {
            required_access.emplace_back(AccessType::ALTER_ORDER_BY, database, table);
            break;
        }
        case ASTAlterCommand::REMOVE_SAMPLE_BY:
        case ASTAlterCommand::MODIFY_SAMPLE_BY:
        {
            required_access.emplace_back(AccessType::ALTER_SAMPLE_BY, database, table);
            break;
        }
        case ASTAlterCommand::ADD_STATISTICS:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_STATISTICS, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_STATISTICS:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_STATISTICS, database, table);
            break;
        }
        case ASTAlterCommand::DROP_STATISTICS:
        {
            required_access.emplace_back(AccessType::ALTER_DROP_STATISTICS, database, table);
            break;
        }
        case ASTAlterCommand::MATERIALIZE_STATISTICS:
        {
            required_access.emplace_back(AccessType::ALTER_MATERIALIZE_STATISTICS, database, table);
            break;
        }
        case ASTAlterCommand::UNLOCK_SNAPSHOT:
        {
            required_access.emplace_back(AccessType::ALTER_UNLOCK_SNAPSHOT, database, table);
            break;
        }
        case ASTAlterCommand::ADD_INDEX:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_INDEX, database, table);
            break;
        }
        case ASTAlterCommand::DROP_INDEX:
        {
            if (command.clear_index)
                required_access.emplace_back(AccessType::ALTER_CLEAR_INDEX, database, table);
            else
                required_access.emplace_back(AccessType::ALTER_DROP_INDEX, database, table);
            break;
        }
        case ASTAlterCommand::MATERIALIZE_INDEX:
        {
            required_access.emplace_back(AccessType::ALTER_MATERIALIZE_INDEX, database, table);
            break;
        }
        case ASTAlterCommand::ADD_CONSTRAINT:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_CONSTRAINT, database, table);
            break;
        }
        case ASTAlterCommand::DROP_CONSTRAINT:
        {
            required_access.emplace_back(AccessType::ALTER_DROP_CONSTRAINT, database, table);
            break;
        }
        case ASTAlterCommand::ADD_PROJECTION:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_PROJECTION, database, table);
            break;
        }
        case ASTAlterCommand::DROP_PROJECTION:
        {
            if (command.clear_projection)
                required_access.emplace_back(AccessType::ALTER_CLEAR_PROJECTION, database, table);
            else
                required_access.emplace_back(AccessType::ALTER_DROP_PROJECTION, database, table);
            break;
        }
        case ASTAlterCommand::MATERIALIZE_PROJECTION:
        {
            required_access.emplace_back(AccessType::ALTER_MATERIALIZE_PROJECTION, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_TTL:
        case ASTAlterCommand::REMOVE_TTL:
        {
            required_access.emplace_back(AccessType::ALTER_TTL, database, table);
            break;
        }
        case ASTAlterCommand::MATERIALIZE_TTL:
        {
            required_access.emplace_back(AccessType::ALTER_MATERIALIZE_TTL, database, table);
            break;
        }
        case ASTAlterCommand::REWRITE_PARTS:
        {
            required_access.emplace_back(AccessType::ALTER_REWRITE_PARTS, database, table);
            break;
        }
        case ASTAlterCommand::RESET_SETTING: [[fallthrough]];
        case ASTAlterCommand::MODIFY_SETTING:
        {
            required_access.emplace_back(AccessType::ALTER_SETTINGS, database, table);

            /// A setting that sends the table's data elsewhere, e.g. the move destination of a queue, is the same data flow as
            /// `INSERT INTO FUNCTION s3(...) SELECT * FROM <table>`. The creator of the table supplied its source and credentials,
            /// so the reading part is `SELECT` on the table. For `ON CLUSTER`, `engine` is empty, so the grants can be checked
            /// without the table.
            if (command.type == ASTAlterCommand::MODIFY_SETTING && command.settings_changes)
            {
                const auto & changes = command.settings_changes->as<ASTSetQuery &>().changes;
                auto export_access = engine.empty()
                    ? StorageFactory::instance().getExportAccessOfAnyEngine(changes)
                    : StorageFactory::instance().getExportAccess(changes, engine);
                if (!export_access.empty())
                {
                    required_access.append_range(std::move(export_access));
                    required_access.emplace_back(AccessType::SELECT, database, table);
                }
            }
            break;
        }
        case ASTAlterCommand::ATTACH_PARTITION:
        {
            required_access.emplace_back(AccessType::INSERT, database, table);
            break;
        }
        case ASTAlterCommand::DELETE:
        case ASTAlterCommand::APPLY_DELETED_MASK:
        case ASTAlterCommand::DROP_PARTITION:
        case ASTAlterCommand::DROP_DETACHED_PARTITION:
        case ASTAlterCommand::FORGET_PARTITION:
        {
            required_access.emplace_back(AccessType::ALTER_DELETE, database, table);
            break;
        }
        case ASTAlterCommand::MOVE_PARTITION:
        {
            switch (command.move_destination_type)
            {
                case DataDestinationType::DISK: [[fallthrough]];
                case DataDestinationType::VOLUME:
                    required_access.emplace_back(AccessType::ALTER_MOVE_PARTITION, database, table);
                    break;
                case DataDestinationType::TABLE:
                    required_access.emplace_back(AccessType::ALTER_MOVE_PARTITION, database, table);
                    required_access.emplace_back(AccessType::INSERT, command.to_database, command.to_table);
                    break;
                case DataDestinationType::SHARD:
                    required_access.emplace_back(AccessType::ALTER_MOVE_PARTITION, database, table);
                    required_access.emplace_back(AccessType::MOVE_PARTITION_BETWEEN_SHARDS);
                    break;
                case DataDestinationType::DELETE:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected destination type for command.");
            }
            break;
        }
        case ASTAlterCommand::REPLACE_PARTITION:
        {
            required_access.emplace_back(AccessType::SELECT, command.from_database, command.from_table);
            required_access.emplace_back(AccessType::ALTER_DELETE | AccessType::INSERT, database, table);
            break;
        }
        case ASTAlterCommand::FETCH_PARTITION:
        {
            /// The source is a ZooKeeper path, it is checked in `StorageReplicatedMergeTree::fetchPartition`.
            required_access.emplace_back(AccessType::ALTER_FETCH_PARTITION | AccessType::INSERT, database, table);
            break;
        }
        case ASTAlterCommand::FREEZE_PARTITION:
        case ASTAlterCommand::FREEZE_ALL:
        case ASTAlterCommand::UNFREEZE_PARTITION:
        case ASTAlterCommand::UNFREEZE_ALL:
        {
            required_access.emplace_back(AccessType::ALTER_FREEZE_PARTITION, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_QUERY:
        {
            required_access.emplace_back(AccessType::ALTER_VIEW_MODIFY_QUERY, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_REFRESH:
        {
            required_access.emplace_back(AccessType::ALTER_VIEW_MODIFY_REFRESH, database, table);
            break;
        }
        case ASTAlterCommand::RENAME_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_RENAME_COLUMN, database, table, column_name());
            break;
        }
        case ASTAlterCommand::MODIFY_DATABASE_SETTING:
        {
            required_access.emplace_back(AccessType::ALTER_DATABASE_SETTINGS, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_DATABASE_COMMENT:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_DATABASE_COMMENT, database, table);
            break;
        }
        case ASTAlterCommand::NO_TYPE:
            break;
        case ASTAlterCommand::MODIFY_COMMENT:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_COMMENT, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_SQL_SECURITY:
        {
            required_access.emplace_back(AccessType::ALTER_VIEW_MODIFY_SQL_SECURITY, database, table);
            break;
        }
        case ASTAlterCommand::APPLY_PATCHES:
        {
            required_access.emplace_back(AccessType::ALTER_UPDATE, database, table);
            break;
        }
        case ASTAlterCommand::EXECUTE_COMMAND:
        {
            required_access.emplace_back(AccessType::ALTER_EXECUTE, database, table);
            break;
        }
    }

    return required_access;
}

void InterpreterAlterQuery::extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr & ast, ContextPtr query_context) const
{
    const auto & alter = ast->as<const ASTAlterQuery &>();

    if (alter.command_list != nullptr && alter.alter_object != ASTAlterQuery::AlterObjectType::DATABASE)
    {
        auto main_database = alter.getDatabase();
        auto main_table = alter.getTable();

        if (main_database.empty())
            main_database = query_context->getCurrentDatabase();

        String prefix = backQuoteIfNeed(main_database) + "." + backQuoteIfNeed(main_table) + ".";

        for (const auto & child : alter.command_list->children)
        {
            const auto * command = child->as<ASTAlterCommand>();

            if (command->column)
                elem.query_columns.insert(prefix + command->column->getColumnName());

            if (command->rename_to)
                elem.query_columns.insert(prefix + command->rename_to->getColumnName());

            // ADD COLUMN
            if (command->col_decl)
            {
                elem.query_columns.insert(prefix + command->col_decl->as<ASTColumnDeclaration &>().name);
            }

            if (!command->from_table.empty())
            {
                String database = command->from_database.empty() ? getContext()->getCurrentDatabase() : command->from_database;
                elem.query_databases.insert(database);
                elem.query_tables.insert(database + "." + command->from_table);
            }

            if (!command->to_table.empty())
            {
                String database = command->to_database.empty() ? getContext()->getCurrentDatabase() : command->to_database;
                elem.query_databases.insert(database);
                elem.query_tables.insert(database + "." + command->to_table);
            }
        }
    }
}

void registerInterpreterAlterQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterAlterQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterAlterQuery", create_fn);
}

}
