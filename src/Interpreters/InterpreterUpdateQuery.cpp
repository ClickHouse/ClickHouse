#include <Interpreters/InterpreterUpdateQuery.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/ContextAccess.h>
#include <Databases/IDatabase.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/replaceLegacyToTime.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int QUERY_IS_PROHIBITED;
}

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool enable_lightweight_update;
    extern const SettingsBool use_legacy_to_time;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

InterpreterUpdateQuery::InterpreterUpdateQuery(ASTPtr query_ptr_, ContextPtr context_)
    : WithContext(context_), query_ptr(std::move(query_ptr_))
{
}

static MutationCommand createMutationCommand(const ASTUpdateQuery & update_query, const Settings & settings)
{
    auto alter_query = make_intrusive<ASTAlterCommand>();

    alter_query->type = ASTAlterCommand::UPDATE;
    alter_query->set(alter_query->predicate, update_query.predicate);
    alter_query->set(alter_query->update_assignments, update_query.assignments);

    if (update_query.partition)
        alter_query->set(alter_query->partition, update_query.partition);

    if (update_query.partitions)
        alter_query->set(alter_query->partitions, update_query.partitions);

    auto mutation_command = MutationCommand::parse(
        *alter_query,
        /* parse_alter_commands = */ false,
        /* with_pure_metadata_commands = */ false,
        settings[Setting::max_parser_depth],
        settings[Setting::max_parser_backtracks]);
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

    /// Inline the bodies of SQL user-defined functions before the database is filled in, otherwise an
    /// unqualified table inside a body is resolved later, in a context whose current database is not
    /// the database of the updated table.
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(query_ptr, getContext());

    /// The spelling must be canonical before the query is enqueued for ON CLUSTER or a Replicated
    /// database: the replaying host may not carry this session's settings.
    if (settings[Setting::use_legacy_to_time])
        replaceLegacyToTime(*query_ptr);

    auto & update_query = query_ptr->as<ASTUpdateQuery &>();

    /// Setting the `_row_exists` lightweight-delete marker to 0 is a delete, not an update
    /// (`DELETE FROM` may rewrite to `UPDATE ... SET _row_exists = 0`), so govern that exact form by
    /// ALTER DELETE. Any other assignment - including `_row_exists = <expr>` that edits the deletion
    /// mask - stays a real update requiring ALTER UPDATE. The shortcut applies only when `_row_exists`
    /// is the hidden virtual marker; on an engine where it is an ordinary physical column it is a normal
    /// update. Resolve the table best-effort (null for a non-local ON CLUSTER target) and fail closed.
    StoragePtr table_for_access;
    auto resolved_table_id = getContext()->tryResolveStorageID(update_query, Context::ResolveOrdinary);

    /// `metadata` is the metadata of the updated table, or of the stand-in of a lazily loaded table that is not loaded yet,
    /// which knows the columns of the table. Null when the table is not on this host.
    auto get_required_access = [&](InterpreterAlterQuery::RowExistsColumnKind row_exists_column_kind, const StorageMetadataHandle & metadata)
    {
        bool deletes_via_row_exists = false;
        bool updates_columns = false;
        for (const ASTPtr & assignment_ast : update_query.assignments->children)
        {
            const bool is_lightweight_delete_assignment = isLightweightDeleteAssignment(assignment_ast->as<const ASTAssignment &>());
            if (!is_lightweight_delete_assignment
                || row_exists_column_kind != InterpreterAlterQuery::RowExistsColumnKind::LightweightDeleteMarker)
                updates_columns = true;
            if (is_lightweight_delete_assignment && row_exists_column_kind != InterpreterAlterQuery::RowExistsColumnKind::Regular)
                deletes_via_row_exists = true;
        }

        AccessRightsElements required_access;
        if (deletes_via_row_exists)
            required_access.emplace_back(AccessType::ALTER_DELETE, update_query.getDatabase(), update_query.getTable());
        if (updates_columns)
            required_access.emplace_back(AccessType::ALTER_UPDATE, update_query.getDatabase(), update_query.getTable());

        /// Don't let `UPDATE t SET public = secret` copy a column the user can't read into one they can.
        /// The hosts of `ON CLUSTER` may have other columns than this host, so its table is not consulted then.
        const ASTs expressions = InterpreterAlterQuery::getExpressionsEvaluatedByUpdate(
            update_query.assignments->children, update_query.predicate, row_exists_column_kind);
        const Names columns_read = getColumnsReadByExpressionsOverTable(
            expressions,
            StorageID(update_query.getDatabase(), update_query.getTable()),
            update_query.cluster.empty() ? metadata : StorageMetadataHandle{},
            getContext());
        if (!columns_read.empty())
            required_access.emplace_back(AccessType::SELECT, update_query.getDatabase(), update_query.getTable(), columns_read);
        if (mayReadAnyColumn(expressions, getContext()))
            required_access.emplace_back(AccessType::SELECT, update_query.getDatabase(), update_query.getTable());
        return required_access;
    };

    auto get_metadata = [&](const StoragePtr & storage)
    {
        return storage ? storage->getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false) : StorageMetadataHandle{};
    };

    /// The checks that do not need the storage, done before a table that a database with `lazy_load_tables` has
    /// not loaded yet is loaded: loading constructs and starts it, so a user without the rights to update it must
    /// not be able to trigger that. The same as in `InterpreterAlterQuery::executeToTable`.
    auto check_access_before_loading = [&](const StoragePtr & storage, const StorageID & storage_id)
    {
        if (!storage)
            return;
        /// The stand-in reports only the physical columns, so it cannot tell whether `_row_exists` is the
        /// lightweight-delete marker. A physical `_row_exists` is always an ordinary column; otherwise the precheck
        /// assumes the marker, which requires the least, and the precise check is repeated on the loaded storage.
        if (!isStorageLoaded(storage))
        {
            const auto stand_in_metadata = storage->getInMemoryMetadataPtr(getContext(), false);
            const bool has_physical_row_exists = stand_in_metadata->getColumns().has(RowExistsColumn::name);
            getContext()->checkAccess(get_required_access(
                has_physical_row_exists
                    ? InterpreterAlterQuery::RowExistsColumnKind::Regular
                    : InterpreterAlterQuery::RowExistsColumnKind::LightweightDeleteMarker,
                stand_in_metadata));
        }
        /// An `Alias` answers the engine facts and the metadata from its target, which loads a lazily loaded
        /// target, and checks `ALTER` on the target only after that, in `StorageAlias::updateLightweight`. The alias
        /// itself needs only `ALTER UPDATE` (`ALTER DELETE` for `_row_exists = 0`), which the precise check verifies.
        if (storage->as<StorageAlias>())
            checkAccessBeforeLoadingLazyTable(
                storage, storage_id, getContext(), {AccessType::ALTER}, LazyTableThroughAlias::Check,
                {AccessType::ALTER_UPDATE, AccessType::ALTER_DELETE});
    };

    if (resolved_table_id)
    {
        /// The database has to be pinned before the access rights and the distributed dispatch are built
        /// from it: otherwise they are expanded to the configured default database of each host, so the
        /// rights that are checked and the table that is updated can name different databases.
        update_query.setDatabase(resolved_table_id.database_name);
        table_for_access = DatabaseCatalog::instance().tryGetTable(resolved_table_id, getContext());
        check_access_before_loading(table_for_access, resolved_table_id);
        /// The required access depends on the virtual columns of the storage, which the stand-in of a lazily
        /// loaded table does not report.
        table_for_access = resolveStorageProxyLoading(table_for_access);
    }
    auto required_access = get_required_access(
        InterpreterAlterQuery::getRowExistsColumnKind(table_for_access, getContext()), get_metadata(table_for_access));

    if (!update_query.cluster.empty())
    {
        /// Substitute the database into table functions that use the current database implicitly, e.g.
        /// `merge('tables_regexp')`, before `executeDDLQueryOnCluster` replaces `currentDatabase()` with the
        /// database of the session. The table identifiers are qualified on each host instead.
        if (resolved_table_id)
        {
            AddDefaultDatabaseVisitor visitor(getContext(), resolved_table_id.getDatabaseName());
            if (update_query.predicate)
                visitor.substituteDatabaseInTableFunctions(*update_query.predicate);
            if (update_query.assignments)
                visitor.substituteDatabaseInTableFunctions(*update_query.assignments);
        }

        DDLQueryOnClusterParams params;
        params.access_to_check = std::move(required_access);
        params.additional_access_check = [captured_query_ptr = query_ptr, context = getContext()](const String & cluster_default_database, bool throw_if_unresolved)
        {
            const auto & captured_update = captured_query_ptr->as<const ASTUpdateQuery &>();
            const auto default_database = captured_update.getDatabase().empty() ? cluster_default_database : captured_update.getDatabase();
            checkNoRowPolicyForSetOperands(captured_query_ptr, default_database, context, throw_if_unresolved);
        };
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    if (getContext()->getGlobalContext()->getServerSettings()[ServerSetting::disable_insertion_and_mutation])
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Update queries are prohibited");

    getContext()->checkAccess(required_access);
    /// Same database as `resolved_table_id` above, resolved again because the `ON CLUSTER` branch returns
    /// before this point, and because this one must throw where that one returns empty. Do not collapse.
    auto table_id = getContext()->resolveStorageID(update_query, Context::ResolveOrdinary);
    update_query.setDatabase(table_id.database_name);

    /// First check table storage for validations.
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());
    /// A concurrent `EXCHANGE` can put another table under this name, and it can be a lazily loaded one that is
    /// not loaded yet, so it gets the same checks before the predicates below load it.
    check_access_before_loading(table, table_id);
    if (const auto resolved_table = resolveStorageProxyLoading(table); resolved_table != table_for_access)
        getContext()->checkAccess(get_required_access(
            InterpreterAlterQuery::getRowExistsColumnKind(resolved_table, getContext()), get_metadata(resolved_table)));
    if (table->isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is read-only");

    if (auto supports = table->supportsLightweightUpdate(); !supports)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight updates are not supported. {}", supports.error().text);

    checkNoRowPolicyForSetOperands(query_ptr, table_id.database_name, getContext());

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    if (database->shouldReplicateQuery(getContext(), query_ptr))
    {
        /// The other replicas evaluate a partition value without the user, see `rejectPartitionValuesInReplicatedDatabase`.
        rejectPartitionValuesInReplicatedDatabase(*query_ptr, table_id);
        auto guard = DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, database.get());
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), {.run_as_submitting_user = true}, std::move(guard));
    }

    /// Expand CTEs before filling the default database, otherwise a CTE alias is qualified as if it
    /// were a table. The context makes CTE expansion respect `enable_global_with_statement`: a CTE
    /// name a subquery does not see is a table name there, and has to be qualified.
    /// The predicate and the assignments share one budget, so `max_expanded_ast_elements` bounds the whole query.
    ExpandedASTBudget expansion_budget(settings[Setting::max_expanded_ast_elements], *query_ptr);
    if (update_query.predicate)
    {
        ASTPtr predicate = update_query.predicate->ptr();
        ApplyWithSubqueryVisitor::visit(predicate, getContext(), expansion_budget);
    }
    if (update_query.assignments)
    {
        ASTPtr assignments = update_query.assignments->ptr();
        ApplyWithSubqueryVisitor::visit(assignments, getContext(), expansion_budget);
    }

    /// Add default database to table identifiers that we can encounter in the update expression.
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
    commands.emplace_back(createMutationCommand(update_query, settings));
    MutationsInterpreter::validateNoCaseInsensitiveSyntaxSetting(commands);

    auto table_lock = table->lockForShare(getContext()->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
    /// A lazy stand-in does not share its lock with the loaded table, and `updateLightweight` forwards to the loaded
    /// one, whose sink runs after this function returns. So the loaded table is locked as well.
    auto resolved_table = resolveStorageProxyLoading(table);
    TableLockHolder resolved_table_lock;
    if (resolved_table != table)
        resolved_table_lock = resolved_table->lockForShare(getContext()->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);

    BlockIO res;
    res.pipeline = table->updateLightweight(commands, getContext());
    res.pipeline.addStorageHolder(table);

    /// The patch part is committed while the pipeline runs, so the share locks must outlive this
    /// function: otherwise a concurrent DROP can clear the data parts index under the sink.
    QueryPlanResourceHolder update_resources;
    update_resources.table_locks.emplace_back(std::move(table_lock));
    if (resolved_table_lock)
    {
        res.pipeline.addStorageHolder(resolved_table);
        update_resources.table_locks.emplace_back(std::move(resolved_table_lock));
    }
    res.pipeline.addResources(std::move(update_resources));

    return res;
}

void registerInterpreterUpdateQuery(InterpreterFactory & factory);
void registerInterpreterUpdateQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterUpdateQuery>(args.query, args.context);
    };

    factory.registerInterpreter("InterpreterUpdateQuery", create_fn);
}

}
