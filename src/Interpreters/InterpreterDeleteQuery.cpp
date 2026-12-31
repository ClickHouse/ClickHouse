#include <Interpreters/InterpreterDeleteQuery.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/replaceLegacyToTime.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/IDatabase.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterUpdateQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserAlterQuery.h>
#include <Parsers/ParserUpdateQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include "config.h"
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedSystemDatabase.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsBool use_legacy_to_time;
    extern const SettingsBool enable_lightweight_delete;
    extern const SettingsUInt64 lightweight_deletes_sync;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsLightweightDeleteMode lightweight_delete_mode;
    extern const SettingsBool enable_lightweight_update;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsLightweightMutationProjectionMode lightweight_mutation_projection_mode;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

namespace ErrorCodes
{
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_IS_PROHIBITED;
}


/// The cluster case ships the DELETE itself rather than a rewritten ALTER, so that every host
/// derives its delete mode and its own storage-check relaxation from its own settings.
/// The table identifiers are qualified on each host instead.
static BlockIO executeDeleteQueryOnCluster(const ASTPtr & query_ptr, const ContextPtr & context, const StorageID & table_id)
{
    /// Substitute the database into table functions that use the current database implicitly, e.g.
    /// `merge('tables_regexp')`, before `executeDDLQueryOnCluster` replaces `currentDatabase()` with
    /// the database of the session.
    AddDefaultDatabaseVisitor visitor(context, table_id.getDatabaseName());
    const auto & mutable_delete_query = query_ptr->as<ASTDeleteQuery &>();
    if (mutable_delete_query.predicate)
        visitor.substituteDatabaseInTableFunctions(*mutable_delete_query.predicate);
    if (mutable_delete_query.partition)
        visitor.substituteDatabaseInTableFunctions(*mutable_delete_query.partition);

    DDLQueryOnClusterParams params;
    params.access_to_check.emplace_back(AccessType::ALTER_DELETE, table_id.database_name, table_id.table_name);
    params.additional_access_check = [captured_query_ptr = query_ptr, table_id, context](const String &, bool throw_if_unresolved)
    {
        checkNoRowPolicyForSetOperands(captured_query_ptr, table_id.database_name, context, throw_if_unresolved);
    };
    return executeDDLQueryOnCluster(query_ptr, context, params);
}


InterpreterDeleteQuery::InterpreterDeleteQuery(const ASTPtr & query_ptr_, ContextPtr context_) : WithContext(context_), query_ptr(query_ptr_)
{
}

BlockIO InterpreterDeleteQuery::execute()
{
    FunctionNameNormalizer::visit(query_ptr.get());

    /// Inline the bodies of SQL user-defined functions before the database is filled in, otherwise an
    /// unqualified table inside a body is resolved later, in a context whose current database is not
    /// the database of the deleted-from table.
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(query_ptr, getContext());

    /// The spelling must be canonical before the query is enqueued for a Replicated database or
    /// lowered into an UPDATE / ALTER text: the replaying host may not carry this session's settings.
    /// SQL UDF bodies are inlined above, so a `toTime` hidden in one is canonicalized too.
    if (getContext()->getSettingsRef()[Setting::use_legacy_to_time])
        replaceLegacyToTime(*query_ptr);

    const ASTDeleteQuery & delete_query = query_ptr->as<ASTDeleteQuery &>();
    /// A clustered DELETE does not need the database on the initiator either, so a missing database is not
    /// an error here. A name that cannot be resolved at all still throws in `resolveStorageID`.
    StorageID table_id = StorageID::createEmpty();
    if (!delete_query.cluster.empty())
        table_id = getContext()->tryResolveStorageID(delete_query, Context::ResolveOrdinary);
    if (!table_id)
        table_id = getContext()->resolveStorageID(delete_query, Context::ResolveOrdinary);

    getContext()->checkAccess(AccessType::ALTER_DELETE, table_id);
    const auto & settings = getContext()->getSettingsRef();

    query_ptr->as<ASTDeleteQuery &>().setDatabase(table_id.database_name);

    /// First check table storage for validations. A clustered DELETE is shipped to the hosts as itself,
    /// so the table does not have to exist on the initiator: `TRUNCATE TABLE ... ON CLUSTER` and
    /// `ALTER TABLE ... ON CLUSTER` are enqueued without a local table as well, and every host that has
    /// the table runs these validations against its own settings and metadata.
    StoragePtr table = delete_query.cluster.empty() ? DatabaseCatalog::instance().getTable(table_id, getContext())
                                                    : DatabaseCatalog::instance().tryGetTable(table_id, getContext());

    /// Deleting by a column reveals its values, so it needs `SELECT` on it. Checked here so that every path below is covered.
    /// The hosts of `ON CLUSTER` may have other columns than this host, so its table is not consulted then.
    const Names columns_read = getColumnsReadByExpressionsOverTable(
        {delete_query.predicate},
        table_id,
        delete_query.cluster.empty() ? table->getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false) : StorageMetadataHandle{},
        getContext());
    if (!columns_read.empty())
        getContext()->checkAccess(AccessType::SELECT, table_id, columns_read);
    if (mayReadAnyColumn({delete_query.predicate}, getContext()))
        getContext()->checkAccess(AccessType::SELECT, table_id);

    if (table)
    {
        checkStorageSupportsTransactionsIfNeeded(table, getContext());
        if (table->isStaticStorage())
            throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is read-only");
    }

    if (getContext()->getGlobalContext()->getServerSettings()[ServerSetting::disable_insertion_and_mutation]
#if CLICKHOUSE_CLOUD
        && !SharedSystemDatabase::isLocalDatabase(table_id.database_name)
#endif
        && table_id.database_name != DatabaseCatalog::SYSTEM_DATABASE)
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Delete queries are prohibited");

    if (delete_query.cluster.empty())
        checkNoRowPolicyForSetOperands(query_ptr, table_id.database_name, getContext());

    /// The initiator has no table to inspect, so it cannot tell whether the storage supports a
    /// lightweight delete: the hosts that have the table decide. Enqueue the DELETE as itself. `table`
    /// can only be null on the clustered path, because the lookup above throws when it is not clustered.
    if (!table)
        return executeDeleteQueryOnCluster(query_ptr, getContext(), table_id);

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    if (database->shouldReplicateQuery(getContext(), query_ptr))
    {
        /// TODO(unique-key): support DELETE in a Replicated database.
        /// Resolved: a lazily loaded table reports no keys until it is loaded.
        if (resolveStorageProxyLoading(table)->hasUniqueKey())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "DELETE on UNIQUE KEY tables is not supported inside a Replicated database");

        /// The other replicas evaluate a partition value without the user, see `rejectPartitionValuesInReplicatedDatabase`.
        rejectPartitionValuesInReplicatedDatabase(*query_ptr, table_id);
        auto guard = DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, database.get());
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), {.run_as_submitting_user = true}, std::move(guard));
    }

    auto table_lock = table->lockForShare(getContext()->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
    /// For DataLake tables with lazy initialization (e.g. from DatabaseDataLake / REST catalog),
    /// metadata is not loaded until the first access.  Initialize it now so that
    /// supportsDelete() and subsequent mutation checks see valid metadata.
    table->updateExternalDynamicMetadataIfExists(getContext());
    /// A lazily loaded table reports only its columns, so the checks below would see no projections
    /// and validate the mutation against metadata that has no keys.
    auto resolved_table = resolveStorageProxyLoading(table);
    auto metadata_snapshot = resolved_table->getInMemoryMetadataPtr(getContext(), false);

    /// Dispatched to the storage's synchronous marker-part path, bypassing both the
    /// `supportsDelete` mutation route and the default `_row_exists = 0` lightweight path.
    if (table->hasUniqueKey())
    {
        if (!delete_query.cluster.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "DELETE ... ON CLUSTER is not supported on UNIQUE KEY tables");

        /// A lazy stand-in neither forwards `deleteByUniqueKey` nor shares its lock with the loaded table.
        auto resolved_table_lock = resolved_table->lockForShare(getContext()->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
        resolved_table->deleteByUniqueKey(query_ptr, getContext());
        return {};
    }

    if (table->supportsDelete())
    {
        /// This pipeline serializes only the predicate into the mutation command, and the storages
        /// that take it (`KeeperMap`, `EmbeddedRocksDB`, Iceberg, `system.wasm_modules`, ...) have
        /// no notion of MergeTree-style partitions anyway. Reject the clause instead of silently
        /// mutating a wider scope than the query requested.
        if (delete_query.partition || delete_query.partitions)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "DELETE ... IN PARTITION is not supported for table {}", table->getStorageID().getFullTableName());

        /// Convert to MutationCommand
        MutationCommands mutation_commands;
        MutationCommand mut_command;

        mut_command.type = MutationCommand::Type::DELETE;
        auto alter_command = make_intrusive<ASTAlterCommand>();
        alter_command->type = ASTAlterCommand::DELETE;
        /// Qualify the right side of `IN` with the database, as the other mutation paths do.
        ASTPtr predicate = delete_query.predicate->clone();
        AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
        visitor.visit(predicate);
        alter_command->predicate = alter_command->children.emplace_back(std::move(predicate)).get();
        mut_command.ast_text = alter_command->formatWithSecretsOneLine();
        mut_command.max_parser_depth = settings[Setting::max_parser_depth];
        mut_command.max_parser_backtracks = settings[Setting::max_parser_backtracks];

        mutation_commands.emplace_back(mut_command);

        MutationsInterpreter::validateNoCaseInsensitiveSyntaxSetting(mutation_commands);
        table->checkMutationIsPossible(mutation_commands, getContext()->getSettingsRef());
        /// Checked ahead of the full validation below, which repeats it, so that a
        /// nondeterministic mutation is reported as such even when the predicate also fails
        /// to analyze.
        MutationsInterpreter::validateNonDeterministicMutationsForStorage(table, mutation_commands, getContext());
        MutationsInterpreter::Settings mutation_settings(false);
        auto validation_context = Context::createCopy(getContext());
        validation_context->setAnalyzingBackgroundExpressions(true);
        MutationsInterpreter(table, metadata_snapshot, mutation_commands, validation_context, mutation_settings).validate();
        getContext()->onQueryExecutionStarted();
        table->mutate(mutation_commands, getContext());
        return {};
    }

    if (table->supportsLightweightDelete())
    {
        if (!settings[Setting::enable_lightweight_delete])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Lightweight delete mutate is disabled. Set `enable_lightweight_delete` setting to enable it");

        if (metadata_snapshot->hasProjections())
        {
            /// `MutateTask` treats THROW like DROP, so missing this check drops the projections.
            if (const auto * merge_tree_data = castStorage<MergeTreeData>(resolved_table, DeferredTable::Load).get())
                if ((*merge_tree_data->getSettings())[MergeTreeSetting::lightweight_mutation_projection_mode] == LightweightMutationProjectionMode::THROW)
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "DELETE query is not allowed for table {} because it has projections and its table-level "
                        "MergeTree setting 'lightweight_mutation_projection_mode' is set to 'throw'. "
                        "Change this table setting with "
                        "ALTER TABLE {} MODIFY SETTING lightweight_mutation_projection_mode = 'rebuild' (or 'drop'), "
                        "or drop all the projections manually before running the query. "
                        "Note that a query-level or session-level setting with this name has no effect",
                        table_id.getFullTableName(), table_id.getFullTableName());
        }

        if (!delete_query.cluster.empty())
            return executeDeleteQueryOnCluster(query_ptr, getContext(), table_id);

        using enum LightweightDeleteMode;
        auto lightweight_delete_mode = settings[Setting::lightweight_delete_mode];

        auto supports_lightweight_update = [&] -> std::expected<void, PreformattedMessage>
        {
            if (!settings[Setting::enable_lightweight_update])
                return std::unexpected(PreformattedMessage::create("Lightweight updates are not allowed. Set 'enable_lightweight_update = 1' to allow them"));

            return table->supportsLightweightUpdate();
        }();

        if (!supports_lightweight_update && lightweight_delete_mode == LIGHTWEIGHT_UPDATE_FORCE)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Setting lightweight_delete_mode='{}' but cannot execute query '{}' using a lightweight update. {}",
                lightweight_delete_mode.toString(), query_ptr->formatForErrorMessage(), supports_lightweight_update.error().text);
        }
        else if (supports_lightweight_update && lightweight_delete_mode != ALTER_UPDATE)
        {
            /// Build "UPDATE <table> [ON CLUSTER <cluster>] SET _row_exists = 0 [IN PARTITION <partition_id>] WHERE <predicate>" query
            static constexpr auto update_query_template = "UPDATE {}{} SET `_row_exists` = 0{} WHERE {}";

            auto partition_clause = [&]() -> String
            {
                if (delete_query.partitions)
                    return " IN PARTITION " + delete_query.partitions->formatWithSecretsOneLine();
                if (delete_query.partition)
                    return " IN PARTITION " + delete_query.partition->formatWithSecretsOneLine();
                return "";
            }();
            String update_query = fmt::format(
                update_query_template,
                table->getStorageID().getFullTableName(),
                delete_query.cluster.empty() ? "" : " ON CLUSTER " + backQuoteIfNeed(delete_query.cluster),
                partition_clause,
                delete_query.predicate->formatWithSecretsOneLine());

            ParserUpdateQuery parser;
            ASTPtr update_ast = parseQuery(
                parser,
                update_query.data(),
                update_query.data() + update_query.size(),
                "UPDATE query",
                0,
                DBMS_DEFAULT_MAX_PARSER_DEPTH,
                DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

            InterpreterUpdateQuery update_interpreter(update_ast, getContext());
            return update_interpreter.execute();
        }
        else
        {
            /// Build "ALTER <table> [ON CLUSTER <cluster>] UPDATE _row_exists = 0 [IN PARTITION <partition_id>] WHERE <predicate>" query
            static constexpr auto alter_query_template = "ALTER TABLE {}{} UPDATE `_row_exists` = 0{} WHERE {}";

            auto partition_clause = [&]() -> String
            {
                if (delete_query.partitions)
                    return " IN PARTITION " + delete_query.partitions->formatWithSecretsOneLine();
                if (delete_query.partition)
                    return " IN PARTITION " + delete_query.partition->formatWithSecretsOneLine();
                return "";
            }();
            String alter_query = fmt::format(
                alter_query_template,
                table->getStorageID().getFullTableName(),
                delete_query.cluster.empty() ? "" : " ON CLUSTER " + backQuoteIfNeed(delete_query.cluster),
                partition_clause,
                delete_query.predicate->formatWithSecretsOneLine());

            ParserAlterQuery parser;
            ASTPtr alter_ast = parseQuery(
                parser,
                alter_query.data(),
                alter_query.data() + alter_query.size(),
                "ALTER query",
                0,
                DBMS_DEFAULT_MAX_PARSER_DEPTH,
                DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

            auto context = Context::createCopy(getContext());
            context->setSetting("mutations_sync", Field(context->getSettingsRef()[Setting::lightweight_deletes_sync]));
            /// A user-written `ALTER TABLE ... UPDATE _row_exists = 0` reaches the storage as an
            /// identical command, so `allow_non_metadata_alters` can only be relaxed here.
            context->setSetting("allow_non_metadata_alters", true);
            InterpreterAlterQuery alter_interpreter(alter_ast, context);
            return alter_interpreter.execute();
        }
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "DELETE query is not supported for table {}", table->getStorageID().getFullTableName());
}

void registerInterpreterDeleteQuery(InterpreterFactory & factory);
void registerInterpreterDeleteQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterDeleteQuery>(args.query, args.context);
    };

    factory.registerInterpreter("InterpreterDeleteQuery", create_fn);
}

}
