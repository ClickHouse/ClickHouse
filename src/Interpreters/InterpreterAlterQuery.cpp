#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/User.h>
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
#include <Interpreters/DDLTask.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/MutationsDateTimeLiteralVisitor.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryMetadataCache.h>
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
#include <Storages/Statistics/Statistics.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/PartitionCommands.h>
#include <Storages/SelectQueryDescription.h>
#include <Storages/ExecuteCommands.h>
#include <Storages/StorageKeeperMap.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsAlterUpdateMode alter_update_mode;
    extern const SettingsBool enable_lightweight_update;
    extern const SettingsBool allow_statistics;
    extern const SettingsBool validate_mutation_query;
    extern const SettingsTimezone session_timezone;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 distributed_ddl_entry_format_version;
    extern const SettingsBool allow_experimental_analyzer;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
    extern const ServerSettingsBool distributed_ddl_use_initial_user_and_roles;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
    extern const int QUERY_IS_PROHIBITED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int INCORRECT_QUERY;
}

namespace
{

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
        auto metadata = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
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

        /// The query gets to the storage with its CTEs expanded, and after that with the database
        /// of the view added to the names of the tables that have none. The order matters:
        /// the name of a CTE inside its own body is the name of a table.
        auto select = command.select->clone();
        if (auto * select_with_union = select->as<ASTSelectWithUnionQuery>())
            ApplyWithSubqueryVisitor::visit(*select_with_union);

        AddDefaultDatabaseVisitor visitor(context, database_name);
        visitor.visit(select);

        SelectQueryDescription::getSelectQueryFromASTForMatView(select->clone(), refreshable, view_database_context);
        if (context->getSettingsRef()[Setting::allow_experimental_analyzer])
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
    StorageMetadataHandle metadata;
    if (table)
        metadata = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);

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
    if (!adds_transform || !metadata)
        return;

    AlterCommands commands;
    /// Runs of consecutive metadata commands; `runCommandSegments` commits each run on its own.
    size_t metadata_segments = 0;
    bool previous_is_metadata = false;
    for (const auto & child : alter.command_list->children)
    {
        const auto * command_ast = child->as<ASTAlterCommand>();
        std::optional<AlterCommand> command;
        if (command_ast->type != ASTAlterCommand::EXECUTE_COMMAND)
            command = AlterCommand::parse(command_ast);

        if (command)
        {
            if (!previous_is_metadata)
                ++metadata_segments;
            commands.emplace_back(std::move(*command));
        }
        previous_is_metadata = command.has_value();
    }

    /// Applying every command at once would reject statements the executor, which commits segment by
    /// segment, accepts. `AlterCommands::apply` authorizes each segment as the user anyway.
    if (metadata_segments > 1)
        return;

    /// The same sequence as `runCommandSegments`: `apply` relies on the checks before it.
    commands.validate(table, context);

    bool share_nested = true;
    if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
        share_nested = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

    StorageInMemoryMetadata metadata_copy = *metadata;
    commands.prepare(metadata_copy, share_nested);
    table->checkAlterIsPossible(commands, context);
    /// As the storages do before `apply`: an explicit `ADD STATISTICS` replaces an implicit one.
    removeImplicitStatistics(metadata_copy.columns);
    commands.apply(metadata_copy, context, share_nested);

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

    StorageMetadataHandle metadata;
    if (storage)
        metadata = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);

    Names columns(names.begin(), names.end());
    const bool bound = metadata && std::ranges::all_of(columns, [&](const String & name)
        { return metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name).has_value(); });
    if (!bound)
    {
        required_access.emplace_back(AccessType::SELECT, database, table);
        return;
    }

    std::ranges::sort(columns);
    /// A subcolumn is checked as its column.
    Names columns_in_storage;
    NameSet seen;
    for (const auto & name : columns)
    {
        auto name_in_storage = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name)->getNameInStorage();
        if (seen.insert(name_in_storage).second)
            columns_in_storage.push_back(std::move(name_in_storage));
    }
    required_access.emplace_back(AccessType::SELECT, database, table, columns_in_storage);
}

using CommandSegment = std::variant<AlterCommands, MutationCommands, PartitionCommands, ExecuteCommands>;
using CommandSegments = std::vector<CommandSegment>;

struct SegmentsHolder
{
    CommandSegments segments;

    template <class SegmentType>
    SegmentType & take()
    {
        if (segments.empty() || !std::holds_alternative<SegmentType>(segments.back()))
            segments.emplace_back(SegmentType{});

        return std::get<SegmentType>(segments.back());
    }
};

template <class CommandsType>
bool hasCommands(const CommandSegments & segments)
{
    return std::ranges::any_of(segments, [](const auto & segment) { return std::holds_alternative<CommandsType>(segment); });
}

CommandSegments parseAlterCommandSegments(const ASTAlterQuery & alter, const StoragePtr & table, const ContextPtr & context)
{
    SegmentsHolder segments_holder;
    const auto & settings = context->getSettingsRef();

    for (const auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (command_ast->type == ASTAlterCommand::EXECUTE_COMMAND)
        {
            segments_holder.take<ExecuteCommands>().push_back(command_ast);
        }
        else if (auto alter_command = AlterCommand::parse(command_ast))
        {
            segments_holder.take<AlterCommands>().push_back(std::move(alter_command.value()));
        }
        else if (auto partition_command = PartitionCommand::parse(command_ast))
        {
            segments_holder.take<PartitionCommands>().push_back(std::move(partition_command.value()));
        }
        else if (auto mutation_command = MutationCommand::parse(
                     *command_ast,
                     /* parse_alter_commands = */ false,
                     /* with_pure_metadata_commands = */ false,
                     settings[Setting::max_parser_depth],
                     settings[Setting::max_parser_backtracks]))
        {
            if (mutation_command->type == MutationCommand::UPDATE || mutation_command->type == MutationCommand::DELETE)
            {
                /// TODO: add a check for result query size.
                auto rewritten_command_ast = replaceNonDeterministicToScalars(*command_ast, context);
                if (rewritten_command_ast)
                {
                    auto * new_alter_command = rewritten_command_ast->as<ASTAlterCommand>();
                    mutation_command = MutationCommand::parse(
                        *new_alter_command,
                        /* parse_alter_commands = */ false,
                        /* with_pure_metadata_commands = */ false,
                        settings[Setting::max_parser_depth],
                        settings[Setting::max_parser_backtracks]);
                    if (!mutation_command)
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
                auto source_alter = mutation_command->ast();
                auto metadata_snapshot = table->getInMemoryMetadataPtr(context, true);
                auto tz_rewritten_ast = rewriteDateTimeLiteralsWithTimezone(
                    *source_alter, metadata_snapshot->columns, session_tz);
                if (tz_rewritten_ast)
                {
                    auto * tz_alter_command = tz_rewritten_ast->as<ASTAlterCommand>();
                    mutation_command = MutationCommand::parse(
                        *tz_alter_command,
                        /* parse_alter_commands = */ false,
                        /* with_pure_metadata_commands = */ false,
                        settings[Setting::max_parser_depth],
                        settings[Setting::max_parser_backtracks]);
                    if (!mutation_command)
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Alter command '{}' is rewritten to invalid command '{}'",
                            source_alter->formatForErrorMessage(), tz_rewritten_ast->formatForErrorMessage());
                }
            }

            segments_holder.take<MutationCommands>().push_back(std::move(mutation_command.value()));
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong parameter type in ALTER query");
    }

    return std::move(segments_holder.segments);
}

void validateSegmentsCombination(CommandSegments & segments)
{
    size_t partition_commands_count = 0;
    size_t partition_commands_segments_count = 0;
    size_t execute_commands_count = 0;
    for (auto & segment : segments)
    {
        if (auto * partition_commands = std::get_if<PartitionCommands>(&segment))
        {
            partition_commands_count += partition_commands->size();
            partition_commands_segments_count += 1;
        }
        else if (auto * execute_commands = std::get_if<ExecuteCommands>(&segment))
        {
            execute_commands_count += execute_commands->size();
        }
    }

    if (partition_commands_count != 0 && execute_commands_count != 0)
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Partition and Execute commands can not be used together");

    if (partition_commands_count != 0)
        if (partition_commands_segments_count != 1)
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Partition commands must be sequential in alter query");

    if (execute_commands_count > 0)
        if (execute_commands_count != 1)
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Execute commands should not be combined");
}

void validateMutationsAllowed(const CommandSegments & segments, const DatabasePtr & database, const ContextPtr & context)
{
    if (!context->getServerSettings()[ServerSetting::disable_insertion_and_mutation])
        return;

    if (database->getDatabaseName() == DatabaseCatalog::SYSTEM_DATABASE)
        return;

    for (const auto & segment : segments)
    {
        if (const auto * mutation_commands = std::get_if<MutationCommands>(&segment))
            if (mutation_commands->hasNonEmptyMutationCommands())
                throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Mutations are prohibited");

        if (std::holds_alternative<PartitionCommands>(segment))
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Mutations are prohibited");
    }
}

void validateReplicatedDatabaseSegments(const CommandSegments & segments, const DatabasePtr & database)
{
    if (!typeid_cast<DatabaseReplicated *>(database.get()))
        return;

    if (segments.size() != 1)
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED,
            "For Replicated databases it's not allowed to execute ALTERs of different types in single query");

    for (const auto & segment : segments)
        if (const auto * alter_commands = std::get_if<AlterCommands>(&segment))
            if (alter_commands->hasNonReplicatedAlterCommand() && !alter_commands->areNonReplicatedAlterCommands())
                throw Exception(ErrorCodes::QUERY_IS_PROHIBITED,
                    "For Replicated databases it's not allowed "
                    "to execute ALTERs of different types (replicated and non replicated) in single query");
}

std::optional<BlockIO> tryRewriteToLightweightUpdate(CommandSegments & segments, const StoragePtr & table, const ContextPtr & context, const ASTPtr & query_ptr)
{
    bool has_update_commands = false;
    for (const auto & segment : segments)
        if (const auto * mutation_commands = std::get_if<MutationCommands>(&segment))
            has_update_commands |= mutation_commands->hasAnyUpdateCommand();

    if (!has_update_commands)
        return std::nullopt;

    const auto & settings = context->getSettingsRef();
    const auto alter_update_mode = settings[Setting::alter_update_mode];
    if (alter_update_mode == AlterUpdateMode::HEAVY)
        return std::nullopt;

    const auto throw_if_needed = [&](const auto & reason) -> std::optional<BlockIO>
    {
        if (alter_update_mode == AlterUpdateMode::LIGHTWEIGHT_FORCE)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Setting alter_update_mode='{}' but cannot execute query '{}' as a lightweight update. {}",
                alter_update_mode.toString(), query_ptr->formatForErrorMessage(), reason);

        LOG_INFO(getLogger("InterpreterAlterQuery"), "Will not execute '{}' as a lightweight update. {}", query_ptr->formatForErrorMessage(), reason);
        return std::nullopt;
    };

    if (hasCommands<AlterCommands>(segments) || hasCommands<PartitionCommands>(segments) || hasCommands<ExecuteCommands>(segments))
        return throw_if_needed("Not only update commands were passed to alter");

    chassert(segments.size() == 1);
    const MutationCommands & mutation_commands = std::get<MutationCommands>(segments.at(0));

    if (!settings[Setting::enable_lightweight_update])
        return throw_if_needed("Lightweight updates are not allowed. Set 'enable_lightweight_update = 1' to allow them");

    if (!mutation_commands.hasOnlyUpdateCommands())
        return throw_if_needed("Query has non UPDATE commands");

    if (auto supports = table->supportsLightweightUpdate(); !supports)
        return throw_if_needed(supports.error().text);

    LOG_DEBUG(getLogger("InterpreterAlterQuery"), "Will execute query '{}' as a lightweight update", query_ptr->formatForErrorMessage());

    BlockIO res;
    res.pipeline = table->updateLightweight(mutation_commands, context);
    res.pipeline.addStorageHolder(table);
    return res;
}

/// `allow_statistics` gates the statistics DDL - whether statistics may be declared on a table -
/// so only the submitting session's value is meaningful for it, and the gate must be applied
/// exactly once, here at submission time.
///
/// `ALTER TABLE ... ADD/DROP/MODIFY STATISTICS` carries an `AlterCommand` and is gated by
/// `AlterCommands::validate`, but `MATERIALIZE STATISTICS` parses into a `MutationCommands`
/// segment only, so it is checked here, next to the other submission-time mutation validation.
/// `MutationsInterpreter` does not check it: it also runs in the background with a context that
/// reads the server-default profile instead of the submitting session.
void checkStatisticsMutationsAreAllowed(const MutationCommands & commands, const Settings & settings)
{
    if (settings[Setting::allow_statistics])
        return;

    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::MATERIALIZE_STATISTICS || command.type == MutationCommand::DROP_STATISTICS)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Alter table with statistics is disabled. Turn on allow_statistics");
    }
}

BlockIO runCommandSegments(CommandSegments & segments, const StoragePtr & table, const ContextPtr & context)
{
    BlockIO res;
    const auto & settings = context->getSettingsRef();

    for (auto & segment : segments)
    {
        if (auto * alter_commands = std::get_if<AlterCommands>(&segment))
        {
            auto alter_lock = table->lockForAlter(settings[Setting::lock_acquire_timeout]);
            /// Drop the query-scoped metadata cache, which may hold a snapshot pinned before this
            /// lock. The reads below (validate/prepare/checkAlterIsPossible and the storage's alter)
            /// then all repopulate from the metadata committed as of holding the lock.
            if (auto metadata_cache = context->getQueryMetadataCache())
            {
                auto [cache, cache_lock] = metadata_cache->getStorageMetadataCache();
                cache->clear();
            }
            auto metadata_snapshot = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
            alter_commands->validate(table, context);

            bool share_nested = true;
            if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
                share_nested = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

            alter_commands->prepare(*metadata_snapshot, share_nested);
            table->checkAlterIsPossible(*alter_commands, context);
            checkRowPoliciesBeforeAlter(table->getStorageID(), metadata_snapshot->getColumns(), *alter_commands, context);
            table->alter(*alter_commands, context, alter_lock);
        }
        else if (auto * mutation_commands = std::get_if<MutationCommands>(&segment))
        {
            if (mutation_commands->hasNonEmptyMutationCommands())
            {
                auto metadata_snapshot = table->getInMemoryMetadataPtr(context, true);
                table->checkMutationIsPossible(*mutation_commands, settings);
                checkStatisticsMutationsAreAllowed(*mutation_commands, settings);
                /// Replicated-storage non-determinism check must always run, even when
                /// `validate_mutation_query=0` — bypassing it would let nondeterministic mutations
                /// diverge replicas.  The heavier query-shape validation that constructs a full
                /// `MutationsInterpreter` is gated by the setting, since invalid mutations may
                /// reference not-yet-existing objects when the user opts out of validation.
                MutationsInterpreter::validateNonDeterministicMutationsForStorage(table, *mutation_commands, context);
                if (settings[Setting::validate_mutation_query])
                {
                    MutationsInterpreter::Settings mutation_settings(false);
                    auto validation_context = Context::createCopy(context);
                    validation_context->setAnalyzingBackgroundExpressions(true);
                    MutationsInterpreter(table, metadata_snapshot, *mutation_commands, validation_context, mutation_settings).validate();
                }
                table->mutate(*mutation_commands, context);
            }
        }
        else if (auto * partition_commands = std::get_if<PartitionCommands>(&segment))
        {
            auto metadata_snapshot = table->getInMemoryMetadataPtr(context, true);
            table->checkAlterPartitionIsPossible(*partition_commands, metadata_snapshot, settings, context);
            auto partition_commands_pipe = table->alterPartition(metadata_snapshot, *partition_commands, context);
            if (!partition_commands_pipe.empty())
                res.pipeline = QueryPipeline(std::move(partition_commands_pipe));
        }
        else if (auto * execute_commands = std::get_if<ExecuteCommands>(&segment))
        {
            for (const auto * execute_command : *execute_commands)
            {
                ASTPtr args_ast = execute_command->execute_args ? execute_command->execute_args->ptr() : nullptr;
                auto execute_pipe = table->executeCommand(execute_command->execute_command_name, args_ast, context);
                if (!execute_pipe.empty())
                    res.pipeline = QueryPipeline(std::move(execute_pipe));
            }
        }
    }

    return res;
}

/// A setting that sends the table's data elsewhere copies the data as it is stored, so nothing can filter the rows
/// that a row policy hides (as `StorageSet::checkNoRowPolicy`). It reads only the query and the access entities,
/// not the table, so it runs on the initiator.
void checkNoRowPolicyForExport(const ASTAlterQuery & alter, const String & database, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type != ASTAlterCommand::MODIFY_SETTING || !command.settings_changes)
            continue;

        const auto & changes = command.settings_changes->as<ASTSetQuery &>().changes;
        if (StorageFactory::instance().getExportAccessOfAnyEngine(changes).empty())
            continue;

        auto row_policy_filter = context->getRowPolicyFilter(database, alter.getTable(), RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot change the settings of table {}.{} that send its data elsewhere because a row policy applies to it. "
                "The data is copied as it is stored, so its rows cannot be filtered",
                backQuoteIfNeed(database), backQuoteIfNeed(alter.getTable()));
    }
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
        /// Resolve once here so every branch below validates against the real structure instead of
        /// the columns-only metadata a lazily loaded table reports.
        table = resolveStorageProxyLoading(DatabaseCatalog::instance().tryGetTable(table_id, getContext()));
    }

    if (!alter.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))
    {
        /// NOLINT(storage-cast): `table` is resolved above.
        if (table && table->as<StorageKeeperMap>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mutations with ON CLUSTER are not allowed for KeeperMap tables");

        /// Substitute the database of the altered table into table functions that use the current database
        /// implicitly, e.g. `merge('tables_regexp')` in a mutation, so that they read the same tables
        /// as in the non-clustered case. It has to be done before `executeDDLQueryOnCluster`,
        /// which replaces `currentDatabase()` with the database of the session.
        /// The table identifiers are not qualified here: they are qualified with the database
        /// of the altered table when the query is interpreted on each host.
        if (table_id)
        {
            AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
            visitor.substituteDatabaseInTableFunctions(*alter.command_list);
        }

        /// The hosts run the entry without the user, unless `distributed_ddl_use_initial_user_and_roles` is on,
        /// so the view's SQL security is authorized here, which needs the view on this host.
        if (modify_query && !table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Table {}.{} does not exist on this host. `ALTER TABLE ... ON CLUSTER ... MODIFY QUERY` is authorized "
                "on the initiator, so it must be run from a host that has the view",
                backQuoteIfNeed(alter.getDatabase()), backQuoteIfNeed(alter.getTable()));

        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess(table);
        /// The hosts run the entry without the user, so the row policy is checked here before the entry is enqueued.
        checkNoRowPolicyForExport(
            alter, alter.getDatabase().empty() ? getContext()->getCurrentDatabase() : alter.getDatabase(), getContext());

        /// The hosts run the entry without the user, unless `distributed_ddl_use_initial_user_and_roles` is on
        /// and the entry format carries the initiator's user, so a text index transform cannot be authorized there.
        const bool workers_use_initiator_user
            = getContext()->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles]
            && getContext()->getSettingsRef()[Setting::distributed_ddl_entry_format_version] >= DDLLogEntry::INITIATOR_USER_VERSION;
        if (!workers_use_initiator_user)
        {
            for (const auto & child : alter.command_list->children)
            {
                const auto & command = child->as<const ASTAlterCommand &>();
                if (command.type != ASTAlterCommand::ADD_INDEX || !command.index_decl)
                    continue;
                if (const auto * declaration = command.index_decl->as<ASTIndexDeclaration>())
                    rejectTextIndexTransformWithoutInitiatorUser(*declaration);
            }

            /// The hosts would analyze the new query of a view with full access, so it is analyzed here as the user.
            checkModifiedQueryPermissions(
                alter, table, alter.getDatabase().empty() ? getContext()->getCurrentDatabase() : alter.getDatabase(), getContext());
        }

        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    getContext()->checkAccess(getRequiredAccess(table));
    checkNoRowPolicyForExport(alter, getContext()->resolveDatabase(alter.getDatabase()), getContext());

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
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is read-only");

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

    auto segments = parseAlterCommandSegments(alter, table, getContext());
    validateSegmentsCombination(segments);
    validateMutationsAllowed(segments, database, getContext());
    validateReplicatedDatabaseSegments(segments, database);

    if (auto lightweight_result = tryRewriteToLightweightUpdate(segments, table, getContext(), query_ptr))
    {
        /// The patch part is committed while the pipeline runs, so the share lock must outlive this
        /// function: otherwise a concurrent DROP can clear the data parts index under the sink.
        QueryPlanResourceHolder update_resources;
        update_resources.table_locks.emplace_back(std::move(table_lock));
        lightweight_result->pipeline.addResources(std::move(update_resources));
        return std::move(lightweight_result.value());
    }

    return runCommandSegments(segments, table, getContext());
}

BlockIO InterpreterAlterQuery::executeToDatabase(const ASTAlterQuery & alter)
{
    BlockIO res;
    /// ALTER DATABASE has no table and no UPDATE commands, so the `_row_exists` marker check never applies.
    getContext()->checkAccess(getRequiredAccess(nullptr));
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
        params.access_to_check = getRequiredAccess(nullptr);
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    auto ddl_guard = (!alter.no_ddl_lock ? DatabaseCatalog::instance().getDDLGuard(alter.getDatabase(), "", nullptr) : nullptr);
    DatabasePtr database = DatabaseCatalog::instance().getDatabase(alter.getDatabase());

#if CLICKHOUSE_CLOUD
    bool managed_by_shared_catalog = SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::isDatabaseEngineSupported(database->getEngineName());
    if (managed_by_shared_catalog && !getContext()->getClientInfo().is_shared_catalog_internal)
    {
        ddl_guard.reset();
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

bool InterpreterAlterQuery::isRowExistsLightweightDeleteMarker(const StoragePtr & storage, const ContextPtr & context_)
{
    /// `_row_exists` is the hidden lightweight-delete marker only on storages that register it as a
    /// virtual column (the MergeTree family). Testing merely for the absence of a physical `_row_exists`
    /// column is too broad: on e.g. a `Memory` table `_row_exists` is not the marker, yet has no
    /// physical column either, so a user could `ADD COLUMN _row_exists, UPDATE _row_exists = 0` and edit
    /// a real physical column with only `ALTER DELETE`. `isVirtualColumn` is true only when `_row_exists`
    /// is a registered virtual and not shadowed by a real column, which precisely identifies the marker.
    /// A null storage (non-local ON CLUSTER target) fails closed -> treated as a regular column.
    if (!storage)
        return false;
    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context_, false);
    return metadata_snapshot->isVirtualColumn(RowExistsColumn::name);
}

/** `MODIFY QUERY` replaces the body a view executes, and for `SQL SECURITY DEFINER` or `NONE` that body does
  * not run with the caller's privileges. Writing it is the same act of impersonation that `CREATE` and
  * `MODIFY SQL SECURITY` gate behind `SET DEFINER` and `ALLOW SQL SECURITY NONE` in
  * `processSQLSecurityOption`, so it takes the same grants.
  */
void InterpreterAlterQuery::addRequiredAccessForModifyQuerySQLSecurity(
    AccessRightsElements & required_access, const StoragePtr & storage) const
{
    /// Without the view there is no body to replace: the local path fails on the missing table, and an
    /// `ON CLUSTER` statement refuses to dispatch a `MODIFY QUERY` for a view this host does not have.
    if (!storage)
        return;

    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false);
    if (!metadata_snapshot->sql_security_type)
        return;

    if (*metadata_snapshot->sql_security_type == SQLSecurityType::NONE)
    {
        required_access.emplace_back(AccessType::ALLOW_SQL_SECURITY_NONE);
        return;
    }

    if (*metadata_snapshot->sql_security_type != SQLSecurityType::DEFINER || !metadata_snapshot->definer)
        return;

    /// `processSQLSecurityOption` stores an ephemeral definer as a clone named `<user>:definer`, and the grant is
    /// held on the user it was cloned from. A real user can have the same suffix, so strip it only when the base
    /// user is ephemeral, which is the condition under which the clone is made.
    String definer_name = *metadata_snapshot->definer;
    static constexpr std::string_view ephemeral_suffix = ":definer";
    if (definer_name.ends_with(ephemeral_suffix))
    {
        String base_name = definer_name.substr(0, definer_name.size() - ephemeral_suffix.size());
        const auto & access_control = getContext()->getAccessControl();
        if (auto base_id = access_control.find<User>(base_name); base_id && access_control.isEphemeral(*base_id))
            definer_name = std::move(base_name);
    }

    if (definer_name != getContext()->getUserName())
        required_access.emplace_back(AccessType::SET_DEFINER, definer_name);
}

ASTs InterpreterAlterQuery::getExpressionsEvaluatedByUpdate(
    const ASTs & assignments, const ASTPtr & predicate, bool row_exists_is_lightweight_marker)
{
    /// `_row_exists = 0` (what `DELETE FROM` becomes) reads nothing, so skip it, but only if `_row_exists` is
    /// really the hidden delete marker. The predicate is always checked.
    ASTs expressions;
    for (const ASTPtr & assignment_ast : assignments)
    {
        const auto & assignment = assignment_ast->as<const ASTAssignment &>();
        if (row_exists_is_lightweight_marker && isLightweightDeleteAssignment(assignment))
            continue;
        expressions.push_back(assignment.expression());
    }
    if (predicate)
        expressions.push_back(predicate);
    return expressions;
}

ASTs InterpreterAlterQuery::getExpressionsEvaluatedByCommand(const ASTAlterCommand & command, bool row_exists_is_lightweight_marker)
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
                command.update_assignments->children, command.predicate ? command.predicate->ptr() : nullptr, row_exists_is_lightweight_marker);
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
    const bool row_exists_is_marker = isRowExistsLightweightDeleteMarker(storage, getContext());
    /// A `MODIFY SQL SECURITY` in the same statement decides what the new body will execute as, and
    /// `processSQLSecurityOption` has already authorized exactly that. The stored security then says
    /// nothing about the body being written, so it must not add a requirement of its own.
    const bool sql_security_is_being_replaced = std::ranges::any_of(
        alter.command_list->children,
        [](const auto & child) { return child->template as<ASTAlterCommand &>().sql_security != nullptr; });

    /// The expressions of the commands need `SELECT` on the columns they read, otherwise e.g. `ADD COLUMN c ALIAS secret`
    /// exposes a column the user cannot read. A column added by an earlier command of this `ALTER` does not exist yet
    /// and is not read; `ADD COLUMN IF NOT EXISTS` does not count, the column may exist. The hosts of `ON CLUSTER` may
    /// have other columns than this host, so its table is not consulted then.
    const StorageMetadataHandle metadata = storage && alter.cluster.empty()
        ? storage->getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false)
        : StorageMetadataHandle{};
    NameSet columns_added_by_statement;
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<ASTAlterCommand &>();
        required_access.append_range(getRequiredAccessForCommand(
            command, alter.getDatabase(), alter.getTable(), row_exists_is_marker,
            storage && alter.cluster.empty() ? storage->getName() : ""));

        if (command.type == ASTAlterCommand::MODIFY_QUERY && !sql_security_is_being_replaced)
            addRequiredAccessForModifyQuerySQLSecurity(required_access, storage);

        if (command.type == ASTAlterCommand::MODIFY_SAMPLE_BY)
        {
            /// The hosts of `ON CLUSTER` may apply the key without the user, depending on their own server settings.
            if (alter.cluster.empty())
                addRequiredSelectForSamplingKey(required_access, command, alter.getDatabase(), alter.getTable(), storage, getContext());
            else
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable());
        }

        if (const ASTs expressions = getExpressionsEvaluatedByCommand(command, row_exists_is_marker); !expressions.empty())
        {
            const Names columns_read = getColumnsReadByExpressionsOverTable(
                expressions, StorageID(alter.getDatabase(), alter.getTable()), metadata, getContext(), columns_added_by_statement);
            if (!columns_read.empty())
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable(), columns_read);
        }

        if (command.type == ASTAlterCommand::ADD_COLUMN && !command.if_not_exists && command.col_decl)
            columns_added_by_statement.insert(command.col_decl->as<const ASTColumnDeclaration &>().name);
    }

    return required_access;
}

AccessRightsElements InterpreterAlterQuery::getRequiredAccessForCommand(
    const ASTAlterCommand & command,
    const String & database,
    const String & table,
    bool row_exists_is_lightweight_marker,
    const String & engine)
{
    AccessRightsElements required_access;

    auto column_name = [&]() -> String { return getIdentifierName(command.column); };
    auto column_name_from_col_decl = [&]() -> std::string_view { return command.col_decl->as<ASTColumnDeclaration &>().name; };

    switch (command.type)
    {
        case ASTAlterCommand::UPDATE:
        {
            /// Setting the `_row_exists` lightweight-delete marker to 0 is a delete, not an update:
            /// `DELETE FROM` rewrites to `ALTER ... UPDATE _row_exists = 0`. Govern that exact form by
            /// ALTER DELETE so `DELETE FROM` needs only the documented ALTER DELETE privilege. Any other
            /// assignment - including `_row_exists = <expr>` that resurrects/edits the deletion mask -
            /// stays a real update requiring ALTER UPDATE. The shortcut applies only when `_row_exists`
            /// is the hidden virtual marker (not an ordinary physical column on some other engine).
            std::vector<std::string_view> updated_columns;
            bool deletes_via_row_exists = false;
            for (const ASTPtr & assignment_ast : command.update_assignments->children)
            {
                const auto & assignment = assignment_ast->as<const ASTAssignment &>();
                if (row_exists_is_lightweight_marker && isLightweightDeleteAssignment(assignment))
                    deletes_via_row_exists = true;
                else
                    updated_columns.emplace_back(assignment.column_name);
            }
            if (!updated_columns.empty())
                required_access.emplace_back(AccessType::ALTER_UPDATE, database, table, updated_columns);
            if (deletes_via_row_exists)
                required_access.emplace_back(AccessType::ALTER_DELETE, database, table);
            break;
        }
        case ASTAlterCommand::ADD_COLUMN:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_COLUMN, database, table, column_name_from_col_decl());
            /// A column-declaration STATISTICS adds statistics like the dedicated ADD STATISTICS command does,
            /// so it must not bypass the corresponding access right.
            if (command.col_decl->as<ASTColumnDeclaration &>().getStatisticsDesc())
                required_access.emplace_back(AccessType::ALTER_ADD_STATISTICS, database, table);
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
            /// A column-declaration STATISTICS replaces the explicit statistics of the column like the dedicated
            /// MODIFY STATISTICS command does, so it must not bypass the corresponding access right.
            if (command.col_decl->as<ASTColumnDeclaration &>().getStatisticsDesc())
                required_access.emplace_back(AccessType::ALTER_MODIFY_STATISTICS, database, table);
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
        case ASTAlterCommand::MODIFY_CONSTRAINT:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_CONSTRAINT, database, table);
            break;
        }
        case ASTAlterCommand::ADD_PROJECTION:
        {
            required_access.emplace_back(AccessType::ALTER_ADD_PROJECTION, database, table);
            break;
        }
        case ASTAlterCommand::MODIFY_PROJECTION:
        {
            required_access.emplace_back(AccessType::ALTER_MODIFY_PROJECTION, database, table);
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

void registerInterpreterAlterQuery(InterpreterFactory & factory);
void registerInterpreterAlterQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterAlterQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterAlterQuery", create_fn);
}

}
