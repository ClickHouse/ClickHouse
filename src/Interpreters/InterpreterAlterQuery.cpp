#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterFactory.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/User.h>
#include <Backups/BackupsWorker.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/dataTypeToAST.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/IDatabase.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Access/RowPolicyAlterColumns.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/replaceLegacyToTime.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/MutationsDateTimeLiteralVisitor.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getColumnsReadByExpressionsOverTable.h>
#include <Interpreters/pullUpTupleElementDefaults.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Disks/DiskFromAST.h>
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
#include <Storages/ConstraintsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/IStreamingStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <Functions/TypeMismatchStrictness.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <unordered_set>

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
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool fsync_metadata;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsAlterUpdateMode alter_update_mode;
    extern const SettingsBool enable_lightweight_update;
    extern const SettingsBool allow_statistics;
    extern const SettingsTimezone session_timezone;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsBool use_legacy_to_time;
    extern const SettingsBool data_type_default_nullable;
    extern const SettingsBool flatten_nested;
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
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
    extern const int INFINITE_LOOP;
}

namespace
{

/// An entry of the DDL log of a `Replicated` database was accepted by its initiator, which can be an older
/// version, so its types are read like those of a stored definition (see `AlterCommand::parse`): refusing
/// the entry would stop the replay of the log on this replica.
bool isReplayedDatabaseReplicatedQuery(const ContextPtr & context)
{
    const auto metadata_transaction = context->getZooKeeperMetadataTransaction();
    return metadata_transaction && !metadata_transaction->isInitialQuery();
}

/// A `Replicated`-database host, or an `ON CLUSTER` host that does not run as the initiating user, applies
/// the statement without the submitting user, so the checks that
/// `AlterCommands::validate` makes of a `CHECK` constraint there do not see the user's access rights:
/// `x IN table` would be accepted or rejected depending on whether `table` exists and is a `Set` table,
/// even when the user may not see it. Run them here as the submitting user, before the statement is enqueued.
void checkAddedConstraintPermissions(const ASTAlterQuery & alter, const String & database_name, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if ((command.type != ASTAlterCommand::ADD_CONSTRAINT && command.type != ASTAlterCommand::MODIFY_CONSTRAINT)
            || !command.constraint_decl)
            continue;

        /// On a copy with the default database added to the table identifiers, as the hosts do it.
        ASTPtr constraint = command.constraint_decl->clone();
        AddDefaultDatabaseVisitor visitor(context, database_name);
        visitor.visit(constraint);
        ConstraintsDescription::validateNoSubqueries({constraint}, context);
    }
}

/// The hosts of a `Replicated` database and of `ON CLUSTER` do not have the temporary tables of the session,
/// so a dependency on one is rejected here (see `AddDefaultDatabaseVisitor`), before the statement is handed over.
void checkRefreshDependencies(const ASTAlterQuery & alter, const String & database_name, const ContextPtr & context)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type != ASTAlterCommand::MODIFY_REFRESH || !command.refresh)
            continue;

        ASTPtr refresh = command.refresh->clone();
        AddDefaultDatabaseVisitor visitor(context, database_name);
        visitor.visit(refresh);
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

        /// The query gets to the storage with its CTEs expanded, which is bounded in size, and after that
        /// with the database of the view added to the names of the tables that have none. The order matters:
        /// the name of a CTE inside its own body is the name of a table.
        auto select = command.select->clone();
        if (auto * select_with_union = select->as<ASTSelectWithUnionQuery>())
            ApplyWithSubqueryVisitor::visit(*select_with_union, context->getSettingsRef()[Setting::max_expanded_ast_elements]);

        AddDefaultDatabaseVisitor visitor(context, database_name);
        visitor.visit(select);

        SelectQueryDescription::getSelectQueryFromASTForMatView(select->clone(), refreshable, view_database_context);
        InterpreterSelectQueryAnalyzer::getSampleBlock(
            select, view_database_context, SelectQueryOptions().allowCompoundTableIdentifierQualification(false));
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
            command = AlterCommand::parse(command_ast, isReplayedDatabaseReplicatedQuery(context));

        if (command)
        {
            /// `ON LOCAL GROUP` commands form runs of their own, as in `takeAlterCommands`.
            if (!previous_is_metadata || (!commands.empty() && commands.back().on_local_group != command->on_local_group))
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
    required_access.emplace_back(
        AccessType::SELECT, database, table,
        metadata->getColumns().getColumnNamesForSelectAccessCheck(columns, context, StorageID(database, table)));
}

void normalizeLegacyToTimeInAlterMetadataDefinitions(ASTAlterQuery & alter)
{
    for (const auto & child : alter.command_list->children)
    {
        auto * command = child->as<ASTAlterCommand>();

        /// Every slot that reaches table metadata, so that a reload re-derives the same spelling the
        /// statement resolved. Mutation expressions (`predicate`, `update_assignments`, the
        /// `IN PARTITION` value in `partition`) need it too: they are persisted in mutation entries
        /// and resolved by the background executor and by replicas with the server default settings,
        /// not with the settings of this session.
        for (IAST * payload : {command->col_decl,
                               command->order_by,
                               command->sample_by,
                               command->index_decl,
                               command->constraint_decl,
                               command->projection_decl,
                               command->ttl,
                               command->select,
                               command->predicate,
                               command->update_assignments,
                               command->partition})
        {
            if (payload)
                replaceLegacyToTime(*payload);
        }
    }
}

/// The resolved type is spelled out in the query, so the hosts that replay it do not depend on the setting.
/// `deferred_declarations` are the column declarations that keep the DEFAULT expressions inside their type,
/// because they are going to be normalized on the hosts (see `pullUpTupleElementDefaultsInAlterQuery`).
void applyDataTypeDefaultNullableToColumnDeclarations(
    ASTAlterQuery & alter, const std::unordered_set<const IAST *> & deferred_declarations)
{
    for (const auto & child : alter.command_list->children)
    {
        auto * command = child->as<ASTAlterCommand>();
        const bool is_add = command->type == ASTAlterCommand::ADD_COLUMN;
        if (!is_add && command->type != ASTAlterCommand::MODIFY_COLUMN)
            continue;

        auto & col_decl = command->col_decl->as<ASTColumnDeclaration &>();
        if (!col_decl.getType() || col_decl.null_modifier)
            continue;

        if (deferred_declarations.contains(&col_decl))
        {
            /// The data type cannot be built while it carries DEFAULT expressions, so it is built from a copy
            /// with the defaults pulled up (the references in the defaults do not matter for the type). The
            /// type is wrapped in `Nullable` as written, which the pull-up on the hosts treats as transparent.
            auto normalized = col_decl.clone();
            pullUpTupleElementDefaults(
                normalized->as<ASTColumnDeclaration &>(),
                is_add ? TupleElementDefaultStateVersion::PinCurrent : TupleElementDefaultStateVersion::AsWritten,
                [](const String &) { return true; });
            DataTypePtr type = DataTypeFactory::instance().get(normalized->as<ASTColumnDeclaration &>().getType());
            if (!type->isNullable())
            {
                /// Throws for a type that cannot be inside `Nullable`, as for any other declaration.
                makeNullable(type);
                col_decl.setType(makeASTDataType("Nullable", col_decl.getType()));
            }
            continue;
        }

        /// Like `AlterCommand::parse`, only `ADD COLUMN` pins the current aggregate function state version.
        DataTypePtr type = is_add
            ? InterpreterCreateQuery::getColumnType(col_decl, /*make_columns_nullable=*/ true, /*pin_current_state_version=*/ true)
            : makeNullable(DataTypeFactory::instance().get(col_decl.getType()));
        col_decl.setType(dataTypeToAST(type));
    }
}

using CommandSegment = std::variant<AlterCommands, MutationCommands, PartitionCommands, ExecuteCommands>;
using CommandSegments = std::vector<CommandSegment>;

/// Normalize the query itself before it can be sent to an ON CLUSTER or replicated-DDL worker.
/// AlterCommand::parse normalizes only its private clone, which is too late for a dispatched AST.
/// `table` is the altered table if it exists on this host: the names of the columns the table is going
/// to have once the segment of the command is committed tell a reference to an independent column with a
/// dotted name (`c.a`) from a reference to a subcolumn of the column the default is written in. The table schema is consulted only
/// after `check_access` succeeds, so that an unauthorized query cannot learn which columns exist.
/// An `ON CLUSTER` query may be submitted from a host that does not have the table. Then a declaration
/// whose defaults need the schema is left as written: each host normalizes it against its own table when it
/// executes the query, as this function runs there as well. Returns such declarations.
std::unordered_set<const IAST *> pullUpTupleElementDefaultsInAlterQuery(
    ASTAlterQuery & alter, const StoragePtr & table, const ContextPtr & context, const std::function<void()> & check_access)
{
    const auto & commands = alter.command_list->children;
    const bool defer_to_hosts = !table && !alter.cluster.empty();
    std::unordered_set<const IAST *> deferred_declarations;

    /// The columns of the table after each segment of `AlterCommands` of the query, the segment of each
    /// command, and the renames the query makes: the position of the command, the old name and the new name.
    ///
    /// The segments are committed one by one (see `runCommandSegments`), and a later segment may fail, e.g.
    /// in the validation of a mutation, after the preceding ones are committed. So a default may refer only
    /// to the columns the table has once the segment of its command is committed: a column added by a later
    /// segment does not make a reference to `c.a` an independent column rather than a subcolumn of `c`.
    struct ResultingSchema
    {
        /// The columns so far, while the schema is being built.
        NameSet column_names;
        std::vector<NameSet> column_names_after_segment;
        std::vector<size_t> segment_of_command;
        std::vector<std::tuple<size_t, String, String>> renames;
    };

    bool access_checked = false;
    std::optional<ResultingSchema> resulting_schema;
    auto build_resulting_schema = [&]
    {
        /// The columns of the table, then the commands of the query applied in order, as `AlterCommand::apply` does.
        ResultingSchema result;
        result.segment_of_command.resize(commands.size());
        auto metadata_snapshot = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
        for (const auto & column : metadata_snapshot->getColumns())
            result.column_names.insert(column.name);

        const bool flatten_nested = context->getSettingsRef()[Setting::flatten_nested];
        bool share_nested_offsets = true;
        if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
            share_nested_offsets = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

        auto has_nested_in = [](const NameSet & column_names, const String & name)
        {
            const String prefix = name + ".";
            return std::ranges::any_of(column_names, [&](const String & column_name) { return column_name.starts_with(prefix); });
        };
        auto has_nested = [&](const String & name) { return has_nested_in(result.column_names, name); };

        /// `AlterCommands::prepare` ignores a conditional command (`IF EXISTS`, `IF NOT EXISTS`) by checking
        /// whether its column exists in the table before its segment, not after the preceding commands.
        /// `AlterCommand::apply` then checks once more against the columns so far, as done below.
        /// The query is executed as segments of consecutive commands of the same kind (see
        /// `parseAlterCommandSegments` and `runCommandSegments`), and each segment of `AlterCommands`
        /// is prepared with the metadata committed by the preceding segments.
        NameSet initial_column_names;
        bool starts_alter_segment = true;
        bool has_alter_segment = false;
        bool previous_on_local_group = false;
        auto existed_initially = [&](const String & name)
        {
            return initial_column_names.contains(name) || (share_nested_offsets && has_nested_in(initial_column_names, name));
        };

        for (size_t i = 0; i < commands.size(); ++i)
        {
            const auto & command = commands[i]->as<const ASTAlterCommand &>();
            if (!AlterCommand::isAlterCommand(command))
            {
                /// A mutation, partition or execute command does not change the columns, but it ends the segment.
                starts_alter_segment = true;
                continue;
            }

            /// `ON LOCAL GROUP` commands form segments of their own, as in `takeAlterCommands`.
            if (has_alter_segment && command.on_local_group != previous_on_local_group)
                starts_alter_segment = true;
            previous_on_local_group = command.on_local_group;

            if (starts_alter_segment)
            {
                /// The columns do not change between the segments of `AlterCommands`, so the columns at
                /// the start of this segment are the columns after the preceding one.
                if (has_alter_segment)
                    result.column_names_after_segment.push_back(result.column_names);
                has_alter_segment = true;
                initial_column_names = result.column_names;
                starts_alter_segment = false;
            }
            result.segment_of_command[i] = result.column_names_after_segment.size();

            if (command.type == ASTAlterCommand::ADD_COLUMN)
            {
                /// The same columns as `columnsAddedByAlter`: a `Nested` column is added as its flattened
                /// columns, and `IF NOT EXISTS` skips the whole command if the column (or, with
                /// `share_nested_offsets`, the `Nested` group) exists, otherwise each existing flattened column.
                const auto & col_decl = command.col_decl->as<const ASTColumnDeclaration &>();
                if (command.if_not_exists
                    && (existed_initially(col_decl.name) || result.column_names.contains(col_decl.name)
                        || (share_nested_offsets && has_nested(col_decl.name))))
                    continue;

                /// With `IF NOT EXISTS`, the names which exist already are not added, which keeps the set unchanged.
                addColumnNamesOfDeclaration(col_decl, flatten_nested, result.column_names);
            }
            else if (command.type == ASTAlterCommand::DROP_COLUMN && !command.clear_column && !command.partition)
            {
                /// `DROP COLUMN IF EXISTS` is skipped if the column did not exist before the query, and
                /// `AlterCommand::apply` skips it if there is no column with exactly this name so far
                /// (a flattened `Nested` group is not such a column).
                const String name = getIdentifierName(command.column);
                if (command.if_exists && (!existed_initially(name) || !result.column_names.contains(name)))
                    continue;

                /// As `ColumnsDescription::remove`: the column with exactly this name, otherwise the whole
                /// flattened `Nested` group with this name.
                if (!result.column_names.erase(name))
                {
                    const String prefix = name + ".";
                    std::erase_if(result.column_names, [&](const String & column_name) { return column_name.starts_with(prefix); });
                }
            }
            else if (command.type == ASTAlterCommand::RENAME_COLUMN)
            {
                /// `RENAME COLUMN IF EXISTS` of a column which did not exist before the query, or does not
                /// exist so far, is a no-op and must not invent the target. Without `IF EXISTS`, a rename
                /// of an absent column fails the query anyway.
                const String from = getIdentifierName(command.column);
                const String to = getIdentifierName(command.rename_to);
                if (command.if_exists && !existed_initially(from))
                    continue;
                if (result.column_names.erase(from))
                {
                    result.column_names.insert(to);
                    result.renames.emplace_back(i, from, to);
                }
            }
        }
        if (has_alter_segment)
            result.column_names_after_segment.push_back(std::move(result.column_names));
        return result;
    };

    /// The defaults set by the commands, for `checkGeneratedFunctionsAreNotCaptured`.
    std::vector<ColumnDefaultForCaptureCheck> command_defaults;
    bool needs_capture_check = false;

    for (size_t i = 0; i < commands.size(); ++i)
    {
        auto & command = commands[i]->as<ASTAlterCommand &>();
        if (command.type != ASTAlterCommand::ADD_COLUMN && command.type != ASTAlterCommand::MODIFY_COLUMN)
            continue;

        bool needs_schema = false;
        auto is_table_column = [&, i](const String & name)
        {
            /// Checked even if the table does not exist, so that the outcome does not reveal whether it exists.
            if (!access_checked)
            {
                check_access();
                access_checked = true;
            }

            if (!table)
            {
                /// The missing table on this host does not mean that the name is not a column on the hosts.
                /// The answer only lets the probe below complete; its result is discarded.
                needs_schema = true;
                return defer_to_hosts;
            }

            if (!resulting_schema)
                resulting_schema = build_resulting_schema();

            /// A rename applied after this command rewrites the references in the defaults of all columns
            /// (see `AlterCommand::apply`), including the default this command sets. A rename in a later
            /// segment does so when that segment runs, so the reference is valid until then as written.
            const size_t segment = resulting_schema->segment_of_command[i];
            String resulting_name = name;
            for (const auto & [position, from, to] : resulting_schema->renames)
                if (position > i && resulting_schema->segment_of_command[position] == segment && resulting_name == from)
                    resulting_name = to;
            return resulting_schema->column_names_after_segment[segment].contains(resulting_name);
        };

        /// `AlterCommand::parse` pins the current state version for `ADD COLUMN` (on the workers as
        /// well), while `MODIFY COLUMN` keeps the version as written.
        const auto state_version = command.type == ASTAlterCommand::ADD_COLUMN
            ? TupleElementDefaultStateVersion::PinCurrent
            : TupleElementDefaultStateVersion::AsWritten;
        auto & col_decl = command.col_decl->as<ASTColumnDeclaration &>();

        if (defer_to_hosts)
        {
            /// Probe a copy to find out whether the declaration needs the schema. Other errors are reported here.
            auto probe = col_decl.clone();
            pullUpTupleElementDefaults(probe->as<ASTColumnDeclaration &>(), state_version, is_table_column);
            if (needs_schema)
            {
                deferred_declarations.insert(&col_decl);
                continue;
            }
        }

        const bool pulled_up = pullUpTupleElementDefaults(col_decl, state_version, is_table_column);
        if (const auto & expression = col_decl.getDefaultExpression())
        {
            needs_capture_check |= pulled_up || definesAliasOfGeneratedFunction(*expression);
            command_defaults.push_back({col_decl.name, expression.get(), pulled_up, /*is_new=*/ true});
        }
    }

    /// The defaults of the commands share the aliases with each other and with the defaults of the other columns
    /// of the table. A rename or a drop by the query is not taken into account, which may only reject more.
    /// A `Replicated` database replays a query that its initiator has already committed (`isSecondaryDDLReplay`): the
    /// initiator has made the check, or it is a previous version without the check, and a replica that rejects a
    /// committed entry stops applying the following ones.
    if (needs_capture_check && !isSecondaryDDLReplay(context))
    {
        if (!table)
        {
            checkGeneratedFunctionsAreNotCaptured(command_defaults);
        }
        else
        {
            if (!access_checked)
            {
                check_access();
                access_checked = true;
            }

            NameSet command_columns;
            for (const auto & command_default : command_defaults)
                command_columns.insert(command_default.column_name);

            /// The query may be granted only for the columns it adds or modifies: the defaults of the other columns must
            /// not be revealed by the check, see `ColumnDefaultForCaptureCheck::visible`.
            auto metadata_snapshot = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
            const auto access = context->getAccess();
            const auto table_id = table->getStorageID();
            std::vector<ColumnDefaultForCaptureCheck> defaults = command_defaults;
            for (const auto & column : metadata_snapshot->getColumns())
            {
                if (column.default_desc.expression && !command_columns.contains(column.name))
                {
                    const bool visible = access->isGranted(AccessType::SHOW_COLUMNS, table_id.database_name, table_id.table_name, column.name);
                    defaults.push_back({column.name, column.default_desc.expression.get(), /*pulled_up=*/ false, /*is_new=*/ false, visible});
                }
            }
            checkGeneratedFunctionsAreNotCaptured(defaults);
        }
    }
    return deferred_declarations;
}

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

    /// `ON LOCAL GROUP` commands change the overrides of the replica group, not the table definition, so they form segments of their own.
    AlterCommands & takeAlterCommands(bool on_local_group)
    {
        auto * last = segments.empty() ? nullptr : std::get_if<AlterCommands>(&segments.back());
        if (!last || (!last->empty() && last->back().on_local_group != on_local_group))
            return std::get<AlterCommands>(segments.emplace_back(AlterCommands{}));
        return *last;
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
    const bool is_replayed = isReplayedDatabaseReplicatedQuery(context);

    for (const auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (command_ast->type == ASTAlterCommand::EXECUTE_COMMAND)
        {
            segments_holder.take<ExecuteCommands>().push_back(command_ast);
        }
        else if (auto alter_command = AlterCommand::parse(command_ast, is_replayed))
        {
            /// `pullUpTupleElementDefaultsInAlterQuery` relies on this to find the segments.
            chassert(AlterCommand::isAlterCommand(*command_ast));
            auto reset_command = alter_command->extractSettingsResets();
            auto & alter_commands = segments_holder.takeAlterCommands(alter_command->on_local_group);
            /// The reset goes first, as it does inside one command, where the resets are applied
            /// before the changes: an engine which maps a compatibility name of a setting onto its
            /// canonical one can have both halves end up on the same setting, and then the change
            /// is what the command asked for.
            if (reset_command)
                alter_commands.push_back(std::move(reset_command.value()));
            alter_commands.push_back(std::move(alter_command.value()));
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

    const auto metadata_snapshot = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
    if (auto supports = MergeTreeData::supportsLightweightUpdateOfColumns(*metadata_snapshot, mutation_commands.getAllUpdatedColumns(), context); !supports)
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

BlockIO runCommandSegments(CommandSegments & segments, const StoragePtr & table, const ContextPtr & context, bool no_ddl_lock)
{
    BlockIO res;
    const auto & settings = context->getSettingsRef();

    /// Whether `ON LOCAL GROUP` is supported does not depend on the other segments, so it is checked before any segment runs.
    /// This way a statement that cannot succeed applies nothing.
    for (const auto & segment : segments)
    {
        const auto * alter_commands = std::get_if<AlterCommands>(&segment);
        if (!alter_commands || !alter_commands->anyOnLocalGroup())
            continue;

        alter_commands->validate(table, context);
        if (DatabaseCatalog::instance().getDatabase(table->getStorageID().database_name)->getEngineName() != "Shared")
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`ON LOCAL GROUP` is only supported for tables in `Shared` databases");
#if CLICKHOUSE_CLOUD
        /// Without a group, the overrides would apply to every replica that has none, like a hidden definition change.
        if (SharedDatabaseCatalog::instance().getReplicaGroupName().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`ON LOCAL GROUP` requires `replica_group_name` in the server config");
#endif
    }

    /// Each segment takes its own locks, a multi-segment ALTER is not atomic against concurrent DDL.
    for (auto & segment : segments)
    {
        if (auto * alter_commands = std::get_if<AlterCommands>(&segment))
        {
            /// DDLGuard before the table locks, same order as RENAME/EXCHANGE/DROP take them. Re-acquiring
            /// it after a released wait inverts this order, both sides are bounded by lock_acquire_timeout.
            DDLGuardPtr ddl_guard;
            if (!no_ddl_lock)
                ddl_guard = DatabaseCatalog::instance().getDDLGuardForStorage(table, settings[Setting::lock_acquire_timeout]);
            auto share_lock = table->lockForShare(context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
            auto alter_lock = table->lockForAlter(settings[Setting::lock_acquire_timeout]);
            /// Drop the query-scoped metadata cache, which may hold a snapshot pinned before this
            /// lock. The reads below (validate/prepare/checkAlterIsPossible and the storage's alter)
            /// then all repopulate from the metadata committed as of holding the lock.
            if (auto metadata_cache = context->getQueryMetadataCache())
                metadata_cache->clear();
            auto metadata_snapshot = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
            alter_commands->validate(table, context);

#if CLICKHOUSE_CLOUD
            if (alter_commands->anyOnLocalGroup())
            {
                SharedDatabaseCatalog::instance().alterTableLocalGroupSettings(table, *alter_commands, alter_lock, context);
                continue;
            }
#endif

            bool share_nested = true;
            if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
                share_nested = (*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

            alter_commands->prepare(*metadata_snapshot, share_nested);
            table->checkAlterIsPossible(*alter_commands, context);
            checkRowPoliciesBeforeAlter(table->getStorageID(), metadata_snapshot->getColumns(), *alter_commands, context);
            context->onQueryExecutionStarted();
            table->alter(*alter_commands, context, alter_lock, ddl_guard);
            /// The following segments must see the metadata this ALTER committed.
            if (auto metadata_cache = context->getQueryMetadataCache())
                metadata_cache->clear();
        }
        else if (auto * mutation_commands = std::get_if<MutationCommands>(&segment))
        {
            if (mutation_commands->hasNonEmptyMutationCommands())
            {
                auto share_lock = table->lockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
                /// Checked, validated and run on the storage that a view, an `Alias` or a proxy hands the mutation to, share-locked like `table`.
                /// Before the snapshot: the walk loads a lazily loaded table, and only then does the snapshot carry the sorting
                /// key, partition key and projections that `MutationsInterpreter` validates against.
                VectorWithMemoryTracking<StoragePtr> mutation_chain{table};
                VectorWithMemoryTracking<TableLockHolder> mutation_chain_locks;
                while (auto next = mutation_chain.back()->getStorageForMutations(context))
                {
                    if (std::ranges::contains(mutation_chain, next))
                        throw Exception(ErrorCodes::INFINITE_LOOP, "The mutation of {} is handed on in a cycle that reaches {} again",
                            table->getStorageID().getNameForLogs(), next->getStorageID().getNameForLogs());
                    mutation_chain_locks.push_back(next->lockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout]));
                    mutation_chain.push_back(std::move(next));
                }
                const StoragePtr & mutated_table = mutation_chain.back();
                mutated_table->checkMutationIsPossible(*mutation_commands, settings);
                checkStatisticsMutationsAreAllowed(*mutation_commands, settings);
                auto metadata_snapshot = mutated_table->getInMemoryMetadataPtr(context, true);
                /// Checked ahead of the full validation below, which repeats it, so that a
                /// nondeterministic mutation is reported as such even when the predicate also
                /// fails to analyze.
                MutationsInterpreter::validateNonDeterministicMutationsForStorage(mutated_table, *mutation_commands, context);
                MutationsInterpreter::Settings mutation_settings(false);
                auto validation_context = Context::createCopy(context);
                validation_context->setAnalyzingBackgroundExpressions(true);
                {
                    /// A queued mutation executes later with other settings, so it is validated under the strictest ones.
                    /// Its partitions are resolved to ids with the session's settings when it is queued.
                    MutationCommands validation_commands = *mutation_commands;
                    std::optional<TypeMismatchStrictnessOverride> background_strictness;
                    if (auto merge_tree = castStorage<MergeTreeData>(mutated_table, DeferredTable::Load); merge_tree && !isSecondaryDDLReplay(context))
                    {
                        /// `MergeTree` queues a mutation and executes it in the background, the other engines execute it in `mutate`.
                        merge_tree->resolvePartitionIdsOfScopedCommands(validation_commands, validation_context);
                        background_strictness.emplace(/*variant_throw_on_type_mismatch=*/ true, /*dynamic_throw_on_type_mismatch=*/ true);
                    }
                    MutationsInterpreter(mutated_table, metadata_snapshot, std::move(validation_commands), validation_context, mutation_settings).validate();
                }
                context->onQueryExecutionStarted();
                mutated_table->mutate(*mutation_commands, context);
            }
        }
        else if (auto * partition_commands = std::get_if<PartitionCommands>(&segment))
        {
            auto share_lock = table->lockForShare(context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
            auto metadata_snapshot = table->getInMemoryMetadataPtr(context, true);
            table->checkAlterPartitionIsPossible(*partition_commands, metadata_snapshot, settings, context);
            context->onQueryExecutionStarted();
            auto partition_commands_pipe = table->alterPartition(metadata_snapshot, *partition_commands, context);
            if (!partition_commands_pipe.empty())
                res.pipeline = QueryPipeline(std::move(partition_commands_pipe));
        }
        else if (auto * execute_commands = std::get_if<ExecuteCommands>(&segment))
        {
            auto share_lock = table->lockForShare(context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
            context->onQueryExecutionStarted();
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

/// `ATTACH PARTITION ... FROM` and `REPLACE PARTITION ... FROM` copy the parts of another table, and
/// `MOVE PARTITION ... TO TABLE` moves the parts of the table to another one. The parts are taken as they are stored,
/// so the row policies of the table they come from do not filter the rows, and the user would read in the destination
/// the rows that a row policy hides in the source. So the command is refused if a row policy restricts the source.
/// `hosts_run_without_user` is for the initiator of an `ON CLUSTER` query whose hosts do not run it as the initiating user:
/// then nobody but the initiator checks the row policies.
void checkNoRowPolicyForPartitionSources(
    const ASTAlterQuery & alter, const String & database, const ContextPtr & context, bool hosts_run_without_user)
{
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();

        StorageID source = StorageID::createEmpty();
        if (command.type == ASTAlterCommand::REPLACE_PARTITION)
        {
            /// The name is resolved as in `getRequiredAccessForCommand`.
            source = StorageID{command.from_database, command.from_table};
            if (command.from_database.empty())
            {
                if (auto temporary_id = context->tryResolveStorageID(source, Context::ResolveExternal))
                    source = temporary_id;
                else
                    source.database_name = context->resolveDatabase(command.from_database);
            }
        }
        else if (command.type == ASTAlterCommand::MOVE_PARTITION && command.move_destination_type == DataDestinationType::TABLE)
        {
            source = StorageID{database, alter.getTable()};
        }
        else
        {
            continue;
        }

        /// The table may be absent here: with `ON CLUSTER` it is not required on the initiator.
        RowPolicyFilterPtr row_policy_filter;
        if (auto storage = DatabaseCatalog::instance().tryGetTable(source, context))
        {
            row_policy_filter = getEffectiveRowPolicyFilter(*storage, context);
        }
        else
        {
            /// Which tables a table reads (an `Alias`, a `Merge` table), and so which row policies apply to its rows, is known
            /// only where the table is. If a row policy restricts some rows for the user, and the hosts are not going
            /// to check it as the user, nobody can tell that the parts have no such rows.
            if (hosts_run_without_user && context->hasRestrictingRowPolicyFilter(RowPolicyFilterType::SELECT_FILTER))
                throw Exception(
                    ErrorCodes::UNKNOWN_TABLE,
                    "Table {}.{} does not exist on the initiator. The other hosts do not run the query as the initiating user. "
                    "So the initiator must check whether a row policy restricts for the user the rows of the table whose parts "
                    "are taken to another table, and it cannot do it for a table that it does not have. Run the query on a host "
                    "that has this table. Alternatively, let every host check the table as the initiating user. For that, "
                    "enable the server setting distributed_ddl_use_initial_user_and_roles on every host",
                    backQuoteIfNeed(source.database_name), backQuoteIfNeed(source.table_name));

            row_policy_filter = context->getRowPolicyFilter(source.database_name, source.table_name, RowPolicyFilterType::SELECT_FILTER);
        }

        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot take the parts of table {}.{} to another table because a row policy applies to it. "
                "The parts are taken as they are stored, so their rows cannot be filtered",
                backQuoteIfNeed(source.database_name), backQuoteIfNeed(source.table_name));
    }
}

}

InterpreterAlterQuery::InterpreterAlterQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_) : WithMutableContext(context_), query_ptr(query_ptr_)
{
}

BlockIO InterpreterAlterQuery::execute()
{
    FunctionNameNormalizer::visit(query_ptr.get());
    auto & alter = query_ptr->as<ASTAlterQuery &>();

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
        if (!command_ast->sql_security && command_ast->type == ASTAlterCommand::MODIFY_QUERY)
            modify_query = command_ast->select->as<ASTSelectWithUnionQuery>();
    }

    BlockIO res;
    const auto & settings = getContext()->getSettingsRef();

    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(query_ptr, getContext());

    if (getContext()->getSettingsRef()[Setting::use_legacy_to_time])
        normalizeLegacyToTimeInAlterMetadataDefinitions(query_ptr->as<ASTAlterQuery &>());

    auto table_id = getContext()->tryResolveStorageID(alter);
    StoragePtr table;

    if (table_id)
    {
        query_ptr->as<ASTAlterQuery &>().setDatabase(table_id.database_name);
        /// Resolve once here so every branch below validates against the real structure instead of
        /// the columns-only metadata a lazily loaded table reports.
        table = resolveStorageProxyLoading(DatabaseCatalog::instance().tryGetTable(table_id, getContext()));
    }

    /// `ON CLUSTER` and replicated DDL serialize `query_ptr` before `AlterCommand::parse` runs.
    /// Normalize this AST on the initiator so all workers receive ordinary column defaults.
    /// It must run before the `data_type_default_nullable` rewrite below, which builds the data type
    /// from the declaration and would reject a type that still carries element defaults.
    /// The schema of the table is consulted only for the privileges this query requires anyway (as checked
    /// below, or by `executeDDLQueryOnCluster`), so that the outcome does not reveal it to an unauthorized user.
    /// The normalization strips the defaults from the types before it consults the schema, so the access they require
    /// is computed from the query as written: otherwise `MODIFY COLUMN(c)` alone would let a default inside the type of
    /// `c` that reads a column tell from the error whether the table has a column `c.a`.
    std::optional<AccessRightsElements> access_before_normalization;
    if (!skip_access_check)
    {
        for (const auto & child : alter.command_list->children)
        {
            const auto & command = child->as<const ASTAlterCommand &>();
            if ((command.type != ASTAlterCommand::ADD_COLUMN && command.type != ASTAlterCommand::MODIFY_COLUMN) || !command.col_decl)
                continue;
            ASTs element_defaults;
            if (const auto & type = command.col_decl->as<const ASTColumnDeclaration &>().getType())
                collectTupleElementDefaults(*type, element_defaults);
            if (!element_defaults.empty())
            {
                access_before_normalization = getRequiredAccess(table);
                break;
            }
        }
    }

    const auto deferred_declarations = pullUpTupleElementDefaultsInAlterQuery(
        query_ptr->as<ASTAlterQuery &>(),
        table,
        getContext(),
        [&]
        {
            if (!skip_access_check)
                getContext()->checkAccess(access_before_normalization ? *access_before_normalization : getRequiredAccess(table));
        });

    if (settings[Setting::data_type_default_nullable] && !getContext()->isDDLOrOnClusterInternal()
        && !getContext()->getClientInfo().is_shared_catalog_internal)
        applyDataTypeDefaultNullableToColumnDeclarations(query_ptr->as<ASTAlterQuery &>(), deferred_declarations);

    /// A streaming table refuses the clause before `processSQLSecurityOption` checks the grants of `NONE` and stores
    /// an ephemeral definer. Without the table on this host, the hosts of `ON CLUSTER` refuse it. Not for a user who
    /// can't alter the table, so that the error does not tell its engine.
    const bool check_streaming_definer = table && StreamingSQLSecurity::parsesBackgroundDataAsDefiner(*table)
        && (skip_access_check || getContext()->getAccess()->isGranted(getRequiredAccess(table)));

    for (auto & child : alter.command_list->children)
    {
        auto * command_ast = child->as<ASTAlterCommand>();
        if (!command_ast->sql_security)
            continue;
        auto & sql_security = command_ast->sql_security->as<ASTSQLSecurity &>();
        if (check_streaming_definer)
        {
            StreamingSQLSecurity::throwIfEmptySecurityType(sql_security, table->getName());
            if (auto streaming_table = castStorage<IStreamingStorage>(table, DeferredTable::Load))
                streaming_table->checkDefinerNotFromNamedCollection(sql_security);
        }
        InterpreterCreateQuery::processSQLSecurityOption(getContext(), sql_security);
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

        checkRefreshDependencies(alter, getContext()->resolveDatabase(alter.getDatabase()), getContext());

        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccess(table);

        params.additional_access_check = [captured_query_ptr = query_ptr, table, context = getContext()](const String & cluster_default_database, bool throw_if_unresolved)
        {
            const auto & captured_alter = captured_query_ptr->as<const ASTAlterQuery &>();
            const auto default_database = captured_alter.getDatabase().empty() ? cluster_default_database : captured_alter.getDatabase();
            for (const auto & child : captured_alter.command_list->children)
            {
                const auto & command = child->as<const ASTAlterCommand &>();
                if (command.type == ASTAlterCommand::DELETE || command.type == ASTAlterCommand::UPDATE)
                    checkNoRowPolicyForSetOperands(child, default_database, context, throw_if_unresolved);
            }

            /// The hosts run the entry without the user, so the row policy is checked here before the entry is enqueued.
            checkNoRowPolicyForExport(captured_alter, default_database, context);
            checkNoRowPolicyForPartitionSources(captured_alter, default_database, context, /*hosts_run_without_user=*/ throw_if_unresolved);

            /// `throw_if_unresolved` means the hosts do not run the query as this user.
            if (throw_if_unresolved)
            {
                for (const auto & child : captured_alter.command_list->children)
                {
                    const auto & command = child->as<const ASTAlterCommand &>();
                    if (command.type != ASTAlterCommand::ADD_INDEX || !command.index_decl)
                        continue;
                    if (const auto * declaration = command.index_decl->as<ASTIndexDeclaration>())
                        rejectTextIndexTransformWithoutInitiatorUser(*declaration);
                }

                /// The hosts would validate an added `CHECK` constraint with full access, revealing whether
                /// a table the user cannot see exists and is a `Set` table, so it is validated here as the user.
                checkAddedConstraintPermissions(captured_alter, default_database, context);

                /// The hosts would analyze the new query of a view with full access, so it is analyzed here as the user.
                checkModifiedQueryPermissions(captured_alter, table, default_database, context);
            }
        };
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    if (!skip_access_check)
    {
        getContext()->checkAccess(getRequiredAccess(table));
        checkNoRowPolicyForExport(alter, getContext()->resolveDatabase(alter.getDatabase()), getContext());
    }

    /// Also when the caller has checked the access by itself (`CREATE OR REPLACE TABLE ... CLONE AS`).
    checkNoRowPolicyForPartitionSources(alter, getContext()->resolveDatabase(alter.getDatabase()), getContext(), /*hosts_run_without_user=*/ false);

    if (!table_id)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(alter.getDatabase()));

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    bool run_as_submitting_user = false;
    for (const auto & child : alter.command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        if (command.type == ASTAlterCommand::DELETE || command.type == ASTAlterCommand::UPDATE)
        {
            run_as_submitting_user = true;
            checkNoRowPolicyForSetOperands(child, table_id.database_name, getContext());
        }
        else if (command.type == ASTAlterCommand::MODIFY_SETTING && command.settings_changes
            && (DiskFromAST::usesCustomDisk(command.settings_changes->ptr(), getContext())
                || !StorageFactory::instance().getExportAccessOfAnyEngine(command.settings_changes->as<ASTSetQuery &>().changes).empty()))
            run_as_submitting_user = true;
        else if (command.type == ASTAlterCommand::MODIFY_SAMPLE_BY)
            run_as_submitting_user = true;
    }

    checkAddedIndexPermissions(alter, table, getContext());
    checkModifiedQueryPermissions(alter, table, table_id.database_name, getContext());

    if (database->shouldReplicateQuery(getContext(), query_ptr))
    {
        checkAddedConstraintPermissions(alter, table_id.database_name, getContext());
        checkRefreshDependencies(alter, table_id.database_name, getContext());
        /// The other replicas evaluate a partition value without the user, see `rejectPartitionValuesInReplicatedDatabase`.
        rejectPartitionValuesInReplicatedDatabase(*query_ptr, table_id);
        auto guard = DatabaseCatalog::instance().getDDLGuard(table_id.database_name, table_id.table_name, database.get());
        guard->releaseTableLock();
        /// The access check above covers the statement, but not what its execution resolves and evaluates after the entries
        /// queued before it, e.g. the targets of an `Alias` or a partition value with a scalar subquery. So the replica the
        /// query is submitted to executes its own copy as the user, and the other replicas execute only the entries that
        /// succeeded there (see `QueryFlags::run_as_submitting_user`). An internal `ALTER` that skips the access check has
        /// been authorized by its caller.
        return database->tryEnqueueReplicatedDDL(
            query_ptr, getContext(), {.run_as_submitting_user = run_as_submitting_user || !skip_access_check}, std::move(guard));
    }

#if CLICKHOUSE_CLOUD
    if (SharedDatabaseCatalog::shouldReplicateQuery(getContext(), query_ptr))
    {
        return SharedDatabaseCatalog::instance().tryExecuteDDLQuery(query_ptr, getContext());
    }
#endif

    /// Re-resolve by name: the resolution above pins a UUID, and a concurrent EXCHANGE can move it
    /// to another name, making the UUID lookup return nothing. Temporary tables cannot be renamed.
    /// Queries with an explicit UUID (internal ones, e.g. the fill step of CREATE) address exactly
    /// that table, and it may not be visible by name yet, so keep the storage resolved above.
    if (alter.uuid == UUIDHelpers::Nil && table_id.database_name != DatabaseCatalog::TEMPORARY_DATABASE)
    {
        auto table_by_name = database->tryGetTable(table_id.table_name, getContext());
        if (!skip_access_check)
        {
            const auto resolved_table = resolveStorageProxyLoading(table_by_name);
            if (resolved_table && resolved_table != table)
                getContext()->checkAccess(getRequiredAccess(resolved_table));
        }
        table = table_by_name;
    }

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

    /// The query of `MODIFY QUERY` and the expressions of all mutation commands share one budget, so
    /// `max_expanded_ast_elements` bounds the whole query rather than each of them separately.
    ExpandedASTBudget expansion_budget(settings[Setting::max_expanded_ast_elements], *query_ptr);

    if (modify_query)
    {
        // Expand CTE before filling default database
        ApplyWithSubqueryVisitor::visit(*modify_query, expansion_budget);
    }

    /// The same for the expressions of the mutation commands, as `InterpreterUpdateQuery` does: the
    /// context makes CTE expansion respect `enable_global_with_statement`, so a CTE name that is not
    /// visible in a subquery is left there as a table name and is qualified below.
    for (const auto & child : alter.command_list->children)
    {
        const auto * command = child->as<ASTAlterCommand>();
        if (!command || (command->type != ASTAlterCommand::UPDATE && command->type != ASTAlterCommand::DELETE))
            continue;

        for (IAST * expression : {command->predicate, command->update_assignments})
        {
            if (!expression)
                continue;
            ASTPtr expression_ptr = expression->ptr();
            ApplyWithSubqueryVisitor::visit(expression_ptr, getContext(), expansion_budget);
        }
    }

    /// Add default database to table identifiers that we can encounter in e.g. default expressions, mutation expression, etc.
    AddDefaultDatabaseVisitor visitor(getContext(), table_id.getDatabaseName());
    ASTPtr command_list_ptr = alter.command_list->ptr();
    visitor.visit(command_list_ptr);

    auto segments = parseAlterCommandSegments(alter, table, getContext());
    validateSegmentsCombination(segments);
    validateMutationsAllowed(segments, database, getContext());
    for (const auto & segment : segments)
        if (const auto * mutation_commands = std::get_if<MutationCommands>(&segment))
            MutationsInterpreter::validateNoCaseInsensitiveSyntaxSetting(*mutation_commands);
    validateReplicatedDatabaseSegments(segments, database);

    {
        auto table_lock = table->lockForShare(getContext()->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);
        if (auto lightweight_result = tryRewriteToLightweightUpdate(segments, table, getContext(), query_ptr))
        {
            /// The patch part is committed while the pipeline runs, so the share lock must outlive this
            /// function: otherwise a concurrent DROP can clear the data parts index under the sink.
            QueryPlanResourceHolder update_resources;
            update_resources.table_locks.emplace_back(std::move(table_lock));
            lightweight_result->pipeline.addResources(std::move(update_resources));
            return std::move(lightweight_result.value());
        }
        /// Released here: holding a share lock across the segments' DDLGuard acquisition
        /// would invert the lock order of RENAME/EXCHANGE/DROP.
    }

    return runCommandSegments(segments, table, getContext(), alter.no_ddl_lock);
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

InterpreterAlterQuery::RowExistsColumnKind InterpreterAlterQuery::getRowExistsColumnKind(
    const StoragePtr & storage, const ContextPtr & context_)
{
    /// `_row_exists` is the hidden lightweight-delete marker only on storages that register it as a
    /// virtual column (the MergeTree family). Testing merely for the absence of a physical `_row_exists`
    /// column is too broad: on e.g. a `Memory` table `_row_exists` is not the marker, yet has no
    /// physical column either, so a user could `ADD COLUMN _row_exists, UPDATE _row_exists = 0` and edit
    /// a real physical column with only `ALTER DELETE`. `isVirtualColumn` is true only when `_row_exists`
    /// is a registered virtual and not shadowed by a real column, which precisely identifies the marker.
    if (!storage)
        return RowExistsColumnKind::Unknown;
    const auto metadata_snapshot = storage->getInMemoryMetadataPtr(context_, false);
    return metadata_snapshot->isVirtualColumn(RowExistsColumn::name)
        ? RowExistsColumnKind::LightweightDeleteMarker
        : RowExistsColumnKind::Regular;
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
    const ASTs & assignments, const ASTPtr & predicate, RowExistsColumnKind row_exists_column_kind)
{
    /// `_row_exists = 0` (what `DELETE FROM` becomes) reads nothing, so skip it, but only if `_row_exists` is
    /// really the hidden delete marker. The predicate is always checked.
    ASTs expressions;
    for (const ASTPtr & assignment_ast : assignments)
    {
        const auto & assignment = assignment_ast->as<const ASTAssignment &>();
        if (isLightweightDeleteAssignment(assignment) && row_exists_column_kind == RowExistsColumnKind::LightweightDeleteMarker)
            continue;
        expressions.push_back(assignment.expression());
    }
    if (predicate)
        expressions.push_back(predicate);
    return expressions;
}

ASTs InterpreterAlterQuery::getExpressionsEvaluatedByCommand(const ASTAlterCommand & command, RowExistsColumnKind row_exists_column_kind)
{
    switch (command.type)
    {
        case ASTAlterCommand::ADD_COLUMN:
        case ASTAlterCommand::MODIFY_COLUMN:
        {
            if (!command.col_decl)
                return {};
            const auto & declaration = command.col_decl->as<const ASTColumnDeclaration &>();
            ASTs expressions{declaration.getDefaultExpression(), declaration.getTTL()};
            /// The defaults inside the type are checked as well: they are moved to the column level only after
            /// the first access check, by a normalization that consults the schema of the table.
            if (const auto & type = declaration.getType())
                collectTupleElementDefaults(*type, expressions);
            return expressions;
        }
        case ASTAlterCommand::UPDATE:
        {
            return getExpressionsEvaluatedByUpdate(
                command.update_assignments->children, command.predicate ? command.predicate->ptr() : nullptr, row_exists_column_kind);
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
    const auto row_exists_column_kind = getRowExistsColumnKind(storage, getContext());
    /// Session temporary tables are not visible on the hosts of `ON CLUSTER`, so the source of
    /// `REPLACE PARTITION ... FROM` is resolved only for a local query. For `ON CLUSTER` its database
    /// must stay empty: `executeDDLQueryOnCluster` then substitutes the default database both into
    /// the access check and into the query sent to the hosts.
    const ContextPtr context_for_source = alter.cluster.empty() ? getContext() : nullptr;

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
        /// `ON LOCAL GROUP` on a view changes its refresh settings, which is what `MODIFY REFRESH` is granted for.
        /// Only the settings commands can have it. Other commands with the flag keep their own access.
        const bool is_settings_command = command.type == ASTAlterCommand::MODIFY_SETTING || command.type == ASTAlterCommand::RESET_SETTING;
        if (is_settings_command && command.on_local_group && storage && storage->isView())
            required_access.emplace_back(AccessType::ALTER_VIEW_MODIFY_REFRESH, alter.getDatabase(), alter.getTable());
        else
            required_access.append_range(getRequiredAccessForCommand(
                command, alter.getDatabase(), alter.getTable(), row_exists_column_kind, context_for_source,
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

        if (const ASTs expressions = getExpressionsEvaluatedByCommand(command, row_exists_column_kind); !expressions.empty())
        {
            const Names columns_read = getColumnsReadByExpressionsOverTable(
                expressions, StorageID(alter.getDatabase(), alter.getTable()), metadata, getContext(), columns_added_by_statement);
            if (!columns_read.empty())
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable(), columns_read);
            if (mayReadAnyColumn(expressions, getContext()))
                required_access.emplace_back(AccessType::SELECT, alter.getDatabase(), alter.getTable());
        }

        /// With `n.x` in the table, `n` and `n.y` may read the existing `Nested`. The name of a virtual column reads that one after
        /// `DROP COLUMN`. A `RENAME COLUMN` to an added name is not covered.
        /// Only a `MergeTree` table is known to have no data beyond its columns: a shard of a `Distributed` table may have the column.
        if (command.type == ASTAlterCommand::ADD_COLUMN && !command.if_not_exists && command.col_decl && storage && metadata && storage->isMergeTree())
        {
            const String & name = command.col_decl->as<const ASTColumnDeclaration &>().name;
            const String first_part = name.substr(0, name.find('.'));
            const bool is_new = !metadata->isVirtualColumn(first_part) && std::ranges::none_of(metadata->getColumns(), [&](const auto & column)
            {
                return column.name == first_part || column.name.starts_with(first_part + ".");
            });
            if (is_new)
                columns_added_by_statement.insert(name);
        }
    }

    if (!alter.cluster.empty() && DiskFromAST::usesCustomDisk(alter.command_list->ptr(), getContext()))
        required_access.emplace_back(AccessType::READ | AccessType::WRITE);

    return required_access;
}

AccessRightsElements InterpreterAlterQuery::getRequiredAccessForCommand(
    const ASTAlterCommand & command,
    const String & database,
    const String & table,
    RowExistsColumnKind row_exists_column_kind,
    const ContextPtr & context_,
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
                const bool is_lightweight_delete_assignment = isLightweightDeleteAssignment(assignment);
                if (!is_lightweight_delete_assignment || row_exists_column_kind != RowExistsColumnKind::LightweightDeleteMarker)
                    updated_columns.emplace_back(assignment.column_name);
                if (is_lightweight_delete_assignment && row_exists_column_kind != RowExistsColumnKind::Regular)
                    deletes_via_row_exists = true;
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
                    required_access.emplace_back(AccessType::ALTER_MOVE_PARTITION | AccessType::SELECT, database, table);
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
            /// The source may be a session temporary table (`CREATE TEMPORARY TABLE src ENGINE = MergeTree ...`):
            /// `MergeTreeData::alterPartition` resolves the unqualified name through the temporary-table namespace
            /// first, while `checkAccess` would bind an empty database to the current database and demand
            /// `SELECT ON <current_db>.src`, a grant that has nothing to do with the table actually read.
            /// Resolve the name the same way the execution does, so a temporary source is checked as
            /// `TEMPORARY_DATABASE` (access to temporary tables is always granted to their owner session).
            /// Any other source keeps its database as written, so an empty one is still bound by the caller.
            StorageID from_id{command.from_database, command.from_table};
            if (context_ && command.from_database.empty())
            {
                if (auto temporary_id = context_->tryResolveStorageID(from_id, Context::ResolveExternal))
                    from_id = temporary_id;
            }
            required_access.emplace_back(AccessType::SELECT, from_id.database_name, from_id.table_name);
            /// `REPLACE PARTITION ... FROM` drops the data currently in the destination partition,
            /// so it needs `ALTER DELETE` on top of `INSERT`. `ATTACH PARTITION ... FROM` is the same
            /// command with `replace = false`: it only adds parts to the destination and never removes
            /// anything, so `INSERT` alone is enough - the same privilege a plain `INSERT` would need.
            if (command.replace)
                required_access.emplace_back(AccessType::ALTER_DELETE | AccessType::INSERT, database, table);
            else
                required_access.emplace_back(AccessType::INSERT, database, table);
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
