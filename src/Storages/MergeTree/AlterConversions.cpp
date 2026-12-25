#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MutationCommands.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTLiteral.h>
#include <Common/ProfileEvents.h>
#include <Core/Settings.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <queue>
#include <ranges>

namespace ProfileEvents
{
    extern const Event ReadTasksWithAppliedPatches;
    extern const Event PatchesAppliedInAllReadTasks;
    extern const Event PatchesMergeAppliedInAllReadTasks;
    extern const Event PatchesJoinAppliedInAllReadTasks;
    extern const Event PatchesMergeOnKeyAppliedInAllReadTasks;
    extern const Event ReadTasksWithAppliedMutationsOnFly;
    extern const Event MutationsAppliedOnFlyInAllReadTasks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

/// Recreates ALTER UPDATE command but with assignment
/// list that contains only columns from @available_columns.
/// Example:
/// If we have mutation "UPDATE c1 = 'x', c2 = 'y' WHERE <cond>"
/// and we read only column "c1" in query then we need
/// to reacreate mutation command as "UPDATE c1 = 'x' WHERE <cond>"
static MutationCommand createCommandWithUpdatedColumns(
    const MutationCommand & command,
    const std::unordered_map<String, ASTPtr> & available_columns)
{
    chassert(command.type == MutationCommand::Type::UPDATE);
    chassert(!command.ast_text.empty());

    MutationCommand res;
    res.type = command.type;
    res.mutation_version = command.mutation_version;
    res.max_parser_depth = command.max_parser_depth;
    res.max_parser_backtracks = command.max_parser_backtracks;
    res.ast_text = command.ast_text;
    /// The rewritten command keeps the partition scope resolved on the original one, so that
    /// `MutationsInterpreter` reads the resolved ids instead of the partition expression.
    res.has_partition = command.has_partition;
    res.partition_ids = command.partition_ids;

    auto handle = res.mutateAst();
    auto new_assignments = make_intrusive<ASTExpressionList>();

    for (const auto & child : handle->update_assignments->children)
    {
        const auto & assignment = assert_cast<const ASTAssignment &>(*child);
        if (available_columns.contains(assignment.column_name))
            new_assignments->children.push_back(child->clone());
    }

    handle->update_assignments = handle->children.emplace_back(std::move(new_assignments)).get();
    handle.commit();
    return res;
}

static bool isLightweightDeleteCommand(const String & column_name, const ASTPtr & ast)
{
    if (column_name != RowExistsColumn::name)
        return false;

    const auto * literal = ast->as<ASTLiteral>();
    if (!literal)
        return false;

    if (literal->value.getType() != Field::Types::UInt64)
        return false;

    return literal->value.safeGet<UInt64>() == 0;
}

static MutationCommand createLightweightDeleteCommand(const MutationCommand & command)
{
    chassert(command.type == MutationCommand::Type::UPDATE);
    auto src_alter = command.ast();
    chassert(src_alter && src_alter->predicate != nullptr);

    auto alter_command = make_intrusive<ASTAlterCommand>();
    alter_command->type = ASTAlterCommand::DELETE;

    if (src_alter->partition)
        alter_command->partition = alter_command->children.emplace_back(src_alter->partition->clone()).get();

    if (src_alter->partitions)
        alter_command->partitions = alter_command->children.emplace_back(src_alter->partitions->clone()).get();

    alter_command->predicate = alter_command->children.emplace_back(src_alter->predicate->clone()).get();
    auto mutation_command = MutationCommand::parse(
        *alter_command,
        /* parse_alter_commands = */ false,
        /* with_pure_metadata_commands = */ false,
        command.max_parser_depth,
        command.max_parser_backtracks);

    if (!mutation_command)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to parse command {}", alter_command->formatForErrorMessage());

    /// The rewritten command stands for the same mutation, so it carries its version - as
    /// `createCommandWithUpdatedColumns` does for its own rewrite. Without it the on-fly stage built
    /// from this command has no version bound, `getMaxPatchVersionForStep` returns none, and the
    /// patch-visibility window of the stage is unbounded above: a patch part created *after* this
    /// `DELETE` would be applied before its predicate is evaluated.
    mutation_command->mutation_version = command.mutation_version;
    /// Same for the partition scope resolved on the original command.
    mutation_command->partition_ids = command.partition_ids;

    return *mutation_command;
}

AlterConversions::AlterConversions(
    const MutationCommands & mutation_commands_,
    const PatchPartsForReader & patch_parts_,
    const ContextPtr & context,
    bool is_patch_part_)
    : is_patch_part(is_patch_part_)
{
    for (const auto & command : mutation_commands_)
        addMutationCommand(command, context);

    for (const auto & patch : patch_parts_)
        addPatchPart(patch);

    /// Do not throw if there are no mutations or patches.
    if (number_of_alter_mutations > 1)
    {
        if (!mutation_commands.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Applying mutations on-fly is not supported with more than one ALTER MODIFY");

        if (!patch_parts.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Applying patch parts is not supported with more than one on-fly ALTER MODIFY");
    }
}

bool AlterConversions::hasLightweightDelete() const
{
    return all_updated_columns.contains(RowExistsColumn::name);
}

bool AlterConversions::hasDeleteMutation() const
{
    /// A lightweight DELETE arrives as a DELETE-typed command too, so this also covers it; the
    /// distinct point of this predicate is the ordinary ALTER DELETE, which adds nothing to
    /// all_updated_columns and does not set _row_exists.
    for (const auto & command : mutation_commands)
        if (command.type == MutationCommand::Type::DELETE)
            return true;
    return false;
}

bool AlterConversions::isSupportedDataMutation(MutationCommand::Type type)
{
    return type == MutationCommand::UPDATE || type == MutationCommand::DELETE;
}

bool AlterConversions::isSupportedAlterMutation(MutationCommand::Type type)
{
    return type == MutationCommand::READ_COLUMN;
}

bool AlterConversions::isSupportedMetadataMutation(MutationCommand::Type type)
{
    return type == MutationCommand::RENAME_COLUMN
        || type == MutationCommand::DROP_COLUMN;
}

bool AlterConversions::isNeededForOrder(const MutationCommand & command)
{
    return isSupportedDataMutation(command.type) || command.type == MutationCommand::MATERIALIZE_COLUMN || command.affectsAllColumns();
}

void AlterConversions::addUpdatedColumns(const MutationCommand & command, NameSet & updated_columns)
{
    using enum MutationCommand::Type;

    if (command.type == READ_COLUMN)
    {
        /// This is needed to ignore skip indices that use the column as it's changing its type and no longer applies
        /// Note that data_type is only set on ADD_COLUMN and MODIFY_COLUMN commands
        if (command.data_type)
            updated_columns.insert(command.column_name);
    }
    else if (command.type == UPDATE || command.type == DELETE)
    {
        if (auto alter = command.ast(); alter && alter->update_assignments)
        {
            for (const auto & child : alter->update_assignments->children)
                updated_columns.insert(child->as<ASTAssignment &>().column_name);
        }
    }
}

static NameSet getPartsOfIdentifiers(const IAST & ast)
{
    IdentifierNameSet identifiers;
    ast.collectIdentifierNames(identifiers);

    NameSet parts;
    for (const auto & identifier : identifiers)
        for (const auto part : identifier | std::views::split('.'))
            parts.emplace(part.begin(), part.end());
    return parts;
}

/// The columns that the command may read, with the names of their `Nested`.
static NameSet getNamesReadByCommand(const MutationCommand & command)
{
    auto ast = command.ast();
    if (!ast)
        return {};

    auto names = getPartsOfIdentifiers(*ast);
    for (const auto & [column, _] : getColumnToUpdateExpression(*ast))
        names.insert(Nested::extractTableName(column));
    return names;
}

void AlterConversions::addMutationCommand(const MutationCommand & command, const ContextPtr & context)
{
    using enum MutationCommand::Type;

    if (command.affectsAllColumns() && !version_of_full_rewrite)
        version_of_full_rewrite = command.mutation_version;

    if (command.only_for_order)
    {
        not_applied_data_mutations.push_back(command);
        return;
    }

    if (command.type == RENAME_COLUMN)
    {
        columns_touched_by_metadata_mutations.insert(command.column_name);
        columns_touched_by_metadata_mutations.insert(command.rename_to);

        /// A rename changes which column a name reads, so an index over that name is stale whatever its
        /// granules were typed - the type record certifies the type, never the column identity.
        value_updated_columns.insert(command.column_name);
        value_updated_columns.insert(command.rename_to);

        /// Handle chained renames: if column A was renamed to B, and now B is renamed to C,
        /// update the existing entry to map A directly to C instead of having two separate entries.
        bool chained = false;
        for (auto & entry : rename_map)
        {
            if (entry.rename_to == command.column_name)
            {
                entry.rename_to = command.rename_to;
                chained = true;
                break;
            }
        }
        if (!chained)
            rename_map.emplace_back(RenamePair{command.rename_to, command.column_name});
    }
    else if (command.type == DROP_COLUMN)
    {
        /// `CLEAR COLUMN` of `_block_number` / `_block_offset` (see `isClearOfBlockColumns`) is applied by the
        /// mutation alone: the reader matches pending patch parts by the stored values, so they must stay
        /// readable until the mutation applies the patches and removes the stored values.
        if (command.clear && (command.column_name == BlockNumberColumn::name || command.column_name == BlockOffsetColumn::name))
            return;

        columns_touched_by_metadata_mutations.insert(command.column_name);

        /// Handle a drop after a rename: if column A was renamed to B and B is now dropped,
        /// record the drop under A, and erase the mapping of A to B.
        auto dropped_column_name = command.column_name;
        auto it = std::ranges::find(rename_map, command.column_name, &RenamePair::rename_to);
        if (it != rename_map.end())
        {
            dropped_column_name = it->rename_from;
            rename_map.erase(it);
        }

        /// The reader returns the replacement column's defaults instead of the stored values.
        value_updated_columns.insert(dropped_column_name);
        versions_of_lost_arrays.try_emplace(dropped_column_name, command.mutation_version.value_or(0));
        dropped_columns.emplace(std::move(dropped_column_name));
    }
    else if (command.type == READ_COLUMN)
    {
        if (command.data_type && !isArray(command.data_type))
        {
            const auto & name = command.column_name;
            versions_of_lost_arrays.try_emplace(isColumnRenamed(name) ? getColumnOldName(name) : name, command.mutation_version.value_or(0));
        }

        ++number_of_alter_mutations;
        version_of_alter_mutation = command.mutation_version;
        addUpdatedColumns(command, all_updated_columns);
    }
    else if (command.type == UPDATE || command.type == DELETE)
    {
        const auto result = findFirstNonDeterministicFunction(command, context);
        if (result.subquery)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ALTER UPDATE/ALTER DELETE statement with subquery may be nondeterministic and cannot be applied on fly");

        if (result.nondeterministic_function_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ALTER UPDATE/ALTER DELETE statements with nondeterministic deterministic functions cannot be applied on fly. "
                "Function '{}' is non-deterministic", *result.nondeterministic_function_name);

        addUpdatedColumns(command, all_updated_columns);
        addUpdatedColumns(command, value_updated_columns);
        mutation_commands.push_back(command);
    }
}

void AlterConversions::addPatchPart(PatchPartInfoForReader patch_part)
{
    /// Columns of the key the patch was written with must not be reported as updated columns.
    const auto & sorting_key_columns = patch_part.stored_sorting_key_columns;

    for (const auto & column : patch_part.part->getColumns())
    {
        if (isPatchPartSystemColumn(column.name) || sorting_key_columns.contains(column.name))
            continue;

        String updated_column_name = column.name;
        const auto & patch_conversions = patch_part.part->getAlterConversions();

        if (patch_conversions && patch_conversions->columnHasNewName(updated_column_name))
            updated_column_name = patch_conversions->getColumnNewName(column.name);

        all_updated_columns.insert(updated_column_name);
        value_updated_columns.insert(updated_column_name);
        columns_updated_in_patches.insert(updated_column_name);
    }

    /// For patches before ALTER MODIFY we should not apply conversions
    /// because correctness of ALTER MODIFY may depend on the data in patch part (the result of UPDATE).
    if (version_of_alter_mutation && !patchHasHigherDataVersion(*patch_part.part, *version_of_alter_mutation))
        patch_part.perform_alter_conversions = false;

    patch_parts.push_back(std::move(patch_part));
}

bool AlterConversions::columnHasNewName(const std::string & old_name) const
{
    for (const auto & [new_name, prev_name] : rename_map)
    {
        if (old_name == prev_name)
            return true;
    }

    return false;
}

std::string AlterConversions::getColumnNewName(const std::string & old_name) const
{
    for (const auto & [new_name, prev_name] : rename_map)
    {
        if (old_name == prev_name)
            return new_name;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} was not renamed", old_name);
}

bool AlterConversions::isColumnRenamed(const std::string & new_name) const
{
    for (const auto & [name_to, name_from] : rename_map)
    {
        if (name_to == new_name)
            return true;
    }
    return false;
}

/// Get column old name before rename (lookup by key in rename_map)
std::string AlterConversions::getColumnOldName(const std::string & new_name) const
{
    for (const auto & [name_to, name_from] : rename_map)
    {
        if (name_to == new_name)
            return name_from;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} was not renamed", new_name);
}

NameSet AlterConversions::getColumnsInvalidatingIndexes() const
{
    /// `rename_map` and `dropped_columns` are normalized (chained renames are collapsed, a drop after
    /// a rename is recorded under the original name), so they lose the intermediate names. Those names
    /// can be reused as well, so the raw names of the commands are collected separately.
    NameSet res = all_updated_columns;
    res.insert(columns_touched_by_metadata_mutations.begin(), columns_touched_by_metadata_mutations.end());
    res.insert(dropped_columns.begin(), dropped_columns.end());
    return res;
}

bool AlterConversions::isColumnDropped(const std::string & name, bool share_nested_offsets) const
{
    /// Exact names only: a Nested column under such a name is a column of the table.
    if (is_patch_part && isPatchPartSystemColumn(name))
        return false;

    /// Check exact match (e.g. DROP COLUMN `n.s`)
    if (dropped_columns.contains(name))
        return true;

    /// When share_nested_offsets is disabled, dotted-name columns are independent
    /// and dropping `n` should not affect `n.a`.
    if (!share_nested_offsets)
        return false;

    /// Check if the parent nested column was dropped (e.g. DROP COLUMN `n` should match `n.s`, `n.d`, etc.)
    auto nested_prefix_end = name.find('.');
    if (nested_prefix_end != std::string::npos && dropped_columns.contains(name.substr(0, nested_prefix_end)))
        return true;

    return false;
}

bool AlterConversions::isArrayLostBefore(const String & name, UInt64 version) const
{
    if (version_of_full_rewrite)
        version = std::min(version, *version_of_full_rewrite);

    auto is_lost = [&](const String & column_name)
    {
        auto it = versions_of_lost_arrays.find(column_name);
        return it != versions_of_lost_arrays.end() && it->second < version;
    };

    return is_lost(name) || is_lost(Nested::extractTableName(name));
}

std::map<std::optional<UInt64>, NameSet> AlterConversions::splitNestedByFirstRead(
    const NameSet & nested_names, const ColumnsDescription & columns) const
{
    std::map<std::optional<UInt64>, NameSet> result;
    NameSet names_left = nested_names;

    auto add_read_names = [&](const NameSet & read_names, const MutationCommand & command)
    {
        for (const auto & name : read_names)
        {
            if (names_left.erase(name))
                result[command.mutation_version].insert(name);
        }
    };

    if (!not_applied_data_mutations.empty())
    {
        /// Any mutation may compute a column with a default expression.
        for (const auto & column : columns)
        {
            if (column.default_desc.expression)
                add_read_names(getPartsOfIdentifiers(*column.default_desc.expression), not_applied_data_mutations.front());
        }
    }

    for (const auto & command : not_applied_data_mutations)
    {
        if (names_left.empty())
            break;

        add_read_names(getNamesReadByCommand(command), command);
    }

    if (!names_left.empty())
        result[version_of_full_rewrite].merge(names_left);
    return result;
}

bool AlterConversions::needsOtherNestedSizes(
    const MutationCommands & previous, const MutationCommands & next, const ColumnsDescription & part_columns)
{
    NameSet read_names;
    NameSet lost_arrays;
    NameSet nested_names;

    for (const auto & command : previous)
    {
        if (command.type != MutationCommand::READ_COLUMN)
        {
            read_names.merge(getNamesReadByCommand(command));
            continue;
        }

        const auto nested_name = Nested::extractTableName(command.column_name);
        if (isArray(command.data_type) || nested_name == command.column_name)
            continue;

        lost_arrays.insert(command.column_name);
        const bool has_other_array = std::ranges::any_of(part_columns, [&](const auto & column)
        {
            return isArray(column.type) && !lost_arrays.contains(column.name) && Nested::extractTableName(column.name) == nested_name;
        });

        if (!has_other_array && read_names.contains(nested_name))
            nested_names.insert(nested_name);
    }

    if (nested_names.empty())
        return false;

    return std::ranges::any_of(next, [&](const MutationCommand & command)
    {
        const auto names = getNamesReadByCommand(command);
        return std::ranges::any_of(nested_names, [&](const auto & name) { return names.contains(name); });
    });
}

NameSet AlterConversions::getColumnsLosingNestedSizes(
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns,
    UInt64 version,
    std::optional<UInt64> next_version) const
{
    if (versions_of_lost_arrays.empty())
        return {};

    NameSet missing_columns;
    NameSet nested_names;
    for (const auto & column : columns)
    {
        const auto name_in_part = isColumnRenamed(column.name) ? getColumnOldName(column.name) : column.name;
        if (isArray(column.type) && columns.hasPhysical(column.name) && !columns.getDefault(column.name)
            && !Nested::splitName(column.name).second.empty()
            && (!part_columns.hasPhysical(name_in_part) || isColumnDropped(name_in_part)))
        {
            missing_columns.insert(column.name);
            nested_names.insert(Nested::extractTableName(column.name));
        }
    }

    auto get_names_with_sizes = [&](std::optional<UInt64> mutation_version)
    {
        NameSet result;
        for (const auto & source : getNestedSizesSources(
                 nested_names, columns, part_columns, this, /*share_nested_offsets=*/ true, mutation_version))
            result.insert(Nested::extractTableName(source.name));
        return result;
    };

    const auto names_with_sizes = get_names_with_sizes(version);
    const auto next_names_with_sizes = get_names_with_sizes(next_version ? next_version : version_of_full_rewrite);

    std::erase_if(missing_columns, [&](const String & name)
    {
        const auto nested_name = Nested::extractTableName(name);
        return !names_with_sizes.contains(nested_name) || next_names_with_sizes.contains(nested_name);
    });
    return missing_columns;
}

/// A column missing in the part is read once for all mutations. If its array sizes are lost between two of them, or after the
/// last one, the actions of the earlier mutation pass empty arrays on.
static void resetColumnsLosingNestedSizes(
    std::vector<MutationActions> & actions_chain,
    const AlterConversions & alter_conversions,
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns)
{
    NameSet assigned_columns;
    for (size_t i = 0; i < actions_chain.size(); ++i)
    {
        auto & actions = actions_chain[i];
        if (!actions.mutation_version)
            continue;

        std::optional<UInt64> next_version;
        if (i + 1 < actions_chain.size())
            next_version = actions_chain[i + 1].mutation_version;

        const auto columns_to_reset
            = alter_conversions.getColumnsLosingNestedSizes(columns, part_columns, *actions.mutation_version, next_version);

        for (const auto *& output : actions.dag.getOutputs())
        {
            const auto & name = output->result_name;
            if (output->type == ActionsDAG::ActionType::INPUT && columns_to_reset.contains(name) && !assigned_columns.contains(name))
            {
                const auto & type = output->result_type;
                output = &actions.dag.materializeNode(actions.dag.addColumn(type->createColumnConstWithDefaultValue(1), type, name));
            }

            if (output->type != ActionsDAG::ActionType::INPUT)
                assigned_columns.insert(output->result_name);
        }
    }
}

PrewhereExprSteps AlterConversions::getMutationSteps(
    const IMergeTreeDataPartInfoForReader & part_info,
    const NamesAndTypesList & read_columns,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context) const
{
    if (mutation_commands.empty())
        return {};

    auto chain = buildMutationChainForRead(read_columns, metadata_snapshot, context);
    auto settings = ExpressionActionsSettings(context);

    /// Columns the surviving on-fly chain will overwrite. Attached to every
    /// pre-`MODIFY` step so `MergeTreeReadersChain::executeActionsBeforePrewhere`
    /// can skip `performRequiredConversions` for them: their on-disk value is
    /// about to be replaced and pre-casting it could fail on values the chain
    /// will discard (for example, `_CAST('x', UInt64)` before `UPDATE v = '100'`).
    ///
    /// The set is built from the chain that `filterMutationCommands` actually
    /// returns for this `read_columns`. Commands the query does not need are
    /// dropped there, otherwise an earlier surviving step that reads one of
    /// those columns as a source would see the on-disk type while the block
    /// already advertises the post-`MODIFY` type.
    ///
    /// `MutationActions::dag.getOutputs()` would give a superset (it lists
    /// passthrough columns too), so we read the assignment targets directly
    /// from the surviving commands.
    ///
    /// The skip is keyed on storage column names downstream
    /// (`MergeTreeReadersChain::executeActionsBeforePrewhere` calls
    /// `getNameInStorage()`). Assignment targets are top-level columns today;
    /// if per-subcolumn assignments to `Nested` columns ever become
    /// supported, the reader-side key has to switch accordingly.
    NameSet columns_overwritten_by_chain;
    for (const auto & command : chain.commands)
    {
        auto ast = command.ast();
        if (!ast)
        {
            continue;
        }
        if (command.type == MutationCommand::UPDATE)
        {
            for (const auto & [column, _] : getColumnToUpdateExpression(*ast))
            {
                columns_overwritten_by_chain.insert(column);
            }
        }
        else if (command.type == MutationCommand::DELETE)
        {
            /// Inserted for any chained `DELETE`. Lightweight delete
            /// arrives as a `DELETE`-typed command without the original
            /// `_row_exists = 0` assignment, so the explicit insert is
            /// the only way to keep it skipped. Plain `ALTER DELETE` does
            /// not have an on-disk `_row_exists`, so the insert is a
            /// no-op for `performRequiredConversions`.
            columns_overwritten_by_chain.insert(RowExistsColumn::name);
        }
    }

    auto actions_chain = getMutationActions(part_info, std::move(chain), metadata_snapshot, context);

    if ((*part_info.getStorageSettings())[MergeTreeSetting::share_nested_offsets])
        resetColumnsLosingNestedSizes(actions_chain, *this, metadata_snapshot->getColumns(), part_info.getColumnsDescription());

    /// A mutation expression is evaluated with the sample factor its background materialization sees,
    /// which is 1 (`createMergeTreeSequentialSource`), never the reading query's factor. Only the
    /// expression's dependency is rebound; the column the step forwards to the query is unaffected.
    const bool bind_sample_factor = metadata_snapshot->isVirtualColumn("_sample_factor");

    PrewhereExprSteps steps;
    for (auto & actions : actions_chain)
    {
        if (bind_sample_factor)
        {
            DataTypePtr type = make_intrusive<DataTypeFloat64>();
            auto column = type->createColumnConst(1, Field(1.0));
            actions.dag.substituteInputForConsumersOnly(
                "_sample_factor", ColumnWithTypeAndName{column->getPtr(), type, "_sample_factor"});
        }

        /// For mutations before ALTER MODIFY we should not apply conversions
        /// because correctness of ALTER MODIFY may depend on the result of mutation.
        bool perform_alter_conversions = !version_of_alter_mutation || actions.mutation_version > version_of_alter_mutation;
        bool is_filter = !actions.filter_column_name.empty();

        PrewhereExprStep step
        {
            .type = is_filter ? PrewhereExprStep::Filter : PrewhereExprStep::Expression,
            .actions = std::make_shared<ExpressionActions>(std::move(actions.dag), settings, actions.project_input),
            .filter_column_name = actions.filter_column_name,
            .remove_filter_column = false,
            .need_filter = is_filter,
            .perform_alter_conversions = perform_alter_conversions,
            .columns_overwritten_by_chain = perform_alter_conversions ? NameSet{} : columns_overwritten_by_chain,
            .mutation_version = actions.mutation_version,
            .is_mutation_step = true,
        };

        steps.push_back(std::make_shared<PrewhereExprStep>(std::move(step)));
    }

    return steps;
}

PatchPartsForReader AlterConversions::getPatchesForColumns(const NamesAndTypesList & read_columns, bool apply_deleted_mask) const
{
    PatchPartsForReader patches_to_read;

    size_t num_join = 0;
    size_t num_merge = 0;
    size_t num_merge_on_key = 0;

    for (const auto & patch : patch_parts)
    {
        bool has_column_in_patch = false;
        const auto & patch_conversions = patch.part->getAlterConversions();

        /// If patch has lightweight delete we have to always apply it.
        if (apply_deleted_mask && patch.part->hasLightweightDelete())
        {
            has_column_in_patch = true;
        }
        else
        {
            /// Columns of the key the patch was written with must not be reported as updated columns.
            const auto & sorting_key_columns = patch.stored_sorting_key_columns;

            has_column_in_patch = std::ranges::any_of(read_columns, [&](const auto & column)
            {
                if (isPatchPartSystemColumn(column.name))
                    return false;

                auto name_in_storage = column.getNameInStorage();

                if (patch_conversions && patch_conversions->isColumnRenamed(name_in_storage))
                    name_in_storage = patch_conversions->getColumnOldName(name_in_storage);

                if (sorting_key_columns.contains(name_in_storage))
                    return false;

                return patch.part->getColumnsDescription().hasPhysical(name_in_storage);
            });
        }

        if (has_column_in_patch)
        {
            switch (patch.mode)
            {
                case PatchMode::Join:       ++num_join; break;
                case PatchMode::Merge:      ++num_merge; break;
                case PatchMode::MergeOnKey: ++num_merge_on_key; break;
            }

            patches_to_read.push_back(patch);
        }
    }

    if (!patches_to_read.empty())
    {
        ProfileEvents::increment(ProfileEvents::ReadTasksWithAppliedPatches);
        ProfileEvents::increment(ProfileEvents::PatchesAppliedInAllReadTasks, patches_to_read.size());
        ProfileEvents::increment(ProfileEvents::PatchesJoinAppliedInAllReadTasks, num_join);
        ProfileEvents::increment(ProfileEvents::PatchesMergeAppliedInAllReadTasks, num_merge);
        ProfileEvents::increment(ProfileEvents::PatchesMergeOnKeyAppliedInAllReadTasks, num_merge_on_key);
    }

    return patches_to_read;
}

/// Extends the read set with the columns needed to recalculate the MATERIALIZED columns it contains.
/// A MATERIALIZED column is stored, so a query selecting it does not ask for what its expression reads,
/// yet the read set gates which commands survive `filterMutationCommands` — a missing dependency leaves
/// the pending mutation unapplied for this read task and returns the stale stored value.
static void addColumnsRequiredForMaterialized(
    Names & read_columns,
    NameSet & read_columns_set,
    const MaterializedColumnDependencies & dependencies,
    const NameSet & updated_columns)
{
    std::queue<String> columns_to_visit(read_columns_set.begin(), read_columns_set.end());

    while (!columns_to_visit.empty())
    {
        auto column_name = std::move(columns_to_visit.front());
        columns_to_visit.pop();

        /// Asked per column rather than as a precomputed set, so only the reachable part of the
        /// graph is analysed.
        for (const auto & dependency : dependencies.findColumnsToRecalculate(column_name, updated_columns))
        {
            if (read_columns_set.emplace(dependency).second)
            {
                read_columns.push_back(dependency);
                columns_to_visit.push(dependency);
            }
        }
    }
}

AlterConversions::MutationChainForRead AlterConversions::buildMutationChainForRead(
    const NamesAndTypesList & read_columns,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context) const
{
    MutationChainForRead chain;
    NameSet read_columns_set;

    for (const auto & column : read_columns)
    {
        auto name_in_storage = column.getNameInStorage();
        if (read_columns_set.emplace(name_in_storage).second)
            chain.read_columns.emplace_back(name_in_storage);
    }

    MaterializedColumnDependencies dependencies(metadata_snapshot->getColumns(), context);

    /// Adding what a MATERIALIZED recalculation needs and filtering the commands feed each other: the
    /// filter keeps a command only if it touches the read set, and adds what that command reads —
    /// possibly a MATERIALIZED column (`DELETE WHERE m2 > 100`) whose own dependencies the next round
    /// adds in turn.
    size_t old_read_columns_size = 0;
    do
    {
        old_read_columns_size = chain.read_columns.size();
        addColumnsRequiredForMaterialized(chain.read_columns, read_columns_set, dependencies, all_updated_columns);
        chain.commands = filterMutationCommands(chain.read_columns, read_columns_set, metadata_snapshot);
    } while (old_read_columns_size != chain.read_columns.size());

    return chain;
}

std::vector<MutationActions> AlterConversions::getMutationActions(
    const IMergeTreeDataPartInfoForReader & part_info,
    MutationChainForRead chain,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context) const
{
    const auto * loaded_part_info = dynamic_cast<const LoadedMergeTreeDataPartInfoForReader *>(&part_info);
    if (!loaded_part_info)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Applying mutations on-fly is supported only for loaded data parts");

    auto & filtered_commands = chain.commands;
    if (filtered_commands.empty())
        return {};

    ProfileEvents::increment(ProfileEvents::ReadTasksWithAppliedMutationsOnFly);
    ProfileEvents::increment(ProfileEvents::MutationsAppliedOnFlyInAllReadTasks, filtered_commands.size());

    MutationsInterpreter::Settings settings(true);
    settings.return_all_columns = true;
    settings.recalculate_dependencies_of_updated_columns = false;
    settings.apply_on_fly_for_read = true;

    const auto & part = loaded_part_info->getDataPart();
    auto alter_conversions = std::make_shared<AlterConversions>();

    MutationsInterpreter interpreter(
        const_cast<MergeTreeData &>(part->storage),
        part,
        alter_conversions,
        metadata_snapshot,
        std::move(filtered_commands),
        std::move(chain.read_columns),
        context,
        settings);

    return interpreter.getMutationActions();
}

MutationCommands AlterConversions::filterMutationCommands(
    Names & read_columns,
    NameSet & read_columns_set,
    const StorageMetadataPtr & metadata_snapshot) const
{
    const auto & columns_desc = metadata_snapshot->getColumns();

    /// The read set is keyed on storage column names, but identifiers collected from command
    /// expressions are as written, so `t.a` has to become `t`. Names the table does not know
    /// (virtual columns, `_row_exists`) pass through.
    auto add_to_read_set = [&](const String & column_name)
    {
        auto name_in_storage = column_name;
        if (auto column = columns_desc.tryGetColumnOrSubcolumn(GetColumnsOptions::All, column_name))
            name_in_storage = column->getNameInStorage();

        if (read_columns_set.emplace(name_in_storage).second)
            read_columns.push_back(name_in_storage);
    };

    MutationCommands filtered_commands;

    /// We need to read all columns that are used in mutation.
    /// Therefore we need to add all previous mutations that affects such columns.
    /// Because of that we iterate over commands backwards.
    for (const auto & command : mutation_commands | std::views::reverse)
    {
        IdentifierNameSet source_columns;
        if (command.type == MutationCommand::Type::DELETE)
        {
            command.ast()->predicate->collectIdentifierNames(source_columns);
            filtered_commands.push_back(command);
        }
        else if (command.type == MutationCommand::Type::UPDATE)
        {
            bool has_lightweight_delete = false;
            std::unordered_map<String, ASTPtr> new_updated_columns;

            auto alter = command.ast();
            if (alter && alter->update_assignments)
            {
                for (const auto & child : alter->update_assignments->children)
                {
                    const auto & assignment = child->as<ASTAssignment &>();
                    auto expr = assignment.expression();
                    if (isLightweightDeleteCommand(assignment.column_name, expr))
                    {
                        has_lightweight_delete = true;
                    }
                    else if (read_columns_set.contains(assignment.column_name))
                    {
                        expr->collectIdentifierNames(source_columns);
                        new_updated_columns.emplace(assignment.column_name, expr->clone());
                    }
                }
            }

            if (has_lightweight_delete)
            {
                auto new_command = createLightweightDeleteCommand(command);
                new_command.ast()->predicate->collectIdentifierNames(source_columns);
                filtered_commands.push_back(std::move(new_command));
            }

            if (!new_updated_columns.empty())
            {
                auto new_command = createCommandWithUpdatedColumns(command, new_updated_columns);
                new_command.ast()->predicate->collectIdentifierNames(source_columns);
                filtered_commands.push_back(std::move(new_command));
            }
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected mutation of type {} in AlterConversions. Only UPDATE and DELETE mutations are supported",
                magic_enum::enum_name(command.type));
        }

        for (const auto & column : source_columns)
            add_to_read_set(column);
    }

    std::reverse(filtered_commands.begin(), filtered_commands.end());
    return filtered_commands;
}

void MutationCounters::assertNotNegative() const
{
    if (num_data < 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "On-fly data mutations counter is negative ({})", num_data);

    if (num_alter < 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "On-fly alter mutations counter is negative ({})", num_alter);

    if (num_metadata < 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "On-fly metadata mutations counter is negative ({})", num_metadata);
}

std::vector<NestedSizesSource> getNestedSizesSources(
    const NameSet & nested_names,
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns,
    const AlterConversions * alter_conversions,
    bool share_nested_offsets,
    std::optional<UInt64> mutation_version)
{
    std::vector<NestedSizesSource> sources;
    if (alter_conversions && mutation_version)
    {
        for (const auto & column : part_columns)
        {
            String name = alter_conversions->columnHasNewName(column.name) ? alter_conversions->getColumnNewName(column.name) : column.name;
            if (isArray(column.type) && nested_names.contains(Nested::extractTableName(name))
                && !alter_conversions->isArrayLostBefore(column.name, *mutation_version))
                sources.push_back({std::move(name), column.name});
        }
        return sources;
    }

    for (const auto & column : columns)
    {
        if (!isArray(column.type) || !nested_names.contains(Nested::extractTableName(column.name)) || !columns.hasPhysical(column.name))
            continue;

        String name_in_part = column.name;
        if (alter_conversions && alter_conversions->isColumnRenamed(name_in_part))
            name_in_part = alter_conversions->getColumnOldName(name_in_part);

        auto column_in_part = part_columns.tryGetPhysical(name_in_part);
        if (column_in_part && isArray(column_in_part->type)
            && !(alter_conversions && alter_conversions->isColumnDropped(name_in_part, share_nested_offsets)))
            sources.push_back({column.name, std::move(name_in_part)});
    }

    return sources;
}

}
