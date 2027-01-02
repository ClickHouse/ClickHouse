#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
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
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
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

    if (!mutation_commands_.empty() || !patch_parts.empty())
    {
        SipHash hash;
        hash.update(mutation_commands_.size());
        for (const auto & command : mutation_commands_)
        {
            hash.update(command.type);
            hash.update(command.mutation_version.has_value());
            hash.update(command.mutation_version.value_or(0));
            hash.update(command.ast_text.size());
            hash.update(command.ast_text);
        }

        VectorWithMemoryTracking<const PatchPartInfoForReader *> sorted_patches;
        sorted_patches.reserve(patch_parts.size());
        for (const auto & patch : patch_parts)
            sorted_patches.push_back(&patch);
        std::ranges::sort(sorted_patches, {}, [](const auto * patch) -> const String & { return patch->part->getPartName(); });

        hash.update(sorted_patches.size());
        for (const auto * patch : sorted_patches)
        {
            const auto & name = patch->part->getPartName();
            const auto patch_conversions = patch->part->getAlterConversions();
            hash.update(name.size());
            hash.update(name);
            hash.update(patch->mode);
            hash.update(patch->perform_alter_conversions);
            hash.update(patch_conversions ? patch_conversions->getReadOverlayHash() : 0);
        }

        /// 0 means "no overlay".
        read_overlay_hash = hash.get64();
        if (read_overlay_hash == 0)
            read_overlay_hash = 1;
    }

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
        || type == MutationCommand::DROP_COLUMN
        || type == MutationCommand::FREEZE_COLUMN_DEFAULT;
}

namespace
{

/// A drop of `n` drops `n.a` when the offsets of `Nested` are shared: the same rule as in `AlterConversions::isColumnDropped`.
bool isNestedOf(const String & name, const String & nested_name)
{
    auto nested_prefix_end = name.find('.');
    return nested_prefix_end != std::string::npos && std::string_view(name).substr(0, nested_prefix_end) == nested_name;
}

}

bool AlterConversions::isColumnDroppedBy(const String & name, const String & dropped_name, bool share_nested_offsets)
{
    return name == dropped_name || (share_nested_offsets && isNestedOf(name, dropped_name));
}

const AlterConversions::FrozenDefault * AlterConversions::tryGetFrozenDefault(const String & name_in_part, bool share_nested_offsets) const
{
    auto it = frozen_defaults.find(name_in_part);
    if (it == frozen_defaults.end())
        return nullptr;

    const auto & pending = it->second;

    /// Without shared offsets a column with a dotted name is independent, and the drop of `n` does not affect `n.a`.
    if (!share_nested_offsets || !pending.nested_dropped)
        return &pending.frozen;

    return pending.frozen_after_nested_drop ? &*pending.frozen_after_nested_drop : nullptr;
}

AlterConversions::FrozenDefaults AlterConversions::getFrozenDefaults(bool share_nested_offsets) const
{
    FrozenDefaults res;
    for (const auto & [name_in_part, pending] : frozen_defaults)
    {
        if (const auto * frozen = tryGetFrozenDefault(name_in_part, share_nested_offsets))
            res.emplace(name_in_part, *frozen);
    }
    return res;
}

std::optional<SerializationInfoByName::MissingColumnInfo> tryGetFrozenColumnDefault(
    const SerializationInfoByName & serialization_infos,
    const AlterConversions * alter_conversions,
    const String & name_in_part,
    bool share_nested_offsets,
    bool with_pending_freezes)
{
    /// A column that a pending `DROP COLUMN` or `CLEAR COLUMN` drops does not take the default the part records.
    const bool dropped = alter_conversions && alter_conversions->isColumnDropped(name_in_part, share_nested_offsets);

    if (!dropped)
    {
        /// The default recorded in the part was frozen before every pending command.
        if (const auto * recorded = serialization_infos.getMissingColumnInfo(name_in_part); recorded && !recorded->type_name.empty())
            return *recorded;
    }

    /// A default frozen by a pending command was frozen after the last pending drop of the column.
    if (alter_conversions && with_pending_freezes)
    {
        if (const auto * frozen = alter_conversions->tryGetFrozenDefault(name_in_part, share_nested_offsets))
            return SerializationInfoByName::MissingColumnInfo{name_in_part, frozen->type->getName(), frozen->default_expression};
    }

    return {};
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

void AlterConversions::addMutationCommand(const MutationCommand & command, const ContextPtr & context)
{
    using enum MutationCommand::Type;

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

        /// The defaults frozen before the drop belong to the dropped column.
        frozen_defaults.erase(dropped_column_name);

        /// The drop of `n` drops `n.a` as well only when the offsets of `Nested` are shared, which is known when the
        /// default is looked up (see `tryGetFrozenDefault`).
        for (auto & [name_in_part, pending] : frozen_defaults)
        {
            if (isNestedOf(name_in_part, dropped_column_name))
            {
                pending.nested_dropped = true;
                pending.frozen_after_nested_drop.reset();
            }
        }

        dropped_columns.emplace(std::move(dropped_column_name));
    }
    else if (command.type == FREEZE_COLUMN_DEFAULT)
    {
        /// The part knows the column under the name it had before the pending renames.
        String name_in_part = command.column_name;
        if (isColumnRenamed(name_in_part))
            name_in_part = getColumnOldName(name_in_part);

        /// The first frozen default wins: it is the one the rows of the part had before all the commands.
        FrozenDefault frozen{command.data_type, command.default_expression};
        auto [it, inserted] = frozen_defaults.try_emplace(std::move(name_in_part));
        auto & pending = it->second;
        if (inserted)
            pending.frozen = std::move(frozen);
        else if (pending.nested_dropped && !pending.frozen_after_nested_drop)
            pending.frozen_after_nested_drop = std::move(frozen);
    }
    else if (command.type == READ_COLUMN)
    {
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

std::vector<NestedSizesSource> getNestedSizesSourcesInPart(
    const NameSet & nested_names,
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns,
    const AlterConversions * alter_conversions,
    bool share_nested_offsets)
{
    std::vector<NestedSizesSource> sources;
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
