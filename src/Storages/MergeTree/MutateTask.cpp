#include <base/pathToString.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/TreeRewriter.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Compression/CompressionCodecFirstApplicable.h>
#include <Compression/CompressionFactory.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Storages/MergeTree/MutateTask.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnConst.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NestedUtils.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Planner/AnalyzeExpression.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Squashing.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Transforms/TTLCalcTransform.h>
#include <Processors/Transforms/TTLTransform.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/MergeProjectionPartsTask.h>
#include <Storages/MergeTree/MergeTreeColumnRecompression.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/StatisticsSerialization.h>
#include <Storages/MergeTree/StorageFromMergeTreeDataPart.h>
#include <Storages/MergeTree/TextIndexUtils.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyDenseIndexOps.h>
#include <Storages/MutationCommands.h>
#include <Storages/Statistics/Statistics.h>
#include <boost/algorithm/string/replace.hpp>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/Jemalloc.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ProfileEventsScope.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>

#include <span>


namespace ProfileEvents
{
    extern const Event MutationTotalParts;
    extern const Event MutationUntouchedParts;
    extern const Event MutationCreatedEmptyParts;
    extern const Event MutationTotalMilliseconds;
    extern const Event MutationExecuteMilliseconds;
    extern const Event MutationAllPartColumns;
    extern const Event MutationSomePartColumns;
    extern const Event MutateTaskProjectionsCalculationMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric PartMutation;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 max_rows_in_set;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsUInt64 max_expanded_ast_elements;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsAlterColumnSecondaryIndexMode alter_column_secondary_index_mode;
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsBool always_use_copy_instead_of_hardlinks;
    extern const MergeTreeSettingsMilliseconds background_task_preferred_step_execution_time_ms;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsBool exclude_deleted_rows_for_part_size_in_merge;
    extern const MergeTreeSettingsLightweightMutationProjectionMode lightweight_mutation_projection_mode;
    extern const MergeTreeSettingsUInt64 packed_skip_index_max_bytes;
    extern const MergeTreeSettingsBool materialize_ttl_recalculate_only;
    extern const MergeTreeSettingsBool persist_ttl_merge_times;
    extern const MergeTreeSettingsBool compute_exact_num_defaults_for_sparse_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsBool ttl_only_drop_parts;
    extern const MergeTreeSettingsBool enable_index_granularity_compression;
    extern const MergeTreeSettingsBool columns_and_secondary_indices_sizes_lazy_calculation;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
    extern const MergeTreeSettingsMergeTreeStringSerializationVersion string_serialization_version;
    extern const MergeTreeSettingsMergeTreeNullableSerializationVersion nullable_serialization_version;
    extern const MergeTreeSettingsBool propagate_types_serialization_versions_to_nested_types;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version;
    extern const MergeTreeSettingsBool enable_row_mask_update_coalescing;
    extern const MergeTreeSettingsUInt64 max_row_mask_update_coalescing_keys;
    extern const MergeTreeSettingsUInt64 max_row_mask_update_coalescing_key_bytes;
    extern const MergeTreeSettingsUInt64 max_row_mask_update_coalescing_commands;
    extern const MergeTreeSettingsUInt64 max_row_mask_update_coalescing_ast_bytes;
}

namespace FailPoints
{
    extern const char mt_mutate_task_pause_in_prepare[];
    extern const char mt_mutate_task_pause_after_ttl_mode_selection[];
    extern const char mutate_task_random_sleep_in_prepare[];
    extern const char merge_task_projection_stage_pause[];
    extern const char mt_mutate_task_can_skip_conversion_to_nullable_force_null_column_desc[];
    extern const char merge_mutate_task_pause_after_part_handoff[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int SUPPORT_IS_DISABLED;
}

enum class ExecuteTTLType : uint8_t
{
    NONE = 0,
    NORMAL = 1,
    RECALCULATE= 2,
};

namespace MutationHelpers
{

/// A sequence of row-mask updates with one key per `IN` predicate has the same
/// final mask as an update over all matching keys. Equal prefixes use one `IN`
/// predicate; mixed prefixes require an `IN` predicate over prefix/key tuples.
/// This is only used while processing a part; the persisted mutation commands
/// and their versions are left intact.
struct SingletonRowMaskUpdate
{
    String prefix_column;
    Field prefix_value;
    String key_column;
    String key_value;
    bool key_from_uint128_array_join = false;
    size_t predicate_ast_size = 0;
};

static bool containsAliasedExpression(const ASTPtr & ast)
{
    if (!ast->tryGetAlias().empty())
        return true;

    for (const auto & child : ast->children)
    {
        if (containsAliasedExpression(child))
            return true;
    }

    return false;
}

/// The targeted singleton `IN` source is `SELECT toUInt128(arrayJoin(['id']))`.
/// Accept only that exact one-column, one-expression `SELECT` shape. In
/// particular, a `FROM`, `WHERE`, `LIMIT`, `UNION`, or different cast is not folded.
static const ASTLiteral * getSingletonUInt128ArrayJoin(const ASTPtr & rhs)
{
    const auto * subquery = rhs->as<ASTSubquery>();
    if (!subquery || subquery->children.size() != 1)
        return nullptr;

    const auto * union_query = subquery->children[0]->as<ASTSelectWithUnionQuery>();
    if (!union_query || union_query->children.size() != 1 || !union_query->list_of_selects)
        return nullptr;

    const auto * selects = union_query->list_of_selects->as<ASTExpressionList>();
    if (!selects || selects->children.size() != 1)
        return nullptr;

    const auto * select = selects->children[0]->as<ASTSelectQuery>();
    if (!select || select->children.size() != 1 || !select->select()
        || select->recursive_with || select->distinct || select->group_by_all
        || select->group_by_with_totals || select->group_by_with_rollup
        || select->group_by_with_cube || select->group_by_with_constant_keys
        || select->group_by_with_grouping_sets || select->order_by_all
        || select->limit_with_ties || select->limit_by_all || select->limit_after_all)
        return nullptr;

    const auto * projections = select->select()->as<ASTExpressionList>();
    if (!projections || projections->children.size() != 1)
        return nullptr;

    const auto * conversion = projections->children[0]->as<ASTFunction>();
    if (!conversion || conversion->name != "toUInt128" || !conversion->arguments
        || conversion->arguments->children.size() != 1)
        return nullptr;

    const auto * array_join = conversion->arguments->children[0]->as<ASTFunction>();
    if (!array_join || array_join->name != "arrayJoin" || !array_join->arguments
        || array_join->arguments->children.size() != 1)
        return nullptr;

    const auto * values = array_join->arguments->children[0]->as<ASTLiteral>();
    if (!values || values->value.getType() != Field::Types::Array)
        return nullptr;

    const auto & array = values->value.safeGet<Array>();
    if (array.size() != 1 || array[0].getType() != Field::Types::String)
        return nullptr;

    UInt128 parsed;
    if (!tryParse(parsed, array[0].safeGet<String>()))
        return nullptr;

    return values;
}

static std::optional<SingletonRowMaskUpdate> getSingletonRowMaskUpdate(
    const MutationCommand & command, UInt64 max_combined_key_bytes)
{
    if (command.type != MutationCommand::UPDATE)
        return std::nullopt;

    auto alter = command.ast();
    if (!alter || alter->partition || !alter->predicate || !alter->update_assignments
        || alter->update_assignments->children.size() != 1)
        return std::nullopt;

    const auto * assignment = alter->update_assignments->children[0]->as<ASTAssignment>();
    const auto * assigned_value = assignment ? assignment->expression()->as<ASTLiteral>() : nullptr;
    if (!assignment || assignment->column_name != RowExistsColumn::name
        || !assigned_value || assigned_value->value != Field(UInt64(0))
        || !assigned_value->tryGetAlias().empty())
        return std::nullopt;

    const auto * predicate = alter->predicate->as<ASTFunction>();
    if (!predicate || predicate->name != "and" || !predicate->arguments || predicate->arguments->children.size() != 2)
        return std::nullopt;

    const auto * prefix = predicate->arguments->children[0]->as<ASTFunction>();
    const auto * membership = predicate->arguments->children[1]->as<ASTFunction>();
    if (!prefix || prefix->name != "equals" || !prefix->arguments || prefix->arguments->children.size() != 2
        || !membership || membership->name != "in" || !membership->arguments || membership->arguments->children.size() != 2)
        return std::nullopt;

    const auto * prefix_column = prefix->arguments->children[0]->as<ASTIdentifier>();
    const auto * prefix_value = prefix->arguments->children[1]->as<ASTLiteral>();
    const auto * key_column = membership->arguments->children[0]->as<ASTIdentifier>();
    const auto * key_value = membership->arguments->children[1]->as<ASTLiteral>();
    const auto * subquery_value = key_value ? nullptr : getSingletonUInt128ArrayJoin(membership->arguments->children[1]);
    if (!prefix_column || !prefix_column->isShort() || prefix_column->isParam()
        || !prefix_value || prefix_value->value.getType() != Field::Types::UInt64
        || !key_column || !key_column->isShort() || key_column->isParam()
        || (!key_value && !subquery_value)
        || (key_value && key_value->value.getType() != Field::Types::String)
        || prefix_column->name() == key_column->name()
        || prefix_column->name() == RowExistsColumn::name || key_column->name() == RowExistsColumn::name)
        return std::nullopt;

    if (containsAliasedExpression(alter->predicate))
        return std::nullopt;

    const auto & key = key_value ? key_value->value.safeGet<String>() : subquery_value->value.safeGet<Array>()[0].safeGet<String>();
    if (key.size() > max_combined_key_bytes)
        return std::nullopt;

    return SingletonRowMaskUpdate{
        prefix_column->name(), prefix_value->value, key_column->name(), key, subquery_value != nullptr, alter->predicate->size()};
}

static bool hasStableRowMaskKeyTypes(
    const SingletonRowMaskUpdate & first, const StorageMetadataPtr & metadata_snapshot, const ColumnsDescription & source_columns)
{
    if (first.prefix_value.getType() != Field::Types::UInt64)
        return false;

    const auto prefix = metadata_snapshot->getColumns().tryGetPhysical(first.prefix_column);
    const auto key = metadata_snapshot->getColumns().tryGetPhysical(first.key_column);
    const auto source_prefix = source_columns.tryGetPhysical(first.prefix_column);
    const auto source_key = source_columns.tryGetPhysical(first.key_column);
    if (!prefix || !key || !source_prefix || !source_key
        || !prefix->type->equals(*source_prefix->type) || !key->type->equals(*source_key->type))
        return false;

    const auto type = prefix->type->getTypeId();
    const bool valid_prefix = (type == TypeIndex::UInt32 && first.prefix_value.safeGet<UInt64>() <= std::numeric_limits<UInt32>::max())
        || type == TypeIndex::UInt64;
    const auto key_type = key->type->getTypeId();
    return valid_prefix && (first.key_from_uint128_array_join ? key_type == TypeIndex::UInt128 : key_type == TypeIndex::String);
}

static MutationCommands coalesceSingletonRowMaskUpdates(
    const MutationCommands & commands, const ContextPtr & context, const StorageMetadataPtr & metadata_snapshot,
    const ColumnsDescription & source_columns, UInt64 max_keys_per_command, UInt64 max_combined_key_bytes)
{
    if (commands.size() < 2 || max_keys_per_command < 2 || !max_combined_key_bytes)
        return commands;

    /// A larger `IN` set must not start throwing or silently truncate where each
    /// original singleton set would fit the effective background settings.
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::max_bytes_in_set])
        return commands;

    auto max_rows_in_set = settings[Setting::max_rows_in_set];
    if (max_rows_in_set && max_rows_in_set < max_keys_per_command)
        max_keys_per_command = max_rows_in_set;
    if (max_keys_per_command < 2)
        return commands;

    /// The analyzer counts expanded QueryTree nodes, including source
    /// expressions retained by folded constants. The raw mutation AST size is
    /// not an upper bound for that limit, so keep the original commands when
    /// the user has configured a finite expanded-tree limit.
    if (settings[Setting::max_expanded_ast_elements] && settings.isChanged("max_expanded_ast_elements"))
        return commands;

    MutationCommands result;
    result.reserve(commands.size());

    for (size_t i = 0; i < commands.size();)
    {
        const auto first = getSingletonRowMaskUpdate(commands[i], max_combined_key_bytes);
        if (!first || !hasStableRowMaskKeyTypes(*first, metadata_snapshot, source_columns)
            || (commands[i].max_parser_depth && commands[i].max_parser_depth < DBMS_DEFAULT_MAX_PARSER_DEPTH)
            || (commands[i].max_parser_backtracks && commands[i].max_parser_backtracks < DBMS_DEFAULT_MAX_PARSER_BACKTRACKS))
        {
            result.push_back(commands[i]);
            ++i;
            continue;
        }

        Tuple keys{first->key_value};
        UInt64 combined_key_bytes = first->key_value.size();
        size_t original_predicate_ast_size = first->predicate_ast_size;
        std::vector<Field> prefixes{first->prefix_value};
        const bool can_mix_prefixes = first->key_from_uint128_array_join;
        bool mixed_prefixes = false;
        size_t end = i + 1;
        while (end < commands.size() && keys.size() < max_keys_per_command)
        {
            const auto next = getSingletonRowMaskUpdate(commands[end], max_combined_key_bytes);
            if (!next || next->key_value.size() > max_combined_key_bytes - combined_key_bytes
                || commands[end].mutation_version != commands[i].mutation_version
                || commands[end].max_parser_depth != commands[i].max_parser_depth
                || commands[end].max_parser_backtracks != commands[i].max_parser_backtracks
                || next->prefix_column != first->prefix_column
                || (next->prefix_value != first->prefix_value
                    && (!can_mix_prefixes || !hasStableRowMaskKeyTypes(*next, metadata_snapshot, source_columns)))
                || next->key_column != first->key_column
                || next->key_from_uint128_array_join != first->key_from_uint128_array_join)
                break;

            keys.emplace_back(next->key_value);
            combined_key_bytes += next->key_value.size();
            original_predicate_ast_size += next->predicate_ast_size;
            prefixes.emplace_back(next->prefix_value);
            mixed_prefixes |= next->prefix_value != first->prefix_value;
            ++end;
        }

        if (keys.size() == 1)
        {
            result.push_back(commands[i]);
        }
        else
        {
            /// The combined command keeps the identifier of the first command, so the rows affected by all
            /// the coalesced commands are counted for the first one, and zero for the others.
            auto combined = commands[i];
            auto alter = combined.mutateAst();
            auto * predicate = alter->predicate->as<ASTFunction>();
            auto * membership = predicate->arguments->children[1]->as<ASTFunction>();
            if (mixed_prefixes)
            {
                auto pairs = makeASTFunction("tuple");
                for (size_t j = 0; j < keys.size(); ++j)
                {
                    pairs->arguments->children.push_back(makeASTFunction(
                        "tuple",
                        make_intrusive<ASTLiteral>(prefixes[j]),
                        makeASTFunction("toUInt128", make_intrusive<ASTLiteral>(keys[j]))));
                }

                static_cast<IAST &>(*alter).replace(alter->predicate, makeASTFunction(
                    "in",
                    makeASTFunction(
                        "tuple",
                        make_intrusive<ASTIdentifier>(first->prefix_column),
                        make_intrusive<ASTIdentifier>(first->key_column)),
                    pairs));
            }
            else if (first->key_from_uint128_array_join)
            {
                auto * subquery = membership->arguments->children[1]->as<ASTSubquery>();
                auto * union_query = subquery->children[0]->as<ASTSelectWithUnionQuery>();
                auto * selects = union_query->list_of_selects->as<ASTExpressionList>();
                auto * select = selects->children[0]->as<ASTSelectQuery>();
                auto * projections = select->select()->as<ASTExpressionList>();
                auto * conversion = projections->children[0]->as<ASTFunction>();
                auto * array_join = conversion->arguments->children[0]->as<ASTFunction>();
                Array values;
                values.reserve(keys.size());
                for (const auto & key : keys)
                    values.emplace_back(key);
                array_join->arguments->children[0] = make_intrusive<ASTLiteral>(std::move(values));
            }
            else
            {
                membership->arguments->children[1] = make_intrusive<ASTLiteral>(std::move(keys));
            }
            alter.commit();
            const auto combined_ast = combined.ast();
            const auto combined_ast_size = combined_ast->size();
            if (combined_ast->predicate->size() > original_predicate_ast_size
                || (settings[Setting::max_ast_elements] && combined_ast_size > settings[Setting::max_ast_elements])
                || (settings[Setting::max_expanded_ast_elements]
                    && combined_ast_size > settings[Setting::max_expanded_ast_elements]))
            {
                /// Keep the original commands if their combined predicate grows
                /// the affected-row query or exceeds effective background limits.
                for (size_t j = i; j < end; ++j)
                    result.push_back(commands[j]);
            }
            else
            {
                result.push_back(std::move(combined));
            }
        }
        i = end;
    }

    return result;
}

/// Placeholder substream that `getColumnsForNewDataPart` records for a column that will be written
/// later by the mutation and is therefore not yet present in the part. It is not a real stream and
/// must never be resolved against the source part's checksums (a part may happen to contain a real
/// column whose name collides with this sentinel).
static const String NOT_YET_WRITTEN_COLUMN_SUBSTREAM_PLACEHOLDER = "dummy";

/// The names are names of columns of the table, so they are looked up in the part with the identity that the
/// table gives them (see `IMergeTreeDataPart::tryGetColumnForTable`): a column `a.x` that the part does not
/// hold is not the path `x` of a `JSON` column `a`.
static bool haveMutationsOfDynamicColumns(
    const MergeTreeData::DataPartPtr & data_part, const MutationCommands & commands, const ColumnsDescription & table_columns)
{
    for (const auto & command : commands)
    {
        if (!command.column_name.empty())
        {
            auto column = data_part->tryGetColumnForTable(command.column_name, table_columns);
            if (column && column->type->hasDynamicSubcolumns())
                return true;
        }

        auto alter = command.ast();
        if (!alter || !alter->update_assignments)
            continue;
        for (const auto & child : alter->update_assignments->children)
        {
            const auto & column_name = child->as<ASTAssignment &>().column_name;
            auto column = data_part->tryGetColumnForTable(column_name, table_columns);
            if (column && column->type->hasDynamicSubcolumns())
                return true;
        }
    }

    return false;
}

/// Whether a column's explicit codec descriptor resolves the table's default codec, i.e. references
/// `Default` -- either directly (`CODEC(Default)`), inside a pipeline (`CODEC(Delta, Default)`), or
/// as an alternative of a combinator (`CODEC(FirstApplicable(T64, Default))`, including inside its
/// `Multiple` alternatives). `CompressionCodecFactory::get` substitutes `Default` with the codec
/// passed as `current_default` (`CompressionCodecFirstApplicable` resolves its nested `Default`
/// the same way), so such a codec's effective compression changes with the table's
/// `default_compression_codec` setting. The wide-part fast path resolves it against the part's
/// *stored* default codec, so it cannot honor a change of that setting -- those columns must go
/// through the whole-part rewrite.
static bool codecElementsDependOnDefault(const ASTs & elements)
{
    return std::ranges::any_of(elements, [](const ASTPtr & element)
    {
        /// Compare case-insensitively like `CompressionCodecFactory::get` does: the original AST
        /// (e.g. `CODEC(Delta, default)` of a heterogeneous `Tuple`) can reach here as is.
        const auto [name, arguments] = CompressionCodecFactory::getCodecNameAndArguments(element);
        if (equalsCaseInsensitive(name, DEFAULT_CODEC_NAME))
            return true;
        if (arguments && (equalsCaseInsensitive(name, FIRST_APPLICABLE_CODEC_NAME) || equalsCaseInsensitive(name, "Multiple")))
            return codecElementsDependOnDefault(arguments->children);
        return false;
    });
}

static bool codecDependsOnDefault(const ASTPtr & codec_ast)
{
    const auto * func = codec_ast->as<ASTFunction>();
    if (!func || !func->arguments)
        return false;

    return codecElementsDependOnDefault(func->arguments->children);
}

/// Wide parts written before `columns_substreams.txt` was introduced (in 25.8) can contain a column
/// with a dynamic structure (`Dynamic`, `JSON`, ...) whose data-dependent substreams (`variant_discr`,
/// the variant element streams, ...) are not recorded anywhere we can enumerate without a
/// deserialization state. State-less `serialization->enumerateStreams` stops after `dynamic_structure`
/// for such a column (see `getStreamCounts`), so a partial mutation cannot account for all of its
/// streams and could leave one neither rewritten nor hardlinked into the new part. To stay safe we
/// rewrite the whole part in that case (the resulting part gets a `columns_substreams.txt`, so later
/// mutations can take the partial path again). The file is also discarded when found corrupted, which
/// lands here too.
///
/// The guard is `hasDynamicStructure`, not the broader `hasDynamicSubcolumns`: only a data-dependent
/// dynamic structure (`Dynamic`, `JSON`) makes state-less enumeration incomplete. A plain `Map` (and a
/// plain `Variant`) reports `hasDynamicSubcolumns` too, but its serialization enumerates all physical
/// streams without a column/state, so forcing a full rewrite for it would be needless (it would turn a
/// cheap single-column mutation of an old part into a rewrite of all the `Map` data).
static bool hasDynamicColumnsWithoutRecordedSubstreams(const MergeTreeData::DataPartPtr & data_part)
{
    if (!isWidePart(data_part))
        return false;

    const auto & columns_substreams = data_part->getColumnsSubstreams();
    for (const auto & column : data_part->getColumns())
    {
        if (column.type->hasDynamicStructure() && !columns_substreams.tryGetColumnSubstreams(column.name))
            return true;
    }

    return false;
}

/// True when the mutation re-reads and rewrites every column of the part through the interpreter
/// pipeline (`MutateAllPartColumnsTask`) instead of hardlinking the columns it does not touch
/// (`MutateSomePartColumnsTask`). The pipeline reads through the storage snapshot, so a full rewrite
/// produces every column at its current type in storage, while a hardlink preserves whatever type
/// the source part has. `getColumnsForNewDataPart` and the task selection must agree on this, so the
/// predicate lives in one place.
static bool rewritesAllPartColumns(
    const MergeTreeData::DataPartPtr & source_part,
    const MutationCommands & commands_for_part,
    const ColumnsDescription & table_columns,
    const MutationsInterpreter * interpreter,
    MergeTreeDataPartStorageType future_storage_type,
    bool recompress_rewrites_whole_part)
{
    return haveMutationsOfDynamicColumns(source_part, commands_for_part, table_columns)
        || hasDynamicColumnsWithoutRecordedSubstreams(source_part)
        || !isWidePart(source_part)
        || !isPerFilePartStorage(source_part->getDataPartStorage())
        /// Per-file hardlink reuse needs source and result to share the storage format; a differing
        /// format (e.g. the packing threshold changed) needs a full rewrite.
        || source_part->getDataPartStorage().getType() != future_storage_type
        /// `splitAndModifyMutationCommands` decided that a `RECOMPRESS COLUMN` of this part cannot use
        /// the in-place path and has to go through the regular writer. That decision must not be
        /// re-derived from `isAffectingAllColumns` here: the interpreter reads the columns the *part*
        /// stores, so a part that predates an unrelated `ADD COLUMN` produces a header that is a strict
        /// subset of the table's physical columns and would be routed to `MutateSomePartColumnsTask`,
        /// which keeps `source_part->default_codec` and silently recompresses with the old codec.
        || recompress_rewrites_whole_part
        || (interpreter && interpreter->isAffectingAllColumns());
}

static bool canRecalculateTTLWithoutRewritingData(
    const MergeTreeData::DataPartPtr & source_part,
    const MergeTreeDataPartFormat & future_format,
    const StorageMetadataPtr & metadata_snapshot,
    const MutationCommands & commands,
    const AlterConversions & alter_conversions)
{
    if (!isCompactPart(source_part)
        || !isFullPartStorage(source_part->getDataPartStorage())
        || future_format.part_type != source_part->getType()
        || future_format.storage_type != source_part->getDataPartStorage().getType()
        || commands.empty()
        || !std::ranges::all_of(commands, [](const auto & command)
        {
            return command.type == MutationCommand::MATERIALIZE_TTL;
        })
        || alter_conversions.hasPatches()
        || alter_conversions.hasMutations()
        || !alter_conversions.getRenameMap().empty())
        return false;

    /// The data and its physical column descriptions must remain unchanged, including columns
    /// that are read at a different type or dropped and re-added by a metadata-only alter.
    return std::ranges::all_of(source_part->getColumns(), [&](const auto & column)
    {
        if (alter_conversions.isColumnDropped(column.name))
            return false;

        const auto * storage_column = metadata_snapshot->getColumns().tryGet(column.name);
        if (!storage_column)
            return metadata_snapshot->virtuals.has(column.name);

        return column.type->equals(*storage_column->type);
    });
}

/// Check whether any projection requires a rebuild that the recalculate-TTL-only
/// path cannot perform. When true the caller must fall back to the normal
/// split-and-modify path so the interpreter gets the full column set.
static bool mustRebuildProjection(
    const MergeTreeData::DataPartPtr & source_part,
    const StorageMetadataPtr & metadata_snapshot)
{
    for (const auto & projection : metadata_snapshot->getProjections())
    {
        if (!source_part->hasProjection(projection.name)
            && (projection.with_block_number || projection.with_block_offset))
            return true;

        if (source_part->hasBrokenProjection(projection.name))
            return true;
    }
    return false;
}

static UInt64 getExistingRowsCount(const Block & block)
{
    auto column = block.getByName(RowExistsColumn::name).column;
    const ColumnUInt8 * row_exists_col = typeid_cast<const ColumnUInt8 *>(column.get());

    if (!row_exists_col)
    {
        LOG_WARNING(&Poco::Logger::get("MutationHelpers::getExistingRowsCount"), "_row_exists column type is not UInt8");
        return block.rows();
    }

    UInt64 existing_count = 0;

    for (UInt8 row_exists : row_exists_col->getData())
        if (row_exists)
            existing_count++;

    return existing_count;
}

static NameSet getRemovedStatistics(const StorageMetadataPtr & metadata_snapshot, const MutationCommand & command)
{
    if (command.type != MutationCommand::Type::DROP_STATISTICS)
        return {};

    NameSet removed_stats;

    if (command.clear && command.statistics_columns.empty())
    {
        for (const auto & column_desc : metadata_snapshot->getColumns())
            removed_stats.insert(column_desc.name);
    }
    else
    {
        for (const auto & column_name : command.statistics_columns)
            removed_stats.insert(column_name);
    }

    return removed_stats;
}

/// Which indices this mutation rebuilds the granules of, among those the part already holds. It
/// answers from `commands`, the ones split off for `MutationsInterpreter`, because the interpreter is
/// built downstream of this function; an index it cannot decide counts as carried over, which costs
/// pruning but never records a column at a type a carried-over granule was not built from.
static NameSet collectIndicesRebuiltByMutation(
    const MergeTreeData::DataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const AlterConversionsPtr & alter_conversions,
    const MutationCommands & commands,
    bool suitable_for_ttl_optimization,
    bool materialize_ttl_recalculate_only,
    const ContextPtr & context)
{
    NameSet rebuilt;

    /// A column the part does not store may still be described by a missing-column marker in its
    /// serialization infos, which records the type it was inserted with. `MutationsInterpreter::prepare`
    /// reads the old type from that marker when the column files are absent, by the name the part knows
    /// the column under, so a rename this mutation applies on top is translated back first.
    const auto & serialization_infos = part->getSerializationInfos();
    auto markerName = [&](String name)
    {
        if (alter_conversions && alter_conversions->isColumnRenamed(name))
            name = alter_conversions->getColumnOldName(name);
        return name;
    };

    bool rebuilds_every_index = std::ranges::any_of(
        commands, [](const auto & command) { return command.affectsAllColumns(); });

    /// `MutationsInterpreter::prepare` ignores the setting as soon as the same command set updates
    /// or deletes rows, because then it rewrites the data anyway. Take the same decision here, or a
    /// `MATERIALIZE TTL` next to an `UPDATE` would be read as leaving the granules alone.
    if (std::ranges::any_of(commands, [](const auto & command)
            { return command.type == MutationCommand::Type::UPDATE || command.type == MutationCommand::Type::DELETE; }))
        materialize_ttl_recalculate_only = false;

    /// Columns whose indices `MutationsInterpreter::prepare` rebuilds or drops outright, rather than
    /// carrying their granules over: a column this mutation reads at a type the part does not have
    /// (`MODIFY COLUMN`), and a column it clears (`CLEAR COLUMN`).
    NameSet type_changed_columns;
    NameSet cleared_columns;

    /// Exactly the set `MutationsInterpreter` derives from the same commands. A wider one here would
    /// claim a rebuild it does not perform.
    NameSet updated_columns;
    /// `MutationsInterpreter::prepare` recomputes MATERIALIZED columns from the columns its commands
    /// name, from the columns it clears and, for `MATERIALIZE TTL`, from the column TTL targets, so
    /// that subset seeds the closure below. The inputs of a TTL expression are read, not updated.
    NameSet command_updated_columns;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::Type::READ_COLUMN && command.read_for_patch
            && command.column_name != RowExistsColumn::name)
        {
            updated_columns.insert(command.column_name);
            command_updated_columns.insert(command.column_name);
        }

        if (auto alter = command.ast(); alter && alter->update_assignments)
            for (const auto & child : alter->update_assignments->children)
            {
                const auto & assigned = child->as<ASTAssignment &>().column_name;
                updated_columns.insert(assigned);
                command_updated_columns.insert(assigned);
            }

        if (command.type == MutationCommand::Type::READ_COLUMN)
        {
            DataTypePtr old_type;
            if (auto part_column = part->tryGetColumnForTable(command.column_name, metadata_snapshot->getColumns()))
                old_type = part_column->type;
            else if (const auto * missing = serialization_infos.getMissingColumnInfo(markerName(command.column_name));
                     missing && !missing->type_name.empty())
                old_type = getStoredDataType(missing->type_name);

            if (old_type && command.data_type && !old_type->equals(*command.data_type))
                type_changed_columns.insert(command.column_name);
        }

        if (command.type == MutationCommand::Type::DROP_COLUMN && command.clear)
            cleared_columns.insert(command.column_name);

        if (command.type != MutationCommand::Type::MATERIALIZE_TTL
            || materialize_ttl_recalculate_only
            || suitable_for_ttl_optimization)
            continue;

        if (metadata_snapshot->hasRowsTTL()
            || metadata_snapshot->hasAnyRowsWhereTTL()
            || metadata_snapshot->hasAnyGroupByTTL())
        {
            rebuilds_every_index = true;
            continue;
        }

        /// `MutationsInterpreter` marks each column that has a column TTL as a `TTL_TARGET`.
        /// Its dependency calculation subsequently rebuilds skip indices that depend on them.
        for (const auto & [column_name, _] : metadata_snapshot->getColumns().getColumnTTLs())
        {
            updated_columns.insert(column_name);
            command_updated_columns.insert(column_name);
        }
    }

    StorageInMemoryMetadata::HasDependencyCallback has_dependency =
        [&](const String & name, ColumnDependency::Kind kind)
    {
        if (kind == ColumnDependency::PROJECTION)
            return part->hasProjection(name);
        if (kind == ColumnDependency::SKIP_INDEX)
            return part->hasSecondaryIndex(name, metadata_snapshot);
        return true;
    };

    /// A cleared column is recomputed from its default, so `prepare` seeds it into the dependency
    /// analysis alongside the columns its commands update (`columns_for_dependencies` in
    /// `MutationsInterpreter::prepare`). An index over such a column is already caught by
    /// `cleared_columns` below; this seed is what carries the clear through the dependency graph.
    NameSet closure_seed = command_updated_columns;
    for (const auto & column : cleared_columns)
    {
        closure_seed.insert(column);
        updated_columns.insert(column);
    }

    /// `MutationsInterpreter` also rewrites MATERIALIZED columns that depend on a directly updated
    /// or cleared column. Include that closure before asking for ordinary column dependencies: an
    /// index can be rebuilt solely because it reads one of those MATERIALIZED columns, without
    /// reading the updated or cleared column itself.
    if (!closure_seed.empty())
    {
        const auto & columns = metadata_snapshot->getColumns();

        /// The same graph `MutationsInterpreter::prepare` walks, so a `MATERIALIZED` default reading
        /// an `ALIAS` column is normalized here exactly as it is there. Spelling the analysis out
        /// again would resolve the alias against the physical columns alone and throw
        /// `UNKNOWN_IDENTIFIER` on a schema the interpreter accepts.
        MaterializedColumnDependencies dependency_graph(columns, context);

        /// Not restricted to the columns the part stores: the interpreter is built over every
        /// physical column of the metadata, so it recomputes a `MATERIALIZED` column the part only
        /// holds as a missing-column marker, or does not hold at all, and rebuilds the indices over it.
        std::unordered_map<String, NameSet> materialized_dependencies;
        for (const auto & column : columns)
        {
            const auto * materialized = dependency_graph.findNode(column.name);

            /// A column reading an EPHEMERAL one is never recomputed outside `INSERT`, so the
            /// interpreter leaves its stored value alone and no index over it is rebuilt.
            if (!materialized || materialized->reads_ephemeral)
                continue;

            materialized_dependencies.emplace(
                column.name,
                NameSet(materialized->dependencies.begin(), materialized->dependencies.end()));
        }

        NameSet reachable = closure_seed;
        bool found_affected_materialized = true;
        while (found_affected_materialized)
        {
            found_affected_materialized = false;
            for (const auto & [column, dependencies] : materialized_dependencies)
            {
                if (reachable.contains(column)
                    || !std::ranges::any_of(dependencies, [&](const auto & dependency) { return reachable.contains(dependency); }))
                    continue;

                reachable.insert(column);
                updated_columns.insert(column);
                found_affected_materialized = true;
            }
        }
    }

    /// An index is rebuilt when one of its columns is written. Beyond the columns the commands name,
    /// that is the closure over the metadata's dependencies: a column whose TTL expression this
    /// mutation updates is expired by it, and appears nowhere else.
    NameSet changed_columns;
    if (!updated_columns.empty())
    {
        for (const auto & dependency : getAllColumnDependencies(metadata_snapshot, updated_columns, has_dependency))
            if (!dependency.isReadOnly())
                changed_columns.insert(dependency.column_name);
    }

    const auto index_mode = (*part->storage.getSettings())[MergeTreeSetting::alter_column_secondary_index_mode];

    for (const auto & index : metadata_snapshot->getSecondaryIndices())
    {
        if (!part->hasSecondaryIndex(index.name, metadata_snapshot))
            continue;

        if (rebuilds_every_index)
        {
            rebuilt.insert(index.name);
            continue;
        }

        const auto & index_columns = index.expression->getRequiredColumns();

        /// Neither an index over a cleared column nor one over a column whose type changes carries
        /// its granules over; only the two modes that refuse the `ALTER` outright leave the latter
        /// alone, and then no part is written at all.
        if (std::ranges::any_of(index_columns, [&](const auto & column) { return cleared_columns.contains(column); })
            || (std::ranges::any_of(index_columns, [&](const auto & column) { return type_changed_columns.contains(column); })
                && (index_mode == AlterColumnSecondaryIndexMode::REBUILD
                    || index_mode == AlterColumnSecondaryIndexMode::DROP
                    || index.isImplicitlyCreated())))
        {
            rebuilt.insert(index.name);
            continue;
        }

        if (std::ranges::any_of(index_columns, [&](const auto & column)
                { return updated_columns.contains(column) || changed_columns.contains(column); }))
            rebuilt.insert(index.name);
    }

    return rebuilt;
}

/// `CLEAR COLUMN` of `_block_number` / `_block_offset` (see `isClearOfBlockColumns`) removes both columns from the
/// part, so that the reader returns `min_block` and `_part_offset` instead, as for a part that never stored them.
/// The skip indices and projections built from the stored values are removed too: the next merge builds them again.
static bool hasClearOfBlockColumns(const MutationCommands & commands, const StorageInMemoryMetadata & metadata)
{
    return std::ranges::any_of(commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(metadata); });
}

static bool isBlockColumn(const String & column_name)
{
    return column_name == BlockNumberColumn::name || column_name == BlockOffsetColumn::name;
}

static bool storesBlockColumns(const IMergeTreeDataPart & part)
{
    return part.getColumns().contains(BlockNumberColumn::name) || part.getColumns().contains(BlockOffsetColumn::name);
}

static bool usesBlockColumns(const IndexDescription & index)
{
    return std::ranges::any_of(index.expression->getRequiredColumns(), isBlockColumn);
}

static bool usesBlockColumns(const ProjectionDescription & projection)
{
    return projection.with_block_number || projection.with_block_offset || std::ranges::any_of(projection.required_columns, isBlockColumn);
}

/// The `minmax_*.idx` files of the block columns in the part. They keep the ranges of the stored values.
static NameSet getMinMaxFilesOfBlockColumns(const IMergeTreeDataPart & part)
{
    NameSet files;
    for (const auto & column_name : {BlockNumberColumn::name, BlockOffsetColumn::name})
    {
        String file_name = "minmax_" + MergeTreePartMinMaxIndex::getFileColumnName(column_name, part.checksums) + ".idx";
        if (part.checksums.files.contains(file_name))
            files.insert(std::move(file_name));
    }
    return files;
}

/** Split mutation commands into two parts:
*   First part should be executed by mutations interpreter.
*   Other is just simple drop/renames, so they can be executed without interpreter.
*/
static void splitAndModifyMutationCommands(
    MergeTreeData::DataPartPtr part,
    StorageMetadataPtr metadata_snapshot,
    AlterConversionsPtr alter_conversions,
    const MutationCommands & commands,
    MutationCommands & for_interpreter,
    MutationCommands & for_file_renames,
    NameSet & for_recompression,
    bool & recompress_rewrites_whole_part,
    bool suitable_for_ttl_optimization,
    bool materialize_ttl_recalculate_only,
    MergeTreeDataPartStorageType future_storage_type,
    size_t & num_for_file_renames_from_commands,
    LoggerPtr log,
    const ContextPtr & context)
{
    auto part_columns = part->getColumnsDescription();
    const auto & table_columns = metadata_snapshot->getColumns();
    const bool clears_block_columns = hasClearOfBlockColumns(commands, *metadata_snapshot);
    auto nameInPart = [&](String name)
    {
        if (alter_conversions->isColumnRenamed(name))
            name = alter_conversions->getColumnOldName(name);
        return name;
    };

    /// The wide-part fast path resolves a column's codec against the part's stored default codec
    /// (`source_part->default_codec`), which is not updated when the table's `default_compression_codec`
    /// setting changes -- so it cannot honor such a change and would silently do nothing. This affects
    /// a column that inherits the table default (no explicit `CODEC`) as well as one whose explicit
    /// codec references `Default` (`CODEC(Default)`, `CODEC(Delta, Default)`), because `Default`
    /// resolves through the same stored part default. Route those columns through the whole-part
    /// rewrite, which re-serializes every column with the *current* effective codec
    /// (`getCompressionCodecForPart`) and rewrites `default_compression_codec.txt`.
    recompress_rewrites_whole_part = false;

    /// Names (both old and new) of the columns that reach this part through a rename: a pending
    /// metadata-only RENAME COLUMN that this part has not materialized yet (it still stores the
    /// streams under the old name), or a RENAME COLUMN in this very mutation. The in-place fast
    /// path cannot recompress such a column -- it resolves the streams against the source part,
    /// where they exist only under the old name, so it would either fail or silently skip the
    /// column -- so those columns are routed to the whole-part rewrite below, which re-serializes
    /// every column with its current codec and materializes the rename through the interpreter.
    NameSet renamed_column_names;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::Type::RENAME_COLUMN && part_columns.has(command.column_name))
        {
            renamed_column_names.insert(command.column_name);
            renamed_column_names.insert(command.rename_to);
        }
    }
    for (const auto & [rename_to, rename_from] : alter_conversions->getRenameMap())
    {
        if (part_columns.has(rename_from))
        {
            renamed_column_names.insert(rename_from);
            renamed_column_names.insert(rename_to);
        }
    }

    for (const auto & command : commands)
    {
        if (command.type != MutationCommand::Type::RECOMPRESS_COLUMN)
            continue;

        if (renamed_column_names.contains(command.column_name))
        {
            recompress_rewrites_whole_part = true;
            break;
        }

        if (part_columns.has(command.column_name))
        {
            const auto * column_desc = table_columns.tryGet(command.column_name);
            if (!column_desc || !column_desc->codec || codecDependsOnDefault(column_desc->codec))
            {
                recompress_rewrites_whole_part = true;
                break;
            }

            /// A pending `MODIFY COLUMN` that changes the type (queued after this mutation) is already in
            /// the table metadata, but not in the part. The fast path keeps the stored bytes of the source
            /// type and would resolve the current codec against them (e.g. `T64` against `Float64`, which
            /// the codec rejects), so the mutation would fail on every retry and, being a grouping barrier,
            /// block the conversion that makes the codec applicable. Re-serialize the part instead: the
            /// whole-part rewrite reads the column converted to its current type.
            if (!part_columns.get(command.column_name).type->equals(*column_desc->type))
            {
                recompress_rewrites_whole_part = true;
                break;
            }

            /// A lossy codec (e.g. `SZ3`) does not decompress to the original bytes, which violates
            /// the fast path's premise that recompression keeps the decompressed content byte-identical
            /// (carried-over uncompressed checksums and marks), and the raw-block path cannot perform
            /// the writer-side vector-dimension setup such codecs need. Re-serialize through the
            /// regular writer instead. Such a column cannot have dependent projections or skip indices
            /// (`MergeTreeData::checkLossyRecompressionIsPossible` rejects that combination, both when
            /// the `ALTER` is accepted and again in `MutateTask::prepare` right before this runs), so
            /// the whole-part rewrite hardlinking them unchanged is safe here.
            if (codecResolvesToLossyCompression(column_desc->codec, column_desc->type))
            {
                recompress_rewrites_whole_part = true;
                break;
            }
        }
    }

    /// `a.b.x` can be a subcolumn of `a.b` even when a column `a` exists, so resolve by type, not by prefix.
    auto getColumnNameInStorage = [&](const String & name) -> std::optional<String>
    {
        if (auto column = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name))
            return column->getNameInStorage();
        return std::nullopt;
    };

    NameSet columns_read_for_patch;
    for (const auto & command : commands)
        if (command.type == MutationCommand::READ_COLUMN && command.read_for_patch)
            columns_read_for_patch.insert(command.column_name);

    if (haveMutationsOfDynamicColumns(part, commands, table_columns) || hasDynamicColumnsWithoutRecordedSubstreams(part)
        || !isWidePart(part) || !isPerFilePartStorage(part->getDataPartStorage())
        || part->getDataPartStorage().getType() != future_storage_type
        || recompress_rewrites_whole_part)
    {
        NameSet mutated_columns;
        NameSet dropped_columns;
        NameSet extra_columns_for_rebuild;
        auto addColumnIfMissingInPart = [&](const String & column)
        {
            auto column_in_storage = getColumnNameInStorage(column);
            if (column_in_storage && !part_columns.has(*column_in_storage))
                extra_columns_for_rebuild.emplace(*column_in_storage);
        };
        const bool has_recompress_command = std::ranges::any_of(
            commands, [](const auto & command) { return command.type == MutationCommand::Type::RECOMPRESS_COLUMN; });

        if (clears_block_columns)
        {
            for (const auto & column_name : {BlockNumberColumn::name, BlockOffsetColumn::name})
            {
                if (part_columns.has(column_name))
                {
                    mutated_columns.insert(column_name);
                    dropped_columns.insert(column_name);
                }
            }
        }

        for (const auto & command : commands)
        {
            /// Handled below, for both kinds of mutation.
            if (command.isClearOfBlockColumns(*metadata_snapshot))
                continue;

            if (command.type == MutationCommand::Type::MATERIALIZE_COLUMN)
            {
                auto marker_name = nameInPart(command.column_name);
                if (part->getSerializationInfos().isMissingColumn(marker_name))
                {
                    auto materialize_frozen = command;
                    materialize_frozen.type = MutationCommand::Type::READ_COLUMN;
                    materialize_frozen.data_type = table_columns.getPhysical(command.column_name).type;
                    for_interpreter.push_back(std::move(materialize_frozen));
                    mutated_columns.emplace(command.column_name);
                }
                /// For ordinary column with default or materialized expression, MATERIALIZE COLUMN should not override past values
                /// So we only mutate column if `command.column_name` is a default/materialized column or if neither the part nor a patch part stores it
                else
                {
                    auto column_ordinary = table_columns.getOrdinary().tryGetByName(command.column_name);
                    if (!column_ordinary
                        || ((!part->tryGetColumnForTable(command.column_name, table_columns) || !part->hasColumnFiles(*column_ordinary))
                            && !columns_read_for_patch.contains(command.column_name)))
                    {
                        for_interpreter.push_back(command);
                        mutated_columns.emplace(command.column_name);
                    }
                }

                /// Materialize column in case of complex data types like tuple can remove some nested columns
                /// Here we add it "for renames" because these set of commands also removes redundant files
                if (part_columns.has(nameInPart(command.column_name)))
                    for_file_renames.push_back(command);
            }
            else if (command.type == MutationCommand::READ_COLUMN)
            {
                const auto name_in_part = nameInPart(command.column_name);
                bool has_column = part_columns.has(name_in_part) || part_columns.hasNested(name_in_part)
                    || part->getSerializationInfos().isMissingColumn(name_in_part);
                if (has_column || command.read_for_patch)
                {
                    for_interpreter.push_back(command);
                    mutated_columns.insert(command.column_name);
                }
            }
            else if (command.type == MutationCommand::Type::MATERIALIZE_INDEX
                || command.type == MutationCommand::Type::MATERIALIZE_STATISTICS
                || command.type == MutationCommand::Type::MATERIALIZE_PROJECTION
                || command.type == MutationCommand::Type::MATERIALIZE_TTL
                || command.type == MutationCommand::Type::REWRITE_PARTS
                || command.type == MutationCommand::Type::DELETE
                || command.type == MutationCommand::Type::UPDATE
                || command.type == MutationCommand::Type::APPLY_DELETED_MASK
                || command.type == MutationCommand::Type::APPLY_PATCHES)
            {
                for_interpreter.push_back(command);
                if (auto alter = command.ast(); alter && alter->update_assignments)
                {
                    for (const auto & child : alter->update_assignments->children)
                        mutated_columns.emplace(child->as<ASTAssignment &>().column_name);
                }

                if (command.type == MutationCommand::Type::MATERIALIZE_INDEX)
                {
                    const auto & all_indices = metadata_snapshot->getSecondaryIndices();
                    for (const auto & index : all_indices)
                    {
                        if (index.name == command.index_name)
                        {
                            for (const auto & column : index.expression->getRequiredColumns())
                                addColumnIfMissingInPart(column);
                            break;
                        }
                    }
                }

                if (command.type == MutationCommand::Type::MATERIALIZE_PROJECTION)
                {
                    const auto & all_projections = metadata_snapshot->getProjections();
                    for (const auto & projection : all_projections)
                    {
                        if (projection.name == command.projection_name)
                        {
                            for (const auto & column : projection.required_columns)
                            {
                                if (projection.with_parent_part_offset && column == "_part_offset")
                                    continue;

                                if (projection.with_block_number && column == BlockNumberColumn::name)
                                    continue;

                                if (projection.with_block_offset && column == BlockOffsetColumn::name)
                                    continue;

                                addColumnIfMissingInPart(column);
                            }
                            break;
                        }
                    }
                }
            }
            else if (command.type == MutationCommand::Type::DROP_INDEX
                     || command.type == MutationCommand::Type::DROP_PROJECTION
                     || command.type == MutationCommand::Type::DROP_STATISTICS)
            {
                for_file_renames.push_back(command);
            }
            else if (command.type == MutationCommand::Type::RECOMPRESS_COLUMN)
            {
                /// Compact (and packed / dynamic) parts store all columns together, so a single
                /// column cannot be recompressed without deserializing. The column is left out of
                /// `mutated_columns`, so it is picked up by the READ_COLUMN back-fill below and
                /// re-serialized (with its current codec) as part of the whole-part rewrite.
            }
            else if (bool share_nested = (*part->storage.getSettings())[MergeTreeSetting::share_nested_offsets],
                          has_column = part_columns.has(command.column_name),
                          has_nested_column = share_nested && part_columns.hasNested(command.column_name);
                     has_column || has_nested_column)
            {
                if (command.type == MutationCommand::Type::DROP_COLUMN || command.type == MutationCommand::Type::RENAME_COLUMN)
                {
                    if (has_nested_column)
                    {
                        const auto & nested = part_columns.getNested(command.column_name);
                        chassert(!nested.empty());
                        for (const auto & nested_column : nested)
                            mutated_columns.emplace(nested_column.name);
                    }
                    else
                        mutated_columns.emplace(command.column_name);

                    if (command.type == MutationCommand::Type::DROP_COLUMN)
                    {
                        /// We need to keep the clear command so we also clear dependent indices
                        if (command.clear)
                        {
                            for_interpreter.push_back(command);
                            for_file_renames.push_back(command); /// For packed parts
                        }
                        else
                            dropped_columns.emplace(command.column_name);
                    }
                }
            }
            else if (command.type == MutationCommand::Type::DROP_COLUMN)
            {
                /// Marker-only DROP/CLEAR must still update metadata and dependencies.
                String marker_name = nameInPart(command.column_name);
                if (part->getSerializationInfos().isMissingColumn(marker_name))
                {
                    if (command.clear)
                    {
                        for_interpreter.push_back(command);
                        mutated_columns.emplace(command.column_name);
                    }
                    for_file_renames.push_back(command);
                }
            }
        }

        num_for_file_renames_from_commands = for_file_renames.size();

        /// We don't add renames from commands, instead we take them from rename_map.
        /// It's important because required renames depend not only on part's data version (i.e. mutation version)
        /// but also on part's metadata version. Why we have such logic only for renames? Because all other types of alter
        /// can be deduced based on difference between part's schema and table schema.
        for (const auto & [rename_to, rename_from] : alter_conversions->getRenameMap())
        {
            if (part_columns.has(rename_from))
            {
                /// Actual rename
                for_interpreter.push_back(
                {
                    .type = MutationCommand::Type::READ_COLUMN,
                    .column_name = rename_to,
                });

                /// Not needed for compact parts (not executed), added here only to produce correct
                /// set of columns for new part and their serializations
                for_file_renames.push_back(
                {
                     .type = MutationCommand::Type::RENAME_COLUMN,
                     .column_name = rename_from,
                     .rename_to = rename_to
                });

                part_columns.rename(rename_from, rename_to);
            }
            else if (part->getSerializationInfos().isMissingColumn(rename_from))
            {
                /// Keep marker metadata aligned with the rename.
                for_file_renames.push_back(
                {
                     .type = MutationCommand::Type::RENAME_COLUMN,
                     .column_name = rename_from,
                     .rename_to = rename_to
                });
            }
        }

        /// Packed parts rebuild the primary index, the partition min-max index and stored indices/projections,
        /// and must read absent dependencies.
        for (const auto & column : metadata_snapshot->getColumnsRequiredForPrimaryKey())
            addColumnIfMissingInPart(column);
        for (const auto & column : metadata_snapshot->getColumnsRequiredForPartitionKey())
            addColumnIfMissingInPart(column);

        NameSet indices_being_dropped;
        for (const auto & command : commands)
            if (command.type == MutationCommand::Type::DROP_INDEX)
                indices_being_dropped.insert(command.column_name);

        for (const auto & index : metadata_snapshot->getSecondaryIndices())
        {
            if (indices_being_dropped.contains(index.name))
                continue;
            if (!part->hasSecondaryIndex(index.name, metadata_snapshot))
                continue;

            for (const auto & column : index.expression->getRequiredColumns())
                addColumnIfMissingInPart(column);
        }

        NameSet projections_being_dropped;
        for (const auto & command : commands)
            if (command.type == MutationCommand::Type::DROP_PROJECTION)
                projections_being_dropped.insert(command.column_name);

        for (const auto & projection : metadata_snapshot->getProjections())
        {
            if (projections_being_dropped.contains(projection.name))
                continue;
            if (!part->hasProjection(projection.name) && !part->hasUnloadedProjection(projection.name))
                continue;
            if (part->hasBrokenProjection(projection.name))
                continue;

            for (const auto & column : projection.required_columns)
            {
                if (projection.with_parent_part_offset && column == "_part_offset")
                    continue;
                if (projection.with_block_number && column == BlockNumberColumn::name)
                    continue;
                if (projection.with_block_offset && column == BlockOffsetColumn::name)
                    continue;

                addColumnIfMissingInPart(column);
            }
        }

        /// If it's compact part, then we don't need to actually remove files
        /// from disk we just don't read dropped columns
        for (const auto & column : part_columns)
        {
            if (!mutated_columns.contains(column.name))
            {
                if (!metadata_snapshot->columns.has(column.name) && !metadata_snapshot->virtuals.has(column.name))
                {
                    /// We cannot add the column because there's no such column in table.
                    /// It's okay if the column was dropped. It may also absent in dropped_columns
                    /// if the corresponding MUTATE_PART entry was not created yet or was created separately from current MUTATE_PART.
                    /// But we don't know for sure what happened.
                    auto part_metadata_version = part->getMetadataVersion();
                    auto table_metadata_version = metadata_snapshot->getMetadataVersion();

                    /// `ATTACH`/`REPLACE PARTITION FROM` and `MOVE PARTITION TO TABLE` stamp the destination's
                    /// version on a part that keeps the source's columns and require matching structures, so
                    /// an equal version with the column absent means it is in no schema at all.
                    if (part_metadata_version <= table_metadata_version)
                    {
                        LOG_WARNING(log, "Ignoring column {} from part {} with metadata version {} because there is no such column "
                                         "in table {} with metadata version {}. Assuming the column was dropped", column.name, part->name,
                                    part_metadata_version, part->storage.getStorageID().getNameForLogs(), table_metadata_version);
                        continue;
                    }

                    /// StorageMergeTree does not have metadata version
                    if (part->storage.supportsReplication())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} with metadata version {} contains column {} that is absent "
                                        "in table {} with metadata version {}",
                                        part->name, part_metadata_version, column.name,
                                        part->storage.getStorageID().getNameForLogs(), table_metadata_version);

                    /// The part is ahead of a table that has no metadata version to reason with, so there is
                    /// nothing else to go on: the column is on disk, the table does not have it, and reads and
                    /// merges already ignore it. Reading it would add a `READ_COLUMN` command below, whose
                    /// identifier the mutation then resolves against the table and fails with
                    /// `UNKNOWN_IDENTIFIER` - for every mutation of that part, so the mutation queue stays
                    /// wedged until the part is merged or dropped. Skip the column and let the rewrite drop it.
                    LOG_WARNING(log, "Ignoring column {} from part {} because there is no such column in table {}. "
                                     "Assuming the column was dropped", column.name, part->name,
                                part->storage.getStorageID().getNameForLogs());
                    continue;
                }

                /// The interpreter reads through the current table metadata, so a column whose type is
                /// changed by a pending `MODIFY COLUMN` is converted to its current type here. Normally that
                /// `MODIFY COLUMN` is grouped into the same task and describes the conversion itself, but
                /// `RECOMPRESS COLUMN` is a grouping barrier and runs alone. Describe the type actually
                /// written, so that the interpreter rebuilds the indices and projections that depend on the
                /// converted column; otherwise they are hardlinked with the bounds of the old type, and the
                /// later `MODIFY COLUMN` sees the new type in the part and skips rebuilding them too.
                DataTypePtr read_type = column.type;
                if (has_recompress_command)
                {
                    if (const auto * table_column = table_columns.tryGet(column.name);
                        table_column && table_column->default_desc.kind != ColumnDefaultKind::Alias
                        && table_column->default_desc.kind != ColumnDefaultKind::Ephemeral)
                        read_type = table_column->type;
                }

                for_interpreter.emplace_back(
                    MutationCommand{.type = MutationCommand::Type::READ_COLUMN, .column_name = column.name, .data_type = read_type});
            }
            else if (dropped_columns.contains(column.name))
            {
                /// Not needed for compact parts (not executed), added here only to produce correct
                /// set of columns for new part and their serializations
                for_file_renames.push_back(
                {
                     .type = MutationCommand::Type::DROP_COLUMN,
                     .column_name = column.name,
                });
            }
        }

        for (const auto & column_name : extra_columns_for_rebuild)
        {
            if (mutated_columns.contains(column_name))
                continue;

            auto data_type = metadata_snapshot->getColumns().getColumn(
                GetColumnsOptions::AllPhysical,
                column_name).type;

            for_interpreter.push_back(
                MutationCommand
                {
                    .type = MutationCommand::Type::READ_COLUMN,
                    .column_name = column_name,
                    .data_type = std::move(data_type),
                }
            );
        }
    }
    else
    {
        NameSet mutated_columns;
        NameSet extra_columns_for_indices;
        /// Renamed earlier in the batch: new name -> (name stored in the part, index of its RENAME_COLUMN in `for_file_renames`).
        UnorderedMapWithMemoryTracking<String, std::pair<String, size_t>> renamed_in_batch;
        /// Missing-column markers renamed earlier in the batch: new name -> marker name in the part.
        UnorderedMapWithMemoryTracking<String, String> renamed_markers_in_batch;


        for (const auto & command : commands)
        {
            /// Handled below, for both kinds of mutation.
            if (command.isClearOfBlockColumns(*metadata_snapshot))
                continue;

            if (command.type == MutationCommand::Type::MATERIALIZE_COLUMN)
            {
                auto marker_name = nameInPart(command.column_name);
                if (part->getSerializationInfos().isMissingColumn(marker_name))
                {
                    auto materialize_frozen = command;
                    materialize_frozen.type = MutationCommand::Type::READ_COLUMN;
                    materialize_frozen.data_type = table_columns.getPhysical(command.column_name).type;
                    for_interpreter.push_back(std::move(materialize_frozen));
                }
                /// For ordinary column with default or materialized expression, MATERIALIZE COLUMN should not override past values
                /// So we only mutate column if `command.column_name` is a default/materialized column or if neither the part nor a patch part stores it
                else
                {
                    auto column_ordinary = table_columns.getOrdinary().tryGetByName(command.column_name);
                    if (!column_ordinary
                        || ((!part->tryGetColumnForTable(command.column_name, table_columns) || !part->hasColumnFiles(*column_ordinary))
                            && !columns_read_for_patch.contains(command.column_name)))
                    {
                        for_interpreter.push_back(command);
                        mutated_columns.emplace(command.column_name);
                    }
                }

                /// Materialize column in case of complex data types like tuple can remove some nested columns
                /// Here we add it "for renames" because these set of commands also removes redundant files
                if (part_columns.has(nameInPart(command.column_name)))
                    for_file_renames.push_back(command);
            }
            else if (command.type == MutationCommand::Type::MATERIALIZE_INDEX
                || command.type == MutationCommand::Type::MATERIALIZE_STATISTICS
                || command.type == MutationCommand::Type::MATERIALIZE_PROJECTION
                || command.type == MutationCommand::Type::MATERIALIZE_TTL
                || command.type == MutationCommand::Type::REWRITE_PARTS
                || command.type == MutationCommand::Type::DELETE
                || command.type == MutationCommand::Type::APPLY_DELETED_MASK
                || command.type == MutationCommand::Type::APPLY_PATCHES)
            {
                for_interpreter.push_back(command);

                /// The new part must describe every column the index's granules were built from, or
                /// `isPartTypeCompatible` has no type to compare against and refuses the index.
                if (command.type == MutationCommand::Type::MATERIALIZE_INDEX)
                {
                    for (const auto & index : metadata_snapshot->getSecondaryIndices())
                    {
                        if (index.name != command.index_name)
                            continue;
                        if (part->hasSecondaryIndex(index.name, metadata_snapshot))
                            break;

                        for (const auto & column : index.expression->getRequiredColumns())
                        {
                            auto column_in_storage = getColumnNameInStorage(column);
                            if (column_in_storage && !part_columns.has(*column_in_storage))
                                extra_columns_for_indices.emplace(*column_in_storage);
                        }
                        break;
                    }
                }
            }
            else if (command.type == MutationCommand::Type::UPDATE)
            {
                for_interpreter.push_back(command);

                if (auto alter = command.ast(); alter && alter->update_assignments)
                {
                    for (const auto & child : alter->update_assignments->children)
                        mutated_columns.emplace(child->as<ASTAssignment &>().column_name);
                }

                /// Update column can change the set of substreams for column if it
                /// changes serialization (for example from Sparse to not Sparse).
                /// We add it "for renames" because these set of commands also removes redundant files
                for_file_renames.push_back(command);
            }
            else if (command.type == MutationCommand::Type::DROP_INDEX
                     || command.type == MutationCommand::Type::DROP_PROJECTION
                     || command.type == MutationCommand::Type::DROP_STATISTICS)
            {
                for_file_renames.push_back(command);
            }
            else if (command.type == MutationCommand::Type::READ_COLUMN)
            {
                const auto name_in_part = nameInPart(command.column_name);
                if (part_columns.has(name_in_part)
                    || part->getSerializationInfos().isMissingColumn(name_in_part)
                    || command.read_for_patch)
                {
                    for_interpreter.push_back(command);
                    for_file_renames.push_back(command);
                }
            }
            else if (command.type == MutationCommand::Type::RECOMPRESS_COLUMN)
            {
                /// Recompress the column's data streams in place (no deserialization). Only columns
                /// physically present in this part are recompressed. Dynamic-subcolumn types, columns
                /// that inherit the table default codec, and columns whose codec references `Default`
                /// are already routed to the whole-part rewrite branch above (haveMutationsOfDynamicColumns
                /// / recompress_rewrites_whole_part), so here the column's codec never depends on the
                /// source part's stored default codec.
                if (part_columns.has(command.column_name))
                    for_recompression.insert(command.column_name);
            }
            /// If we don't have this column in source part, we don't need to materialize it.
            else if (part_columns.has(command.column_name))
            {
                if (command.type == MutationCommand::Type::RENAME_COLUMN)
                {
                    String stored_name = command.column_name;
                    if (auto it = renamed_in_batch.find(command.column_name); it != renamed_in_batch.end())
                    {
                        stored_name = it->second.first;
                        renamed_in_batch.erase(it);
                    }
                    renamed_in_batch[command.rename_to] = {std::move(stored_name), for_file_renames.size()};
                    part_columns.rename(command.column_name, command.rename_to);
                }

                /// CLEAR COLUMN must also go to the interpreter, because we might have projections/indexes/materialized
                /// columns that depend on this column and should be rebuilt.
                if (command.type == MutationCommand::Type::DROP_COLUMN && command.clear)
                {
                    for_interpreter.push_back(command);

                    /// Clear the stored column instead of renaming it.
                    if (auto it = renamed_in_batch.find(command.column_name); it != renamed_in_batch.end())
                    {
                        for_file_renames[it->second.second] = {.type = MutationCommand::Type::DROP_COLUMN, .column_name = it->second.first, .clear = true};
                        renamed_in_batch.erase(it);
                        continue;
                    }
                }

                for_file_renames.push_back(command);
            }
            /// Transitive renames are refused, so the source of a RENAME is the name the part stores.
            else if (command.type == MutationCommand::Type::RENAME_COLUMN)
            {
                if (part->getSerializationInfos().isMissingColumn(command.column_name))
                    renamed_markers_in_batch[command.rename_to] = command.column_name;
            }
            else if (command.type == MutationCommand::Type::DROP_COLUMN)
            {
                /// Marker-only DROP/CLEAR has the same logical effect as physical data.
                auto renamed_marker = renamed_markers_in_batch.find(command.column_name);
                String marker_name = renamed_marker != renamed_markers_in_batch.end() ? renamed_marker->second : nameInPart(command.column_name);
                if (part->getSerializationInfos().isMissingColumn(marker_name))
                {
                    if (command.clear)
                        for_interpreter.push_back(command);
                    for_file_renames.push_back(command);
                }
            }
        }

        /// The column list belongs to the part, so a column recorded in it must carry a type that
        /// matches the granules of every index on the part that reads it. An index whose granules
        /// this mutation carries over unchanged keeps them under the type they were built from, so
        /// a column such an index reads must stay absent.
        if (!extra_columns_for_indices.empty())
        {
            NameSet indices_being_dropped;
            for (const auto & command : commands)
                if (command.type == MutationCommand::Type::DROP_INDEX)
                    indices_being_dropped.insert(command.column_name);

            auto rebuilt_indices = collectIndicesRebuiltByMutation(
                part,
                metadata_snapshot,
                alter_conversions,
                for_interpreter,
                suitable_for_ttl_optimization,
                materialize_ttl_recalculate_only,
                context);

            for (const auto & index : metadata_snapshot->getSecondaryIndices())
            {
                if (indices_being_dropped.contains(index.name) || rebuilt_indices.contains(index.name))
                    continue;
                if (!part->hasSecondaryIndex(index.name, metadata_snapshot))
                    continue;

                for (const auto & column : index.expression->getRequiredColumns())
                {
                    auto column_in_storage = getColumnNameInStorage(column);
                    if (column_in_storage)
                        extra_columns_for_indices.erase(*column_in_storage);
                }
            }
        }

        for (const auto & column_name : extra_columns_for_indices)
        {
            if (mutated_columns.contains(column_name))
                continue;

            auto data_type = metadata_snapshot->getColumns().getColumn(GetColumnsOptions::AllPhysical, column_name).type;

            for_interpreter.push_back(
                MutationCommand
                {
                    .type = MutationCommand::Type::READ_COLUMN,
                    .column_name = column_name,
                    .data_type = std::move(data_type),
                });
        }

        num_for_file_renames_from_commands = for_file_renames.size();

        /// We don't add renames from commands, instead we take them from rename_map.
        /// It's important because required renames depend not only on part's data version (i.e. mutation version)
        /// but also on part's metadata version. Why we have such logic only for renames? Because all other types of alter
        /// can be deduced based on difference between part's schema and table schema.

        for (const auto & [rename_to, rename_from] : alter_conversions->getRenameMap())
        {
            for_file_renames.push_back({.type = MutationCommand::Type::RENAME_COLUMN, .column_name = rename_from, .rename_to = rename_to});
        }
    }

    if (clears_block_columns)
    {
        /// A rewrite of the whole part does not read the columns (see `dropped_columns` above).
        if (isWidePart(part) && isPerFilePartStorage(part->getDataPartStorage()))
        {
            for (const auto & column_name : {BlockNumberColumn::name, BlockOffsetColumn::name})
                if (part_columns.has(column_name))
                    for_file_renames.push_back({.type = MutationCommand::Type::DROP_COLUMN, .column_name = column_name});
        }

        for (const auto & index : metadata_snapshot->getSecondaryIndices())
            if (usesBlockColumns(index))
                for_file_renames.push_back({.type = MutationCommand::Type::DROP_INDEX, .column_name = index.name});

        for (const auto & projection : metadata_snapshot->getProjections())
            if (usesBlockColumns(projection))
                for_file_renames.push_back({.type = MutationCommand::Type::DROP_PROJECTION, .column_name = projection.name});

        /// So that the interpreter does not write the stored values of the columns into a rewritten part.
        if (!for_interpreter.empty())
        {
            auto it = std::ranges::find_if(commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(*metadata_snapshot); });
            for_interpreter.push_back(*it);
        }
    }

    /// Any mutation that processes data through the interpreter also materializes `_block_number` and `_block_offset` columns when they are enabled.
    /// Not when it clears them, so that the new part stores neither of them.
    if (!for_interpreter.empty() && !clears_block_columns)
    {
        const auto data_settings = part->storage.getSettings();

        if ((*data_settings)[MergeTreeSetting::enable_block_number_column] && !part_columns.has(BlockNumberColumn::name))
            for_interpreter.emplace_back(MutationCommand{.type = MutationCommand::Type::READ_COLUMN, .column_name = BlockNumberColumn::name, .data_type = BlockNumberColumn::type});

        if ((*data_settings)[MergeTreeSetting::enable_block_offset_column] && !part_columns.has(BlockOffsetColumn::name))
            for_interpreter.emplace_back(MutationCommand{.type = MutationCommand::Type::READ_COLUMN, .column_name = BlockOffsetColumn::name, .data_type = BlockOffsetColumn::type});
    }
}

static void addRenamedColumnToColumnsSubstreams(
    ColumnsSubstreams & new_columns_substreams,
    const ColumnsSubstreams & old_columns_substreams,
    const String & new_name,
    const String & old_name,
    size_t old_position)
{
    new_columns_substreams.addColumn(new_name);
    const auto & old_substreams = old_columns_substreams.getColumnSubstreams(old_position);
    for (const auto & substream : old_substreams)
        new_columns_substreams.addSubstreamToLastColumn(ISerialization::getFileNameForRenamedColumnStream(old_name, new_name, substream));
}

/// A mutation computes a column as `_CAST(..., '<type name>')`, which loses a custom serialization
/// that is not part of the type name (the `Quantized` codec's), so the same type in storage is kept.
static DataTypePtr getTypeForNewDataPart(const DataTypePtr & header_type, const DataTypePtr & storage_type)
{
    if (header_type == storage_type || (header_type->equals(*storage_type) && header_type->getName() == storage_type->getName()))
        return storage_type;
    return header_type;
}

/// Get the columns list of the resulting part in the same order as storage_columns.
static std::tuple<NamesAndTypesList, SerializationInfoByName, ColumnsSubstreams>
getColumnsForNewDataPart(
    MergeTreeData::DataPartPtr source_part,
    const Block & updated_header,
    NamesAndTypesList storage_columns,
    const NamesAndTypesList & persistent_virtuals,
    const SerializationInfoByName & serialization_infos,
    const MutationCommands & commands_for_interpreter,
    const MutationCommands & commands_for_removes,
    size_t num_removes_from_commands,
    bool rewrites_all_columns,
    bool changes_storage_type)
{
    MutationCommands all_commands;
    all_commands.insert(all_commands.end(), commands_for_interpreter.begin(), commands_for_interpreter.end());
    all_commands.insert(all_commands.end(), commands_for_removes.begin(), commands_for_removes.end());
    const size_t rename_map_begin = commands_for_interpreter.size() + num_removes_from_commands;

    NameSet removed_columns;
    NameToNameMap renamed_columns_to_from;
    NameToNameMap renamed_columns_from_to;
    UnorderedSetWithMemoryTracking<String> renamed_from_absent_columns;
    ColumnsDescription part_columns(source_part->getColumns());
    NamesAndTypesList system_columns;

    bool affects_all_columns = changes_storage_type;

    NameSet storage_columns_set;
    for (const auto & [name, _] : storage_columns)
        storage_columns_set.insert(name);

    for (size_t command_index = 0; command_index < all_commands.size(); ++command_index)
    {
        const auto & command = all_commands[command_index];
        affects_all_columns |= command.affectsAllColumns();

        /// If we don't have this column in source part, than we don't need to materialize it
        if (!part_columns.has(command.column_name))
        {
            /// For RENAME commands, handle chained renames:
            /// e.g., if column A was already renamed to B, and now B is renamed to C,
            /// we should track that C originates from A (the actual column in the source part).
            if (command.type == MutationCommand::RENAME_COLUMN)
            {
                auto it = renamed_columns_to_from.find(command.column_name);
                /// A rename-map entry names a column of the source part, so it never continues an earlier rename.
                if (it != renamed_columns_to_from.end() && command_index < rename_map_begin)
                {
                    auto original_name = it->second;
                    renamed_columns_to_from.erase(it);
                    renamed_columns_from_to.erase(original_name);
                    renamed_columns_to_from.emplace(command.rename_to, original_name);
                    renamed_columns_from_to.emplace(original_name, command.rename_to);
                }
                else if (serialization_infos.isMissingColumn(command.column_name))
                {
                    /// Marker metadata follows physical renames.
                    renamed_columns_to_from.emplace(command.rename_to, command.column_name);
                    renamed_columns_from_to.emplace(command.column_name, command.rename_to);
                }
                else
                    renamed_from_absent_columns.insert(command.rename_to);
            }
            continue;
        }

        if (command.type == MutationCommand::DROP_COLUMN)
            removed_columns.insert(command.column_name);

        if (command.type == MutationCommand::RENAME_COLUMN)
        {
            renamed_columns_to_from.emplace(command.rename_to, command.column_name);
            renamed_columns_from_to.emplace(command.column_name, command.rename_to);
        }
    }

    /// Resolve marker-only drops after the complete rename chain is known.
    for (const auto & command : all_commands)
    {
        if (command.type != MutationCommand::DROP_COLUMN || part_columns.has(command.column_name))
            continue;

        auto it = renamed_columns_to_from.find(command.column_name);
        const String & original_name = it != renamed_columns_to_from.end() ? it->second : command.column_name;
        if (serialization_infos.isMissingColumn(original_name))
            removed_columns.insert(command.column_name);
    }

    /// In the new part, a name that a column is renamed to is that column, not the source part's column of that name.
    auto is_rename_target = [&](const String & name)
    {
        return renamed_columns_to_from.contains(name) || renamed_from_absent_columns.contains(name);
    };
    auto is_removed_from_new_part = [&](const String & name) { return removed_columns.contains(name) && !is_rename_target(name); };

    for (const auto & [name, type] : persistent_virtuals)
    {
        if (storage_columns_set.contains(name))
            continue;

        bool need_column = false;
        if (name == RowExistsColumn::name)
            need_column = updated_header.has(name) || (part_columns.has(name) && !affects_all_columns);
        else if (name == BlockNumberColumn::name || name == BlockOffsetColumn::name)
            need_column = part_columns.has(name) || updated_header.has(name);
        else
            need_column = part_columns.has(name);

        if (need_column)
        {
            storage_columns.emplace_back(name, type);
            storage_columns_set.insert(name);
        }
    }

    SerializationInfo::Settings source_part_serialization_settings = SerializationInfo::Settings
    {
        static_cast<double>((*source_part->storage.getSettings())[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        false,
        (*source_part->storage.getSettings())[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        serialization_infos.getSettings().version,
        serialization_infos.getSettings().string_serialization_version,
        serialization_infos.getSettings().nullable_serialization_version,
        serialization_infos.getSettings().map_serialization_version,
        serialization_infos.getSettings().propagate_types_serialization_versions_to_nested_types,
    };
    SerializationInfo::Settings storage_serialization_settings = SerializationInfo::Settings
    {
        static_cast<double>((*source_part->storage.getSettings())[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        false,
        (*source_part->storage.getSettings())[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*source_part->storage.getSettings())[MergeTreeSetting::serialization_info_version],
        (*source_part->storage.getSettings())[MergeTreeSetting::string_serialization_version],
        (*source_part->storage.getSettings())[MergeTreeSetting::nullable_serialization_version],
        (*source_part->storage.getSettings())[MergeTreeSetting::map_serialization_version],
        (*source_part->storage.getSettings())[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };

    SerializationInfo::Settings settings;

    /// If mutations doesn't affect all columns we must use serialization info settings from source part,
    /// because data files of some columns might be copied without actual serialization, so changes in serialization
    /// settings will not be applied for them (for example, new serialization versions for data types).
    if (!affects_all_columns)
        settings = source_part_serialization_settings;
    /// Otherwise use fresh settings from storage.
    else
        settings = storage_serialization_settings;

    if (!serialization_infos.getMissingColumns().empty())
    {
        settings.version = std::max(
            settings.version,
            MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);
    }

    const bool rechoose_kinds = commands_for_interpreter.hasRewritePartsCommand()
        && std::ranges::all_of(commands_for_interpreter, [](const MutationCommand & command)
        {
            /// Column reads alone keep the values of the source part, so its counts still describe them.
            return command.type == MutationCommand::REWRITE_PARTS
                || (command.type == MutationCommand::READ_COLUMN && !command.read_for_patch);
        });
    SerializationInfo::Settings rechoose_settings = settings;
    rechoose_settings.choose_kind = true;

    SerializationInfoByName new_serialization_infos(settings);
    for (const auto & [name, old_info] : serialization_infos)
    {
        auto it = renamed_columns_from_to.find(name);
        bool is_renamed = it != renamed_columns_from_to.end();
        auto new_name = is_renamed ? it->second : name;

        /// Column can be removed only in this data part by CLEAR COLUMN query. A renamed column's data moves
        /// to `new_name`, so a removal under its old or new name removes another column.
        if (!storage_columns_set.contains(new_name) || (!is_renamed && removed_columns.contains(name)))
            continue;

        /// In compact part we read all columns and all of them are in @updated_header.
        /// But in wide part we must keep serialization infos for columns that are not touched by mutation.
        if (!updated_header.has(new_name))
        {
            if (!isWidePart(source_part))
                continue;

            auto source_type = part_columns.getPhysical(name).type;
            auto storage_column = storage_columns.tryGetByName(new_name);

            /// A mutation that hardlinks the columns it does not touch carries their data over
            /// byte for byte, so the serialization the source part has stays valid for them.
            ///
            /// A mutation that rewrites the whole part instead re-reads this column at the current
            /// type in storage, so a `SerializationInfo` built for the stale type the source part
            /// has must not be carried over: the new part records the storage type, and
            /// `IMergeTreeDataPart::setColumns` passes the info to `getSerialization` of that type,
            /// which `assert_cast`s it to its own kind - `DataTypeTuple` to `SerializationInfoTuple`,
            /// for example.
            if (rewrites_all_columns && storage_column && !storage_column->type->equals(*source_type))
            {
                const auto & storage_type = storage_column->type;
                if (settings.isAlwaysDefault() || !settings.canUseSparseSerialization(*storage_type))
                    continue;

                auto rebuilt_info = storage_type->createSerializationInfo(settings);
                if (old_info->structureEquals(*rebuilt_info))
                    rebuilt_info = old_info->createWithType(*source_type, *storage_type, settings);

                new_serialization_infos.emplace(new_name, std::move(rebuilt_info));
                continue;
            }

            new_serialization_infos.emplace(new_name, old_info);
            continue;
        }

        auto old_type = part_columns.getPhysical(name).type;
        auto new_type = updated_header.getByName(new_name).type;

        if (settings.isAlwaysDefault() || !settings.canUseSparseSerialization(*new_type))
            continue;

        auto new_info = new_type->createSerializationInfo(settings);
        if (!old_info->structureEquals(*new_info))
        {
            new_serialization_infos.emplace(new_name, std::move(new_info));
            continue;
        }

        if (rechoose_kinds && old_type->equals(*new_type))
        {
            new_info = new_type->createSerializationInfo(rechoose_settings);
            new_info->add(*old_info);
            new_serialization_infos.emplace(new_name, std::move(new_info));
            continue;
        }

        new_info = old_info->createWithType(*old_type, *new_type, settings);
        new_serialization_infos.emplace(new_name, std::move(new_info));
    }

    /// Preserve markers for columns that remain absent after this mutation.
    {
        SerializationInfoByName::MissingColumns new_missing;
        for (const auto & mc : serialization_infos.getMissingColumns())
        {
            auto it = renamed_columns_from_to.find(mc.name);
            bool is_renamed = it != renamed_columns_from_to.end();
            auto new_name = is_renamed ? it->second : mc.name;

            if (!storage_columns_set.contains(new_name) || removed_columns.contains(new_name)
                || (!is_renamed && is_rename_target(new_name)))
                continue;
            if (updated_header.has(new_name))
                continue;

            auto entry = mc;
            entry.name = new_name;
            new_missing.push_back(std::move(entry));
        }
        if (!new_missing.empty())
        {
            new_serialization_infos.setMissingColumns(std::move(new_missing));
        }
    }

    /// Column mutations preserve source part serialization settings even when they differ from storage defaults,
    /// and in this case mutated columns are explicitly added to serialization infos to prevent storage serialization
    /// inheritance
    bool materialize_updated_column_serialization_infos = !affects_all_columns
        && source_part_serialization_settings != storage_serialization_settings;

    if (materialize_updated_column_serialization_infos)
    {
        for (const auto & column : updated_header.getNamesAndTypesList())
        {
            if (!storage_columns_set.contains(column.name) || is_removed_from_new_part(column.name) || new_serialization_infos.contains(column.name))
                continue;

            new_serialization_infos.emplace(column.name, column.type->createSerializationInfo(settings));
        }
    }

    /// In compact parts we read all columns, because they all stored in a single file
    if (!isWidePart(source_part) || !isPerFilePartStorage(source_part->getDataPartStorage()))
    {
        UnorderedMapWithMemoryTracking<String, DataTypePtr> storage_types;
        for (const auto & column : storage_columns)
            storage_types.emplace(column.name, column.type);

        auto new_columns = updated_header.getNamesAndTypesList();
        for (auto & column : new_columns)
        {
            auto storage_type = storage_types.find(column.name);
            if (storage_type != storage_types.end())
                column = NameAndTypePair{column.name, getTypeForNewDataPart(column.type, storage_type->second)};
        }
        return {new_columns, new_serialization_infos, {}};
    }

    const auto & source_columns = source_part->getColumns();
    std::unordered_map<String, DataTypePtr> source_columns_name_to_type;
    for (const auto & it : source_columns)
        source_columns_name_to_type[it.name] = it.type;

    const ColumnsSubstreams & source_columns_substreams = source_part->getColumnsSubstreams();
    bool fill_columns_substreams = !source_columns_substreams.empty();
    ColumnsSubstreams new_columns_substreams;

    for (auto it = storage_columns.begin(); it != storage_columns.end();)
    {
        if (updated_header.has(it->name))
        {
            /// Column may be present in updated_header (e.g. the interpreter provides
            /// a default value for projection rebuild) yet still be removed from the
            /// part by CLEAR COLUMN. In that case we must drop it from the column list
            /// so that the part does not claim to contain data it no longer has.
            if (is_removed_from_new_part(it->name))
            {
                it = storage_columns.erase(it);
                continue;
            }

            /// `NameAndTypePair` holds the type in storage in a separate field that assigning `type` does not update.
            auto updated_type = getTypeForNewDataPart(updated_header.getByName(it->name).type, it->type);
            if (updated_type != it->type)
                *it = NameAndTypePair{it->name, updated_type};

            if (fill_columns_substreams)
            {
                new_columns_substreams.addColumn(it->name);
                new_columns_substreams.addSubstreamToLastColumn(NOT_YET_WRITTEN_COLUMN_SUBSTREAM_PLACEHOLDER);
            }

            ++it;
        }
        else
        {
            auto source_col = source_columns_name_to_type.find(it->name);
            if (source_col == source_columns_name_to_type.end())
            {
                /// Source part doesn't have column but some other column
                /// was renamed to it's name.
                auto renamed_it = renamed_columns_to_from.find(it->name);
                if (renamed_it != renamed_columns_to_from.end())
                {
                    source_col = source_columns_name_to_type.find(renamed_it->second);
                    if (source_col == source_columns_name_to_type.end())
                        it = storage_columns.erase(it);
                    else
                    {
                        /// Take a type from source part column.
                        /// It may differ from column type in storage.
                        ///
                        /// A full rewrite re-reads this column through the interpreter, which
                        /// applies the rename together with every type change that came after it,
                        /// so the new part must record the type in storage - see the same-named
                        /// case below.
                        if (!rewrites_all_columns)
                            *it = NameAndTypePair{it->name, source_col->second};

                        if (fill_columns_substreams)
                            addRenamedColumnToColumnsSubstreams(new_columns_substreams, source_columns_substreams, it->name, source_col->first, *source_part->getColumnPosition(source_col->first));

                        ++it;
                    }
                }
                else
                    it = storage_columns.erase(it);
            }
            else
            {
                /// Check that this column was renamed to some other name
                bool was_renamed = renamed_columns_from_to.contains(it->name);
                bool was_removed = removed_columns.contains(it->name);

                /// If we want to rename this column to some other name, than it
                /// should it's previous version should be dropped or removed
                if (renamed_columns_to_from.contains(it->name) && !was_renamed && !was_removed)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Incorrect mutation commands, trying to rename column {} to {}, "
                        "but part {} already has column {}",
                        renamed_columns_to_from[it->name], it->name, source_part->name, it->name);

                /// Column was renamed and no other column renamed to it's name
                /// or column is dropped.
                if (!renamed_columns_to_from.contains(it->name) && (was_renamed || was_removed))
                {
                    it = storage_columns.erase(it);
                }
                else
                {

                    if (renamed_columns_to_from.contains(it->name))
                    {
                        /// Another column is renamed into this name; take its type from the
                        /// renamed-from column, not from the same-named source column that is
                        /// being renamed away (DROP xxx + RENAME yyy TO xxx, or the swap
                        /// RENAME xxx TO zzz + RENAME yyy TO xxx).
                        auto renamed_from = renamed_columns_to_from.at(it->name);
                        auto maybe_name_and_type = source_columns.tryGetByName(renamed_from);
                        if (!maybe_name_and_type)
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR,
                                "Got incorrect mutation commands, column {} was renamed from {}, but it doesn't exist in source columns {}",
                                it->name, renamed_from, source_columns.toString());

                        /// A full rewrite produces this column at the type in storage, the same
                        /// way it does for the two cases around this one.
                        if (!rewrites_all_columns)
                            *it = NameAndTypePair{it->name, maybe_name_and_type->type};

                        if (fill_columns_substreams)
                            addRenamedColumnToColumnsSubstreams(new_columns_substreams, source_columns_substreams, it->name, renamed_from, *source_part->getColumnPosition(renamed_from));
                    }
                    else
                    {
                        /// A mutation that hardlinks the columns it does not touch carries this
                        /// column over byte for byte, so the new part keeps the type the source part
                        /// has. It may differ from the column type in storage when an `ALTER MODIFY
                        /// COLUMN` has not been applied to this part yet.
                        ///
                        /// A mutation that rewrites the whole part instead re-reads this column
                        /// through the interpreter pipeline, which produces it at the current type in
                        /// storage, so the new part must record that type. Recording the source
                        /// part's stale type would make the part claim a type its data does not have:
                        /// the writer takes the serialization from the column list and the block from
                        /// the pipeline, so it would hand, say, a `ColumnNullable` to
                        /// `SerializationString` and throw `Bad cast` before writing anything.
                        if (!rewrites_all_columns)
                            *it = NameAndTypePair{it->name, source_col->second};

                        if (fill_columns_substreams)
                        {
                            new_columns_substreams.addColumn(it->name);
                            new_columns_substreams.addSubstreamsToLastColumn(source_columns_substreams.getColumnSubstreams(*source_part->getColumnPosition(it->name)));
                        }
                    }
                    ++it;
                }
            }
        }
    }

    return {storage_columns, new_serialization_infos, new_columns_substreams};
}


static ExecuteTTLType shouldExecuteTTL(const StorageMetadataPtr & metadata_snapshot, const ColumnDependencies & dependencies)
{
    if (!metadata_snapshot->hasAnyTTL())
        return ExecuteTTLType::NONE;

    bool has_ttl_expression = false;

    for (const auto & dependency : dependencies)
    {
        if (dependency.kind == ColumnDependency::TTL_EXPRESSION)
            has_ttl_expression = true;

        if (dependency.kind == ColumnDependency::TTL_TARGET)
            return ExecuteTTLType::NORMAL;
    }
    return has_ttl_expression ? ExecuteTTLType::RECALCULATE : ExecuteTTLType::NONE;
}

/// The source bound of a rule reading a changed column is stale, and `TTLTransform` would act on it without evaluating
/// the rows. `GROUP BY` bounds are kept: unless the rule finished, `TTLAggregationAlgorithm::finalize` stores the inherited bound back.
static void dropTTLInfosOfChangedInputs(
    MergeTreeDataPartTTLInfos & ttl_infos, const StorageInMemoryMetadata & metadata, const NameSet & changed_columns)
{
    const auto & columns = metadata.getColumns();
    auto reads_changed_column = [&](const NamesAndTypesList & required_columns)
    {
        for (const auto & required : required_columns)
        {
            auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, required.name);
            if (changed_columns.contains(column ? column->getNameInStorage() : required.name))
                return true;
        }
        return false;
    };

    if (metadata.hasRowsTTL() && reads_changed_column(metadata.getRowsTTL().expression_columns))
        ttl_infos.table_ttl = {};

    for (const auto & ttl : metadata.getRowsWhereTTLs())
        if (reads_changed_column(ttl.expression_columns) || reads_changed_column(ttl.where_expression_columns))
            ttl_infos.rows_where_ttl.erase(ttl.result_column);

    for (const auto & [name, ttl] : metadata.getColumnTTLs())
        if (reads_changed_column(ttl.expression_columns))
            ttl_infos.columns_ttl.erase(name);
}

static ColumnsStatistics getStatisticsToRecalculate(const StorageMetadataPtr & metadata_snapshot, const NameSet & materialized_stats)
{
    ColumnsStatistics stats_to_recalc;
    const auto & stats_factory = MergeTreeStatisticsFactory::instance();
    const auto & columns = metadata_snapshot->getColumns();

    for (const auto & col_desc : columns)
    {
        /// A mutation already in the queue must drain rather than retry forever.
        if (!col_desc.statistics.empty() && columns.hasPhysical(col_desc.name) && materialized_stats.contains(col_desc.name))
            stats_to_recalc.emplace(col_desc.name, stats_factory.get(col_desc));
    }
    return stats_to_recalc;
}

static std::set<ProjectionDescriptionRawPtr> getProjectionsToRecalculate(
    const MergeTreeDataPartPtr & source_part,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & materialized_projections)
{
    std::set<ProjectionDescriptionRawPtr> projections_to_recalc;
    bool is_per_file_part_storage = isPerFilePartStorage(source_part->getDataPartStorage());

    for (const auto & projection : metadata_snapshot->getProjections())
    {
        bool need_recalculate =
            materialized_projections.contains(projection.name)
            || (!is_per_file_part_storage
                && (source_part->hasProjection(projection.name) || source_part->hasUnloadedProjection(projection.name))
                && !source_part->hasBrokenProjection(projection.name));

        if (need_recalculate)
            projections_to_recalc.insert(&projection);
    }

    return projections_to_recalc;
}

static std::unordered_map<String, size_t> getStreamCounts(
    const MergeTreeDataPartPtr & data_part,
    const MergeTreeDataPartChecksums & source_part_checksums,
    const Names & column_names)
{
    std::unordered_map<String, size_t> stream_counts;
    const auto & columns_substreams = data_part->getColumnsSubstreams();

    for (const auto & column_name : column_names)
    {
        /// When columns_substreams.txt is available, prefer its recorded substreams over
        /// enumerateStreams. The file is the ground truth of what streams exist on disk, and
        /// for columns with a data-dependent dynamic structure (Dynamic, JSON) a state-less
        /// enumerateStreams is incomplete: it stops after `dynamic_structure` and never reports
        /// data-dependent substreams like `variant_discr`.
        const auto * recorded_substreams = columns_substreams.tryGetColumnSubstreams(column_name);

        /// A not-yet-written column in a new part carries only a single placeholder substream
        /// (see getColumnsForNewDataPart). It has no real streams on disk yet, so we fall back
        /// to enumerateStreams to preserve correct shared-stream accounting for regular columns
        /// (e.g. Nested array sizes).
        if (recorded_substreams && !(recorded_substreams->size() == 1 && (*recorded_substreams)[0] == NOT_YET_WRITTEN_COLUMN_SUBSTREAM_PLACEHOLDER))
        {
            for (const auto & substream : *recorded_substreams)
            {
                if (auto stream_name = IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", source_part_checksums))
                    ++stream_counts[*stream_name];
            }
            continue;
        }

        /// Only a column the part physically holds has streams to count. The name of an absent
        /// column must not be looked up in the part's serializations: a column named like a
        /// subcolumn of another column (`a.size0` next to an `Array` column `a`) resolves to that
        /// subcolumn's serialization, and the streams enumerated from it are the other column's.
        /// Counting them here would mark the array's offsets as rewritten by the mutation and
        /// skip hardlinking them, leaving the new part without them.
        if (!data_part->getColumns().contains(column_name))
            continue;

        if (auto serialization = data_part->tryGetSerialization(column_name))
        {
            auto callback = [&](const ISerialization::SubstreamPath & substream_path)
            {
                auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(column_name, substream_path, ".bin", source_part_checksums, data_part->storage.getSettings());
                if (stream_name)
                    ++stream_counts[*stream_name];
            };

            serialization->enumerateStreams(callback);
        }
    }

    return stream_counts;
}

/// Files of the columns that a mutation rewrites: they are not hardlinked from the source part.
static NameSet collectFilesOfRewrittenColumns(
    const MergeTreeDataPartPtr & source_part,
    const MergeTreeDataPartPtr & new_part,
    const Block & updated_header,
    const NameSet & updated_columns_in_patches,
    const String & mrk_extension)
{
    NameSet files;
    if (!isWidePart(source_part))
        return files;

    auto new_stream_counts = getStreamCounts(new_part, source_part->checksums, new_part->getColumns().getNames());
    auto source_updated_stream_counts = getStreamCounts(source_part, source_part->checksums, updated_header.getNames());
    auto new_updated_stream_counts = getStreamCounts(new_part, source_part->checksums, updated_header.getNames());

    /// Columns updated in patches should be rewritten by mutation.
    for (const auto & stream_name : updated_columns_in_patches)
    {
        files.insert(stream_name + ".bin");
        files.insert(stream_name + mrk_extension);
    }

    /// Skip all modified files in new part.
    for (const auto & [stream_name, _] : new_updated_stream_counts)
    {
        files.insert(stream_name + ".bin");
        files.insert(stream_name + mrk_extension);
    }

    /// Skip files that we read from source part and do not write in new part.
    /// E.g. ALTER MODIFY from LowCardinality(String) to String.
    for (const auto & [stream_name, _] : source_updated_stream_counts)
    {
        /// If we read shared stream and do not write it
        /// (e.g. while ALTER MODIFY COLUMN from array of Nested type to String),
        /// we need to hardlink its files, because they will be lost otherwise.
        bool need_hardlink = new_updated_stream_counts[stream_name] == 0 && new_stream_counts[stream_name] != 0;

        if (!need_hardlink)
        {
            files.insert(stream_name + ".bin");
            files.insert(stream_name + mrk_extension);
        }
    }

    return files;
}

/// Files, that we don't need to remove and don't need to hardlink, for example columns.txt and checksums.txt.
/// Because we will generate new versions of them after we perform mutation.
/// The files of the rewritten columns are collected separately by `collectFilesOfRewrittenColumns`.
static NameSet collectFilesToSkip(
    const MergeTreeDataPartPtr & source_part,
    const MergeTreeDataPartPtr & new_part,
    const std::set<MergeTreeIndexPtr> & indices_to_recalc,
    const std::set<MergeTreeIndexPtr> & indices_to_drop,
    const String & mrk_extension,
    const std::vector<ProjectionDescriptionRawPtr> & projections_to_skip,
    bool packed_skip_index_archive_dirty)
{
    NameSet files_to_skip = source_part->getFileNamesWithoutChecksums();

    /// The new part writes its own version metadata, and the source's is rewritten concurrently
    /// (`txn_version.txt.tmp` is renamed over `txn_version.txt`), so neither file is carried over.
    files_to_skip.insert(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME);
    files_to_skip.insert(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME);

    /// Do not hardlink this file because it's always rewritten at the end of mutation.
    files_to_skip.insert(IMergeTreeDataPart::SERIALIZATION_FILE_NAME);

    /// Recomputed and rewritten at the end of mutation, so do not hardlink the source part's copy.
    files_to_skip.insert(IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME);

    /// `finalizeMutatedPart` writes the new part's own `uuid.txt`; through a hardlink it would overwrite the source part's.
    if (new_part->uuid != UUIDHelpers::Nil)
        files_to_skip.insert(IMergeTreeDataPart::UUID_FILE_NAME);

    /// We need to hardlink this file because otherwise hardlinked persistent virtual columns may be rolled back.
    files_to_skip.erase(IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME);

    auto skip_index = [&files_to_skip, &mrk_extension, &source_part](const MergeTreeIndexPtr & index)
    {
        /// Skip every substream present in the source part (`getAllSubstreamsInPart` covers a stale
        /// legacy file alongside the current one), resolving each against checksums via
        /// `getStreamNameOrHash` so `replace_long_file_name_to_hash` names match too. Missing one
        /// leaks it into the new part with no checksum entry and `CHECK TABLE` fails.
        for (const auto & index_substream : index->getAllSubstreamsInPart(
                 source_part->checksums, index->getFileName(), &source_part->getDataPartStorage()))
        {
            const String stream_name = index->getFileName() + index_substream.suffix;
            const String logical_data = stream_name + index_substream.extension;
            const String logical_mrk = stream_name + mrk_extension;
            files_to_skip.insert(logical_data);
            files_to_skip.insert(logical_mrk);

            if (auto hashed_data = IMergeTreeDataPart::getStreamNameOrHash(stream_name, index_substream.extension, source_part->checksums))
                files_to_skip.insert(*hashed_data + index_substream.extension);
            if (auto hashed_mrk = IMergeTreeDataPart::getStreamNameOrHash(stream_name, mrk_extension, source_part->checksums))
                files_to_skip.insert(*hashed_mrk + mrk_extension);
        }
    };

    for (const auto & index : indices_to_recalc)
        skip_index(index);
    for (const auto & index : indices_to_drop)
        skip_index(index);

    /// The packed skip-index archive bundles multiple indices into one file. Hardlinking it would
    /// carry along data of indices we're about to recalculate or drop. updateIndicesToRecalculateAndDrop
    /// already added every surviving archive-contained index to indices_to_recalc when this flag
    /// is true, so the new writer rebuilds the archive from scratch.
    if (packed_skip_index_archive_dirty)
        files_to_skip.insert(String(SKIP_INDICES_PACKED_FILENAME));

    for (const auto & projection : projections_to_skip)
        files_to_skip.insert(projection->getDirectoryName());

    return files_to_skip;
}

/// Claim the root-directory stream bases of one index whose files the mutation carries over
/// (hardlink, copy or rename) instead of rewriting them. Called before any bytes move, so it is
/// agnostic to how they move.
static void registerCarriedSkipIndexBases(
    const StreamBaseManifestPtr & manifest,
    const MergeTreeIndexPtr & index,
    const MergeTreeData::DataPartPtr & source_part)
{
    if (!manifest)
        return;

    const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&source_part->getDataPartStorage());
    const String index_file_name = index->getFileName();

    for (const auto & substream : index->getAllSubstreamsInPart(
             source_part->checksums, index_file_name, &source_part->getDataPartStorage()))
    {
        const String stream_name = index_file_name + substream.suffix;

        /// A substream with no checksums entry is either a packed member, claimed under the archive
        /// key a read resolves, or a standalone orphan this mutation deliberately drops. Claiming an
        /// orphan would reject its own cleanup mutation.
        if (auto resolved
            = IMergeTreeDataPart::getStreamNameOrHash(stream_name, substream.extension, source_part->checksums))
            manifest->registerStreamBase(*resolved, {StreamBaseManifest::Kind::SkipIndex, index->index.name});
        else if (disk_storage && disk_storage->isFileInPackedSkipIndicesArchive(stream_name + substream.extension))
            manifest->registerStreamBase(stream_name, {StreamBaseManifest::Kind::SkipIndex, index->index.name});
    }
}

/// Claim the stream bases of the columns a some-columns mutation carries over (hardlink or copy)
/// instead of rewriting. The writer only sees the updated columns, so a recalculated index landing
/// on a carried column's base would otherwise share its marks file with nothing detecting it.
static void registerCarriedColumnBases(
    const StreamBaseManifestPtr & manifest,
    const MergeTreeData::DataPartPtr & source_part,
    const MergeTreeData::DataPartPtr & new_part,
    const Block & updated_header,
    const NameSet & files_to_skip,
    const NameToNameVector & files_to_rename)
{
    if (!manifest || !isWidePart(source_part))
        return;

    for (const auto & column : new_part->getColumns())
    {
        if (updated_header.has(column.name))
            continue;

        for (const auto & [stream_name, _] : getStreamCounts(new_part, source_part->checksums, Names{column.name}))
        {
            const String data_file = stream_name + ".bin";
            const bool renamed = std::any_of(
                files_to_rename.begin(),
                files_to_rename.end(),
                [&data_file](const auto & pair) { return pair.first == data_file; });

            /// A skipped or renamed file is not carried, so its base is free in the new part; the
            /// rename site claims the destination with the typed knowledge this loop lacks.
            if (files_to_skip.contains(data_file) || renamed)
                continue;

            manifest->registerStreamBase(stream_name, {StreamBaseManifest::Kind::Column, column.name});
        }
    }
}

/// Claim the stream bases of a column that `RECOMPRESS COLUMN` rewrites stream by stream
/// (`recompressColumnStreams`). Its files are in `files_to_skip`, so `registerCarriedColumnBases`
/// leaves it out, but the recompressed files keep the same names in the new part, and an index
/// recalculated by the same mutation must not take one of their bases.
static void registerRecompressedColumnBases(
    const StreamBaseManifestPtr & manifest,
    const MergeTreeData::DataPartPtr & source_part,
    const MergeTreeData::DataPartPtr & new_part,
    const NameAndTypePair & column)
{
    if (!manifest || !isWidePart(source_part))
        return;

    for (const auto & [stream_name, _] : getStreamCounts(new_part, source_part->checksums, Names{column.name}))
        manifest->registerStreamBase(stream_name, {StreamBaseManifest::Kind::Column, column.name});
}

/// Apply commands to source_part i.e. remove and rename some columns in
/// source_part and return set of files, that have to be removed or renamed
/// from filesystem and in-memory checksums. Ordered result is important,
/// because we can apply renames that affects each other: x -> z, y -> x.
static NameToNameVector collectFilesForRenames(
    StorageMetadataPtr metadata_snapshot,
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::DataPartPtr new_part,
    const Block & updated_header,
    const MutationCommands & commands_for_renames,
    const NameSet & updated_columns_in_patches,
    const String & mrk_extension,
    const StreamBaseManifestPtr & stream_base_manifest)
{
    /// Collect counts for shared streams of different columns. As an example, Nested columns have shared stream with array sizes.
    auto stream_counts = getStreamCounts(source_part, source_part->checksums, source_part->getColumns().getNames());

    NameToNameVector rename_vector;
    NameSet collected_names;

    /// The serialization of a column the source part physically holds, or nothing when the part does
    /// not hold it. The name must not be looked up in the part's serializations in the latter case: a
    /// column named like a subcolumn of another column (`a.size0` next to an `Array` column `a`)
    /// resolves to that subcolumn's serialization when the column itself is not stored in the part
    /// (it is there only as a missing-column marker), and the streams enumerated from it are the
    /// other column's - removing or renaming them would take the array's offsets away and leave the
    /// part unreadable.
    const auto & source_part_columns = source_part->getColumns();
    auto try_get_serialization_of_stored_column = [&](const String & column_name) -> SerializationPtr
    {
        if (!source_part_columns.contains(column_name))
            return nullptr;
        return source_part->tryGetSerialization(column_name);
    };

    auto add_rename = [&rename_vector, &collected_names] (const std::string & file_rename_from, const std::string & file_rename_to)
    {
        if (collected_names.emplace(file_rename_from).second)
            rename_vector.emplace_back(file_rename_from, file_rename_to);
    };

    auto remove_column_streams = [&](const String & column_name)
    {
        /// Delete files if they are no longer shared with another column.
        auto remove_stream = [&](const std::optional<String> & stream_name)
        {
            /// `operator[]` would insert a 0 for a stream that is not in the map and wrap it
            /// to `SIZE_MAX`, so look the stream up and keep the decrement out of the condition.
            auto stream_it = stream_name ? stream_counts.find(*stream_name) : stream_counts.end();
            if (stream_it == stream_counts.end() || stream_it->second == 0)
                return;

            --stream_it->second;
            if (stream_it->second == 0)
            {
                add_rename(*stream_name + ".bin", "");
                add_rename(*stream_name + mrk_extension, "");
            }
        };

        /// columns_substreams.txt is the ground truth of the streams on disk, as in getStreamCounts: a state-less
        /// enumerateStreams misses the data-dependent streams of a column with dynamic subcolumns, which would stay
        /// in the part.
        const auto * substreams = source_part->getColumnsSubstreams().tryGetColumnSubstreams(column_name);
        if (substreams && !(substreams->size() == 1 && (*substreams)[0] == NOT_YET_WRITTEN_COLUMN_SUBSTREAM_PLACEHOLDER))
        {
            for (const auto & substream : *substreams)
                remove_stream(IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", source_part->checksums));
        }
        else if (auto serialization = try_get_serialization_of_stored_column(column_name))
        {
            serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
            {
                remove_stream(IMergeTreeDataPart::getStreamNameForColumn(
                    column_name, substream_path, ".bin", source_part->checksums, source_part->storage.getSettings()));
            });
        }
    };
    NameSet columns_renamed_to_not_stored;

    /// Files owned by the indices that survive this mutation. `metadata_snapshot` is already the
    /// post-drop metadata, so a dropped index is absent here.
    ///
    /// Ownership must come from each surviving index's own `getSubstreams`, and only for the
    /// extension that substream declares: claiming a substream or extension the type does not write
    /// would protect, and so leak, a file of the index being dropped.
    static const std::array<String, 5> owned_substream_suffixes = {"", ".dct", ".pst", ".pos", ".dl"};
    static const std::array<String, 2> owned_index_extensions = {".idx2", ".idx"};

    NameSet surviving_index_owned_files;
    {
        const auto & index_factory = MergeTreeIndexFactory::instance();
        const auto & data_settings = *source_part->storage.getSettings();

        for (const auto & index : metadata_snapshot->getSecondaryIndices())
        {
            auto surviving_index = index_factory.get(metadata_snapshot, index, data_settings);
            const String index_file_name = surviving_index->getFileName();

            for (const auto & substream : surviving_index->getSubstreams())
            {
                const String stream_name = index_file_name + substream.suffix;
                auto protect = [&](const String & extension)
                {
                    auto actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, source_part->checksums);
                    if (!actual)
                        actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, source_part->getDataPartStorage());
                    if (actual)
                        surviving_index_owned_files.insert(*actual + extension);
                };

                protect(substream.extension);
                /// minmax changed `.idx` (v1) -> `.idx2` (v2), so an upgraded part may still carry
                /// the legacy file for a substream that now declares `.idx2`.
                if (substream.extension == ".idx2")
                    protect(".idx");
                protect(mrk_extension);
            }
        }
    }

    const auto new_part_column_names = new_part->getColumns().getNameSet();

    /// Remove old data
    for (const auto & command : commands_for_renames)
    {
        if (command.type == MutationCommand::Type::DROP_INDEX)
        {
            /// The index type is gone from metadata by now, so enumerate every suffix any skip
            /// index can own (positional text adds `.pos` to `.dct`/`.pst`) and both minmax extensions.
            for (const auto & substream : owned_substream_suffixes)
            {
                for (const auto & extension : owned_index_extensions)
                {
                    const String index_filename = getIndexFileName(command.column_name, metadata_snapshot->escape_index_filenames);
                    const String stream_name = index_filename + substream;

                    /// Resolve against checksums first (no I/O), then fall back to storage so `DROP
                    /// INDEX` also removes corrupted-part orphan files absent from `checksums.txt`.
                    /// Matches real standalone files only (a `skp_idx.packed` member is left alone).
                    auto actual_stream_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, source_part->checksums);
                    if (!actual_stream_name)
                        actual_stream_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, source_part->getDataPartStorage());
                    if (actual_stream_name && !surviving_index_owned_files.contains(*actual_stream_name + extension))
                    {
                        add_rename(*actual_stream_name + extension, "");

                        /// Also try to remove the mark file (check for both original and hashed)
                        auto actual_mark_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, mrk_extension, source_part->checksums);
                        if (!actual_mark_name)
                            actual_mark_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, mrk_extension, source_part->getDataPartStorage());
                        if (actual_mark_name && !surviving_index_owned_files.contains(*actual_mark_name + mrk_extension))
                            add_rename(*actual_mark_name + mrk_extension, "");
                    }
                }
            }
        }
        else if (command.type == MutationCommand::Type::DROP_PROJECTION)
        {
            if (source_part->checksums.has(command.column_name + ".proj"))
                add_rename(command.column_name + ".proj", "");
        }
        else if (isWidePart(source_part))
        {
            if (command.type == MutationCommand::Type::DROP_COLUMN)
            {
                remove_column_streams(command.column_name);
            }
            else if (command.type == MutationCommand::Type::RENAME_COLUMN)
            {
                /// A rewritten target gets new files: writing through a hardlink would modify the source part.
                if (!new_part_column_names.contains(command.rename_to) || updated_header.has(command.rename_to))
                {
                    if (columns_renamed_to_not_stored.insert(command.column_name).second)
                        remove_column_streams(command.column_name);
                    continue;
                }

                /// Columns updated in patches should be rewritten by mutation.
                if (updated_columns_in_patches.contains(command.rename_to))
                    continue;

                const auto * substreams = source_part->getColumnsSubstreams().tryGetColumnSubstreams(command.column_name);
                if (substreams)
                {
                    /// Use columns_substreams.txt as the source of truth for substream file names.
                    /// This way the file renames stay consistent with the new columns_substreams.txt
                    /// produced by addRenamedColumnToColumnsSubstreams (both use getFileNameForRenamedColumnStream
                    /// on the same source names).
                    auto storage_settings = source_part->storage.getSettings();
                    for (const auto & substream : *substreams)
                    {
                        auto stream_from = IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", source_part->checksums);
                        if (!stream_from)
                            continue;

                        String renamed = ISerialization::getFileNameForRenamedColumnStream(
                            command.column_name, command.rename_to, substream);
                        String stream_to = replaceFileNameToHashIfNeeded(
                            renamed, *storage_settings, &new_part->getDataPartStorage());

                        /// Claimed here, where the destination name is known with full typed knowledge:
                        /// `files_to_rename` is an untyped from -> to map that also carries drops.
                        if (stream_base_manifest)
                            stream_base_manifest->registerStreamBase(
                                stream_to, {StreamBaseManifest::Kind::Column, command.rename_to});

                        if (*stream_from != stream_to)
                        {
                            add_rename(*stream_from + ".bin", stream_to + ".bin");
                            add_rename(*stream_from + mrk_extension, stream_to + mrk_extension);
                        }
                    }
                }
                else
                {
                    /// Fallback for parts without columns_substreams.txt (discarded due to corruption or old parts).
                    /// Use getStreamNameForColumn with bidirectional fallback to find the actual file
                    /// regardless of whether the part was written with a different escape_variant_subcolumn_filenames value.
                    String escaped_name_from = escapeForFileName(command.column_name);
                    String escaped_name_to = escapeForFileName(command.rename_to);

                    ISerialization::StreamCallback callback = [&](const ISerialization::SubstreamPath & substream_path)
                    {
                        auto storage_settings = source_part->storage.getSettings();

                        String full_stream_from = ISerialization::getFileNameForStream(command.column_name, substream_path, ISerialization::StreamFileNameSettings(*storage_settings));
                        String full_stream_to = boost::replace_first_copy(full_stream_from, escaped_name_from, escaped_name_to);

                        auto stream_from = IMergeTreeDataPart::getStreamNameForColumn(command.column_name, substream_path, ".bin", source_part->checksums, storage_settings);
                        if (!stream_from)
                            return;

                        String stream_to = replaceFileNameToHashIfNeeded(full_stream_to, *storage_settings, &new_part->getDataPartStorage());

                        /// Claimed here, where the destination name is known with full typed knowledge:
                        /// `files_to_rename` is an untyped from -> to map that also carries drops.
                        if (stream_base_manifest)
                            stream_base_manifest->registerStreamBase(
                                stream_to, {StreamBaseManifest::Kind::Column, command.rename_to});

                        if (*stream_from != stream_to)
                        {
                            add_rename(*stream_from + ".bin", stream_to + ".bin");
                            add_rename(*stream_from + mrk_extension, stream_to + mrk_extension);
                        }
                    };

                    if (auto serialization = try_get_serialization_of_stored_column(command.column_name))
                        serialization->enumerateStreams(callback);
                }
            }
            else if (command.type == MutationCommand::Type::UPDATE || command.type == MutationCommand::Type::READ_COLUMN || command.type == MutationCommand::Type::MATERIALIZE_COLUMN)
            {
                /// Remove files for streams that exist in source_part,
                /// but were removed in new_part by MODIFY COLUMN or MATERIALIZE COLUMN from
                /// type with higher number of streams (e.g. LowCardinality -> String).
                auto old_streams = getStreamCounts(source_part, source_part->checksums, source_part->getColumns().getNames());
                auto new_streams = getStreamCounts(new_part, source_part->checksums, source_part->getColumns().getNames());

                for (const auto & [old_stream, _] : old_streams)
                {
                    if (new_streams.contains(old_stream))
                        continue;

                    /// Every such command walks all streams of the source part, so with several of them
                    /// the count of a stream can already have reached zero (and the stream been removed)
                    /// on behalf of an earlier command. Do not decrement it below zero.
                    auto stream_it = stream_counts.find(old_stream);
                    if (stream_it == stream_counts.end() || stream_it->second == 0)
                        continue;

                    --stream_it->second;
                    if (stream_it->second == 0)
                    {
                        add_rename(old_stream + ".bin", "");
                        add_rename(old_stream + mrk_extension, "");
                    }
                }
            }
        }
    }

    /// A wide part reader finds a column's streams by name in the checksums, so the streams of a column
    /// the new part does not store must not be carried over unless a stored column shares them.
    if (isWidePart(source_part))
    {
        NameSet renamed_or_dropped;
        for (const auto & command : commands_for_renames)
        {
            if (command.type == MutationCommand::Type::DROP_COLUMN || command.type == MutationCommand::Type::RENAME_COLUMN)
                renamed_or_dropped.insert(command.column_name);
        }

        const auto & new_part_columns = new_part->getColumns();
        Names columns_not_stored;
        for (const auto & column : source_part_columns)
        {
            if (!new_part_column_names.contains(column.name) && !renamed_or_dropped.contains(column.name))
                columns_not_stored.push_back(column.name);
        }

        if (!columns_not_stored.empty())
        {
            auto streams_of_new_part = getStreamCounts(new_part, source_part->checksums, new_part_columns.getNames());
            for (const auto & [stream_name, _] : getStreamCounts(source_part, source_part->checksums, columns_not_stored))
            {
                if (!streams_of_new_part.contains(stream_name))
                {
                    add_rename(stream_name + ".bin", "");
                    add_rename(stream_name + mrk_extension, "");
                }
            }
        }
    }

    if (source_part->getSerializationInfos().needsPersistence() && !new_part->getSerializationInfos().needsPersistence())
        add_rename(IMergeTreeDataPart::SERIALIZATION_FILE_NAME, "");

    /// The record is always recomputed and rewritten in finalize, so drop the source part's inherited
    /// `secondary_index_column_types.json` checksum entry here; otherwise a recomputed-empty record leaves
    /// `checksums.txt` referencing a file the new part does not have. The new record is unknown this early,
    /// hence the source-only condition.
    if (!source_part->getSecondaryIndexColumnTypes().empty())
        add_rename(IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME, "");

    return rename_vector;
}

/** Applies the part's pending mutation commands to `all_statistics`, replaces the entries being
  * recalculated with empty collectors and marks the source part's statistics files as not to be
  * hardlinked.
  *
  * `all_statistics` holds either the source part's statistics, keyed by the names the columns had in
  * that part (`MutateSomePartColumnsTask` carries the untouched columns' statistics over from it), or
  * empty collectors built from the current metadata, already keyed by the current names and typed for
  * the current types (`MutateAllPartColumnsTask` rewrites every column and computes all of them anew).
  * `statistics_are_from_source_part` tells which. The `RENAME COLUMN` / `DROP COLUMN` / type-change
  * commands translate source-part names into current ones and apply to the former only: running them
  * over current-schema collectors moved those onto the wrong columns - a swap of two differently-typed
  * columns dropped both, each collector being then typed for the other column - while the metadata
  * they were built from had already accounted for every rename and drop. A `CLEAR STATISTICS`
  * (`DROP_STATISTICS`) applies to both kinds: the metadata still declares the statistics it clears,
  * so a collector built from it has to be removed here. The column it names is followed through the
  * mutation's later renames to its current name, which is cleared once the renames have been resolved.
  * `mutation_commands` are the mutation's commands as they ran, used for that on the path that
  * rewrites every column, where `commands_for_renames` does not carry the mutation's renames.
  */
static void processStatisticsChanges(
    NameSet & files_to_skip,
    NameToNameVector & files_to_rename,
    ColumnsStatistics & all_statistics,
    bool statistics_are_from_source_part,
    const ColumnsStatistics & stats_to_recalc,
    const MutationCommands & commands_for_renames,
    size_t num_commands_from_mutation,
    const MutationCommands & mutation_commands,
    const IMergeTreeDataPart & source_part,
    const NamesAndTypesList & new_part_columns,
    StorageMetadataPtr metadata_snapshot)
{
    auto storage_settings = source_part.storage.getSettings();
    String statistics_file_name(ColumnsStatistics::FILENAME);

    /** A rename's target can be another rename's source: `a` and `b` exchange names when a mutation
      * carries the composed pair `{a -> b, b -> a}`, and a chain (`a` -> `a1` -> `b`) resolves through
      * an intermediate name. Applying the commands to `all_statistics` in place cannot express the
      * first case - the target is still held by the other column when the first rename runs, so the
      * insert did nothing and the following erase dropped the entry - so a renamed entry waits here
      * until every command has been read, and a command looks for its source in both maps.
      */
    std::map<String, ColumnStatisticsPtr> renamed_statistics;
    NameSet statistics_to_clear;

    auto process_rename = [&](const String & from_name, const String & to_name)
    {
        ColumnStatisticsPtr statistics;

        if (auto it = all_statistics.find(from_name); it != all_statistics.end())
        {
            statistics = it->second;
            all_statistics.erase(it);
        }
        else if (auto renamed_it = renamed_statistics.find(from_name); renamed_it != renamed_statistics.end())
        {
            statistics = renamed_it->second;
            renamed_statistics.erase(renamed_it);
        }
        else
        {
            return;
        }

        if (!to_name.empty())
            renamed_statistics.emplace(to_name, std::move(statistics));
    };

    /** The name a `CLEAR STATISTICS` gives a column is the one the column had when that command ran,
      * which the mutation's own later `RENAME COLUMN` / `DROP COLUMN` commands can still change or
      * free for another column (`DROP COLUMN a, RENAME COLUMN b TO a`). Follows `name` through them
      * and returns the name the column has after them, or nothing if one of them drops it.
      * `commands` are the mutation's own commands in the order they ran, starting with the one after the
      * `CLEAR STATISTICS`.
      */
    auto resolve_name_after_mutation = [](std::span<const MutationCommand> commands, String name) -> std::optional<String>
    {
        for (const auto & command : commands)
        {
            if (command.type == MutationCommand::Type::DROP_COLUMN && !command.clear && command.column_name == name)
                return {};
            if (command.type == MutationCommand::Type::RENAME_COLUMN && command.column_name == name)
                name = command.rename_to;
        }
        return name;
    };

    /// `CLEAR STATISTICS ALL` is expanded to the names the columns have now.
    auto clears_current_names = [](const MutationCommand & command)
    {
        return command.clear && command.statistics_columns.empty();
    };

    if (!statistics_are_from_source_part)
    {
        /** The collectors already carry the names the columns have now, so each `CLEAR STATISTICS` is
          * followed through the mutation's later commands to the name its column has now. These are
          * taken from `mutation_commands` and not from `commands_for_renames`: when every column is
          * rewritten, the latter leaves out the mutation's `RENAME COLUMN` / `DROP COLUMN` commands.
          * A column that a later command drops has no collector, and its name may now belong to
          * another column, whose statistics are kept.
          */
        for (size_t command_index = 0; command_index < mutation_commands.size(); ++command_index)
        {
            const auto & command = mutation_commands[command_index];
            if (command.type != MutationCommand::Type::DROP_STATISTICS)
                continue;

            std::span<const MutationCommand> later_commands(mutation_commands.begin() + command_index + 1, mutation_commands.end());

            for (const auto & stats_name : MutationHelpers::getRemovedStatistics(metadata_snapshot, command))
            {
                std::optional<String> current_name = clears_current_names(command)
                    ? std::optional<String>(stats_name)
                    : resolve_name_after_mutation(later_commands, stats_name);

                if (current_name)
                    statistics_to_clear.insert(*current_name);
            }
        }
    }

    for (size_t command_index = 0; command_index < commands_for_renames.size(); ++command_index)
    {
        const auto & command = commands_for_renames[command_index];

        if (!statistics_are_from_source_part)
        {
            /// The collectors already carry the names and types the columns have now, and the
            /// `CLEAR STATISTICS` commands were resolved above.
            continue;
        }

        if (command.type == MutationCommand::Type::DROP_STATISTICS)
        {
            auto removed_stats = MutationHelpers::getRemovedStatistics(metadata_snapshot, command);

            /// The first `num_commands_from_mutation` entries of `commands_for_renames` are the
            /// mutation's own commands, in the order they ran; the rest are the renames from
            /// `alter_conversions`' rename map, which translate the names the columns had in the part
            /// and say nothing about when a name was given.
            std::span<const MutationCommand> later_commands;
            if (command_index < num_commands_from_mutation)
                later_commands = std::span<const MutationCommand>(
                    commands_for_renames.begin() + command_index + 1, commands_for_renames.begin() + num_commands_from_mutation);

            for (const auto & stats_name : removed_stats)
            {
                /// On the source-part path the entry being cleared may still be keyed by the name the
                /// column had in the part: the renames that bring the part up to date come after the
                /// mutation's own commands. So a column that still exists is cleared by its current name
                /// once every rename has been resolved. One that a later command drops is cleared in
                /// place, before another column can take its name.
                std::optional<String> current_name = clears_current_names(command)
                    ? std::optional<String>(stats_name)
                    : resolve_name_after_mutation(later_commands, stats_name);

                if (current_name && metadata_snapshot->getColumns().has(*current_name))
                    statistics_to_clear.insert(*current_name);
                else
                    process_rename(stats_name, "");
            }
        }
        else if (command.type == MutationCommand::Type::DROP_COLUMN)
        {
            process_rename(command.column_name, "");
        }
        else if (command.type == MutationCommand::Type::RENAME_COLUMN)
        {
            /// A rename-map entry names the column by its name in the source part, and on a wide part it repeats
            /// the mutation's own renames: it moves only a source-part entry that no command has taken yet.
            if (command_index >= num_commands_from_mutation && !all_statistics.contains(command.column_name))
                continue;
            process_rename(command.column_name, command.rename_to);
        }
        else if (command.type == MutationCommand::Type::READ_COLUMN)
        {
            /// Some implicit statistics (like tdigest) may become
            /// incompatible with the new type. We need to remove them.
            const auto * column_desc = metadata_snapshot->getColumns().tryGet(command.column_name);
            if (!column_desc || column_desc->statistics.empty())
                process_rename(command.column_name, "");
        }
    }

    for (auto & [name, statistics] : renamed_statistics)
    {
        /// `emplace` and not an overwrite: a target name that another rename did not free still holds
        /// the statistics of the column that lives there now, and those are the ones that describe it.
        /// The entry being renamed is dropped in that case, as it was before.
        ///
        /// The statistics carry the type they were built for, so a rename onto a column of another type
        /// - the two halves of a swap of differently-typed columns - drops them instead: writing them
        /// would fail the type check while building the mutated part.
        const auto * column_description = metadata_snapshot->getColumns().tryGet(name);
        if (!column_description || !column_description->type->equals(*statistics->getDataType()))
            continue;

        all_statistics.emplace(name, std::move(statistics));
    }

    for (const auto & name : statistics_to_clear)
        all_statistics.erase(name);

    if (!stats_to_recalc.empty())
    {
        /// Create empty statistics for columns that are being recalculated.
        for (const auto & [stat_name, stat] : stats_to_recalc)
            all_statistics[stat_name] = stat->cloneEmpty();
    }

    /// A statistic is keyed by a column name, and both statistics loaders resolve a persisted entry
    /// against the part's own column list, so one for a column this part does not store is unreadable.
    std::erase_if(all_statistics, [&](const auto & entry) { return !new_part_columns.contains(entry.first); });

    /// Remove old statistics files.
    if (isFullPartStorage(source_part.getDataPartStorage()))
    {
        /// File with statistics is always written during mutation.
        files_to_skip.emplace(statistics_file_name);
        const auto & source_checksums = source_part.checksums;

        if (all_statistics.empty() && source_checksums.files.contains(statistics_file_name))
        {
            files_to_rename.emplace_back(statistics_file_name, "");
        }

        /// Always write statistics in a new format.
        /// Remove old statistics files.
        for (const auto & [filename, _] : source_checksums.files)
        {
            if (filename.starts_with(STATS_FILE_PREFIX) && filename.ends_with(STATS_FILE_SUFFIX))
                files_to_rename.emplace_back(filename, "");
        }
    }
}

/// Initialize and write to disk new part fields like checksums, columns, etc.
static void finalizeMutatedPart(
    const MergeTreeDataPartPtr & source_part,
    MergeTreeData::MutableDataPartPtr new_data_part,
    const IMergedBlockOutputStream::GatheredData & all_gathered_data,
    ExecuteTTLType execute_ttl_type,
    const CompressionCodecPtr & codec,
    ContextPtr context,
    StorageMetadataPtr metadata_snapshot,
    bool clears_block_columns,
    bool sync)
{
    std::vector<std::unique_ptr<WriteBufferFromFileBase>> written_files;

    if (new_data_part->uuid != UUIDHelpers::Nil)
    {
        auto out = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::UUID_FILE_NAME, 4096, context->getWriteSettings());
        HashingWriteBuffer out_hashing(*out);
        writeUUIDText(new_data_part->uuid, out_hashing);
        out_hashing.finalize();
        new_data_part->checksums.files[IMergeTreeDataPart::UUID_FILE_NAME].file_size = out_hashing.count();
        new_data_part->checksums.files[IMergeTreeDataPart::UUID_FILE_NAME].file_hash = out_hashing.getHash();
        written_files.push_back(std::move(out));
    }

    if (execute_ttl_type != ExecuteTTLType::NONE)
    {
        /// Write a file with ttl infos in json format.
        auto out_ttl = new_data_part->getDataPartStorage().writeFile("ttl.txt", 4096, context->getWriteSettings());
        HashingWriteBuffer out_hashing(*out_ttl);
        new_data_part->ttl_infos.write(out_hashing);
        out_hashing.finalize();
        new_data_part->checksums.files["ttl.txt"].file_size = out_hashing.count();
        new_data_part->checksums.files["ttl.txt"].file_hash = out_hashing.getHash();
        written_files.push_back(std::move(out_ttl));
    }

    const auto & serialization_infos = new_data_part->getSerializationInfos();
    if (serialization_infos.needsPersistence())
    {
        auto out_serialization = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::SERIALIZATION_FILE_NAME, 4096, context->getWriteSettings());
        HashingWriteBuffer out_hashing(*out_serialization);
        serialization_infos.writeJSON(out_hashing);
        out_hashing.finalize();
        new_data_part->checksums.files[IMergeTreeDataPart::SERIALIZATION_FILE_NAME].file_size = out_hashing.count();
        new_data_part->checksums.files[IMergeTreeDataPart::SERIALIZATION_FILE_NAME].file_hash = out_hashing.getHash();
        written_files.push_back(std::move(out_serialization));
    }

    const auto & secondary_index_column_types = new_data_part->getSecondaryIndexColumnTypes();
    if (!secondary_index_column_types.empty())
    {
        auto out = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME, 4096, context->getWriteSettings());
        HashingWriteBuffer out_hashing(*out);
        secondary_index_column_types.writeJSON(out_hashing);
        out_hashing.finalize();
        new_data_part->checksums.files[IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME].file_size = out_hashing.count();
        new_data_part->checksums.files[IMergeTreeDataPart::SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME].file_hash = out_hashing.getHash();
        written_files.push_back(std::move(out));
    }

    const auto & statistics = all_gathered_data.statistics;
    new_data_part->setEstimates(statistics.getEstimates());

    if (!statistics.empty())
    {
        if (isFullPartStorage(new_data_part->getDataPartStorage()))
        {
            auto out = serializeStatisticsPacked(new_data_part->getDataPartStorage(), new_data_part->checksums, statistics, codec, context->getWriteSettings(), getStatisticsFileVersion(*new_data_part->storage.getSettings()));
            written_files.push_back(std::move(out));
        }
        /// Write statistics as separate compressed files in packed parts to avoid double buffering.
        else
        {
            auto files = serializeStatisticsWide(new_data_part->getDataPartStorage(), new_data_part->checksums, statistics, codec, context->getWriteSettings(), getStatisticsFileVersion(*new_data_part->storage.getSettings()));
            std::move(files.begin(), files.end(), std::back_inserter(written_files));
        }
    }

    /// A mutation that does not rewrite the whole part only hardlinks the source part's files, so a
    /// minmax index the source part never materialized on disk would be silently lost. That is the case
    /// for the `_block_number` / `_block_offset` ranges of a level-0 part: `MinMaxIndex::load` synthesizes
    /// them from the part name and the row count instead of reading a file. The mutated part is no longer
    /// eligible for that synthesis (its `mutation` is not zero, and a mutation may drop rows, so the
    /// offset range is no longer `[0, rows_count - 1]`), and it would read back the whole universe.
    /// Materialize the index the new part inherits, for the files that were not carried over, repairing the
    /// ranges a part mutated before this became the behaviour has already lost.
    /// The index the new part will carry in memory: the repaired one when it was repaired, so that the
    /// part prunes correctly right away and not only after the next reload of the table.
    IMergeTreeDataPart::MinMaxIndexPtr new_minmax_index = source_part->getMinMaxIndex();

    if (source_part->storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING && source_part->rows_count)
    {
        auto minmax_index = std::make_shared<IMergeTreeDataPart::MinMaxIndex>(*new_minmax_index);
        if (minmax_index->initialized)
        {
            /// The mutated part keeps the block range of the source part's name, so repairing against the
            /// source part re-derives exactly the ranges the new part's own name would give.
            minmax_index->repairInheritedBlockColumns(*source_part, metadata_snapshot);

            /// The ranges of the removed values can be narrower than the ones of the values the reader returns
            /// instead, and would skip the part wrongly. A mutation that hardlinks columns keeps the rows of the part.
            if (clears_block_columns)
                minmax_index->setComputedBlockColumns(*source_part, source_part->rows_count, metadata_snapshot);

            auto files = minmax_index->store(
                metadata_snapshot,
                new_data_part->getDataPartStorage(),
                new_data_part->checksums,
                new_data_part->storage.getSettings(),
                context->getWriteSettings());

            for (auto & file : files)
            {
                file->finalize();
                if (sync)
                    file->sync();
            }

            new_minmax_index = std::move(minmax_index);
        }
    }

    {
        /// Write file with checksums.
        auto out_checksums = new_data_part->getDataPartStorage().writeFile("checksums.txt", 4096, context->getWriteSettings());
        new_data_part->checksums.write(*out_checksums);
        written_files.push_back(std::move(out_checksums));
    }

    /// `default_compression_codec.txt` records the part's own default codec as a fact:
    /// `loadDefaultCompressionCodec` trusts it verbatim on every later load. When the source's own codec
    /// could only be recovered approximately (see `IMergeTreeDataPart::default_codec_is_approximate`),
    /// the mutated part still has no authoritative part-wide codec: most columns are hardlinked and
    /// keep whatever, possibly different, codec they were written with. This remains true even when a
    /// current table or `RECOMPRESS` policy chose an exact codec for the columns that this mutation
    /// rewrote. Writing any value out would launder partial information into authoritative metadata:
    /// the next load could let it suppress a due `RECOMPRESS` TTL for the untouched columns.
    /// Record an explicit unknown marker instead of omitting the file. A descendant of a legacy part
    /// whose columns all have explicit codecs has no column that can recover its default; its freshly
    /// written `checksums.txt` is modern and therefore cannot prove the old part's default either.
    /// The marker preserves the approximate provenance across reloads without laundering a guessed
    /// codec into authoritative metadata.
    const bool codec_is_approximate = source_part->default_codec_is_approximate;
    {
        auto out_comp = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::DEFAULT_COMPRESSION_CODEC_FILE_NAME, 4096, context->getWriteSettings());
        if (codec_is_approximate)
            DB::writeText(IMergeTreeDataPart::UNKNOWN_DEFAULT_COMPRESSION_CODEC, *out_comp);
        else
            DB::writeText(codec->getFullCodecDescription()->formatWithSecretsOneLine(), *out_comp);
        written_files.push_back(std::move(out_comp));
    }

    if (!new_data_part->storage.storesMetadataVersionInPartAttributes())
    {
        auto out_metadata = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, 4096, context->getWriteSettings());
        DB::writeText(new_data_part->getMetadataVersion(), *out_metadata);
        written_files.push_back(std::move(out_metadata));
    }

    {
        /// Write a file with a description of columns.
        auto out_columns = new_data_part->getDataPartStorage().writeFile("columns.txt", 4096, context->getWriteSettings());
        new_data_part->getColumns().writeText(*out_columns);
        written_files.push_back(std::move(out_columns));
    }

    if (!new_data_part->getColumnsSubstreams().empty())
    {
        /// Write a file with a description of columns substreams.
        auto out_columns_substreams = new_data_part->getDataPartStorage().writeFile(IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME, 4096, context->getWriteSettings());
        new_data_part->getColumnsSubstreams().writeText(*out_columns_substreams);
        written_files.push_back(std::move(out_columns_substreams));
    }

    for (auto & file : written_files)
    {
        file->finalize();
        if (sync)
            file->sync();
    }
    /// Close files
    written_files.clear();

    new_data_part->rows_count = source_part->rows_count;
    new_data_part->index_granularity = source_part->index_granularity;
    new_data_part->setMinMaxIndex(std::move(new_minmax_index));
    new_data_part->modification_time = time(nullptr);

    if ((*new_data_part->storage.getSettings())[MergeTreeSetting::enable_index_granularity_compression])
    {
        if (auto new_index_granularity = new_data_part->index_granularity->optimize())
            new_data_part->index_granularity = std::move(new_index_granularity);
    }

    /// It's important to set index after index granularity.
    if (!new_data_part->storage.getPrimaryIndexCache())
        new_data_part->setIndex(*source_part->getIndex(), /* server_owned */ true);

    /// Load rest projections which are hardlinked
    bool noop = false;
    new_data_part->loadProjections(false, false, noop, true /* if_not_loaded */);

    /// All information about sizes is stored in checksums.
    /// It doesn't make sense to touch filesystem for sizes.
    new_data_part->setBytesOnDisk(new_data_part->checksums.getTotalSizeOnDisk());
    new_data_part->setBytesUncompressedOnDisk(new_data_part->checksums.getTotalSizeUncompressedOnDisk());
    /// Also use information from checksums
    if (!(*new_data_part->storage.getSettings())[MergeTreeSetting::columns_and_secondary_indices_sizes_lazy_calculation])
        new_data_part->calculateColumnsAndSecondaryIndicesSizesOnDisk();

    new_data_part->default_codec = codec;
    /// Keep the provenance with the value: nothing on disk claims this codec is exact anymore, and the
    /// in-memory part must not claim it either until it is reloaded from disk.
    new_data_part->default_codec_is_approximate = codec_is_approximate;

    /// This hardlink / mutate-some-columns path assembles the checksums and index granularity in the
    /// default arenas (the full-rewrite path re-homes them in `MergedBlockOutputStream::finalizePartAsync`).
    /// Re-home the finished part-lifetime maps into the dedicated arena. The primary index set above is
    /// already routed by `setIndex`; the minmax index by `setMinMaxIndex`.
    if (JemallocMergeTreeArena::isEnabled())
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        reallocateByCopy(new_data_part->checksums);
        /// TTL-recalculating mutations rebuild `ttl_infos` during execution (in the default arenas),
        /// so re-home the final maps here, mirroring `MergedBlockOutputStream::finalizePartAsync`.
        reallocateByCopy(new_data_part->ttl_infos);
        if (new_data_part->index_granularity)
            new_data_part->index_granularity = new_data_part->index_granularity->clone();
    }
}

}


struct MutationContext
{
    MergeTreeData * data{};
    MergeTreeDataMergerMutator * mutator{};
    PartitionActionBlocker * merges_blocker{};
    TableLockHolder * holder{};
    MergeListEntry * mutate_entry{};

    LoggerPtr log{getLogger("MutateTask")};

    FutureMergedMutatedPartPtr future_part;
    MergeTreeData::DataPartPtr source_part;
    StorageMetadataPtr metadata_snapshot;
    StorageSnapshotPtr storage_snapshot;
    DiskPtr disk;

    MutationCommandsConstPtr commands;
    time_t time_of_mutation{};
    ContextPtr context;
    ReservationSharedPtr space_reservation;

    CompressionCodecPtr compression_codec;
    bool is_explicit_recompression = false;

    std::unique_ptr<CurrentMetrics::Increment> num_mutations;

    QueryPipelineBuilder mutating_pipeline_builder;
    QueryPipeline mutating_pipeline; // in
    std::unique_ptr<PullingPipelineExecutor> mutating_executor;
    ProgressCallback progress_callback;
    Block updated_header;

    std::unique_ptr<MutationsInterpreter> interpreter;
    /// The rows deleted by each command, if the part is replaced by an empty one without the interpreter.
    AffectedRowsByMutationCommandsMap affected_rows_of_empty_part;
    UInt64 watch_prev_elapsed = 0;
    std::unique_ptr<MergeStageProgress> stage_progress;

    MutationCommands commands_for_part;
    MutationCommands for_interpreter;
    MutationCommands for_file_renames;
    /// The leading entries of `for_file_renames` that come from the mutation's own commands, in their
    /// order; the renames from `alter_conversions`' rename map follow them.
    size_t num_for_file_renames_from_commands = 0;

    /// Columns whose data streams must be re-compressed in place (RECOMPRESS COLUMN) without
    /// deserializing the values. Populated only for wide, full-storage parts; other cases fall
    /// back to a normal re-serializing rewrite.
    NamesAndTypesList columns_to_recompress;

    /// Set by `splitAndModifyMutationCommands` when a `RECOMPRESS COLUMN` of this part cannot use the
    /// in-place path and must be re-serialized through the regular writer, which rewrites the part as
    /// a whole. Reused by the task selection so that both agree.
    bool recompress_rewrites_whole_part = false;

    NamesAndTypesList storage_columns;
    NameSet materialized_indices;
    NameSet materialized_projections;
    NameSet materialized_statistics;
    NameSet indices_to_drop_names;

    IMergedBlockOutputStream::GatheredData all_gathered_data;
    MergeTreeData::MutableDataPartPtr new_data_part;
    IMergedBlockOutputStreamPtr out;

    String mrk_extension;

    std::vector<ProjectionDescriptionRawPtr> projections_to_build;
    IMergeTreeDataPart::MinMaxIndexPtr minmax_idx;
    NamesAndTypesList minmax_idx_columns{};

    std::set<MergeTreeIndexPtr> indices_to_recalc;
    std::set<MergeTreeIndexPtr> text_indices_to_recalc;
    std::set<MergeTreeIndexPtr> indices_to_drop;
    /// One per mutation, i.e. per root part directory: shared by the writer(s), the carried-index
    /// registration and MergeTextIndexesTask. Projections get their own instances.
    StreamBaseManifestPtr stream_base_manifest{std::make_shared<StreamBaseManifest>()};
    /// The expressions of `indices_to_recalc` and `text_indices_to_recalc`, materialized into the
    /// block so that the writer reuses them instead of evaluating them itself. Held here rather
    /// than appended where they are collected, because they have to be evaluated on the block the
    /// TTL has already worked on - a column TTL resets its column, and a `MATERIALIZED` column
    /// derived from it is recomputed, so an expression evaluated before that describes the old
    /// values while the part stores the new ones.
    ASTPtr indices_recalc_expr_list;
    /// True iff at least one index that currently lives inside the source part's skp_idx.packed
    /// is being recomputed or dropped. When set, the mutation rebuilds the archive (writer side)
    /// and stops hardlinking the source's archive (see collectFilesToSkip).
    bool packed_skip_index_archive_dirty = false;
    /// Exact in-archive virtual filenames belonging to indices listed in indices_to_drop_names.
    /// Built by probing the source archive across known substream/extension patterns so the filter
    /// step removes only those files (and not unrelated entries that share a name prefix).
    NameSet dropped_skip_index_archive_file_names;
    /// Exact in-archive virtual filenames belonging to surviving (not dropped, not recalc'd)
    /// indices that live in the source archive. The writer pre-loads them into its in-memory
    /// PackedFilesWriter before the first block is written so the new archive contains both
    /// the freshly recomputed entries and the preserved ones, without hardlinking (and risking
    /// truncating) the source's skp_idx.packed inode.
    NameSet preserved_skip_index_archive_file_names;
    /// Skip-index files on disk but missing from `checksums.txt`, so no checksums-based resolver
    /// sees them. Merged into `files_to_skip` so the hardlink loop drops them.
    NameSet orphan_skip_index_files;
    ColumnsStatistics stats_to_recalc;
    /// The statistics objects the mutation must compute from the blocks it writes. This is a
    /// subset of `all_gathered_data.statistics`: the remaining entries were loaded from the
    /// source part only to be carried over unchanged, and they belong to columns this mutation
    /// does not rewrite, so their state is already correct for the new part. Building them
    /// against a block that happens to contain the column at a different type is what produced
    /// the "Type mismatch when building statistics" logical error. `MergeTask` makes the same
    /// distinction through `statistics_to_build_by_part`.
    ColumnsStatistics statistics_to_build;
    std::set<ProjectionDescriptionRawPtr> projections_to_recalc;
    NameSet files_to_skip;
    /// The subset of `files_to_skip` that belongs to the columns the mutation rewrites.
    NameSet files_of_rewritten_columns;
    NameToNameVector files_to_rename;

    bool need_sync{};
    /// The commit stores the removal of the source part durably, so the result must be durable too.
    bool commit_records_removal = false;
    bool changes_storage_type{};
    ExecuteTTLType execute_ttl_type{ExecuteTTLType::NONE};
    bool recalculate_ttl_only = false;
    /// The mutation removes `_block_number` and `_block_offset` from the source part, see `hasClearOfBlockColumns`.
    bool clears_block_columns = false;

    MergeTreeTransactionPtr txn;

    HardlinkedFiles hardlinked_files;

    scope_guard temporary_directory_lock;

    bool checkOperationIsNotCanceled() const
    {
        if (merges_blocker->isCancelledForPartition(future_part->part_info.getPartitionId()) || (*mutate_entry)->is_cancelled)
        {
            throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");
        }

        return true;
    }

    /// Whether we need to count lightweight delete rows in this mutation
    bool count_lightweight_deleted_rows{};
    UInt64 execute_elapsed_ns = 0;
};

using MutationContextPtr = std::shared_ptr<MutationContext>;

// This class is responsible for:
// 1. get projection pipeline and a sink to write parts
// 2. build an executor that can write block to the input stream (actually we can write through it to generate as many parts as possible)
// 3. finalize the pipeline so that all parts are merged into one part

// In short it executed a mutation for the part an original part and for its every projection

/**
 *
 * An overview of how the process of mutation works for projections:
 *
 * The mutation for original parts is executed block by block,
 * but additionally we execute a SELECT query for each projection over a current block.
 * And we store results to a map : ProjectionName -> ArrayOfParts.
 *
 * Then, we have to merge all parts for each projection. But we will have constraint:
 * We cannot execute merge on more than 10 parts simulatiously.
 * So we build a tree of merges. At the beginning all the parts have level 0.
 * At each step we take not bigger than 10 parts from the same level
 * and merge it into a bigger part with incremented level.
 */
class PartMergerWriter
{
public:
    PartMergerWriter(MutationContextPtr ctx_, MergeTreeDataPartChecksums & subtask_checksums_)
        : ctx(ctx_), subtask_checksums(subtask_checksums_), projections(ctx->metadata_snapshot->projections)
    {
    }

    bool execute()
    {
        switch (state)
        {
            case State::NEED_PREPARE:
            {
                prepare();

                state = State::NEED_MUTATE_ORIGINAL_PART;
                return true;
            }
            case State::NEED_MUTATE_ORIGINAL_PART:
            {
                if (mutateOriginalPartAndPrepareProjections())
                    return true;

                state = State::NEED_EXECUTE_MERGE_SUBTASKS;
                return true;
            }
            case State::NEED_EXECUTE_MERGE_SUBTASKS:
            {
                if (iterateThroughAllMergeSubtasks())
                    return true;

                state = State::SUCCESS;
                return true;
            }
            case State::SUCCESS:
            {
                finalize();
                return false;
            }
        }
        return false;
    }

    void cancel() noexcept
    {
        if (temporary_text_index_storage)
            tryUndoTransaction(*temporary_text_index_storage);
        tryCleanupTemporaryFiles();
    }

private:
    void prepare();
    bool mutateOriginalPartAndPrepareProjections();
    void createBuildTextIndexesTask();
    void calculateProjection(size_t projection_idx, const Block & block, UInt64 starting_offset);
    void writeTempProjectionPart(size_t projection_idx, Chunk chunk);
    void finalizeTempProjectionsAndIndexes();
    bool iterateThroughAllMergeSubtasks();
    void finalize();
    void tryCleanupTemporaryFiles() const noexcept;

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_MUTATE_ORIGINAL_PART,
        NEED_EXECUTE_MERGE_SUBTASKS,
        SUCCESS
    };

    State state{State::NEED_PREPARE};
    MutationContextPtr ctx;
    MergeTreeDataPartChecksums & subtask_checksums;

    size_t projection_block_num = 0;
    std::vector<std::unique_ptr<MergeProjectionsIndexesTask>> merge_subtasks;

    using ProjectionNameToItsBlocks = std::map<String, MergeTreeData::MutableDataPartsVector>;
    ProjectionNameToItsBlocks projection_parts;

    /// Pre-calculate squash: accumulates raw source blocks before calling calculate().
    /// Shared across all projections since they all consume the same source blocks.
    /// Only the columns required by at least one projection (plus `_row_exists` when
    /// present) are squashed, so wide source columns no projection reads are not
    /// retained in memory until the squash boundary.
    std::optional<Squashing> pre_calculate_squash;
    NameSet pre_calculate_required_columns;
    UInt64 pre_calculate_starting_offset{0};

    /// Post-calculate squash: accumulates calculated projection blocks before writing
    /// temporary projection parts.
    std::vector<Squashing> projection_squashes;
    const ProjectionsDescription & projections;

    MutableDataPartStoragePtr temporary_text_index_storage;
    std::unique_ptr<BuildTextIndexTransform> build_text_index_transform;

    /// Existing rows count calculated during part writing.
    /// It is initialized in prepare(), calculated in mutateOriginalPartAndPrepareProjections()
    /// and set to new_data_part in finalize()
    size_t existing_rows_count{};
};


void PartMergerWriter::prepare()
{
    const auto & settings = ctx->context->getSettingsRef();

    chassert(!ctx->recalculate_ttl_only || (!ctx->out && ctx->projections_to_build.empty()
        && ctx->text_indices_to_recalc.empty() && ctx->statistics_to_build.empty()));
    /// Pre-calculate squash: accumulate source blocks to produce larger blocks for
    /// projection calculation. Shared across all projections since they all consume
    /// the same source blocks. This drastically reduces the number of temporary
    /// projection parts (e.g., from ~3500 to ~30 for a 28M-row part), cutting the
    /// tree merge overhead from 4 levels / 390 merge rounds to 1 level / 3 rounds.
    if (!ctx->projections_to_build.empty())
    {
        /// The header is set lazily from the slim block computed on the first call to
        /// `calculateProjection`, so we do not need to pass `ctx->updated_header` here.
        pre_calculate_squash.emplace(
            std::make_shared<const Block>(),
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);

        /// Collect the union of columns required by all projections. Only these columns
        /// (plus `_row_exists` when present in the source block) are pushed into the
        /// squash buffer.
        for (const auto * projection : ctx->projections_to_build)
            for (const auto & name : projection->required_columns)
                pre_calculate_required_columns.insert(name);
    }

    for (const auto * projection : ctx->projections_to_build)
    {
        /// Post-calculate squash: accumulates calculated projection blocks before
        /// writing temporary projection parts.
        projection_squashes.emplace_back(
            std::make_shared<const Block>(projection->sample_block.cloneEmpty()),
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);
    }

    {
        auto * elem = (*ctx->mutate_entry)->ptr();
        std::lock_guard lock(elem->projection_introspection_mutex);
        for (const auto * projection : ctx->projections_to_build)
            elem->projections_pending.push_back(projection->name);
    }

    if (!ctx->text_indices_to_recalc.empty())
    {
        createBuildTextIndexesTask();
    }

    existing_rows_count = 0;
}


bool PartMergerWriter::mutateOriginalPartAndPrepareProjections()
{
    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    UInt64 step_time_ms = (*ctx->data->getSettings())[MergeTreeSetting::background_task_preferred_step_execution_time_ms].totalMilliseconds();

    do
    {
        Block cur_block;

        if (!ctx->checkOperationIsNotCanceled() || !ctx->mutating_executor->pull(cur_block))
        {
            /// Before the merge subtasks: `MergeTextIndexesTask` writes the marks of the text index
            /// from the granularity of the part, whose last granule must have its actual number of rows.
            if (ctx->out)
                ctx->out->finalizeIndexGranularity();

            finalizeTempProjectionsAndIndexes();
            return false;
        }

        /// Drain `TTLCalcTransform` without writing the columns that were only read to calculate TTLs.
        if (ctx->recalculate_ttl_only)
            continue;

        ctx->out->write(cur_block);

        if (ctx->minmax_idx)
            ctx->minmax_idx->update(cur_block, ctx->minmax_idx_columns, ctx->metadata_snapshot->getColumns());

        if (!ctx->statistics_to_build.empty())
            ctx->statistics_to_build.buildIfExists(cur_block);

        /// TODO: move this calculation to DELETE FROM mutation
        if (ctx->count_lightweight_deleted_rows)
            existing_rows_count += MutationHelpers::getExistingRowsCount(cur_block);

        UInt64 starting_offset = (*ctx->mutate_entry)->rows_written;
        if (!ctx->projections_to_build.empty())
        {
            /// Build a slim block containing only the columns required by at least one
            /// projection (plus `_row_exists` when present). This avoids retaining
            /// unrelated wide source columns in the pre-calculate squash buffer.
            Block slim_block;
            const auto & storage_columns = ctx->metadata_snapshot->getColumns();
            for (const auto & name : pre_calculate_required_columns)
                ProjectionDescription::insertRequiredColumn(slim_block, cur_block, name, storage_columns);
            if (cur_block.has(RowExistsColumn::name))
                slim_block.insert(cur_block.getByName(RowExistsColumn::name));

            auto & pre_squash = *pre_calculate_squash;
            pre_squash.setHeader(slim_block.cloneEmpty());

            /// Record the starting offset when the accumulator is empty (new batch starts).
            if (pre_squash.empty())
                pre_calculate_starting_offset = starting_offset;

            pre_squash.add({slim_block.getColumns(), slim_block.rows()});
            Chunk squashed = Squashing::squash(
                pre_squash.generate(),
                pre_squash.getHeader());
            if (squashed)
            {
                Block big_block = pre_squash.getHeader()->cloneWithColumns(squashed.detachColumns());
                UInt64 batch_offset = pre_calculate_starting_offset;

                /// If the accumulator still has data (current block was excluded from the
                /// flush and started a new batch), record its offset now.
                if (!pre_squash.empty())
                    pre_calculate_starting_offset = starting_offset;

                for (size_t i = 0, size = ctx->projections_to_build.size(); i < size; ++i)
                    calculateProjection(i, big_block, batch_offset);
            }
        }

        if (build_text_index_transform)
            build_text_index_transform->aggregate(cur_block);

        (*ctx->mutate_entry)->rows_written += cur_block.rows();
        (*ctx->mutate_entry)->bytes_written_uncompressed += cur_block.bytes();
    } while (watch.elapsedMilliseconds() < step_time_ms);

    /// Need execute again
    return true;
}

void PartMergerWriter::createBuildTextIndexesTask()
{
    if (ctx->source_part->rows_count > std::numeric_limits<UInt32>::max())
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot materialize text index in part {} with {} rows. Materialization of text index is not supported for parts with more than {} rows",
            ctx->source_part->name, ctx->source_part->rows_count, std::numeric_limits<UInt32>::max());
    }

    auto part_path = ctx->new_data_part->getDataPartStorage().getRelativePath();
    temporary_text_index_storage = createTemporaryTextIndexStorage(ctx->disk, part_path);
    std::vector<MergeTreeIndexPtr> text_indexes(ctx->text_indices_to_recalc.begin(), ctx->text_indices_to_recalc.end());

    build_text_index_transform = std::make_unique<BuildTextIndexTransform>(
        std::make_shared<Block>(ctx->updated_header),
        /*index_file_prefix=*/ "tmp",
        std::move(text_indexes),
        temporary_text_index_storage,
        ctx->out->getWriterSettings(),
        ctx->compression_codec,
        ctx->mrk_extension,
        ctx->data->getSettings());
}

void PartMergerWriter::calculateProjection(size_t projection_idx, const Block & block, UInt64 starting_offset)
{
    chassert(!ctx->new_data_part->hasLightweightDelete() || block.has(RowExistsColumn::name));

    const auto & projection = *ctx->projections_to_build[projection_idx];

    /// When mutations like CLEAR COLUMN do not include all columns in the pipeline output,
    /// projections that depend on those columns still need to be rebuilt (e.g., for non-full
    /// part storage). Add any missing required columns with default values so that projection
    /// calculation does not fail with "Not found column in block".
    Block block_for_projection;
    bool added_missing_columns = false;
    for (const auto & col_name : projection.required_columns)
    {
        if (!block.has(col_name))
        {
            if (!added_missing_columns)
            {
                block_for_projection = block;
                added_missing_columns = true;
            }
            auto column_desc = ctx->metadata_snapshot->getColumns().getPhysical(col_name);
            block_for_projection.insert(
                {column_desc.type->createColumnConstWithDefaultValue(block.rows())->convertToFullColumnIfConst(),
                 column_desc.type,
                 col_name});
        }
    }
    const Block & projection_input = added_missing_columns ? block_for_projection : block;

    Chunk squashed_chunk;
    {
        ProfileEventTimeIncrement<Microseconds> projection_watch(ProfileEvents::MutateTaskProjectionsCalculationMicroseconds);
        Block block_to_squash = projection.calculate(projection_input, starting_offset, *ctx->metadata_snapshot, ctx->context);

        /// Everything is deleted by lightweight delete
        if (block_to_squash.rows() == 0)
            return;

        projection_squashes[projection_idx].setHeader(block_to_squash.cloneEmpty());
        projection_squashes[projection_idx].add({block_to_squash.getColumns(), block_to_squash.rows()});
        squashed_chunk = Squashing::squash(
            projection_squashes[projection_idx].generate(),
            projection_squashes[projection_idx].getHeader());
    }

    if (squashed_chunk)
        writeTempProjectionPart(projection_idx, std::move(squashed_chunk));
}

void PartMergerWriter::writeTempProjectionPart(size_t projection_idx, Chunk chunk)
{
    const auto & projection = *ctx->projections_to_build[projection_idx];
    const auto & projection_plan = projection_squashes[projection_idx];

    auto result = projection_plan.getHeader()->cloneWithColumns(chunk.detachColumns());

    ++projection_block_num;
    auto tmp_part = MergeTreeDataWriter::writeTempProjectionPart(
        *ctx->data,
        result,
        projection,
        ctx->new_data_part.get(),
        ctx->compression_codec,
        projection_block_num,
        /*use_selected_codec=*/ ctx->source_part->default_codec_is_approximate,
        ctx->is_explicit_recompression,
        ctx->context);

    tmp_part->finalize();
    /// FIXME (alesapin) we should use some temporary storage for this,
    /// not commit each subprojection part
    tmp_part->part->getDataPartStorage().commitTransaction();
    projection_parts[projection.name].emplace_back(std::move(tmp_part->part));
}

void PartMergerWriter::finalizeTempProjectionsAndIndexes()
{
    /// First, flush the shared pre-calculate squash buffer.
    /// This sends the last accumulated source blocks through calculate().
    if (pre_calculate_squash)
    {
        auto & pre_squash = *pre_calculate_squash;
        Chunk remaining = Squashing::squash(pre_squash.flush(), pre_squash.getHeader());
        if (remaining)
        {
            Block big_block = pre_squash.getHeader()->cloneWithColumns(remaining.detachColumns());
            for (size_t i = 0, size = ctx->projections_to_build.size(); i < size; ++i)
                calculateProjection(i, big_block, pre_calculate_starting_offset);
        }
    }

    /// Then, flush any remaining post-calculate squash buffers.
    for (size_t i = 0, size = ctx->projections_to_build.size(); i < size; ++i)
    {
        auto squashed_chunk = Squashing::squash(
            projection_squashes[i].flush(),
            projection_squashes[i].getHeader());

        /// No row passed the projection's filter: write an empty projection part, so the mutated part keeps the projection.
        if (!squashed_chunk && !projection_parts.contains(ctx->projections_to_build[i]->name))
            squashed_chunk = Chunk(projection_squashes[i].getHeader()->cloneEmptyColumns(), 0);

        if (squashed_chunk)
            writeTempProjectionPart(i, std::move(squashed_chunk));
    }

    for (auto && [projection_name, temporary_projection_parts] : projection_parts)
    {
        auto merge_task = std::make_unique<MergeProjectionPartsTask>
        (
            projection_name,
            std::move(temporary_projection_parts),
            projections.get(projection_name),
            projection_block_num,
            ctx->context,
            ctx->holder,
            ctx->mutator,
            ctx->mutate_entry,
            ctx->time_of_mutation,
            ctx->new_data_part,
            ctx->space_reservation,
            (*ctx->mutate_entry)->ptr()
        );

        merge_subtasks.push_back(std::move(merge_task));
    }

    {
        auto * elem = (*ctx->mutate_entry)->ptr();
        std::lock_guard lock(elem->projection_introspection_mutex);
        for (const auto * proj : ctx->projections_to_build)
        {
            if (!projection_parts.contains(proj->name))
            {
                std::erase(elem->projections_pending, proj->name);
                elem->projections_done.push_back(proj->name);
            }
        }
    }

    if (build_text_index_transform)
    {
        build_text_index_transform->finalize();
        temporary_text_index_storage->commitTransaction();

        auto reader_settings = MergeTreeReaderSettings::createForMergeMutation(getMutationReadSettings(ctx->context, *ctx->data->getSettings()));

        const auto & indexes = build_text_index_transform->getIndexes();

        for (const auto & index : indexes)
        {
            auto segments = build_text_index_transform->getSegments(index->index.name, 0);

            auto merge_task = std::make_unique<MergeTextIndexesTask>(
                std::move(segments),
                ctx->new_data_part,
                ctx->out->getIndexGranularity(),
                (*ctx->mutate_entry)->rows_written,
                index,
                /*merged_part_offsets=*/ nullptr,
                reader_settings,
                ctx->out->getWriterSettings(),
                ctx->need_sync);

            merge_subtasks.push_back(std::move(merge_task));
        }
    }
}

bool PartMergerWriter::iterateThroughAllMergeSubtasks()
{
    if (merge_subtasks.empty())
        return false;

    auto & task = merge_subtasks.back();
    auto projection_name = task->getProjectionName();

    if (!projection_name.empty())
    {
        bool new_projection = false;
        {
            auto * elem = (*ctx->mutate_entry)->ptr();
            std::lock_guard lock(elem->projection_introspection_mutex);
            if (elem->current_projection != projection_name)
            {
                elem->current_projection = projection_name;
                new_projection = true;
            }
        }
        if (new_projection)
            FailPointInjection::pauseFailPoint(FailPoints::merge_task_projection_stage_pause);
    }

    if (task->executeStep())
        return true;

    task->addToChecksums(subtask_checksums);
    merge_subtasks.pop_back();

    if (!projection_name.empty())
    {
        auto * elem = (*ctx->mutate_entry)->ptr();
        std::lock_guard lock(elem->projection_introspection_mutex);
        std::erase(elem->projections_pending, projection_name);
        elem->projections_done.push_back(projection_name);
        elem->current_projection.clear();
        elem->current_projection_progress.store(0, std::memory_order_relaxed);
        elem->current_projection_parts_merging.store(0, std::memory_order_relaxed);
        elem->current_projection_parts_remaining.store(0, std::memory_order_relaxed);
    }

    return !merge_subtasks.empty();
}

void PartMergerWriter::finalize()
{
    if (ctx->count_lightweight_deleted_rows)
        ctx->new_data_part->existing_rows_count = existing_rows_count;

    if (temporary_text_index_storage)
        temporary_text_index_storage->removeRecursive();
}

/// Is `index` resolvable from `checksums.txt` (or from the packed archive) using only files it
/// actually owns? `getAllSubstreamsInPart` probes speculative extensions, so with
/// `escape_index_filenames` = 0 that probe can land on a sibling's file, and a sibling's file is not
/// evidence that this index is intact.
static bool isIndexResolvableFromOwnFiles(
    const IMergeTreeIndex & index,
    const MergeTreeDataPartPtr & source_part,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & data_settings,
    const String & index_name)
{
    if (source_part->isSkipIndexInPackedArchive(index))
        return true;

    const auto & index_factory = MergeTreeIndexFactory::instance();
    const auto & checksums = source_part->checksums;
    const auto & storage = source_part->getDataPartStorage();

    /// Files DECLARED by another index. A declaration is a strong ownership claim, while a
    /// speculative legacy-extension probe is not, so only declared files disqualify evidence.
    NameSet declared_by_another_index;
    for (const auto & other : metadata_snapshot->getSecondaryIndices())
    {
        if (other.name == index_name)
            continue;

        auto other_index = index_factory.get(metadata_snapshot, other, data_settings);
        const String other_file_name = other_index->getFileName();
        for (const auto & substream : other_index->getSubstreams())
        {
            const String stream_name = other_file_name + substream.suffix;
            if (auto actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, substream.extension, checksums))
                declared_by_another_index.insert(*actual + substream.extension);
        }
    }

    const String file_name = index.getFileName();
    for (const auto & substream : index.getAllSubstreamsInPart(checksums, file_name, &storage))
    {
        const String stream_name = file_name + substream.suffix;
        auto actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, substream.extension, checksums);
        if (actual && !declared_by_another_index.contains(*actual + substream.extension))
            return true;
    }

    return false;
}

/// Does the part hold a file of `index` on disk, under any substream any version of it could have
/// written (`getPotentialSubstreams`)? Wider than `hasSecondaryIndex`, which probes only the base
/// `.idx` / `.idx2`: repair must also see a part left with just its side streams, including one the
/// current definition does not write. Read-time callers keep the narrower predicate.
static bool hasAnyIndexFileOnDisk(
    const IMergeTreeIndex & index,
    const MergeTreeDataPartPtr & source_part,
    const StorageMetadataPtr & metadata_snapshot,
    const String & index_name,
    const String & mrk_extension)
{
    if (source_part->hasSecondaryIndex(index_name, metadata_snapshot))
        return true;

    const auto & storage = source_part->getDataPartStorage();
    const String file_name = index.getFileName();
    for (const auto & substream : index.getPotentialSubstreams())
    {
        const String stream_name = file_name + substream.suffix;
        if (IMergeTreeDataPart::getStreamNameOrHash(stream_name, substream.extension, storage))
            return true;
        if (IMergeTreeDataPart::getStreamNameOrHash(stream_name, mrk_extension, storage))
            return true;
    }

    return false;
}

void PartMergerWriter::tryCleanupTemporaryFiles() const noexcept
{
    try
    {
        /// Remove transactional supported only for smt.
        if (!ctx->data->isSharedStorage())
            return;

        MergeTreeData::MutableDataPartsVector temporary_parts;
        for (const auto & merge_task : merge_subtasks)
            temporary_parts.append_range(merge_task->extractTemporaryParts());

        for (auto & part : temporary_parts)
            part.reset();
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("PartMergerWriter"), "Failed to remove tmp files");
    }
}

/// Materializes the skip index expressions collected for this mutation into the block. Must run
/// after the TTL transforms: the writer reuses whatever expression column it finds in the block, so
/// evaluating it earlier writes an index that describes the pre-TTL values of a column the TTL reset
/// or of a `MATERIALIZED` column recomputed from one - the index then prunes granules that do match.
static void addIndicesRecalculationTransform(QueryPipelineBuilder & builder, const MutationContextPtr & ctx)
{
    if (!ctx->indices_recalc_expr_list)
        return;

    auto expression = analyzeExpressionToActions(ctx->indices_recalc_expr_list, builder.getHeader().getNamesAndTypesList(), ctx->context);

    builder.addTransform(std::make_shared<ExpressionTransform>(builder.getSharedHeader(), expression));
    builder.addTransform(std::make_shared<MaterializingTransform>(builder.getSharedHeader()));
}

class MutateAllPartColumnsTask : public IExecutableTask
{
public:

    explicit MutateAllPartColumnsTask(MutationContextPtr ctx_) : ctx(ctx_) {}

    void onCompleted() override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] StorageID getStorageID() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] Priority getPriority() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] String getQueryId() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }

    bool executeStep() override
    {
        switch (state)
        {
            case State::NEED_PREPARE:
            {
                prepare();

                state = State::NEED_EXECUTE;
                return true;
            }
            case State::NEED_EXECUTE:
            {
                if (part_merger_writer_task->execute())
                    return true;

                state = State::NEED_FINALIZE;
                return true;
            }
            case State::NEED_FINALIZE:
            {
                finalize();

                state = State::SUCCESS;
                return true;
            }
            case State::SUCCESS:
            {
                return false;
            }
        }
        return false;
    }

    void cancel() noexcept override
    {
        if (ctx->out)
            ctx->out->cancel();

        if (part_merger_writer_task)
            part_merger_writer_task->cancel();
    }

private:

    void prepare()
    {
        ctx->new_data_part->getDataPartStorage().createDirectories();

        /// Note: this is done before creating input streams, because otherwise data.data_parts_mutex
        /// (which is locked in data.getTotalActiveSizeInBytes())
        /// (which is locked in shared mode when input streams are created) and when inserting new data
        /// the order is reverse. This annoys TSan even though one lock is locked in shared mode and thus
        /// deadlock is impossible.
        auto part_compression_codec = ctx->data->getCompressionCodecForPart(
            ctx->metadata_snapshot, ctx->source_part->getBytesOnDisk(), ctx->source_part->ttl_infos, ctx->time_of_mutation);
        ctx->compression_codec = std::move(part_compression_codec.codec);
        ctx->is_explicit_recompression = part_compression_codec.is_explicit_recompression;
        /// Record the chosen codec on the part so that its projections merged by the sub-merge in
        /// `MergeTask` (see the projection branch there) inherit the same codec, together with
        /// whether it was asked for by an explicit `RECOMPRESS` TTL.
        ctx->new_data_part->default_codec = ctx->compression_codec;
        /// When only recalculating TTL (no data rewrite), keep the source part's
        /// codec metadata. Writing the policy-selected codec would falsely mark
        /// bytes as recompressed even though they are hardlinked unchanged.
        if (ctx->recalculate_ttl_only)
        {
            ctx->compression_codec = ctx->source_part->default_codec;
            ctx->new_data_part->default_codec = ctx->compression_codec;
            ctx->is_explicit_recompression = ctx->source_part->default_codec_is_explicit_recompression;
        }
        ctx->new_data_part->default_codec_is_explicit_recompression = ctx->is_explicit_recompression;

        NameSet entries_to_hardlink;
        NameSet removed_indices;
        NameSet removed_projections;

        /// Reusing index and projection files via hardlinks additionally requires the new part to
        /// keep the source's storage format: a format migration (e.g. `Full` -> `Packed` after
        /// crossing `min_bytes_for_full_part_storage`) cannot hardlink anything into the new part,
        /// so indices and projections must be rebuilt below.
        bool is_per_file_compatible_part_storage = isPerFilePartStorage(ctx->source_part->getDataPartStorage())
            && ctx->source_part->getDataPartStorage().getType() == ctx->new_data_part->getDataPartStorage().getType();

        for (const auto & command : ctx->for_file_renames)
        {
            if (command.type == MutationCommand::DROP_INDEX)
            {
                removed_indices.insert(command.column_name);
            }
            else if (command.type == MutationCommand::DROP_PROJECTION)
            {
                removed_projections.insert(command.column_name);
            }
        }

        bool is_full_wide_part = is_per_file_compatible_part_storage && isWidePart(ctx->source_part);
        const auto & indices = ctx->metadata_snapshot->getSecondaryIndices();

        /// The new part keeps no data for such a column, so the index can be neither carried nor rebuilt.
        auto reads_column_removed_by_mutation = [&](const IndexDescription & index)
        {
            if (!ctx->mutating_pipeline_builder.initialized())
                return false;

            const Block & pipeline_header = ctx->mutating_pipeline_builder.getHeader();
            for (const auto & name : index.expression->getRequiredColumns())
            {
                auto column = ctx->metadata_snapshot->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
                const String name_in_storage = column ? column->getNameInStorage() : name;
                if (ctx->source_part->getColumns().contains(name_in_storage) && !pipeline_header.has(name_in_storage))
                    return true;
            }
            return false;
        };

        /// Source skp_idx.packed bundles several indices into one file: hardlinking it would
        /// inherit data for every contained index, including ones we're about to drop or that
        /// were rebuilt elsewhere. Force every surviving in-archive index to be recomputed so
        /// the writer rebuilds skp_idx.packed from scratch.
        MergeTreeIndices skip_indices;
        for (const auto & idx : indices)
        {
            if (removed_indices.contains(idx.name))
                continue;

            if (ctx->indices_to_drop_names.contains(idx.name))
                continue;

            if (reads_column_removed_by_mutation(idx))
                continue;

            auto index_ptr = MergeTreeIndexFactory::instance().get(ctx->metadata_snapshot, idx, *ctx->data->getSettings());

            /// Inert indices (a removed index type kept only for attach compatibility) have no data
            /// on disk and cannot be recomputed: skip them entirely so the rewrite does not try to
            /// aggregate them and there is nothing to hardlink.
            if (index_ptr->isInert())
                continue;

            /// Nothing resolvable to preserve: force a recalculate so the writer rebuilds the
            /// index from column data, rather than dropping the orphan files and leaving it absent.
            bool index_present_on_disk = hasAnyIndexFileOnDisk(
                *index_ptr, ctx->source_part, ctx->metadata_snapshot, idx.name, ctx->mrk_extension);
            bool index_resolvable_from_checksums = isIndexResolvableFromOwnFiles(
                *index_ptr, ctx->source_part, ctx->metadata_snapshot, *ctx->data->getSettings(), idx.name);
            bool index_checksums_missing = index_present_on_disk && !index_resolvable_from_checksums;

            /// The rewrite records every column at its current type and drops the invalidation of system
            /// columns, which would make readable the granules the reader refuses on the source part.
            bool index_refused = ctx->source_part->hasSecondaryIndex(idx.name, ctx->metadata_snapshot)
                && !index_ptr->getDeserializedFormat(*ctx->source_part, index_ptr->getFileName());

            /// For packed part we need to recalculate all indices because they are stored inside packed parts format
            /// For compact parts we need to recalculate indices because rewrite of compact part may produce a little bit different data part
            /// with different number of marks.
            bool need_recalculate = ctx->materialized_indices.contains(idx.name)
                || (!is_full_wide_part && ctx->source_part->hasSecondaryIndex(idx.name, ctx->metadata_snapshot))
                || ctx->source_part->isSkipIndexInPackedArchive(*index_ptr)
                || index_checksums_missing
                || index_refused;

            if (need_recalculate)
            {
                if (dynamic_cast<const MergeTreeIndexText *>(index_ptr.get()))
                    ctx->text_indices_to_recalc.insert(std::move(index_ptr));
                else
                    skip_indices.push_back(std::move(index_ptr));
            }
            else
            {
                /// This index survives the rewrite, so its existing bases stay occupied.
                MutationHelpers::registerCarriedSkipIndexBases(
                    ctx->stream_base_manifest, index_ptr, ctx->source_part);

                /// Hardlink the source index files and copy their checksum entries explicitly (the
                /// writer does not rewrite them, else `CHECK TABLE` fails). Walk what the source
                /// actually holds so an upgraded legacy part keeps its data file, and
                /// `getStreamNameOrHash` to match `replace_long_file_name_to_hash` names.
                auto carry = [&](const String & stream_name, const String & extension)
                {
                    auto actual = IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, ctx->source_part->checksums);
                    if (!actual)
                        return;
                    const String file_name = *actual + extension;
                    entries_to_hardlink.insert(file_name);
                    ctx->all_gathered_data.checksums.addFile(file_name, ctx->source_part->checksums.files.at(file_name));
                };

                auto index_substreams = index_ptr->getAllSubstreamsInPart(
                    ctx->source_part->checksums, index_ptr->getFileName(), &ctx->source_part->getDataPartStorage());

                for (const auto & substream : index_substreams)
                {
                    const String stream_name = index_ptr->getFileName() + substream.suffix;
                    carry(stream_name, substream.extension);
                    carry(stream_name, ctx->mrk_extension);
                }
            }
        }

        /// Rows and key are unchanged, so the source's dense index fits the new part.
        /// A hardlink cannot cross storage types or packed storage.
        if (const auto sst = ctx->source_part->checksums.files.find(SSTIndexWriter::FILE_NAME); sst != ctx->source_part->checksums.files.end())
        {
            const auto & source_storage = ctx->source_part->getDataPartStorage();
            auto & new_storage = ctx->new_data_part->getDataPartStorage();
            if (!isPackedPartStorage(source_storage) && source_storage.getType() == new_storage.getType())
                entries_to_hardlink.insert(SSTIndexWriter::FILE_NAME);
            else
                UniqueKeyDenseIndexOps::copyDenseIndex(source_storage, new_storage, ctx->need_sync);
            ctx->all_gathered_data.checksums.addFile(SSTIndexWriter::FILE_NAME, sst->second);
        }

        bool lightweight_delete_mode = ctx->updated_header.has(RowExistsColumn::name);
        bool lightweight_delete_drop = lightweight_delete_mode
            && (*ctx->data->getSettings())[MergeTreeSetting::lightweight_mutation_projection_mode] == LightweightMutationProjectionMode::DROP;

        const auto & projections = ctx->metadata_snapshot->getProjections();
        for (const auto & projection : projections)
        {
            if (removed_projections.contains(projection.name))
                continue;

            bool need_recalculate =
                (ctx->materialized_projections.contains(projection.name)
                || (!is_per_file_compatible_part_storage
                    && (ctx->source_part->hasProjection(projection.name) || ctx->source_part->hasUnloadedProjection(projection.name))
                    && !ctx->source_part->hasBrokenProjection(projection.name)))
                && !lightweight_delete_drop;

            if (need_recalculate)
            {
                ctx->projections_to_build.push_back(&projection);
            }
            else
            {
                if (!lightweight_delete_mode && ctx->source_part->checksums.has(projection.getDirectoryName()))
                    entries_to_hardlink.insert(projection.getDirectoryName());
            }
        }

        NameSet hardlinked_files;
        /// Create hardlinks for unchanged files
        for (auto it = ctx->source_part->getDataPartStorage().iterate(); it->isValid(); it->next())
        {
            if (!entries_to_hardlink.contains(it->name()))
            {
                /// Do nothing for skipped files
            }
            else if (it->isFile())
            {
                ctx->new_data_part->getDataPartStorage().createHardLinkFrom(
                    ctx->source_part->getDataPartStorage(), it->name(), it->name());
                hardlinked_files.insert(it->name());
            }
            else
            {
                // it's a projection part directory
                ctx->new_data_part->getDataPartStorage().createProjection(it->name());

                auto projection_data_part_storage_src = ctx->source_part->getDataPartStorage().getProjection(it->name());
                auto projection_data_part_storage_dst = ctx->new_data_part->getDataPartStorage().getProjection(it->name());

                for (auto p_it = projection_data_part_storage_src->iterate(); p_it->isValid(); p_it->next())
                {
                    projection_data_part_storage_dst->createHardLinkFrom(
                        *projection_data_part_storage_src, p_it->name(), p_it->name());

                    auto file_name_with_projection_prefix = fs::path(projection_data_part_storage_src->getPartDirectory()) / p_it->name();
                    hardlinked_files.insert(pathToGenericString(file_name_with_projection_prefix));
                }

                ctx->new_data_part->getDataPartStorage().checkpointTransaction();
            }
        }

        /// Tracking of hardlinked files required for zero-copy replication.
        /// We don't remove them when we delete last copy of source part because
        /// new part can use them.
        ctx->hardlinked_files.source_table_shared_id = ctx->source_part->storage.getTableSharedID();
        ctx->hardlinked_files.source_part_name = ctx->source_part->name;
        ctx->hardlinked_files.hardlinks_from_source_part = std::move(hardlinked_files);

        if (!ctx->mutating_pipeline_builder.initialized())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot mutate part columns with uninitialized mutations stream. It's a bug");

        auto builder = std::make_unique<QueryPipelineBuilder>(std::move(ctx->mutating_pipeline_builder));

        PreparedSets::Subqueries subqueries;

        if (ctx->execute_ttl_type == ExecuteTTLType::NORMAL)
        {
            auto transform = std::make_shared<TTLTransform>(
                ctx->context,
                builder->getSharedHeader(),
                *ctx->data,
                ctx->metadata_snapshot,
                ctx->new_data_part,
                NamesAndTypesList{} /*expired_columns*/,
                ctx->time_of_mutation,
                true /*apply_ttl*/,
                true /*force*/);
            subqueries = transform->getSubqueries();
            builder->addTransform(std::move(transform));
        }

        if (ctx->execute_ttl_type == ExecuteTTLType::RECALCULATE)
        {
            auto transform = std::make_shared<TTLCalcTransform>(ctx->context, builder->getSharedHeader(), *ctx->data, ctx->metadata_snapshot, ctx->new_data_part, ctx->time_of_mutation, true);
            subqueries = transform->getSubqueries();
            builder->addTransform(std::move(transform));
        }

        if (!subqueries.empty())
            builder = addCreatingSetsTransform(std::move(builder), std::move(subqueries), ctx->context);

        /// The primary key and the skip indices are calculated after the TTL transforms, because TTL rewrites the data:
        /// `TTL ... GROUP BY ... SET` assigns new values to the columns of the aggregated rows, and a column TTL resets
        /// the expired values to the defaults. Calculating the index expressions before that would write indices
        /// describing the data of the source part instead of the data of the new part.
        if (ctx->metadata_snapshot->hasPrimaryKey() || ctx->metadata_snapshot->hasSecondaryIndices())
        {
            MergeTreeIndices indices_to_calculate = skip_indices;
            indices_to_calculate.insert(indices_to_calculate.end(), ctx->text_indices_to_recalc.begin(), ctx->text_indices_to_recalc.end());

            auto indices_expression_dag = ctx->data->getPrimaryKeyAndSkipIndicesExpression(ctx->metadata_snapshot, indices_to_calculate)->getActionsDAG().clone();
            auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(
                builder->getHeader(), indices_expression_dag.getRequiredColumnsNames(), ctx->context, &ctx->metadata_snapshot->getColumns());
            if (!extracting_subcolumns_dag.getNodes().empty())
                indices_expression_dag = ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(indices_expression_dag));

            builder->addTransform(std::make_shared<ExpressionTransform>(
                builder->getSharedHeader(), std::make_shared<ExpressionActions>(std::move(indices_expression_dag))));

            builder->addTransform(std::make_shared<MaterializingTransform>(builder->getSharedHeader()));
        }

        bool affects_all_columns = ctx->changes_storage_type;

        for (auto & command_for_interpreter : ctx->for_interpreter)
        {
            if (command_for_interpreter.affectsAllColumns())
            {
                affects_all_columns = true;
                break;
            }
        }

        MergeTreeIndexGranularityPtr index_granularity_ptr;
        /// Reuse source part granularity if mutation does not change number of rows
        if (!affects_all_columns && ctx->execute_ttl_type == ExecuteTTLType::NONE)
        {
            index_granularity_ptr = ctx->source_part->index_granularity;
        }
        else
        {
            index_granularity_ptr = createMergeTreeIndexGranularity(
                ctx->source_part->rows_count,
                [&] { return ctx->source_part->getTotalColumnsReadSize().data_uncompressed; },
                *ctx->data->getSettings(),
                ctx->new_data_part->index_granularity_info,
                /*blocks_are_granules=*/ false);
        }

        const auto & new_part_columns = ctx->new_data_part->getColumns();
        const bool has_block_columns = new_part_columns.contains(BlockNumberColumn::name) && new_part_columns.contains(BlockOffsetColumn::name);
        ctx->minmax_idx = std::make_shared<IMergeTreeDataPart::MinMaxIndex>();
        ctx->minmax_idx_columns = MergeTreeData::getMinMaxColumns(*ctx->metadata_snapshot, ctx->data->getSettings(), has_block_columns ? MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET : MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
        /// This task rewrites every column, so the statistics are created empty from the current
        /// metadata and all of them have to be computed. They already carry the current names, so only
        /// a `CLEAR STATISTICS` pending in the mutation still applies to them; see `processStatisticsChanges`.
        ctx->all_gathered_data.statistics = ColumnsStatistics(ctx->metadata_snapshot->getColumns());

        MutationHelpers::processStatisticsChanges(
            ctx->files_to_skip,
            ctx->files_to_rename,
            ctx->all_gathered_data.statistics,
            /*statistics_are_from_source_part=*/ false,
            ctx->stats_to_recalc,
            ctx->for_file_renames,
            ctx->num_for_file_renames_from_commands,
            ctx->commands_for_part,
            *ctx->source_part,
            new_part_columns,
            ctx->metadata_snapshot);

        ctx->statistics_to_build = ctx->all_gathered_data.statistics;

        ctx->out = std::make_shared<MergedBlockOutputStream>(
            ctx->new_data_part,
            ctx->data->getSettings(),
            ctx->metadata_snapshot,
            ctx->new_data_part->getColumns(),
            skip_indices,
            ctx->compression_codec,
            std::move(index_granularity_ptr),
            ctx->txn ? ctx->txn->tid : Tx::NonTransactionalTID,
            ctx->source_part->getBytesUncompressedOnDisk(),
            /*reset_columns=*/ true,
            /*blocks_are_granules_size=*/ false,
            getWriteSettingsForMergeOrMutation(ctx->context->getWriteSettings(), ctx->data->supportsReplication()),
            static_cast<WrittenOffsetSubstreams *>(nullptr),
            /*try_adaptive_codec=*/ !ctx->is_explicit_recompression,
            ctx->stream_base_manifest);

        ctx->mutating_pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
        ctx->mutating_pipeline.setProgressCallback(ctx->progress_callback);
        /// Is calculated inside MergeProgressCallback.
        ctx->mutating_pipeline.disableProfileEventUpdate();
        ctx->mutating_executor = std::make_unique<PullingPipelineExecutor>(ctx->mutating_pipeline);

        /// `finalizePart` replaces the checksums of the part with `all_gathered_data`.
        part_merger_writer_task = std::make_unique<PartMergerWriter>(ctx, ctx->all_gathered_data.checksums);
    }

    void finalize()
    {
        bool noop = false;
        ctx->new_data_part->setMinMaxIndex(std::move(ctx->minmax_idx));
        ctx->new_data_part->loadProjections(false, false, noop, true /* if_not_loaded */);
        ctx->mutating_executor.reset();
        ctx->mutating_pipeline.reset();

        auto out_mut = static_pointer_cast<MergedBlockOutputStream>(ctx->out);
        out_mut->finalizePart(ctx->new_data_part, ctx->all_gathered_data, ctx->need_sync, nullptr);
        ctx->out.reset();
    }

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE,
        NEED_FINALIZE,

        SUCCESS
    };

    State state{State::NEED_PREPARE};

    MutationContextPtr ctx;

    std::unique_ptr<PartMergerWriter> part_merger_writer_task;
};


class MutateSomePartColumnsTask : public IExecutableTask
{
public:
    explicit MutateSomePartColumnsTask(MutationContextPtr ctx_) : ctx(ctx_) {}

    void onCompleted() override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] StorageID getStorageID() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] Priority getPriority() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] String getQueryId() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }

    bool executeStep() override
    {
        switch (state)
        {
            case State::NEED_PREPARE:
            {
                prepare();
                state = State::NEED_EXECUTE;
                return true;
            }
            case State::NEED_EXECUTE:
            {
                if (part_merger_writer_task && part_merger_writer_task->execute())
                    return true;

                state = State::NEED_FINALIZE;
                return true;
            }
            case State::NEED_FINALIZE:
            {
                finalize();

                state = State::SUCCESS;
                return true;
            }
            case State::SUCCESS:
            {
                return false;
            }
        }
        return false;
    }

    void cancel() noexcept override
    {
        if (ctx->out)
            ctx->out->cancel();

        if (part_merger_writer_task)
            part_merger_writer_task->cancel();
    }

private:
    void prepare()
    {
        ctx->all_gathered_data.statistics = ctx->source_part->loadStatistics();

        MutationHelpers::processStatisticsChanges(
            ctx->files_to_skip,
            ctx->files_to_rename,
            ctx->all_gathered_data.statistics,
            /*statistics_are_from_source_part=*/ true,
            ctx->stats_to_recalc,
            ctx->for_file_renames,
            ctx->num_for_file_renames_from_commands,
            ctx->commands_for_part,
            *ctx->source_part,
            ctx->new_data_part->getColumns(),
            ctx->metadata_snapshot);

        /// This task rewrites only some of the columns and carries the rest over from the source
        /// part. Only the statistics `processStatisticsChanges` has just replaced with empty
        /// objects built from the current metadata may be computed here; every other entry is a
        /// source-part statistics object to preserve as it is.
        for (const auto & [stat_name, _] : ctx->stats_to_recalc)
        {
            auto it = ctx->all_gathered_data.statistics.find(stat_name);
            if (it != ctx->all_gathered_data.statistics.end())
                ctx->statistics_to_build.emplace(stat_name, it->second);
        }

        if (ctx->execute_ttl_type != ExecuteTTLType::NONE)
            ctx->files_to_skip.insert("ttl.txt");

        ctx->new_data_part->getDataPartStorage().createDirectories();

        /// We should write version metadata on part creation to distinguish it from parts that were created without transaction.
        TransactionID tid = ctx->txn ? ctx->txn->tid : Tx::NonTransactionalTID;
        /// NOTE do not pass context for writing to system.transactions_info_log,
        /// because part may have temporary name (with temporary block numbers). Will write it later.
        ctx->new_data_part->version->setAndStoreCreationTID(tid, nullptr);

        auto settings = ctx->source_part->storage.getSettings();
        NameSet hardlinked_files;

        /// NOTE: Renames must be done in order
        for (const auto & [rename_from, rename_to] : ctx->files_to_rename)
        {
            if (rename_to.empty()) /// It's DROP COLUMN
            {
                /// pass
            }
            else
            {
                ctx->new_data_part->getDataPartStorage().createHardLinkFrom(
                    ctx->source_part->getDataPartStorage(), rename_from, rename_to);
                hardlinked_files.insert(rename_from);
            }
        }

        /// Create hardlinks for unchanged files
        for (auto it = ctx->source_part->getDataPartStorage().iterate(); it->isValid(); it->next())
        {
            if (ctx->files_to_skip.contains(it->name()))
                continue;

            String file_name = it->name();

            auto rename_it = std::find_if(ctx->files_to_rename.begin(), ctx->files_to_rename.end(), [&file_name](const auto & rename_pair)
            {
                return rename_pair.first == file_name;
            });

            if (rename_it != ctx->files_to_rename.end())
            {
                /// RENAMEs and DROPs already processed
                continue;
            }

            String destination = it->name();

            if (it->isFile())
            {
                if ((*settings)[MergeTreeSetting::always_use_copy_instead_of_hardlinks])
                {
                    ctx->new_data_part->getDataPartStorage().copyFileFrom(
                        ctx->source_part->getDataPartStorage(), it->name(), destination);
                }
                else
                {
                    ctx->new_data_part->getDataPartStorage().createHardLinkFrom(
                        ctx->source_part->getDataPartStorage(), it->name(), destination);

                    hardlinked_files.insert(it->name());
                }
            }
            else if (!endsWith(it->name(), ".tmp_proj")) // ignore projection tmp merge dir
            {
                // it's a projection part directory
                ctx->new_data_part->getDataPartStorage().createProjection(destination);

                auto projection_data_part_storage_src = ctx->source_part->getDataPartStorage().getProjection(destination);
                auto projection_data_part_storage_dst = ctx->new_data_part->getDataPartStorage().getProjection(destination);

                for (auto p_it = projection_data_part_storage_src->iterate(); p_it->isValid(); p_it->next())
                {
                    if ((*settings)[MergeTreeSetting::always_use_copy_instead_of_hardlinks])
                    {
                        projection_data_part_storage_dst->copyFileFrom(
                            *projection_data_part_storage_src, p_it->name(), p_it->name());
                    }
                    else
                    {
                        auto file_name_with_projection_prefix = fs::path(projection_data_part_storage_src->getPartDirectory()) / p_it->name();

                        projection_data_part_storage_dst->createHardLinkFrom(
                            *projection_data_part_storage_src, p_it->name(), p_it->name());

                        hardlinked_files.insert(pathToGenericString(file_name_with_projection_prefix));
                    }
                }

                ctx->new_data_part->getDataPartStorage().checkpointTransaction();
            }
        }

        /// Tracking of hardlinked files required for zero-copy replication.
        /// We don't remove them when we delete last copy of source part because
        /// new part can use them.
        ctx->hardlinked_files.source_table_shared_id = ctx->source_part->storage.getTableSharedID();
        ctx->hardlinked_files.source_part_name = ctx->source_part->name;
        ctx->hardlinked_files.hardlinks_from_source_part = std::move(hardlinked_files);
        (*ctx->mutate_entry)->columns_written = ctx->recalculate_ttl_only
            ? 0 : ctx->storage_columns.size() - std::min(ctx->storage_columns.size(), ctx->updated_header.columns());

        ctx->new_data_part->checksums = ctx->source_part->checksums;
        ctx->new_data_part->invalidated_system_columns = ctx->source_part->invalidated_system_columns;

        /// The inherited checksums describe only the hardlinked files: the writer adds the files of the
        /// rewritten columns, whose streams may differ from the source part's (e.g. a `JSON` column).
        for (const auto & file_name : ctx->files_of_rewritten_columns)
            ctx->new_data_part->checksums.remove(file_name);

        /// Re-compress the data streams of RECOMPRESS COLUMN columns with their current codec,
        /// without deserializing the values. This must happen after the source checksums are copied
        /// above (so the recompressed files' checksums replace the stale ones) and after the
        /// hardlink loop (their files were excluded via files_to_skip and are written fresh here).
        /// `recompressed_streams` is shared across the columns so that a stream shared by several of
        /// them (the offsets stream of `Nested` siblings under `share_nested_offsets`) is rewritten
        /// exactly once, by the first column that reaches it.
        NameSet recompressed_streams;

        /// Pre-seed the shared-stream set with the on-disk streams that this mutation's own column
        /// output stream will write for the updated columns. A stream shared between a recompressed
        /// column and an updated sibling -- the offsets stream of `Nested` siblings under
        /// `share_nested_offsets`, where `n.a`/`n.b` share `n.size0` -- must be written only by that
        /// output stream. Otherwise `recompressColumnStreams` would rewrite it here and the later
        /// output stream would overwrite the same file, so the shared stream would end up under the
        /// updated sibling's codec and RECOMPRESS COLUMN of the other sibling would not actually
        /// recompress all of its stored streams. Seeding makes recompression skip such streams and
        /// leave them to the output stream, matching a fresh write of the part (which also writes a
        /// shared offsets stream exactly once).
        ///
        /// Resolve the streams via `getStreamCounts` -- the same computation `collectFilesOfRewrittenColumns`
        /// uses to decide which files the output stream produces -- over the columns the interpreter writes,
        /// resolved against the source part's checksums. This also covers an updated column that is not
        /// present in the source part yet, e.g. a `Nested` sibling `n.c` being materialized in the same
        /// mutation as a RECOMPRESS COLUMN of another sibling (created by `ADD COLUMN n.c ...` so old
        /// parts still lack it): the new sibling's own data streams do not resolve against the source
        /// part and are skipped, while its shared offsets stream does resolve (it was created by the
        /// existing siblings) and gets seeded, so recompression leaves it to the single output-stream
        /// writer. Iterating only `source_part->getColumns()` here would miss that shared stream.
        for (const auto & [stream_name, _] : MutationHelpers::getStreamCounts(ctx->new_data_part, ctx->source_part->checksums, ctx->updated_header.getNames()))
            recompressed_streams.insert(stream_name);

        for (const auto & column : ctx->columns_to_recompress)
        {
            recompressColumnStreams(
                *ctx->source_part,
                *ctx->new_data_part,
                column,
                ctx->metadata_snapshot,
                ctx->source_part->default_codec,
                *ctx->data->getSettings(),
                ctx->context->getReadSettings(),
                ctx->context->getWriteSettings(),
                ctx->need_sync,
                [&my_ctx = *ctx]() { my_ctx.checkOperationIsNotCanceled(); },
                recompressed_streams,
                ctx->new_data_part->checksums);
        }

        /// `finalizeMutatedPart` writes them again with the ranges of the values the new part reads.
        if (ctx->clears_block_columns)
        {
            for (const auto & file_name : MutationHelpers::getMinMaxFilesOfBlockColumns(*ctx->source_part))
                ctx->new_data_part->checksums.remove(file_name);
        }

        /// When the archive will not be hardlinked from source (packed_skip_index_archive_dirty),
        /// the inherited skp_idx.packed entry must not survive untouched into the new part's
        /// checksums: it points at a file that may not exist in the new part. Drop it up front;
        /// filterPackedSkipIndicesArchiveTo (drop-only path) or the writer (any other path)
        /// re-adds the entry with the correct size/hash if a fresh archive is produced, and if
        /// neither path produces one (e.g. ALTER UPDATE that moves the part fully to per-file
        /// layout) the new part legitimately has no archive at all.
        if (ctx->packed_skip_index_archive_dirty)
            ctx->new_data_part->checksums.remove(String(SKIP_INDICES_PACKED_FILENAME));

        /// We weed to remove checksums for dropped indices
        /// Strip any inherited per-substream skip-index checksum entries for indices that are
        /// either being dropped (no replacement) or recomputed (writer will repopulate, with a
        /// potentially different layout). Skipping this for recalc'd indices is fine when the
        /// new layout still uses the same per-file names because the writer overwrites the
        /// entry in-place, but breaks when the layout changes (per-file -> packed): in that
        /// case the writer never touches the per-file checksum and the stale entry would point
        /// at a file that doesn't exist in the new part.
        auto remove_per_substream_checksums = [&](const MergeTreeIndexPtr & index)
        {
            /// Strip the checksum of every substream present in the source (`getAllSubstreamsInPart`
            /// covers a stale legacy file too); a `getSubstreams`-only walk would leave a stale
            /// `.idx` checksum pointing at a file absent from the new part.
            for (const auto & index_substream : index->getAllSubstreamsInPart(
                     ctx->source_part->checksums, index->getFileName(), &ctx->source_part->getDataPartStorage()))
            {
                String stream_name = index->getFileName() + index_substream.suffix;

                /// Check for both original and hashed filenames
                auto actual_data_stream_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, index_substream.extension, ctx->source_part->checksums);
                if (actual_data_stream_name)
                    ctx->new_data_part->checksums.remove(*actual_data_stream_name + index_substream.extension);

                auto actual_mark_stream_name = IMergeTreeDataPart::getStreamNameOrHash(stream_name, ctx->mrk_extension, ctx->source_part->checksums);
                if (actual_mark_stream_name)
                    ctx->new_data_part->checksums.remove(*actual_mark_stream_name + ctx->mrk_extension);
            }
        };

        for (const auto & index : ctx->indices_to_drop)
            remove_per_substream_checksums(index);
        for (const auto & index : ctx->indices_to_recalc)
            remove_per_substream_checksums(index);
        for (const auto & index : ctx->text_indices_to_recalc)
            remove_per_substream_checksums(index);

        /// When DROP INDEX targets an index that lives inside skp_idx.packed there is no
        /// mutations pipeline (DROP INDEX commands never produce one), so no writer will
        /// rebuild the archive. We've already excluded the source archive from the hardlink
        /// loop above (files_to_skip), so the new part would be left without one. Rewrite the
        /// archive here by copying the surviving virtual files from source's archive into a
        /// fresh skp_idx.packed; if every entry belongs to a dropped index, skip the write so
        /// the new part has no archive at all.
        if (ctx->packed_skip_index_archive_dirty && !ctx->mutating_pipeline_builder.initialized())
        {
            if (const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&ctx->source_part->getDataPartStorage()))
            {
                disk_storage->filterPackedSkipIndicesArchiveTo(
                    ctx->dropped_skip_index_archive_file_names,
                    ctx->new_data_part->getDataPartStorage(),
                    ctx->context->getWriteSettings(),
                    ctx->context->getReadSettings(),
                    ctx->new_data_part->checksums,
                    ctx->need_sync);
            }
        }
        else if (!ctx->packed_skip_index_archive_dirty)
        {
            /// The archive is unchanged, so it is hardlinked into the new part (collectFilesToSkip
            /// only excludes skp_idx.packed when packed_skip_index_archive_dirty). On object-storage
            /// disks with a non-fake transaction the hardlink isn't committed until the part
            /// transaction commits, which happens after finalizeMutatedPart. With
            /// columns_and_secondary_indices_sizes_lazy_calculation=0 the eager size accounting runs
            /// before that commit; seed the new storage's reader from the source archive index so it
            /// can resolve packed virtual files. Mirrors filterPackedSkipIndicesArchiveTo and
            /// fillSkipIndicesChecksums.
            if (auto * new_disk_storage = dynamic_cast<DataPartStorageOnDiskBase *>(&ctx->new_data_part->getDataPartStorage()))
                new_disk_storage->seedSkipIndicesPackedReaderFrom(ctx->source_part->getDataPartStorage());
        }

        /// Column-only mutations normally keep the source part's codec. However, a part whose
        /// `default_compression_codec.txt` is missing has only an approximate recovered codec.
        /// Reusing that estimate here would make it a real write-path decision for the rewritten
        /// columns. Choose the codec from the current table and TTL policy instead, as the
        /// full-rewrite mutation path does. The part-wide codec remains approximate because the
        /// other columns are hardlinked from the source part.
        const bool codec_is_approximate = ctx->source_part->default_codec_is_approximate;
        ctx->is_explicit_recompression = false;
        if (codec_is_approximate)
        {
            auto part_compression_codec = ctx->data->getCompressionCodecForPart(
                ctx->metadata_snapshot, ctx->source_part->getBytesOnDisk(), ctx->source_part->ttl_infos, ctx->time_of_mutation);
            ctx->compression_codec = std::move(part_compression_codec.codec);
            ctx->is_explicit_recompression = part_compression_codec.is_explicit_recompression;
        }
        else
        {
            ctx->compression_codec = ctx->source_part->default_codec;
            ctx->is_explicit_recompression = isExplicitRecompression(
                ctx->metadata_snapshot->getRecompressionTTLs(), ctx->source_part->ttl_infos.recompression_ttl, ctx->time_of_mutation);
        }

        /// Record the chosen writer codec so that projections merged by the sub-merge in `MergeTask`
        /// (see the projection branch there) use the same codec. Its provenance remains approximate
        /// whenever the source part-wide value was approximate.
        ctx->new_data_part->default_codec = ctx->compression_codec;
        ctx->new_data_part->default_codec_is_approximate = codec_is_approximate;
        ctx->new_data_part->default_codec_is_explicit_recompression = ctx->is_explicit_recompression;

        if (ctx->mutating_pipeline_builder.initialized())
        {
            auto builder = std::make_unique<QueryPipelineBuilder>(std::move(ctx->mutating_pipeline_builder));
            PreparedSets::Subqueries subqueries;

            if (ctx->execute_ttl_type == ExecuteTTLType::NORMAL)
            {
                auto transform = std::make_shared<TTLTransform>(
                    ctx->context,
                    builder->getSharedHeader(),
                    *ctx->data,
                    ctx->metadata_snapshot,
                    ctx->new_data_part,
                    NamesAndTypesList{} /*expired_columns*/,
                    ctx->time_of_mutation,
                    true /*apply_ttl*/,
                    true /*force*/);
                subqueries = transform->getSubqueries();
                builder->addTransform(std::move(transform));
            }

            if (ctx->execute_ttl_type == ExecuteTTLType::RECALCULATE)
            {
                auto transform = std::make_shared<TTLCalcTransform>(ctx->context, builder->getSharedHeader(), *ctx->data, ctx->metadata_snapshot, ctx->new_data_part, ctx->time_of_mutation, true);
                subqueries = transform->getSubqueries();
                builder->addTransform(std::move(transform));
            }

            if (!subqueries.empty())
                builder = addCreatingSetsTransform(std::move(builder), std::move(subqueries), ctx->context);

            addIndicesRecalculationTransform(*builder, ctx);

            /// Some columns may be present in the interpreter output only for
            /// projection/index recalculation (e.g. CLEAR COLUMN provides a default
            /// value so that dependent projections are rebuilt correctly). Such columns
            /// must NOT be written to the main part – only the projection needs them.
            /// Filter the writer's column list to the columns that actually belong to
            /// the new part.
            NamesAndTypesList columns_for_writer;
            {
                UnorderedMapWithMemoryTracking<String, NameAndTypePair> new_part_columns;
                for (const auto & col : ctx->new_data_part->getColumns())
                    new_part_columns.emplace(col.name, col);
                for (const auto & col : ctx->updated_header.getNamesAndTypesList())
                    if (auto it = new_part_columns.find(col.name); it != new_part_columns.end())
                        columns_for_writer.push_back(it->second);
            }

            if (!ctx->recalculate_ttl_only)
            {
                ctx->out = std::make_shared<MergedColumnOnlyOutputStream>(
                    ctx->new_data_part,
                    ctx->data->getSettings(),
                    ctx->metadata_snapshot,
                    columns_for_writer,
                    std::vector<MergeTreeIndexPtr>(ctx->indices_to_recalc.begin(), ctx->indices_to_recalc.end()),
                    ctx->compression_codec,
                    ctx->source_part->index_granularity,
                    ctx->source_part->getBytesUncompressedOnDisk(),
                    static_cast<WrittenOffsetSubstreams *>(nullptr),
                    /*try_adaptive_codec=*/ !ctx->is_explicit_recompression,
                    /*external_packed_skip_indices_writer=*/ nullptr,
                    ctx->stream_base_manifest);
            }

            /// Carry surviving in-archive entries that aren't being recomputed into the writer's
            /// PackedFilesWriter before any block lands. Without this, the new archive would
            /// contain only the freshly-computed indices (writer side) and lose every preserved
            /// substream; CHECK TABLE still passes because the inherited skp_idx.packed checksum
            /// is removed above, but queries lose the index.
            if (!ctx->preserved_skip_index_archive_file_names.empty())
            {
                if (const auto * source_disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&ctx->source_part->getDataPartStorage()))
                {
                    auto out_typed = static_pointer_cast<MergedColumnOnlyOutputStream>(ctx->out);
                    out_typed->preloadPackedSkipIndicesArchive(*source_disk_storage, ctx->preserved_skip_index_archive_file_names);
                }
            }

            ctx->mutating_pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
            ctx->mutating_pipeline.setProgressCallback(ctx->progress_callback);
            /// Is calculated inside MergeProgressCallback.
            ctx->mutating_pipeline.disableProfileEventUpdate();
            ctx->mutating_executor = std::make_unique<PullingPipelineExecutor>(ctx->mutating_pipeline);

            ctx->projections_to_build = std::vector<ProjectionDescriptionRawPtr>{ctx->projections_to_recalc.begin(), ctx->projections_to_recalc.end()};

            part_merger_writer_task = std::make_unique<PartMergerWriter>(ctx, ctx->new_data_part->checksums);
        }
    }

    void finalize()
    {
        /// Files the writer produced for the mutated columns (populated below); kept out of the
        /// stale-file removal loop even if flagged for removal.
        NameSet written_files;

        if (ctx->mutating_executor)
        {
            ctx->mutating_executor.reset();
            ctx->mutating_pipeline.reset();
        }

        if (ctx->out)
        {
            auto out_mut = static_pointer_cast<MergedColumnOnlyOutputStream>(ctx->out);
            auto changed_checksums = out_mut->fillChecksums(ctx->new_data_part, ctx->new_data_part->checksums);

            /// Record every stream the writer just produced for the mutated columns.
            for (const auto & [file_name, _] : changed_checksums.files)
                written_files.insert(file_name);

            ctx->new_data_part->checksums.add(std::move(changed_checksums));

            /// Add checksums of projection parts that were rebuilt during this mutation.
            /// `MergedColumnOnlyOutputStream::fillChecksums` no longer adds them because that addition
            /// is redundant during vertical merge (`MergedBlockOutputStream::finalizePartAsync` adds
            /// them later). For mutations there is no such later step, so add them here.
            for (const auto & [projection_name, projection_part] : ctx->new_data_part->getProjectionParts())
            {
                if (projection_part->checksums.empty())
                    continue;
                ctx->new_data_part->checksums.addFile(
                    projection_name + ".proj",
                    projection_part->checksums.getTotalSizeOnDisk(),
                    projection_part->checksums.getTotalChecksumUInt128());
            }

            /// Remove orphan `<name>.proj` checksum entries inherited from the source part.
            /// Such an entry points at a directory missing from the new part, so the projection
            /// is marked broken on the next consistency-checking load (server startup or `ATTACH`).
            /// An inherited entry is an orphan when both hold:
            ///   1. the directory was not hardlinked into the new part, and
            ///   2. the rebuild produced no projection part (drop/throw mode).
            /// A projection that was rebuilt above is in `getProjectionParts()`, so this loop and the
            /// one above operate on disjoint sets and never fight over the same checksum entry.
            for (const auto & projection : ctx->metadata_snapshot->getProjections())
            {
                const auto projection_file = projection.getDirectoryName();
                if (ctx->files_to_skip.contains(projection_file)
                    && !ctx->new_data_part->getProjectionParts().contains(projection.name))
                    ctx->new_data_part->checksums.files.erase(projection_file);
            }

            /// The same for a declaration that could not be analyzed: `prepare` left its directory out of this
            /// part and nothing can rebuild it, so its inherited entry is always an orphan.
            for (const auto & projection_name : ctx->metadata_snapshot->projections.getUnavailableNames())
            {
                const auto projection_file = projection_name + ".proj";
                if (ctx->files_to_skip.contains(projection_file))
                    ctx->new_data_part->checksums.files.erase(projection_file);
            }

            auto new_columns_substreams = ctx->new_data_part->getColumnsSubstreams();
            if (!new_columns_substreams.empty())
            {
                auto changed_columns_substreams = out_mut->getColumnsSubstreams();
                new_columns_substreams = ColumnsSubstreams::merge(changed_columns_substreams, ctx->new_data_part->getColumnsSubstreams(), ctx->new_data_part->getColumns().getNames());
                ctx->new_data_part->setColumnsSubstreams(new_columns_substreams);
            }

            out_mut->finish(ctx->need_sync);
            ctx->out.reset();
        }

        /// `files_to_rename` may be a permutation (a chained rename collapses to the swap
        /// {a -> b, b -> a}), so a destination may also be a later source. Erase, then assign from an
        /// immutable snapshot: one pass would overwrite a destination before reading it.
        const auto & source_files = ctx->source_part->checksums.files;
        auto & files = ctx->new_data_part->checksums.files;

        /// A file the writer just produced must survive, even when flagged for removal.
        for (const auto & [rename_from, _] : ctx->files_to_rename)
            if (!written_files.contains(rename_from))
                files.erase(rename_from);

        /// `files` is not a valid source of values: `MergedColumnOnlyOutputStream::fillChecksums`
        /// erases entries from it.
        for (const auto & [rename_from, rename_to] : ctx->files_to_rename)
        {
            if (rename_to.empty() || written_files.contains(rename_to))
                continue;

            if (auto source_it = source_files.find(rename_from); source_it != source_files.end())
                files[rename_to] = source_it->second;
        }

        {
            /// So the read path can still prune with an index materialized over a column type the part
            /// has not materialized itself. Hardlinked indices keep the source part's record.
            std::vector<MergeTreeIndexPtr> rebuilt_indices(ctx->indices_to_recalc.begin(), ctx->indices_to_recalc.end());
            rebuilt_indices.insert(rebuilt_indices.end(), ctx->text_indices_to_recalc.begin(), ctx->text_indices_to_recalc.end());

            NameSet rebuilt_index_names;
            for (const auto & index : rebuilt_indices)
                rebuilt_index_names.insert(index->index.name);

            std::vector<String> hardlinked_index_names;
            for (const auto & index : ctx->metadata_snapshot->getSecondaryIndices())
                if (!rebuilt_index_names.contains(index.name) && !ctx->indices_to_drop_names.contains(index.name))
                    hardlinked_index_names.push_back(index.name);

            ctx->new_data_part->setSecondaryIndexColumnTypes(SecondaryIndexColumnTypes::compute(
                rebuilt_indices,
                hardlinked_index_names,
                ctx->new_data_part->getColumnsDescription(),
                ctx->source_part->getSecondaryIndexColumnTypes()));
        }

        MutationHelpers::finalizeMutatedPart(
            ctx->source_part,
            ctx->new_data_part,
            ctx->all_gathered_data,
            ctx->execute_ttl_type,
            ctx->compression_codec,
            ctx->context,
            ctx->metadata_snapshot,
            ctx->clears_block_columns,
            ctx->need_sync);
    }

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE,
        NEED_FINALIZE,

        SUCCESS
    };

    State state{State::NEED_PREPARE};
    MutationContextPtr ctx;
    MergedColumnOnlyOutputStreamPtr out;

    std::unique_ptr<PartMergerWriter> part_merger_writer_task{nullptr};
};

/*
 * Decorator that'll drop expired parts by replacing them with empty ones.
 * Main use case (only use case for now) is to decorate `MutateSomePartColumnsTask`,
 * which is used to recalculate TTL. If the part is expired, this class will replace it with
 * an empty one.
 *
 * Triggered when `ttl_only_drop_parts` is set and the only TTL is rows TTL.
 * */
class ExecutableTaskDropTTLExpiredPartsDecorator : public IExecutableTask
{
public:
    explicit ExecutableTaskDropTTLExpiredPartsDecorator(
        std::unique_ptr<IExecutableTask> executable_task_,
        MutationContextPtr ctx_
        )
        : executable_task(std::move(executable_task_)), ctx(ctx_) {}

    void onCompleted() override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] StorageID getStorageID() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] Priority getPriority() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }
    [[nodiscard]] String getQueryId() const override { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not implemented"); }

    bool executeStep() override
    {
        switch (state)
        {
            case State::NEED_EXECUTE:
            {
                if (executable_task->executeStep())
                    return true;

                if (isRowsMaxTTLExpired())
                    replacePartWithEmpty();

                state = State::SUCCESS;
                return true;
            }
            case State::SUCCESS:
            {
                return false;
            }
        }
        return false;
    }

    void cancel() noexcept override
    {
        executable_task->cancel();
    }

private:
    enum class State
    {
        NEED_EXECUTE,

        SUCCESS
    };

    State state{State::NEED_EXECUTE};

    std::unique_ptr<IExecutableTask> executable_task;
    MutationContextPtr ctx;

    [[nodiscard]] bool isRowsMaxTTLExpired() const
    {
        const auto ttl = ctx->new_data_part->ttl_infos.table_ttl;
        return ttl.max && ttl.max <= ctx->time_of_mutation;
    }

    void replacePartWithEmpty()
    {
        MergeTreePartInfo part_info = ctx->new_data_part->info;

        MergeTreePartition partition = ctx->new_data_part->partition;
        std::string part_name = ctx->new_data_part->getNewName(part_info);

        auto [mutable_empty_part, tmp_dir_holder] = ctx->data->createEmptyPart(part_info, partition, part_name, ctx->new_data_part->getMetadataSnapshot(), ctx->txn, std::nullopt);
        /// Drop the wrapped mutation's old part (living under tmp_mut_<part>) first, while its
        /// directory holder in ctx->temporary_directory_lock is still alive, so the old temp dir is
        /// never cleaned up without a temporary_parts entry (the lock-before-cleanup invariant). Only
        /// then install the new tmp_empty_<part> holder. The local tmp_dir_holder keeps tmp_empty_<part>
        /// registered across this reorder, so both directories stay protected at all times. Installing
        /// the holder keeps temporary_parts authoritative for every createEmptyPart caller (see
        /// createEmptyPart), so the entry outlives the physical tmp_empty_<part> directory.
        ctx->new_data_part = std::move(mutable_empty_part);
        ctx->temporary_directory_lock = std::move(tmp_dir_holder);
    }
};

MutateTask::MutateTask(
    FutureMergedMutatedPartPtr future_part_,
    StorageMetadataPtr metadata_snapshot_,
    MutationCommandsConstPtr commands_,
    MergeListEntry * mutate_entry_,
    time_t time_of_mutation_,
    ContextPtr context_,
    ReservationSharedPtr space_reservation_,
    TableLockHolder & table_lock_holder_,
    const MergeTreeTransactionPtr & txn,
    MergeTreeData & data_,
    MergeTreeDataMergerMutator & mutator_,
    PartitionActionBlocker & merges_blocker_)
    : ctx(std::make_shared<MutationContext>())
{
    ctx->data = &data_;
    ctx->mutator = &mutator_;
    ctx->merges_blocker = &merges_blocker_;
    ctx->holder = &table_lock_holder_;
    ctx->mutate_entry = mutate_entry_;
    ctx->commands = commands_;
    ctx->context = context_;
    ctx->time_of_mutation = time_of_mutation_;
    ctx->future_part = future_part_;
    ctx->metadata_snapshot = metadata_snapshot_;
    ctx->storage_snapshot = ctx->data->getStorageSnapshotWithoutData(ctx->metadata_snapshot, context_);
    ctx->space_reservation = space_reservation_;
    ctx->storage_columns = metadata_snapshot_->getColumns().getAllPhysical();
    ctx->txn = txn;
    ctx->source_part = ctx->future_part->parts[0];

    /// Lets the worker threads of long single-block steps (e.g. vector similarity index build) stop on cancellation.
    /// Same condition as `checkOperationIsNotCanceled`.
    auto mutation_cancelled = [merges_blocker = ctx->merges_blocker,
        partition_id = ctx->future_part->part_info.getPartitionId(),
        mutate_entry = ctx->mutate_entry]
    {
        /// Latched, so that a blocker released between two polls does not resurrect a cancelled read.
        if ((*mutate_entry)->is_cancelled.load(std::memory_order_relaxed))
            return true;

        if (merges_blocker->isCancelledForPartition(partition_id))
        {
            (*mutate_entry)->is_cancelled.store(true, std::memory_order_relaxed);
            return true;
        }

        return false;
    };
    (*ctx->mutate_entry)->thread_group->setQueryCancellationPredicates(
        mutation_cancelled,
        [mutation_cancelled]
        {
            if (mutation_cancelled())
                throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");
        });
}


bool MutateTask::execute()
{
    Stopwatch watch;
    SCOPE_EXIT({ ctx->execute_elapsed_ns += watch.elapsedNanoseconds(); });

    switch (state)
    {
        case State::NEED_PREPARE:
        {
            if (!prepare())
                return false;

            state = State::NEED_EXECUTE;
            return true;
        }
        case State::NEED_EXECUTE:
        {
            ctx->checkOperationIsNotCanceled();

            if (task->executeStep())
                return true;

            // The `new_data_part` is a shared pointer and must be moved to allow
            // part deletion in case it is needed in `MutateFromLogEntryTask::finalize`.
            //
            // `tryRemovePartImmediately` requires `std::shared_ptr::unique() == true`
            // to delete the part timely. When there are multiple shared pointers,
            // only the part state is changed to `Deleting`.
            //
            // Fetching a byte-identical part (in case of checksum mismatches) will fail with
            // `Part ... should be deleted after previous attempt before fetch`.
            setResultPart(std::exchange(ctx->new_data_part, nullptr));
            return false;
        }
    }
    return false;
}

void MutateTask::setResultPart(MergeTreeData::MutableDataPartPtr part)
{
    part->sync_before_commit = ctx->commit_records_removal;
    result_part = std::move(part);
    FailPointInjection::pauseFailPoint(FailPoints::merge_mutate_task_pause_after_part_handoff);
}

void MutateTask::cancel() noexcept
{
    (*ctx->mutate_entry)->is_cancelled.store(true, std::memory_order_relaxed);

    if (task)
        task->cancel();

    if (auto part = ctx->new_data_part ? ctx->new_data_part : result_part)
    {
        LOG_DEBUG(ctx->log, "Rolling back uncommitted part {} of a cancelled mutation", part->getDataPartStorage().getPartDirectory());
        /// The transaction is uncommitted, and on object storage its blobs are staged only there.
        tryUndoTransaction(part->getDataPartStorage());
        part->removeIfNeeded();
    }
}

void MutateTask::updateProfileEvents() const
{
    UInt64 total_elapsed_ms = (*ctx->mutate_entry)->watch.elapsedMilliseconds();
    UInt64 execute_elapsed_ms = ctx->execute_elapsed_ns / 1000000UL;

    ProfileEvents::increment(ProfileEvents::MutationTotalMilliseconds, total_elapsed_ms);
    ProfileEvents::increment(ProfileEvents::MutationExecuteMilliseconds, execute_elapsed_ms);
}

static bool canSkipConversionToNullable(const MergeTreeDataPartPtr & part, const StorageMetadataPtr & metadata_snapshot, const MutationCommand & command)
{
    if (command.type != MutationCommand::READ_COLUMN)
        return false;

    /// A column that the table declares in its own right (e.g. `a.size0` next to an `Array` column `a`)
    /// is matched only by the column stored under that name, never by a same-named subcolumn.
    auto part_column = part->tryGetColumnForTable(command.column_name, metadata_snapshot->getColumns());
    if (!part_column)
        return false;

    /// For ALTER MODIFY COLUMN from 'Type' to 'Nullable(Type)' we can skip mutation and
    /// apply only metadata conversion. But it doesn't work for custom serialization.
    const auto * to_nullable = typeid_cast<const DataTypeNullable *>(command.data_type.get());
    if (!to_nullable)
        return false;

    if (!part_column->type->equals(*to_nullable->getNestedType()))
        return false;

    auto serialization = part->getSerialization(command.column_name);
    if (serialization->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
        return false;

    /// We need to rewrite statistics because they have different serialization with nullable type.
    /// `column_desc` can be `nullptr` if the column was concurrently dropped from the metadata
    /// snapshot used here (mutation commands and metadata can drift apart under concurrent ALTERs).
    /// Skip this optimization in that case; the normal mutation path will surface the error.
    const auto * column_desc = metadata_snapshot->getColumns().tryGet(command.column_name);
    fiu_do_on(FailPoints::mt_mutate_task_can_skip_conversion_to_nullable_force_null_column_desc, { column_desc = nullptr; });
    if (!column_desc || !column_desc->statistics.empty())
        return false;

    return true;
}

static bool canSkipConversionToVariant(const MergeTreeDataPartPtr & part, const StorageMetadataPtr & metadata_snapshot, const MutationCommand & command)
{
    if (command.type != MutationCommand::READ_COLUMN)
        return false;

    auto part_column = part->tryGetColumnForTable(command.column_name, metadata_snapshot->getColumns());
    if (!part_column)
        return false;

    /// For ALTER MODIFY COLUMN with Variant extension (like 'Variant(T1, T2)' to 'Variant(T1, T2, T3, ...)')
    /// we can skip mutation and apply only metadata conversion.
    return isVariantExtension(part_column->type, command.data_type);
}

/// A write is discarded if a later drop of the same task removes its column and no current column or subcolumn has its name.
static std::vector<bool> getCommandsDiscardedByLaterDrop(const MutationCommands & commands, const StorageMetadataPtr & metadata_snapshot)
{
    std::vector<bool> discarded(commands.size(), false);
    const auto & columns = metadata_snapshot->getColumns();
    NameSet dropped_later;
    auto is_dropped = [&](const String & name)
    { return dropped_later.contains(name) && !columns.hasColumnOrSubcolumn(GetColumnsOptions::All, name); };
    for (size_t i = commands.size(); i > 0; --i)
    {
        const auto & command = commands[i - 1];
        if (command.type == MutationCommand::DROP_COLUMN && !command.clear)
            dropped_later.insert(command.column_name);
        else if (command.type == MutationCommand::RENAME_COLUMN)
            dropped_later.clear();
        else if ((command.type == MutationCommand::READ_COLUMN && !command.read_for_patch)
                 || command.type == MutationCommand::MATERIALIZE_COLUMN)
            discarded[i - 1] = is_dropped(command.column_name);
        else if (command.type == MutationCommand::UPDATE)
        {
            auto alter = command.ast();
            discarded[i - 1] = alter && alter->update_assignments && !alter->update_assignments->children.empty()
                && std::ranges::all_of(alter->update_assignments->children, [&](const ASTPtr & child)
                    { return is_dropped(child->as<ASTAssignment &>().column_name); });
        }
    }
    return discarded;
}

static bool canSkipMutationCommandForPart(
    const MergeTreeDataPartPtr & part,
    const StorageMetadataPtr & metadata_snapshot,
    const AlterConversionsPtr & alter_conversions,
    const MutationCommand & command,
    const ContextPtr & context)
{
    /// The partition ids of a command scoped with `IN PARTITION` are resolved once, when the mutation
    /// entry is created or loaded (`MergeTreeData::resolvePartitionIdsOfScopedCommands`), and they are
    /// the source of truth here. A partition expression is arbitrary user SQL and may evaluate to a
    /// different partition later - re-evaluating it per part would let the set of parts the mutation
    /// rewrites diverge from the one the pending on-the-fly reads have already been answering from.
    /// The expression is re-evaluated below only for an entry whose ids are not resolved.
    if (command.has_partition && command.partition_ids)
    {
        if (!command.partition_ids->contains(part->info.getPartitionId()))
            return true;
    }
    else if (auto alter = command.ast())
    {
        if (alter->partition)
        {
            auto command_partition_id = part->storage.getPartitionIDFromQuery(ASTPtr(alter->partition), context);
            if (part->info.getPartitionId() != command_partition_id)
                return true;
        }
        else if (alter->partitions)
        {
            bool part_in_partitions = false;
            for (const auto & partition_ast : alter->partitions->children)
            {
                auto command_partition_id = part->storage.getPartitionIDFromQuery(partition_ast, context);
                if (part->info.getPartitionId() == command_partition_id)
                {
                    part_in_partitions = true;
                    break;
                }
            }
            if (!part_in_partitions)
                return true;
        }
    }

    /// APPLY PATCHES command is handled separately.
    if (command.type == MutationCommand::APPLY_PATCHES)
        return true;

    if (command.isClearOfBlockColumns(*metadata_snapshot) && !MutationHelpers::storesBlockColumns(*part))
        return true;

    if (command.type == MutationCommand::APPLY_DELETED_MASK && !part->hasLightweightDelete())
        return true;

    /// A part created before an ADD COLUMN has no stream to recompress. Similarly, a queued
    /// recompression can outlive its physical target after a later DROP COLUMN or conversion to
    /// ALIAS / EPHEMERAL. In both cases, skip it rather than sending a compact part through the
    /// whole-part rewrite, which would unnecessarily re-serialize every other stored column with
    /// its current codec.
    ///
    /// The stream this part still stores is also stale when the column was dropped and then
    /// re-added under the same name: the drop is a not-yet-applied alter conversion for this part,
    /// so the read path already substitutes the default value for it
    /// (`injectRequiredColumnsRecursively`). Recompressing that stream would keep the pre-drop
    /// bytes alive under the new column definition, so skip the recompression there as well - the
    /// pending drop removes the stream anyway.
    if (command.type == MutationCommand::Type::RECOMPRESS_COLUMN)
    {
        const bool share_nested = (*part->storage.getSettings())[MergeTreeSetting::share_nested_offsets];

        if (!part->getColumnsDescription().has(command.column_name)
            || !metadata_snapshot->getColumns().hasPhysical(command.column_name)
            || (alter_conversions && alter_conversions->isColumnDropped(command.column_name, share_nested)))
            return true;
    }

    if (canSkipConversionToNullable(part, metadata_snapshot, command))
        return true;

    if (canSkipConversionToVariant(part, metadata_snapshot, command))
        return true;

    return false;
}

namespace
{
/// Calculate the set of indices which should be recalculated and dropped during mutation.
/// Also wraps the input stream into additional expression stream
void updateIndicesToRecalculateAndDrop(std::shared_ptr<MutationContext> & ctx)
{
    const MergeTreeDataPartPtr & source_part = ctx->source_part;
    QueryPipelineBuilder & builder = ctx->mutating_pipeline_builder;
    const StorageMetadataPtr & metadata_snapshot = ctx->metadata_snapshot;

    /// Checks if columns used in skipping indexes modified.
    const auto & index_factory = MergeTreeIndexFactory::instance();
    ASTPtr indices_recalc_expr_list = make_intrusive<ASTExpressionList>();
    const auto & indices = metadata_snapshot->getSecondaryIndices();
    bool is_per_file_part_storage = isPerFilePartStorage(source_part->getDataPartStorage());

    /// DROP INDEX commands do not go through the mutations interpreter (they live in
    /// for_file_renames), so ctx->indices_to_drop_names (normally filled by the interpreter) is
    /// empty when DROP INDEX is the only command. Pull DROP_INDEX targets out of commands_for_part
    /// here so the rest of this function (and downstream files_to_skip / archive-filter logic)
    /// can rely on indices_to_drop_names as the single source of truth.
    for (const auto & cmd : ctx->commands_for_part)
    {
        if (cmd.type == MutationCommand::Type::DROP_INDEX)
            ctx->indices_to_drop_names.insert(cmd.column_name);
    }

    /// The indices over `_block_number` and `_block_offset`, which `CLEAR COLUMN` of these columns removes.
    if (ctx->clears_block_columns)
    {
        for (const auto & cmd : ctx->for_file_renames)
        {
            if (cmd.type == MutationCommand::Type::DROP_INDEX)
                ctx->indices_to_drop_names.insert(cmd.column_name);
        }
    }

    for (const auto & index : indices)
    {
        if (ctx->indices_to_drop_names.contains(index.name))
        {
            ctx->indices_to_drop.insert(index_factory.get(metadata_snapshot, index, *ctx->data->getSettings()));
            continue;
        }

        bool need_recalculate = ctx->materialized_indices.contains(index.name)
            || (!is_per_file_part_storage && source_part->hasSecondaryIndex(index.name, ctx->metadata_snapshot));

        if (need_recalculate)
        {
            bool inserted = false;
            auto index_ptr = index_factory.get(metadata_snapshot, index, *ctx->data->getSettings());

            /// Inert indices (a removed index type kept only for attach compatibility) have no data
            /// and cannot be recomputed. Carry them forward untouched instead of aggregating them,
            /// otherwise the mutation loops forever failing to build the index.
            if (index_ptr->isInert())
                continue;

            if (dynamic_cast<const MergeTreeIndexText *>(index_ptr.get()))
                inserted = ctx->text_indices_to_recalc.insert(index_ptr).second;
            else
                inserted = ctx->indices_to_recalc.insert(index_ptr).second;

            if (inserted)
            {
                ASTPtr expr_list = index.expression_list_ast->clone();
                for (const auto & expr : expr_list->children)
                    indices_recalc_expr_list->children.push_back(expr->clone());
            }
        }
    }

    /// Drop the standalone orphan `skp_idx_*` files left by parts corrupted by the released #109595
    /// bug (on disk, missing from `checksums.txt`) instead of hardlinking them forward: the
    /// some-columns / `DROP INDEX` path cannot rebuild the index, so the index becomes absent here
    /// (valid; `MATERIALIZE INDEX` rebuilds it). Only full (non-packed) Wide storage holds orphans.
    if (isFullPartStorage(source_part->getDataPartStorage()) && isWidePart(source_part))
    {
        for (const auto & index : indices)
        {
            auto index_ptr = index_factory.get(metadata_snapshot, index, *ctx->data->getSettings());
            if (index_ptr->isInert())
                continue;

            const bool present_on_disk = hasAnyIndexFileOnDisk(
                *index_ptr, source_part, ctx->metadata_snapshot, index.name, ctx->mrk_extension);
            if (!present_on_disk)
                continue;
            const bool resolvable_from_checksums = isIndexResolvableFromOwnFiles(
                *index_ptr, source_part, ctx->metadata_snapshot, *ctx->data->getSettings(), index.name);
            if (resolvable_from_checksums)
                continue;

            /// Walk every substream any version of the index could have written (`getPotentialSubstreams`
            /// covers minmax's legacy `.idx` and a text index's `.pos` the current definition does not
            /// write), taking only the extension it declares. A file registered in `checksums.txt` is not
            /// an orphan: index names can share an on-disk name, and the registered owner may be an
            /// index this same mutation drops, so it is absent from the post-drop metadata.
            const String file_name = index_ptr->getFileName();
            for (const auto & index_substream : index_ptr->getPotentialSubstreams())
            {
                const String stream_name = file_name + index_substream.suffix;
                auto collect = [&](const String & extension)
                {
                    if (IMergeTreeDataPart::getStreamNameOrHash(stream_name, extension, source_part->checksums))
                        return;
                    if (auto actual = IMergeTreeDataPart::getStreamNameOrHash(
                            stream_name, extension, source_part->getDataPartStorage()))
                        ctx->orphan_skip_index_files.insert(*actual + extension);
                };

                collect(index_substream.extension);
                collect(ctx->mrk_extension);
            }
        }
    }

    /// The packed skip-index archive is a single file holding several indices' data. If at least
    /// one index inside the archive is being recomputed or dropped, we cannot preserve a subset
    /// of the archive by hardlinking it: the new writer must rewrite skp_idx.packed from scratch
    /// and therefore needs every surviving index that lives inside the archive in indices_to_recalc.
    /// On the other hand, a mutation that only touches per-file indices (or materializes a brand
    /// new index that isn't packed) leaves the archive untouched.
    const auto * source_disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&source_part->getDataPartStorage());

    if (source_disk_storage)
    {
        /// DROP INDEX removes the index from metadata before the mutation runs, so ctx->indices_to_drop
        /// (set of shared_ptr keyed off current metadata) stays empty here. Probe the source archive
        /// directly for each dropped name across the union of substream/extension patterns used by
        /// all skip-index types. This both detects archive_dirty for drop-only mutations and yields
        /// the exact in-archive filenames the filter must remove (avoiding a prefix collision when
        /// two indices share a getIndexFileName prefix, e.g. `a` and `a.b` with `escape_index_filenames` = 0).
        static const std::array<String, 5> known_substream_suffixes = {"", ".dct", ".pst", ".pos", ".dl"};
        static const std::array<String, 2> known_index_extensions = {".idx2", ".idx"};
        const bool escape_filenames = ctx->metadata_snapshot->escape_index_filenames;

        /// Exact in-archive filenames owned by the surviving indices, so a speculative suffix never
        /// claims one of them. Ownership comes from each survivor's own `getSubstreams` and only for
        /// the extension it declares; over-claiming would protect, and so leak, a dropped index's
        /// file.
        ///
        /// Only an index that is itself packed can own a member of this archive, and the test has to
        /// be on the survivor rather than on the candidate filename: in a collision the survivor's
        /// speculative name and the dropped index's real member are the same string, so asking
        /// whether that string is in the archive is always true exactly when it matters.
        NameSet surviving_index_owned_files;
        for (const auto & index : ctx->metadata_snapshot->getSecondaryIndices())
        {
            if (ctx->indices_to_drop_names.contains(index.name))
                continue;

            auto surviving_index = index_factory.get(ctx->metadata_snapshot, index, *ctx->data->getSettings());
            if (!source_part->isSkipIndexInPackedArchive(*surviving_index))
                continue;

            const String surviving_file_name = surviving_index->getFileName();
            for (const auto & substream : surviving_index->getSubstreams())
            {
                surviving_index_owned_files.insert(surviving_file_name + substream.suffix + substream.extension);
                /// An upgraded part may still carry minmax's legacy `.idx` for a `.idx2` substream.
                if (substream.extension == ".idx2")
                    surviving_index_owned_files.insert(surviving_file_name + substream.suffix + ".idx");
                surviving_index_owned_files.insert(surviving_file_name + substream.suffix + ctx->mrk_extension);
            }
        }

        for (const auto & idx_name : ctx->indices_to_drop_names)
        {
            const String idx_file_name = getIndexFileName(idx_name, escape_filenames);
            for (const auto & sub : known_substream_suffixes)
            {
                for (const auto & ext : known_index_extensions)
                {
                    const String candidate = idx_file_name + sub + ext;
                    if (surviving_index_owned_files.contains(candidate))
                        continue;
                    if (source_disk_storage->isFileInPackedSkipIndicesArchive(candidate))
                        ctx->dropped_skip_index_archive_file_names.insert(candidate);
                }
                const String mrk_candidate = idx_file_name + sub + ctx->mrk_extension;
                if (surviving_index_owned_files.contains(mrk_candidate))
                    continue;
                if (source_disk_storage->isFileInPackedSkipIndicesArchive(mrk_candidate))
                    ctx->dropped_skip_index_archive_file_names.insert(mrk_candidate);
            }
        }

        /// archive_dirty: source's skp_idx.packed cannot be hardlinked into the new part,
        /// either because a virtual file inside it is being dropped / recomputed, OR because the
        /// writer in the new part may produce a fresh archive on its own and would otherwise
        /// truncate the source's inode. The second case fires when packing is enabled in the
        /// current settings and the mutation will run at least one packable skip-index
        /// aggregator (text indices are never packed; see MergeTreeDataPartWriterOnDisk::
        /// initSkipIndices). The writer creates skp_idx.packed lazily on the first substream
        /// that decides to pack, which can happen even if no source-archive member is in the
        /// recalc set (e.g. the threshold was raised and a per-file source index now fits
        /// inside the archive).
        const bool source_has_archive = source_disk_storage->hasSkipIndicesPackedArchive();
        const bool writer_can_open_archive =
            (*ctx->data->getSettings())[MergeTreeSetting::packed_skip_index_max_bytes] > 0
            && !ctx->indices_to_recalc.empty();

        /// An unsupported archive cannot be updated, so it would keep granules of the old data.
        bool archive_dirty = !ctx->dropped_skip_index_archive_file_names.empty()
            || (source_has_archive && writer_can_open_archive)
            || source_disk_storage->hasUnsupportedSkipIndicesPackedArchive();
        if (!archive_dirty)
            for (const auto & idx : ctx->indices_to_recalc)
                if (source_part->isSkipIndexInPackedArchive(*idx)) { archive_dirty = true; break; }

        if (archive_dirty)
        {
            ctx->packed_skip_index_archive_dirty = true;

            /// Collect exact in-archive filenames for every surviving (not dropped, not
            /// recalc'd) index that lives inside the source archive. The writer will pre-load
            /// these bytes into its PackedFilesWriter so the new archive contains them without
            /// needing the index's columns in the mutation pipeline (which only carries the
            /// columns the interpreter chose to read).
            NameSet already_in_recalc;
            for (const auto & p : ctx->indices_to_recalc) already_in_recalc.insert(p->index.name);
            for (const auto & p : ctx->text_indices_to_recalc) already_in_recalc.insert(p->index.name);

            for (const auto & index : indices)
            {
                if (ctx->indices_to_drop_names.contains(index.name))
                    continue;
                if (already_in_recalc.contains(index.name))
                    continue;

                auto index_ptr = index_factory.get(metadata_snapshot, index, *ctx->data->getSettings());
                const String file_name = index_ptr->getFileName();
                /// Probe what the source actually holds, not the writer's `getSubstreams`, so a
                /// legacy `.idx` member is pre-loaded into the rebuilt archive.
                for (const auto & sub : index_ptr->getAllSubstreamsInPart(
                         source_part->checksums, file_name, &source_part->getDataPartStorage()))
                {
                    const String data = file_name + sub.suffix + sub.extension;
                    if (source_disk_storage->isFileInPackedSkipIndicesArchive(data))
                        ctx->preserved_skip_index_archive_file_names.insert(data);
                    const String mrk = file_name + sub.suffix + ctx->mrk_extension;
                    if (source_disk_storage->isFileInPackedSkipIndicesArchive(mrk))
                        ctx->preserved_skip_index_archive_file_names.insert(mrk);
                }
            }
        }
    }

    if ((!ctx->indices_to_recalc.empty() || !ctx->text_indices_to_recalc.empty()) && builder.initialized())
    {
        /// We can update only one column, but some skip idx expression may depend on several
        /// columns (c1 + c2 * c3). It works because this stream was created with help of
        /// MutationsInterpreter which knows about skip indices and stream 'in' already has
        /// all required columns.
        /// TODO move this logic to single place.
        ctx->indices_recalc_expr_list = indices_recalc_expr_list;
    }
}
}

bool MutateTask::prepare()
{
    FailPointInjection::pauseFailPoint(FailPoints::mt_mutate_task_pause_in_prepare);
    fiu_do_on(FailPoints::mutate_task_random_sleep_in_prepare,
    {
        /// Deliberate fault injection for stress tests: widen the window between an ALTER and the
        /// part rewrite, so concurrent queries routinely read parts the mutation has not rewritten
        /// yet. The delay is bounded, so tests that wait for mutations finish only a little later.
        sleepForMilliseconds(thread_local_rng() % 3000);
    });

    ProfileEvents::increment(ProfileEvents::MutationTotalParts);
    ctx->checkOperationIsNotCanceled();

    if (ctx->future_part->parts.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to mutate {} parts, not one. "
            "This is a bug.", ctx->future_part->parts.size());

    ctx->commit_records_removal = ctx->txn || ctx->data->transactions_enabled.load(std::memory_order_relaxed);

    ctx->num_mutations = std::make_unique<CurrentMetrics::Increment>(CurrentMetrics::PartMutation);

    /// A mutation never adds rows, so an empty source part yields an empty one with no marks to
    /// share. A null manifest disables every claim site of this mutation at once, including the
    /// ones that run before the writer.
    if (ctx->source_part->isEmpty())
        ctx->stream_base_manifest = nullptr;

    auto max_partition_blocks = std::make_shared<PartitionIdToMaxBlock>();
    max_partition_blocks->emplace(ctx->future_part->part_info.getPartitionId(), ctx->future_part->part_info.getMutationVersion());

    MergeTreeData::IMutationsSnapshot::Params params
    {
        .metadata_version = ctx->metadata_snapshot->getMetadataVersion(),
        .min_part_metadata_version = ctx->source_part->getMetadataVersion(),
        .min_part_data_versions = nullptr,
        .max_mutation_versions = std::move(max_partition_blocks),
        .need_data_mutations = false,
        .need_alter_mutations = true,
        .need_patch_parts = true,
    };

    auto mutations_snapshot = ctx->data->getMutationsSnapshot(params);
    auto alter_conversions = MergeTreeData::getAlterConversionsForPart(ctx->source_part, mutations_snapshot, ctx->context
#if CLICKHOUSE_CLOUD
        , nullptr
#endif
    );
    auto context_for_reading = Context::createCopy(ctx->context);

    /// Allow mutations to work when force_index_by_date or force_primary_key is on.
    context_for_reading->setSetting("force_index_by_date", false);
    context_for_reading->setSetting("force_primary_key", false);
    context_for_reading->setSetting("apply_mutations_on_fly", false);
    /// Skip using large sets in KeyCondition
    context_for_reading->setSetting("use_index_for_in_with_subqueries_max_values", 100000);
    /// disable parallel replicas for mutations
    context_for_reading->setSetting("enable_parallel_replicas", false);
    /// A mutation reads its source part; a distributed plan would rebuild the read over every part of the table.
    context_for_reading->setSetting("make_distributed_plan", false);

    const auto discarded_by_later_drop = getCommandsDiscardedByLaterDrop(*ctx->commands, ctx->metadata_snapshot);
    for (size_t i = 0; i < ctx->commands->size(); ++i)
    {
        const auto & command = (*ctx->commands)[i];
        if (!discarded_by_later_drop[i] && !canSkipMutationCommandForPart(ctx->source_part, ctx->metadata_snapshot, alter_conversions, command, context_for_reading))
            ctx->commands_for_part.emplace_back(command);
    }

    ctx->clears_block_columns = MutationHelpers::hasClearOfBlockColumns(ctx->commands_for_part, *ctx->metadata_snapshot);

    auto updated_columns_in_patches = alter_conversions->getColumnsUpdatedInPatches();

    for (const auto & name : updated_columns_in_patches)
    {
        GetColumnsOptions options = GetColumnsOptions::AllPhysical;
        auto column = ctx->storage_snapshot->tryGetColumn(options.withVirtuals(VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader), name);

        /// Skip updated column if it was dropped from the table.
        if (!column)
            continue;

        ctx->commands_for_part.push_back(MutationCommand
        {
            .type = MutationCommand::READ_COLUMN,
            .column_name = name,
            .data_type = column->type,
            .read_for_patch = true,
        });
    }

    /// Coalesce before splitting so a `DROP` or `RENAME` that the split omits
    /// remains a grouping barrier. Keep file-rename planning based on the
    /// original commands, including one `UPDATE` entry per original command.
    const auto merge_tree_settings = ctx->data->getSettings();
    const UInt64 max_coalescing_commands = (*merge_tree_settings)[MergeTreeSetting::max_row_mask_update_coalescing_commands];
    const UInt64 max_coalescing_ast_bytes = (*merge_tree_settings)[MergeTreeSetting::max_row_mask_update_coalescing_ast_bytes];
    const UInt64 max_coalescing_keys = (*merge_tree_settings)[MergeTreeSetting::max_row_mask_update_coalescing_keys];
    const UInt64 max_coalescing_key_bytes = (*merge_tree_settings)[MergeTreeSetting::max_row_mask_update_coalescing_key_bytes];
    bool can_coalesce_row_mask_updates = (*merge_tree_settings)[MergeTreeSetting::enable_row_mask_update_coalescing]
        && max_coalescing_commands && max_coalescing_ast_bytes && max_coalescing_keys > 1 && max_coalescing_key_bytes
        && ctx->commands_for_part.size() > 1
        && ctx->commands_for_part.size() <= max_coalescing_commands
        && isWidePart(ctx->source_part)
        && isFullPartStorage(ctx->source_part->getDataPartStorage())
        && !MutationHelpers::hasDynamicColumnsWithoutRecordedSubstreams(ctx->source_part)
        && !MutationHelpers::haveMutationsOfDynamicColumns(ctx->source_part, ctx->commands_for_part, ctx->metadata_snapshot->getColumns())
        && !context_for_reading->getSettingsRef()[Setting::max_bytes_in_set];
    if (can_coalesce_row_mask_updates)
    {
        /// Copying the command list for part-local execution must stay bounded.
        UInt64 input_bytes = 0;
        for (const auto & command : ctx->commands_for_part)
        {
            if (command.ast_text.size() > max_coalescing_ast_bytes - input_bytes)
            {
                can_coalesce_row_mask_updates = false;
                break;
            }
            input_bytes += command.ast_text.size();
        }
    }
    MutationCommands coalesced_commands;
    const MutationCommands * commands_for_execution = &ctx->commands_for_part;
    if (can_coalesce_row_mask_updates)
    {
        coalesced_commands = MutationHelpers::coalesceSingletonRowMaskUpdates(
            ctx->commands_for_part, context_for_reading, ctx->metadata_snapshot,
            ColumnsDescription(ctx->source_part->getColumns()), max_coalescing_keys, max_coalescing_key_bytes);
        if (coalesced_commands.size() != ctx->commands_for_part.size())
        {
            commands_for_execution = &coalesced_commands;
            LOG_TRACE(ctx->log, "Coalesced row-mask updates for part {} (mutation commands {} -> {})",
                ctx->source_part->name, ctx->commands_for_part.size(), coalesced_commands.size());
        }
    }

    const auto check_operation_is_not_cancelled = [&my_ctx = *ctx](const Progress &) { my_ctx.checkOperationIsNotCanceled(); };
    const auto cancel_mutate_entry = [&my_ctx = *ctx] { (*my_ctx.mutate_entry)->is_cancelled.store(true, std::memory_order_relaxed); };

    auto is_storage_touched = isStorageTouchedByMutations(
        ctx->source_part,
        mutations_snapshot,
        ctx->metadata_snapshot,
        *commands_for_execution,
        context_for_reading,
        check_operation_is_not_cancelled,
        cancel_mutate_entry
    );

    ctx->changes_storage_type = ctx->source_part->getDataPartStorage().getType() != ctx->future_part->part_format.storage_type;

    /// The no-op fast path clones every file by hardlink/path-share, which only works within one storage type;
    /// a storage-type change must fall through to the full rewrite.
    if (!is_storage_touched.any_rows_affected && !ctx->changes_storage_type)
    {
        NameSet files_to_copy_instead_of_hardlinks;
        auto settings_ptr = ctx->data->getSettings();
        /// In zero-copy replication checksums file path in s3 (blob path) is used for zero copy locks in ZooKeeper. If we will hardlink checksums file, we will have the same blob path
        /// and two different parts (source and new mutated part) will use the same locks in ZooKeeper. To avoid this we copy checksums.txt to generate new blob path.
        /// Example:
        ///     part: all_0_0_0/checksums.txt -> /s3/blobs/shjfgsaasdasdasdasdasdas
        ///     locks path in zk: /zero_copy/tbl_id/s3_blobs_shjfgsaasdasdasdasdasdas/replica_name
        ///                                         ^ part name don't participate in lock path
        /// In case of full hardlink we will have:
        ///     part: all_0_0_0_1/checksums.txt -> /s3/blobs/shjfgsaasdasdasdasdasdas
        ///     locks path in zk: /zero_copy/tbl_id/s3_blobs_shjfgsaasdasdasdasdasdas/replica_name
        /// So we need to copy to have a new name
        bool copy_checksumns = ctx->data->supportsReplication() && (*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && ctx->source_part->isStoredOnRemoteDiskWithZeroCopySupport();
        if (copy_checksumns)
            files_to_copy_instead_of_hardlinks.insert(IMergeTreeDataPart::FILE_FOR_REFERENCES_CHECK);

        /// The UNIQUE KEY commit rewrites it in place.
        if (ctx->metadata_snapshot->hasUniqueKey())
            files_to_copy_instead_of_hardlinks.insert("checksums.txt");

        LOG_TRACE(ctx->log, "Part {} doesn't change up to mutation version {}", ctx->source_part->name, ctx->future_part->part_info.mutation);

        IDataPartStorage::ClonePartParams clone_params
        {
            .txn = ctx->txn, .hardlinked_files = &ctx->hardlinked_files,
            .copy_instead_of_hardlink = (*settings_ptr)[MergeTreeSetting::always_use_copy_instead_of_hardlinks],
            .files_to_copy_instead_of_hardlinks = std::move(files_to_copy_instead_of_hardlinks),
            .keep_metadata_version = true,
            .temporary_data = ctx->context->getTempDataOnDisk(),
        };

        MergeTreeData::MutableDataPartPtr part;
        scope_guard lock;

        {
            std::tie(part, lock) = ctx->data->cloneAndLoadDataPart(
                ctx->source_part, "tmp_clone_", ctx->future_part->part_info, ctx->metadata_snapshot, clone_params, ctx->context->getReadSettings(), ctx->context->getWriteSettings(), true/*must_on_same_disk*/);
            part->getDataPartStorage().beginTransaction();
            if (auto max_bytes_to_buffer = (*ctx->data->getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part])
                part->getDataPartStorage().setTemporaryDataForTransaction(ctx->context->getTempDataOnDisk(), max_bytes_to_buffer);
            ctx->temporary_directory_lock = std::move(lock);
        }

        /// No longer shared with the source, so zero-copy replication must not keep their blobs for it.
        if (ctx->metadata_snapshot->hasUniqueKey())
        {
            const bool sync = settings_ptr->needSyncPart(ctx->source_part->rows_count, ctx->source_part->getBytesOnDisk());
            DeleteBitmapFileOps::removeClonedBitmaps(*part, sync);
            ctx->hardlinked_files.hardlinks_from_source_part.erase(DeleteBitmapFileOps::PACKED_FILE_NAME);
        }

        ProfileEvents::increment(ProfileEvents::MutationUntouchedParts);
        setResultPart(std::move(part));
        return false;
    }

    if (is_storage_touched.all_rows_affected)
    {
        bool has_only_delete_commands = std::ranges::all_of(ctx->commands_for_part, [](const auto & command)
        {
            return command.type == MutationCommand::DELETE;
        });

        /// The part is replaced by an empty one without an interpreter call, so the rows deleted by each command are counted here.
        /// The counts are best effort: if the rows cannot be counted, the part is replaced all the same, and the commands report 0.
        const bool count_affected_rows = has_only_delete_commands
            && std::ranges::all_of(*commands_for_execution, [](const auto & command) { return command.command_identifier.has_value(); });

        std::optional<VectorWithMemoryTracking<UInt64>> deleted_rows_by_command;
        if (count_affected_rows)
            deleted_rows_by_command = tryCountDeletedRowsOfFullyDeletedPart(
                ctx->source_part, mutations_snapshot, *alter_conversions, *commands_for_execution, context_for_reading, check_operation_is_not_cancelled);

        if (has_only_delete_commands)
        {
            if (deleted_rows_by_command)
            {
                for (size_t i = 0; i < deleted_rows_by_command->size(); ++i)
                    addAffectedRows(
                        ctx->affected_rows_of_empty_part, *(*commands_for_execution)[i].command_identifier, (*deleted_rows_by_command)[i]);
            }

            LOG_TRACE(ctx->log,
                "Part {} is fully deleted, creating empty part with mutation version {}",
                ctx->source_part->name, ctx->future_part->part_info.mutation);

            auto [empty_part, tmp_dir_holder] = ctx->data->createEmptyPart(
                ctx->future_part->part_info,
                ctx->source_part->partition,
                ctx->future_part->name,
                ctx->source_part->getMetadataSnapshot(),
                ctx->txn,
                /*patch_part_index=*/ std::nullopt);

            /// Keep the temporary-directory holder alive until the part is renamed/committed, so
            /// the in-memory `temporary_parts` entry outlives the physical `tmp_empty_<part>`
            /// directory, keeping the holder authoritative for every createEmptyPart caller.
            ctx->temporary_directory_lock = std::move(tmp_dir_holder);

            ProfileEvents::increment(ProfileEvents::MutationCreatedEmptyParts);
            setResultPart(std::move(empty_part));
            return false;
        }
    }

    LOG_TRACE(ctx->log, "Mutating part {} to mutation version {}", ctx->source_part->name, ctx->future_part->part_info.mutation);

    /// We must read with one thread because it guarantees that output stream will be sorted.
    /// Disable all settings that can enable reading with several streams.
    /// NOTE: isStorageTouchedByMutations() above is done without this settings because it
    /// should be ok to calculate count() with multiple streams.
    context_for_reading->setSetting("max_streams_to_max_threads_ratio", 1);
    context_for_reading->setSetting("max_threads", 1);
    context_for_reading->setSetting("allow_asynchronous_read_from_io_pool_for_merge_tree", false);
    context_for_reading->setSetting("max_streams_for_merge_tree_reading", Field(0));
    context_for_reading->setSetting("read_from_filesystem_cache_if_exists_otherwise_bypass_cache", 1);
    context_for_reading->setSetting("read_from_distributed_cache_if_exists_otherwise_bypass_cache", 1);

    /// The lossy-codec dependency guard ran in `MergeTreeData::checkMutationIsPossible` when the
    /// `ALTER` was accepted, but the recompression resolves the codec from the table metadata again
    /// here, at execution time, and a `MODIFY COLUMN ... CODEC(...)` / `ADD INDEX` / `ADD PROJECTION`
    /// executed in between can have invalidated that validation (e.g. a queued `RECOMPRESS COLUMN x`
    /// followed by `MODIFY COLUMN x CODEC(SZ3(...))` would otherwise rewrite `x` lossily while its
    /// dependents keep describing the old values). Re-run the guard against the same metadata
    /// snapshot the recompression uses, restricted to the dependents this part actually has or this task
    /// builds (a task combining several mutations computes them from the pre-recompression values). A failure
    /// leaves the mutation failed and retried (visible in `system.mutations`); it proceeds once the
    /// metadata is fixed, or can be killed.
    for (const auto & command : ctx->commands_for_part)
        if (command.type == MutationCommand::Type::RECOMPRESS_COLUMN)
            ctx->data->checkLossyRecompressionIsPossible(
                command.column_name, ctx->metadata_snapshot, ctx->source_part.get(), alter_conversions, &ctx->commands_for_part);

    const bool materialize_ttl_recalculate_only = (*merge_tree_settings)[MergeTreeSetting::materialize_ttl_recalculate_only];
    const bool ttl_only_drop_parts = (*merge_tree_settings)[MergeTreeSetting::ttl_only_drop_parts];
    const bool suitable_for_ttl_optimization = ctx->metadata_snapshot->hasOnlyRowsTTL() && ttl_only_drop_parts;
    ctx->recalculate_ttl_only = materialize_ttl_recalculate_only && MutationHelpers::canRecalculateTTLWithoutRewritingData(
        ctx->source_part, ctx->future_part->part_format, ctx->metadata_snapshot, ctx->commands_for_part, *alter_conversions);

    FailPointInjection::pauseFailPoint(FailPoints::mt_mutate_task_pause_after_ttl_mode_selection);

    /// Check upfront whether projections need rebuilding — if so, the
    /// recalculate-only shortcut cannot be used and we need the full
    /// split-and-modify path. This avoids creating the interpreter twice.
    if (ctx->recalculate_ttl_only && MutationHelpers::mustRebuildProjection(ctx->source_part, ctx->metadata_snapshot))
        ctx->recalculate_ttl_only = false;

    /// The recalculate-only path is taken only when every command is `MATERIALIZE TTL`, so it never recompresses.
    NameSet columns_to_recompress;
    if (ctx->recalculate_ttl_only)
    {
        ctx->for_interpreter = ctx->commands_for_part;
    }
    else
    {
        MutationHelpers::splitAndModifyMutationCommands(
            ctx->source_part,
            ctx->metadata_snapshot,
            alter_conversions,
            ctx->commands_for_part,
            ctx->for_interpreter,
            ctx->for_file_renames,
            columns_to_recompress,
            ctx->recompress_rewrites_whole_part,
            suitable_for_ttl_optimization,
            materialize_ttl_recalculate_only,
            ctx->future_part->part_format.storage_type,
            ctx->num_for_file_renames_from_commands,
            ctx->log,
            ctx->context);
    }

    if (commands_for_execution != &ctx->commands_for_part)
    {
        ctx->for_interpreter.clear();
        MutationCommands unused_file_renames;
        /// Coalescing only merges row-mask updates, so the recompression decisions of the call above stay valid.
        NameSet unused_columns_to_recompress;
        bool unused_recompress_rewrites_whole_part = false;
        size_t unused_num_file_renames_from_commands = 0;
        MutationHelpers::splitAndModifyMutationCommands(
            ctx->source_part,
            ctx->metadata_snapshot,
            alter_conversions,
            *commands_for_execution,
            ctx->for_interpreter,
            unused_file_renames,
            unused_columns_to_recompress,
            unused_recompress_rewrites_whole_part,
            suitable_for_ttl_optimization,
            materialize_ttl_recalculate_only,
            ctx->future_part->part_format.storage_type,
            unused_num_file_renames_from_commands,
            ctx->log,
            ctx->context);
    }

    ctx->stage_progress = std::make_unique<MergeStageProgress>(1.0);

    bool lightweight_delete_mode = false;

    if (!ctx->for_interpreter.empty())
    {
        /// Always disable filtering in mutations: we want to read and write all rows because for updates we rewrite only some of the
        /// columns and preserve the columns that are not affected, but after the update all columns must have the same number of row
        MutationsInterpreter::Settings settings(true);
        settings.apply_deleted_mask = false;
        settings.merge_tree_settings = merge_tree_settings;
        /// A storage-type change forces a full rewrite (no cross-storage hardlinks), so the interpreter
        /// must emit every column, not just the updated ones (else the writer fails with "Not found column").
        if (ctx->changes_storage_type)
            settings.return_all_columns = true;

        ctx->interpreter = std::make_unique<MutationsInterpreter>(
            *ctx->data, ctx->source_part, alter_conversions,
            ctx->metadata_snapshot, ctx->for_interpreter,
            ctx->metadata_snapshot->getColumns().getNamesOfPhysical(), context_for_reading, settings);

        ctx->materialized_indices = ctx->interpreter->grabMaterializedIndices();
        ctx->indices_to_drop_names = ctx->interpreter->grabDroppedIndices();
        ctx->materialized_statistics = ctx->interpreter->grabMaterializedStatistics();
        ctx->materialized_projections = ctx->interpreter->grabMaterializedProjections();

        ctx->mutating_pipeline_builder = ctx->interpreter->execute();
        /// TTL inputs remain in the pipeline header, but none of them are written in recalc-only mode.
        if (!ctx->recalculate_ttl_only)
            ctx->updated_header = ctx->interpreter->getUpdatedHeader();
        ctx->progress_callback = MergeProgressCallback(
            (*ctx->mutate_entry)->ptr(),
            ctx->watch_prev_elapsed,
            *ctx->stage_progress,
            [&my_ctx = *ctx]() { my_ctx.checkOperationIsNotCanceled(); });

        lightweight_delete_mode = ctx->updated_header.has(RowExistsColumn::name);
        /// If under the condition of lightweight delete mode with rebuild option, add projections again here as we can only know
        /// the condition as early as from here.
        if (lightweight_delete_mode
            && (*ctx->data->getSettings())[MergeTreeSetting::lightweight_mutation_projection_mode] == LightweightMutationProjectionMode::REBUILD)
        {
            for (const auto & projection : ctx->metadata_snapshot->getProjections())
            {
                if (!ctx->source_part->hasProjection(projection.name) && !ctx->source_part->hasUnloadedProjection(projection.name))
                    continue;

                ctx->materialized_projections.insert(projection.name);
            }
        }
    }

    /// Same rationale as `MergeTreeData::loadDataPart`: the per-part `SingleDiskVolume` lives for the
    /// mutated part's lifetime, so create it in the dedicated arena. `build()` re-enters the arena for
    /// the part object; the mutation planning below (column transforms, projection/statistics
    /// collections, file lists, task construction) is transient and stays on the default per-CPU arenas.
    VolumePtr single_disk_volume;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        single_disk_volume = std::make_shared<SingleDiskVolume>("volume_" + ctx->future_part->name, ctx->space_reservation->getDisk(), 0);
    }
    ctx->disk = single_disk_volume->getDisk();

    String tmp_part_dir_name = TEMP_DIRECTORY_PREFIX + ctx->future_part->name;

    /// The name is deterministic, so claim it and reclaim a leftover of an interrupted mutation.
    ctx->temporary_directory_lock = ctx->data->claimTemporaryPartDirectory(ctx->disk, tmp_part_dir_name);

    auto builder = ctx->data->getDataPartBuilder(ctx->future_part->name, single_disk_volume, tmp_part_dir_name, getReadSettings(), PartDirIntent::CreateFresh);
    builder.withPartFormat(ctx->future_part->part_format);
    builder.withPartInfo(ctx->future_part->part_info);

    ctx->new_data_part = std::move(builder).build();
    ctx->new_data_part->object_shared_data_serialization_version = ctx->data->chooseObjectSharedDataSerializationVersion(
        ctx->source_part->getTotalColumnsSize().data_uncompressed,
        /*is_insert =*/false,
        /*projection =*/nullptr);
    ctx->new_data_part->getDataPartStorage().beginTransaction();
    if (auto max_bytes_to_buffer = (*ctx->data->getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part])
        ctx->new_data_part->getDataPartStorage().setTemporaryDataForTransaction(ctx->context->getTempDataOnDisk(), max_bytes_to_buffer);

    ctx->new_data_part->uuid = ctx->future_part->uuid;
    ctx->new_data_part->is_temp = true;
    ctx->new_data_part->ttl_infos = ctx->source_part->ttl_infos;

    /// Keep the source granularity properties while the part type survives the mutation (e.g. a
    /// legacy part with non-adaptive granularity must stay non-adaptive). When the mutation
    /// changes the part type, the new part must keep the granularity info of its own type, set by
    /// the part constructor: the mark type encodes the part type in the marks file extension, and
    /// a `Wide` part written with the source's `Compact` extension (e.g. per-column `.cmrk4`
    /// files) is detected as `Compact` on the next load from disk and breaks.
    if (ctx->new_data_part->getType() == ctx->source_part->getType())
        ctx->new_data_part->index_granularity_info = ctx->source_part->index_granularity_info;

    /// Decided once here and reused for the task selection below, so that the column list of the new
    /// part cannot disagree with the task that fills it.
    const bool rewrites_all_columns = !ctx->recalculate_ttl_only && MutationHelpers::rewritesAllPartColumns(
        ctx->source_part, ctx->commands_for_part, ctx->metadata_snapshot->getColumns(), ctx->interpreter.get(),
        ctx->future_part->part_format.storage_type, ctx->recompress_rewrites_whole_part);

    auto [new_columns, new_infos, new_columns_substreams] = ctx->recalculate_ttl_only
        ? std::make_tuple(ctx->source_part->getColumns(), ctx->source_part->getSerializationInfos(), ctx->source_part->getColumnsSubstreams())
        : MutationHelpers::getColumnsForNewDataPart(
            ctx->source_part, ctx->updated_header, ctx->storage_columns, ctx->metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader).getNamesAndTypesList(),
            ctx->source_part->getSerializationInfos(), ctx->for_interpreter, ctx->for_file_renames,
            ctx->num_for_file_renames_from_commands, rewrites_all_columns, ctx->changes_storage_type);

    /// A whole-part rewrite re-serializes every column of the new part with its current codec from the
    /// table metadata, not only the recompression target, so a metadata-only `MODIFY COLUMN ...
    /// CODEC(...)` of another column piggybacks on it. The lossy-codec dependency guard above ran only
    /// for the target column; run it for every column the rewrite writes, or a lossy codec queued on a
    /// non-target column would rewrite that column while its dependents (or the partition / sorting
    /// key) keep describing the pre-rewrite values. Keyed off the final `rewritesAllPartColumns`
    /// decision, which can also be forced by reasons unrelated to `RECOMPRESS COLUMN` (a storage
    /// format change, an interpreter affecting all columns). `new_columns` already carries the pending
    /// renames, so a renamed column is validated under the name it is written with. A failure leaves
    /// the mutation failed and retried, the same as the re-validation of the target above.
    ///
    /// Both checks also take the indices and projections the interpreter actually builds: the commands it
    /// receives are not only the ones of the task (e.g. the whole-part rewrite converts a column whose type
    /// is changed by a pending `MODIFY COLUMN`, and the interpreter rebuilds the indices and projections that
    /// depend on it from the values as they were before the recompression), so the guard above, which
    /// sees only the task commands, could skip an absent dependent that is built here.
    if (std::ranges::any_of(ctx->commands_for_part, [](const auto & command) { return command.type == MutationCommand::Type::RECOMPRESS_COLUMN; }))
    {
        if (rewrites_all_columns)
        {
            for (const auto & column : new_columns)
            {
                try
                {
                    ctx->data->checkLossyRecompressionIsPossible(
                        column.name, ctx->metadata_snapshot, ctx->source_part.get(), alter_conversions, &ctx->commands_for_part,
                        &ctx->materialized_indices, &ctx->materialized_projections);
                }
                catch (Exception & e)
                {
                    e.addMessage("RECOMPRESS COLUMN rewrites part {} as a whole and re-serializes every stored column, "
                        "including `{}`, with its current codec", ctx->source_part->name, column.name);
                    throw;
                }
            }
        }
        else
        {
            for (const auto & command : ctx->commands_for_part)
                if (command.type == MutationCommand::Type::RECOMPRESS_COLUMN)
                    ctx->data->checkLossyRecompressionIsPossible(
                        command.column_name, ctx->metadata_snapshot, ctx->source_part.get(), alter_conversions, &ctx->commands_for_part,
                        &ctx->materialized_indices, &ctx->materialized_projections);
        }
    }

    /// A part cannot be left with no columns: it could not be loaded or read.
    if (new_columns.empty())
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "Cannot mutate part {}: none of its columns ({}) would remain, because the table does not have them "
            "or the mutation removes them. Empty parts are not allowed",
            ctx->source_part->name, fmt::join(ctx->source_part->getColumns().getNames(), ", "));

    ctx->new_data_part->setColumns(new_columns, new_infos,
        ctx->recalculate_ttl_only ? ctx->source_part->getMetadataVersion() : ctx->metadata_snapshot->getMetadataVersion());
    if (!new_columns_substreams.empty())
        ctx->new_data_part->setColumnsSubstreams(new_columns_substreams);
    ctx->new_data_part->partition.assign(ctx->source_part->partition);

    /// Re-home the part-lifetime metadata assigned above (partition, ttl_infos) into the dedicated
    /// arena; `setColumns` / `setColumnsSubstreams` already self-scope. Everything below is transient
    /// mutation planning and deliberately stays on the default per-CPU arenas.
    ctx->new_data_part->moveMetadataToDedicatedArena();

    /// Don't change granularity type while mutating subset of columns
    ctx->mrk_extension = ctx->source_part->index_granularity_info.mark_type.getFileExtension();

    const auto data_settings = ctx->data->getSettings();
    ctx->need_sync = ctx->commit_records_removal
        || data_settings->needSyncPart(ctx->source_part->rows_count, ctx->source_part->getBytesOnDisk());
    ctx->execute_ttl_type = ExecuteTTLType::NONE;

    if (ctx->mutating_pipeline_builder.initialized())
        ctx->execute_ttl_type = MutationHelpers::shouldExecuteTTL(ctx->metadata_snapshot, ctx->interpreter->getColumnDependencies());

    if (ctx->execute_ttl_type == ExecuteTTLType::NORMAL)
        MutationHelpers::dropTTLInfosOfChangedInputs(
            ctx->new_data_part->ttl_infos, *ctx->metadata_snapshot, ctx->interpreter->getColumnsChangedByCommands());

    /// As a merge does, drop the stored TTL applied times without the setting, but only if `ttl.txt` is written again.
    /// A hardlinked `ttl.txt` keeps them, so the part in memory must keep them too.
    if (!(*data_settings)[MergeTreeSetting::persist_ttl_merge_times] && (rewrites_all_columns || ctx->execute_ttl_type != ExecuteTTLType::NONE))
    {
        ctx->new_data_part->ttl_infos.delete_ttl_applied_at = 0;
        ctx->new_data_part->ttl_infos.group_by_ttl_applied_at = 0;
        ctx->new_data_part->ttl_infos.recompression_ttl_applied_at = 0;
    }

    if ((*ctx->data->getSettings())[MergeTreeSetting::exclude_deleted_rows_for_part_size_in_merge] && lightweight_delete_mode)
    {
        /// This mutation contains lightweight delete and we need to count the deleted rows,
        /// Reset existing_rows_count of new data part to 0 and it will be updated while writing _row_exists column
        ctx->count_lightweight_deleted_rows = true;
    }
    else
    {
        ctx->count_lightweight_deleted_rows = false;

        /// Only if storage type does not change we can be sure that number of rows will not be changed.
        if (!ctx->changes_storage_type)
            ctx->new_data_part->existing_rows_count = ctx->source_part->existing_rows_count.value_or(ctx->source_part->rows_count);
    }

    /// All columns from part are changed and may be some more that were missing before in part
    /// Also currently mutations of types with dynamic subcolumns in Wide part are possible only by
    /// rewriting the whole part.
    if (rewrites_all_columns)
    {
        /// In case of replicated merge tree with zero copy replication
        /// Here ClickHouse claims that this new part can be deleted in temporary state without unlocking the blobs
        /// The blobs have to be removed along with the part, this temporary part owns them and does not share them yet.
        ctx->new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;

        bool drop_expired_parts = suitable_for_ttl_optimization && !materialize_ttl_recalculate_only;
        if (drop_expired_parts)
            task = std::make_unique<ExecutableTaskDropTTLExpiredPartsDecorator>(std::make_unique<MutateAllPartColumnsTask>(ctx), ctx);
        else
            task = std::make_unique<MutateAllPartColumnsTask>(ctx);

        ProfileEvents::increment(ProfileEvents::MutationAllPartColumns);
    }
    else /// TODO: check that we modify only non-key columns in this case.
    {
        updateIndicesToRecalculateAndDrop(ctx);

        auto lightweight_mutation_projection_mode = (*ctx->data->getSettings())[MergeTreeSetting::lightweight_mutation_projection_mode];
        bool lightweight_delete_drops_projections =
            lightweight_mutation_projection_mode == LightweightMutationProjectionMode::DROP
            || lightweight_mutation_projection_mode == LightweightMutationProjectionMode::THROW;

        std::vector<ProjectionDescriptionRawPtr> projections_to_skip;

        bool should_create_projections = !(lightweight_delete_mode && lightweight_delete_drops_projections);
        /// Under lightweight delete mode, if option is drop, projections_to_recalc should be empty.
        if (should_create_projections)
        {
            ctx->projections_to_recalc = MutationHelpers::getProjectionsToRecalculate(
                ctx->source_part,
                ctx->metadata_snapshot,
                ctx->materialized_projections);

            /// It would be built from the stored values of the block columns, which the mutation removes with the projection.
            if (ctx->clears_block_columns)
                std::erase_if(ctx->projections_to_recalc, [](const auto * projection) { return MutationHelpers::usesBlockColumns(*projection); });

            projections_to_skip.assign(ctx->projections_to_recalc.begin(), ctx->projections_to_recalc.end());
        }
        else
        {
            for (const auto & projection : ctx->metadata_snapshot->getProjections())
                projections_to_skip.emplace_back(&projection);
        }

        ctx->stats_to_recalc = MutationHelpers::getStatisticsToRecalculate(ctx->metadata_snapshot, ctx->materialized_statistics);

        auto all_indices_to_recalc = ctx->indices_to_recalc;
        all_indices_to_recalc.insert(ctx->text_indices_to_recalc.begin(), ctx->text_indices_to_recalc.end());

        /// The carried indices are the COMPLEMENT of what collectFilesToSkip excludes: everything
        /// neither recalculated nor dropped keeps its existing files, so its bases stay occupied.
        {
            NameSet rewritten_index_names = ctx->indices_to_drop_names;
            for (const auto & index : all_indices_to_recalc)
                rewritten_index_names.insert(index->index.name);
            for (const auto & index : ctx->indices_to_drop)
                rewritten_index_names.insert(index->index.name);

            const auto & index_factory = MergeTreeIndexFactory::instance();
            for (const auto & index : ctx->metadata_snapshot->getSecondaryIndices())
            {
                if (rewritten_index_names.contains(index.name))
                    continue;
                auto index_ptr = index_factory.get(ctx->metadata_snapshot, index, *ctx->data->getSettings());
                if (index_ptr->isInert())
                    continue;
                MutationHelpers::registerCarriedSkipIndexBases(ctx->stream_base_manifest, index_ptr, ctx->source_part);
            }
        }

        ctx->files_to_skip = MutationHelpers::collectFilesToSkip(
            ctx->source_part,
            ctx->new_data_part,
            all_indices_to_recalc,
            ctx->indices_to_drop,
            ctx->mrk_extension,
            projections_to_skip,
            ctx->packed_skip_index_archive_dirty);

        ctx->files_of_rewritten_columns = MutationHelpers::collectFilesOfRewrittenColumns(
            ctx->source_part,
            ctx->new_data_part,
            ctx->updated_header,
            updated_columns_in_patches,
            ctx->mrk_extension);
        ctx->files_to_skip.insert(ctx->files_of_rewritten_columns.begin(), ctx->files_of_rewritten_columns.end());

        /// Skip the corrupted-part orphan files (see `MutationContext::orphan_skip_index_files`);
        /// `collectFilesToSkip` cannot reach them since they are absent from `checksums.txt`.
        ctx->files_to_skip.insert(ctx->orphan_skip_index_files.begin(), ctx->orphan_skip_index_files.end());

        /// Columns that are only recompressed (RECOMPRESS COLUMN) must not be hardlinked from the
        /// source part, otherwise `recompressColumnStreams` would overwrite the shared inode. Add
        /// their data streams to `files_to_skip` and record the columns for the task to recompress.
        /// Columns that are also rewritten by the interpreter are excluded (the rewrite already
        /// applies the current codec).
        ///
        /// Iterate in the part's stored-column order rather than over `columns_to_recompress`, whose
        /// iteration order (it is a `NameSet`) is unspecified. This makes the arbitration of a stream
        /// shared by several of the recompressed columns deterministic: with `share_nested_offsets`
        /// the `Nested` siblings `n.a`/`n.b` share one `n.size0` offsets stream, and it is rewritten
        /// exactly once by the first column that reaches it (see `recompressed_streams`). Processing
        /// the columns in stored order makes the first sibling in that order own the shared stream,
        /// matching how a fresh write of the part assigns it, instead of an arbitrary hash-set order.
        for (const auto & column : ctx->new_data_part->getColumns())
        {
            if (!columns_to_recompress.contains(column.name))
                continue;

            if (ctx->updated_header.has(column.name))
                continue;

            ctx->columns_to_recompress.push_back(column);
            for (const auto & file : getColumnDataStreamFileNames(*ctx->source_part, column))
                ctx->files_to_skip.insert(file);
            MutationHelpers::registerRecompressedColumnBases(
                ctx->stream_base_manifest, ctx->source_part, ctx->new_data_part, column);
        }

        /// `finalizeMutatedPart` writes them again: writing through a hardlink would change the source part.
        if (ctx->clears_block_columns)
            ctx->files_to_skip.merge(MutationHelpers::getMinMaxFilesOfBlockColumns(*ctx->source_part));

        /// A declaration that could not be analyzed has no `ProjectionDescription`, so nothing above can decide
        /// whether its data still matches the rows this mutation rewrites. Leave it out of the new part when a
        /// writer runs; without one no row changes. `MutateSomePartColumnsTask::finalize` drops its stale entry.
        if (ctx->mutating_pipeline_builder.initialized() && !ctx->recalculate_ttl_only)
        {
            for (const auto & projection_name : ctx->metadata_snapshot->projections.getUnavailableNames())
                ctx->files_to_skip.insert(projection_name + ".proj");
        }

        ctx->files_to_rename = MutationHelpers::collectFilesForRenames(
            ctx->metadata_snapshot,
            ctx->source_part,
            ctx->new_data_part,
            ctx->updated_header,
            ctx->for_file_renames,
            updated_columns_in_patches,
            ctx->mrk_extension,
            ctx->stream_base_manifest);

        MutationHelpers::registerCarriedColumnBases(
            ctx->stream_base_manifest,
            ctx->source_part,
            ctx->new_data_part,
            ctx->updated_header,
            ctx->files_to_skip,
            ctx->files_to_rename);

        /// The UNIQUE KEY commit writes the result's bitmaps.
        if (ctx->metadata_snapshot->hasUniqueKey())
            ctx->files_to_rename.emplace_back(DeleteBitmapFileOps::PACKED_FILE_NAME, "");

        /// In case of replicated merge tree with zero copy replication
        /// Here ClickHouse has to follow the common procedure when deleting new part in temporary state
        /// Some of the files within the blobs are shared with source part, some belongs only to the part
        /// Keeper has to be asked with unlock request to release the references to the blobs
        ctx->new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::ASK_KEEPER;

        bool drop_expired_parts = suitable_for_ttl_optimization && !materialize_ttl_recalculate_only;
        if (drop_expired_parts)
            task = std::make_unique<ExecutableTaskDropTTLExpiredPartsDecorator>(std::make_unique<MutateSomePartColumnsTask>(ctx), ctx);
        else
            task = std::make_unique<MutateSomePartColumnsTask>(ctx);

        ProfileEvents::increment(ProfileEvents::MutationSomePartColumns);
    }

    LOG_TRACE(ctx->log, "Mutate task prepared");

    return true;
}

const HardlinkedFiles & MutateTask::getHardlinkedFiles() const
{
    return ctx->hardlinked_files;
}

AffectedRowsByMutationCommandsMap MutateTask::getAffectedRows() const
{
    /// The rows affected by each command in cases where the mutation is executed with/without the mutation interpreter
    ///
    ///   How the part is mutated                 | `interpreter` | `affected_rows_of_empty_part`       | Result
    ///   ----------------------------------------+---------------+-------------------------------------+------------------------------
    ///   No rows affected, the part is cloned    | null          | empty                               | empty
    ///   All rows deleted by `DELETE` commands,  | null          | counted in `prepare`                | `affected_rows_of_empty_part`
    ///   the part is replaced by an empty one    |               |                                     |
    ///   Only metadata or files are changed      | null          | empty                               | empty
    ///   Otherwise                               | set           | empty                               | counted by `interpreter`
    if (ctx->interpreter)
        return ctx->interpreter->getAffectedRows();
    return ctx->affected_rows_of_empty_part;
}
}
