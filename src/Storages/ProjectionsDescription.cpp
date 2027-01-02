#include <Storages/ProjectionsDescription.h>
#include <DataTypes/DataTypeString.h>

#include <base/sort.h>
#include <Access/AccessControl.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/FailPoint.h>
#include <Common/SessionTimezoneBlockerInThread.h>
#include <Common/iota.h>
#include <Common/quoteString.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/ValidationUtils.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>
#include <Planner/PlannerProjection.h>
#include <Planner/PlannerProjectionAnalysis.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Transforms/PlanSquashingTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/SubcolumnCodecs.h>

#include <algorithm>
#include <ranges>

namespace DB
{

namespace FailPoints
{
    extern const char projection_calculation_ignore_lightweight_delete_mask[];
}

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ILLEGAL_PROJECTION;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_PROJECTION_IN_TABLE;
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TYPE_MISMATCH;
}

namespace Setting
{
    extern const SettingsBool cast_keep_nullable;
}

namespace MergeTreeSetting
{

extern const MergeTreeSettingsUInt64 index_granularity_bytes;
extern const MergeTreeSettingsBool add_minmax_index_for_numeric_columns;
extern const MergeTreeSettingsBool add_minmax_index_for_string_columns;
extern const MergeTreeSettingsBool add_minmax_index_for_temporal_columns;
extern const MergeTreeSettingsBool add_minmax_index_for_block_number_column;
extern const MergeTreeSettingsBool add_minmax_index_for_block_offset_column;

}

bool ProjectionDescription::providesColumn(const String & column_name, const ColumnsDescription & table_columns) const
{
    bool stored = false;
    if (table_columns.hasPhysical(column_name))
    {
        stored = sample_block.findByName(column_name) != nullptr;
    }
    else if (auto column_in_table = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
             column_in_table && column_in_table->isSubcolumn())
    {
        /// A subcolumn of a table column is provided only by the same column of the projection, which stores
        /// the column itself in place of its subcolumns (see `fillProjectionDescriptionByQuery`).
        const auto * column_in_projection = sample_block.findByName(column_in_table->getNameInStorage());
        stored = column_in_projection && column_in_projection->type->tryGetSubcolumnType(column_in_table->getSubcolumnName());
    }
    else
    {
        stored = sample_block.findColumnOrSubcolumnByName(column_name).has_value();
    }
    return stored || metadata->virtuals.has(column_name);
}

bool ProjectionDescription::isPrimaryKeyColumnPossiblyWrappedInFunctions(const ASTPtr & node) const
{
    const String column_name = node->getColumnName();

    for (const auto & key_name : metadata->getPrimaryKeyColumns())
        if (column_name == key_name)
            return true;

    if (const auto * func = node->as<ASTFunction>())
        if (func->arguments->children.size() == 1)
            return isPrimaryKeyColumnPossiblyWrappedInFunctions(func->arguments->children.front());

    return false;
}


ProjectionDescription ProjectionDescription::clone() const
{
    ProjectionDescription other;
    if (definition_ast)
        other.definition_ast = definition_ast->clone();
    if (query_ast)
        other.query_ast = query_ast->clone();

    other.name = name;
    other.type = type;
    other.required_columns = required_columns;
    other.stored_expressions = stored_expressions;
    other.sample_block = sample_block;
    other.sample_block_for_keys = sample_block_for_keys;
    other.metadata = metadata;
    other.key_size = key_size;
    other.primary_key_max_column_name = primary_key_max_column_name;
    other.partition_value_indices = partition_value_indices;
    other.with_parent_part_offset = with_parent_part_offset;
    other.with_block_number = with_block_number;
    other.with_block_offset = with_block_offset;
    other.index = index;
    other.settings_changes = settings_changes;
    other.has_index_granularity_overrides = has_index_granularity_overrides;
    if (where_clause_ast)
        other.where_clause_ast = where_clause_ast->clone();

    return other;
}

ProjectionsDescription ProjectionsDescription::clone() const
{
    ProjectionsDescription other;
    for (const auto & projection : projections)
        other.add(projection.clone());
    for (const auto & definition_ast : unavailable)
        other.addUnavailable(definition_ast->clone());

    return other;
}

bool ProjectionDescription::operator==(const ProjectionDescription & other) const
{
    return name == other.name
        && definition_ast->formatIgnoringRedundantParentheses() == other.definition_ast->formatIgnoringRedundantParentheses();
}

namespace
{

/// Fake storage which stands in for the missing `FROM` clause of a projection query
/// when the projection metadata is built.
///
/// It has the name of `system.one`, which is what a `SELECT` without a `FROM` clause reads from anyway.
class StorageProjectionSource final : public IStorage
{
public:
    StorageProjectionSource(const ColumnsDescription & columns_description, VirtualColumnsDescription virtuals)
        : IStorage({DatabaseCatalog::SYSTEM_DATABASE, "one"})
    {
        StorageInMemoryMetadata storage_metadata;
        storage_metadata.setColumns(columns_description);
        storage_metadata.setVirtuals(std::move(virtuals));
        setInMemoryMetadata(storage_metadata);
    }

    std::string getName() const override { return "ProjectionSource"; }

    /// The storage is not a table of the catalog, it only borrows the name of `system.one`, so the
    /// row policies and the `additional_table_filters` of that name must not be applied to it: they
    /// would change the metadata of the projection.
    bool isSyntheticDataSource() const override { return true; }

    bool supportsSubcolumns() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }
};

/// Collects processed data from the projection pipeline into a single chunk,
/// Enforces that projections cannot increase the number of rows beyond the original input.
class ProjectionDataSink final : public ISink
{
public:
    ProjectionDataSink(SharedHeader header, size_t max_rows_allowed_)
        : ISink(std::move(header))
        , max_rows_allowed(max_rows_allowed_)
    {
    }

    String getName() const override { return "ProjectionDataSink"; }

    /// Accumulated data can be empty if DELETE query deleted all the rows from block
    bool isAccumulatedSomething() const { return accumulated_chunk && accumulated_chunk.getNumRows() > 0; }

    Columns detachAccumulatedColumns() { return accumulated_chunk.detachColumns(); }

protected:
    void consume(Chunk chunk) override
    {
        num_rows += chunk.getNumRows();
        if (num_rows > max_rows_allowed)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection cannot increase the number of rows in a block. It's a bug");

        if (!accumulated_chunk)
        {
            accumulated_chunk = std::move(chunk);
            return;
        }

        auto mutable_columns = accumulated_chunk.mutateColumns();
        for (size_t i = 0, size = mutable_columns.size(); i < size; ++i)
        {
            const auto source_column = chunk.getColumns()[i];
            mutable_columns[i]->insertRangeFrom(*source_column, 0, source_column->size());
        }

        accumulated_chunk.setColumns(std::move(mutable_columns), num_rows);
    }

private:
    Chunk accumulated_chunk;
    size_t num_rows = 0;
    const size_t max_rows_allowed;
};

StoragePtr createProjectionQuerySource(const ColumnsDescription & columns, VirtualColumnsDescription virtuals)
{
    return std::make_shared<StorageProjectionSource>(columns, std::move(virtuals));
}

/// parts keep the column order of the table
void sortByPositionInTable(NamesAndTypes & source_columns, const ColumnsDescription & columns)
{
    auto positions = std::views::zip(columns | std::views::transform(&ColumnDescription::name), std::views::iota(0uz))
        | std::ranges::to<std::unordered_map<String, size_t>>();

    std::ranges::stable_sort(source_columns, {}, [&](const NameAndTypePair & column)
    {
        auto it = positions.find(column.name);
        return it == positions.end() ? positions.size() : it->second;
    });
}

/// prepares the stored query and its source; returns the planner and the table columns it reads
std::pair<ProjectionPlanner, NamesAndTypes> planProjectionQuery(
    ProjectionDescription & result, const ColumnsDescription & columns, const KeyDescription * partition_key, const ContextPtr & context)
{
    auto table = createProjectionQuerySource(columns, MergeTreeData::createVirtuals(partition_key));
    storeValuesOfScalarSubqueries(result.query_ast, table, context);

    ProjectionPlanner planner(result.query_ast, table, context);

    auto source_columns = planner.getSourceColumns();
    sortByPositionInTable(source_columns, columns);

    /// a part has no `EPHEMERAL` columns
    auto ephemeral_columns = columns.getEphemeral();
    result.required_columns = source_columns
        | std::views::transform(&NameAndTypePair::name)
        | std::views::filter([&](const auto & name) { return !ephemeral_columns.contains(name); })
        | std::ranges::to<Names>();
    /// one column is needed to count the rows
    if (result.required_columns.empty())
        result.required_columns.push_back(ExpressionActions::getSmallestColumn(columns.getAllPhysical()).name);

    return {std::move(planner), std::move(source_columns)};
}

/// the sorting key of a normal projection: the last `ORDER BY` expression, as before
QueryTreeNodePtr getSortingKeyNode(const QueryNode & query_node)
{
    /// the analyzer folds a `tuple` of constants, the `tuple` is then the source of the constant
    auto sort_expression = query_node.getOrderBy().getNodes().front()->as<SortNode &>().getExpression();
    if (const auto * constant_node = sort_expression->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
        sort_expression = constant_node->getSourceExpression();

    /// a matcher can give no columns: the key is then the last expression of `SELECT`, as before
    const auto & order_by_nodes = sort_expression->as<FunctionNode &>().getArguments().getNodes();
    return order_by_nodes.empty() ? query_node.getProjection().getNodes().back() : order_by_nodes.back();
}

Block makeEmptyBlock(const NamesAndTypes & columns)
{
    Block block;
    for (const auto & column : columns)
        block.insert({column.type->createColumn(), column.type, column.name});
    return block;
}

/// A projection part stores a persistent virtual column only when its query selects it, so only ephemeral ones are always available.
VirtualColumnsDescription createProjectionVirtuals(const VirtualColumnsDescription & table_virtuals)
{
    VirtualColumnsDescription virtuals;
    for (const auto & virtual_column : table_virtuals)
        if (virtual_column.isEphemeral())
            virtuals.add(virtual_column);

    return virtuals;
}

}

ProjectionDescription ProjectionDescription::getProjectionFromAST(
    const ASTPtr & definition_ast,
    const ColumnsDescription & columns,
    const KeyDescription * partition_key,
    const ContextPtr & query_context,
    LoadingStrictnessLevel mode,
    const StorageInMemoryMetadata * parent_metadata,
    const ContextPtr & constraints_context)
{
    const auto * projection_definition = definition_ast->as<ASTProjectionDeclaration>();

    if (!projection_definition)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot create projection from non ASTProjectionDeclaration AST");

    if (projection_definition->name.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Projection must have name in definition.");

    /// The name is used unescaped as a directory name (`getDirectoryName`) inside a part directory,
    /// so a '/' in it would address files outside of the part and outside of the data directory.
    if (projection_definition->name.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Projection name ({}) cannot contain '/'", projection_definition->name);

    /// The local disk passes paths to C APIs, which truncate them at the first NUL, so `..\0` would act as `..`.
    if (projection_definition->name.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Projection name {} cannot contain a NUL byte", backQuote(projection_definition->name));

    /// The maximum length of a file name (255) minus the longest affixes: `delete_tmp_<name>_<block number>.tmp_proj`.
    static constexpr size_t max_name_length = 214;
    if (mode == LoadingStrictnessLevel::CREATE && projection_definition->name.size() > max_name_length)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The max length of projection name is {}, current length is {}",
            max_name_length, projection_definition->name.size());

    ProjectionDescription result;
    result.definition_ast = projection_definition->clone();
    result.name = projection_definition->name;

    if (projection_definition->index)
    {
        chassert(projection_definition->type);
        result.index = ProjectionIndexFactory::instance().get(*projection_definition);
    }

    static const std::unordered_set<std::string_view> ALLOWED_PROJECTION_SETTINGS = {
        "index_granularity",
        "index_granularity_bytes",
        "add_minmax_index_for_numeric_columns",
        "add_minmax_index_for_string_columns",
        "add_minmax_index_for_temporal_columns",
        "add_minmax_index_for_block_number_column",
        "add_minmax_index_for_block_offset_column",
        "min_compress_block_size",
        "max_compress_block_size",
        "min_bytes_for_wide_part",
        "min_level_for_wide_part",
        "min_rows_for_wide_part",
        "ratio_of_defaults_for_sparse_serialization",
        "write_marks_for_substreams_in_compact_parts",
        "serialization_info_version",
        "nullable_serialization_version",
        "string_serialization_version",
        "replace_long_file_name_to_hash",
        "map_serialization_version",
        "map_serialization_version_for_zero_level_parts",
        "propagate_types_serialization_versions_to_nested_types",
    };

    /// Compute effective MergeTree settings for the projection (defaults possibly contributed by
    /// the projection index, with user-supplied WITH SETTINGS overrides applied on top). This must
    /// happen before fillProjectionDescription[ByQuery] because the latter reconstructs settings
    /// from result.settings_changes to drive implicit-minmax skip-index creation.
    auto merge_tree_settings = result.index ? result.index->getDefaultSettings() : std::make_shared<MergeTreeSettings>();
    if (projection_definition->with_settings)
    {
        /// Before applying, because applying some settings has effects, e.g. `disk` creates a custom disk.
        if (isFreshDefinition(mode))
        {
            for (const auto & change : projection_definition->with_settings->changes)
            {
                if (MergeTreeSettings::hasBuiltin(change.name)
                    && !ALLOWED_PROJECTION_SETTINGS.contains(MergeTreeSettings::resolveName(change.name)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is not allowed for projections", change.name);
            }
            /// `name = DEFAULT` is applied below as well, so it is checked here too.
            for (const auto & name : projection_definition->with_settings->default_settings)
            {
                if (MergeTreeSettings::hasBuiltin(name)
                    && !ALLOWED_PROJECTION_SETTINGS.contains(MergeTreeSettings::resolveName(name)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is not allowed for projections", name);
            }
        }
        merge_tree_settings->applyChanges(projection_definition->with_settings->changes, query_context, isLoadingFromExistingMetadata(mode));

        /// `name = DEFAULT` is kept in `ASTSetQuery::default_settings`, not in `changes`. Record it as an
        /// explicit change to the projection's own default: the runtime settings of the projection
        /// (`MergeTreeData::getSettings`) are the table settings with `settings_changes` applied on top,
        /// so a reset missing from `settings_changes` would silently give the projection the table's value.
        if (!projection_definition->with_settings->default_settings.empty())
        {
            const auto projection_defaults = result.index ? result.index->getDefaultSettings() : std::make_shared<MergeTreeSettings>();
            SettingsChanges resets;
            for (const auto & setting_name : projection_definition->with_settings->default_settings)
                resets.emplace_back(setting_name, projection_defaults->get(setting_name));
            merge_tree_settings->applyChanges(resets, query_context, isLoadingFromExistingMetadata(mode));
        }
    }
    result.settings_changes = merge_tree_settings->changes();

    /// A projection is written with the implicit min-max indices of its own metadata, so a table that
    /// opted out of them (`add_minmax_index_for_numeric_columns = 0`, possibly through `compatibility`
    /// or the server configuration) would get them back through its projections if the projection
    /// started from the settings' defaults. Inherit the table's policy for every setting the projection
    /// does not set itself. The inherited values are not recorded in `settings_changes`: the projection
    /// definition stays as written, and the policy is taken from the table again whenever the projection
    /// metadata is rebuilt from it (on load, with `compatibility` or server configuration applied).
    ///
    /// Only the per-column-kind policies are inherited. `add_minmax_index_for_block_number_column` and
    /// `add_minmax_index_for_block_offset_column` are off by default and index the `_block_number` and
    /// `_block_offset` virtual columns of the table itself; a projection keeps its own policy for them
    /// (in a `commit_order` projection these columns are the sorting key, so a min-max index over them
    /// would only duplicate the primary key).
    ///
    /// `name = DEFAULT` in `WITH SETTINGS` is kept in `ASTSetQuery::default_settings`, not in `changes`:
    /// it sets the projection's own default explicitly, so such a setting is not inherited either.
    ///
    /// `explicit_only` = false is used for the baseline of the settings constraints check below, which
    /// has no explicit settings of its own and takes the whole inherited policy.
    const auto inherit_parent_policy = [&](MergeTreeSettings & settings, bool explicit_only)
    {
        if (!parent_metadata)
            return;

        const auto inherit = [&](const auto & setting, std::string_view setting_name, bool parent_value)
        {
            if (explicit_only)
            {
                if (settings[setting].changed)
                    return;
                if (projection_definition->with_settings
                    && std::ranges::find(projection_definition->with_settings->default_settings, setting_name)
                        != projection_definition->with_settings->default_settings.end())
                    return;
            }
            settings[setting] = parent_value;
        };
        inherit(MergeTreeSetting::add_minmax_index_for_numeric_columns, "add_minmax_index_for_numeric_columns",
            parent_metadata->add_minmax_index_for_numeric_columns);
        inherit(MergeTreeSetting::add_minmax_index_for_string_columns, "add_minmax_index_for_string_columns",
            parent_metadata->add_minmax_index_for_string_columns);
        inherit(MergeTreeSetting::add_minmax_index_for_temporal_columns, "add_minmax_index_for_temporal_columns",
            parent_metadata->add_minmax_index_for_temporal_columns);
    };
    inherit_parent_policy(*merge_tree_settings, /*explicit_only=*/ true);

    /// Track whether the effective settings include index_granularity or index_granularity_bytes overrides
    /// (from either the projection index's getDefaultSettings() or the user's explicit SETTINGS clause),
    /// so that checkProperties can reject projections with granularity overrides on non-adaptive tables.
    for (const auto & change : result.settings_changes)
    {
        if (change.name == "index_granularity" || change.name == "index_granularity_bytes")
        {
            result.has_index_granularity_overrides = true;
            break;
        }
    }

    if (result.index)
    {
        result.index->fillProjectionDescription(result, projection_definition->index, columns, partition_key, query_context, *merge_tree_settings);
    }
    else
    {
        fillProjectionDescriptionByQuery(
            result,
            projection_definition->query->as<ASTProjectionSelectQuery &>(),
            columns,
            partition_key,
            query_context,
            *merge_tree_settings,
            /*check_settings_of_query=*/isFreshDefinition(mode));
    }

    /// `WITH SETTINGS` is part of the table definition, so it is checked whenever that is
    if (isFreshDefinition(mode))
    {
        /// `arrayJoin` is the one function that changes the number of rows, while a projection part is
        /// written alongside the parent part row by row: `ProjectionDataSink` rejects a block with more
        /// rows than the parent with a `LOGICAL_ERROR`, so such a projection makes every insert fail.
        /// The check runs on the raw AST, so it also has to look through the two indirections the
        /// analyzer would have resolved later: the `unnest` alias (resolved by canonical name, so the
        /// verdict does not depend on `normalize_function_names`) and a SQL UDF body that is inlined
        /// into the projection query when it is built. `expressionContainsArrayJoin` does both.
        if (expressionContainsArrayJoin(projection_definition->query))
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Projection '{}' cannot contain arrayJoin, because it changes the number of rows", result.name);

        for (const auto & change : result.settings_changes)
        {
            if (!ALLOWED_PROJECTION_SETTINGS.contains(change.name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is not allowed for projections", change.name);
        }

        /// `name = DEFAULT` does not reach `settings_changes`, so it is checked separately.
        if (projection_definition->with_settings)
        {
            for (const auto & name : projection_definition->with_settings->default_settings)
            {
                if (!ALLOWED_PROJECTION_SETTINGS.contains(name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is not allowed for projections", name);
            }
        }

        /// What `WITH SETTINGS` changes from the settings this projection would otherwise have. These
        /// include the policies inherited from the table: an inherited value is not a change made by the
        /// projection, so it must not be checked against a `CONST` constraint as if it were.
        ///
        /// Without `parent_metadata` the inherited policy is unknown, so the check is left to the call that
        /// has it. This is the preliminary pass of `InterpreterCreateQuery::setProperties`: only `MergeTree`
        /// tables support projections, and their storage registration builds the projections again with
        /// the table metadata, and runs this check then with the context of the query.
        if (parent_metadata)
        {
            auto default_settings = result.index ? result.index->getDefaultSettings() : std::make_shared<MergeTreeSettings>();
            inherit_parent_policy(*default_settings, /*explicit_only=*/ false);
            const auto & check_context = constraints_context ? constraints_context : query_context;
            check_context->checkMergeTreeSettingsConstraints(*default_settings, merge_tree_settings->changesFrom(*default_settings));
        }

        query_context->getGlobalContext()->initializeBackgroundExecutorsIfNeeded();
        merge_tree_settings->sanityCheck(
            query_context->getMergeMutateExecutor()->getMaxTasksCount(),
            query_context->wasBackgroundPoolAutoLowered());
    }

    /// Ensure index_granularity_bytes is non-zero to prevent the projection from falling back
    /// to fixed granularity. Enforced unconditionally (both CREATE and ATTACH paths).
    if ((*merge_tree_settings)[MergeTreeSetting::index_granularity_bytes] == 0)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "projection index_granularity_bytes cannot be 0, which leads to fixed granularity");
    }

    return result;
}

void ProjectionDescription::fillProjectionDescriptionByQuery(
    ProjectionDescription & result,
    const ASTProjectionSelectQuery & query,
    const ColumnsDescription & columns,
    const KeyDescription * partition_key,
    const ContextPtr & query_context,
    const MergeTreeSettings & projection_settings,
    bool check_settings_of_query)
{
    auto projection_order_by = query.orderBy();
    result.query_ast = query.cloneToASTSelect();

    /// Store the WHERE clause AST if present (Issue #74234).
    /// This will be used by the optimizer to check if a query's WHERE implies
    /// this projection's WHERE, and during materialization to filter rows.
    auto projection_where = query.where();
    if (projection_where)
        result.where_clause_ast = projection_where->clone();

    /// Prevent normal projection from storing parent part offset if the parent table defines `_parent_part_offset` or
    /// `_part_offset` as physical columns, which would cause a conflict. Parent table cannot defines `_part_index` as
    /// physical column either because it's used to build part offset mapping during merge.
    bool can_hold_parent_part_offset = !(columns.has("_part_index") || columns.has("_part_offset") || columns.has("_parent_part_offset"));

    /// a stored projection was checked when it was defined; only a fresh definition is checked with the settings of the query
    ContextPtr key_context = check_settings_of_query ? query_context : createContextForStoredDefinition(query_context);
    /// the projection is analyzed with the server's `cast_keep_nullable`, and the writer derives its key with it
    auto projection_key_context = Context::createCopy(key_context);
    projection_key_context->setSetting(
        "cast_keep_nullable", query_context->getGlobalContext()->getSettingsRef()[Setting::cast_keep_nullable].value);
    key_context = projection_key_context;

    /// make it a real `ORDER BY`; `tuple` because a matcher is valid only as a function argument
    auto & select_query = result.query_ast->as<ASTSelectQuery &>();
    if (projection_order_by)
    {
        auto order_by_element = make_intrusive<ASTOrderByElement>();
        order_by_element->direction = 1;
        order_by_element->nulls_direction = 1;
        order_by_element->children.push_back(makeASTFunction("tuple", select_query.select()->children.back()));
        select_query.select()->children.pop_back();

        auto order_by = make_intrusive<ASTExpressionList>();
        order_by->children.push_back(std::move(order_by_element));
        select_query.setExpression(ASTSelectQuery::Expression::ORDER_BY, std::move(order_by));
    }

    storeSettingsOfProjectionQuery(result.query_ast, query_context);

    /// The projection is computed in the time zone of background merges, so its columns have this time zone, as in `KeyDescription`.
    SessionTimezoneBlockerInThread session_timezone_blocker;
    auto [planner, source_columns] = planProjectionQuery(result, columns, partition_key, key_context);
    const auto & query_tree = planner.getQueryTree();
    const auto & query_node = query_tree->as<QueryNode &>();

    bool is_aggregate = query_node.hasGroupBy() || hasAggregateFunctionNodes(query_tree);

    /// A stored definition is not checked, so that the table still loads.
    if (check_settings_of_query)
        validateAggregateAndWindowFunctionArguments(collectAggregateFunctionNodes(query_tree));

    {
        ConvertToASTOptions ast_options;
        ast_options.fully_qualified_identifiers = false;

        /// Expand aliases in projection ORDER BY using the Analyzer-resolved query tree.
        if (projection_order_by)
        {
            projection_order_by = getSortingKeyNode(query_node)->toAST(ast_options);
            projection_order_by->setAlias({});
        }

        /// An identifier in `WHERE` may refer to an alias of the query, not to the column: the rows are filtered
        /// by the resolved `WHERE`, in which a substituted alias keeps its name.
        if (result.where_clause_ast)
            result.where_clause_ast = query_node.getWhere()->toAST(ast_options);
    }

    const auto & aggregation_keys = planner.getAggregationKeys();
    if (is_aggregate || result.where_clause_ast)
    {
        result.sample_block = is_aggregate ? planner.getHeaderOfAggregateProjection() : planner.getHeaderOfNormalProjection();
        result.stored_expressions = planner.getStoredExpressionNames();

        /// table columns first, as before
        if (!is_aggregate)
        {
            Block ordered_block;
            for (const auto & column : source_columns)
                if (const auto * stored_column = result.sample_block.findByName(column.name))
                    ordered_block.insert(*stored_column);
            for (const auto & column : result.sample_block)
                if (!ordered_block.has(column.name))
                    ordered_block.insert(column);
            result.sample_block = std::move(ordered_block);
        }
    }
    else
    {
        /// no `WHERE`: the part stores the columns it reads as they are
        result.sample_block = makeEmptyBlock(source_columns);
    }

    StorageInMemoryMetadata metadata;
    metadata.partition_key = KeyDescription::buildEmptyKey();

    if (is_aggregate)
    {
        /// Aggregate projections cannot hold parent part offset.
        can_hold_parent_part_offset = false;

        if (projection_order_by)
            throw Exception(ErrorCodes::ILLEGAL_PROJECTION, "When aggregation is used in projection, ORDER BY cannot be specified");

        /// Aggregate projections with WHERE are now supported: the optimizer's predicate
        /// implication check (doesQueryFilterImplyProjectionWhere) ensures a filtered
        /// aggregate projection is only selected when the query's filter covers it.

        result.type = ProjectionDescription::Type::Aggregate;
        if (!aggregation_keys.empty())
        {
            /// a key that the query repeats is repeated in the sorting key, as before
            auto key_columns = query_node.getGroupBy().getNodes()
                | std::views::transform([&](const auto & key_node) -> ASTPtr { return make_intrusive<ASTIdentifier>(getStoredName(key_node, query_node.getContext())); })
                | std::ranges::to<ASTs>();

            result.key_size = key_columns.size();
            auto order_expression = key_columns.size() == 1 ? key_columns.front() : makeASTFunction("tuple", std::move(key_columns));
            auto columns_with_state = ColumnsDescription(result.sample_block.getNamesAndTypesList());
            metadata.sorting_key = KeyDescription::getKeyFromAST(order_expression, columns_with_state, {}, key_context);
            metadata.primary_key = KeyDescription::getKeyFromAST(order_expression, columns_with_state, {}, key_context);
            metadata.primary_key.definition_ast = nullptr;
        }
        else
        {
            metadata.sorting_key = KeyDescription::buildEmptyKey();
            metadata.primary_key = KeyDescription::buildEmptyKey();
        }
        for (const auto & key : aggregation_keys)
            if (result.sample_block.has(key))
                result.sample_block_for_keys.insert({nullptr, result.sample_block.getByName(key).type, key});
    }
    else
    {
        result.type = ProjectionDescription::Type::Normal;

        const auto virtuals = MergeTreeData::createVirtuals(partition_key);
        metadata.sorting_key = KeyDescription::getKeyFromAST(projection_order_by, columns, virtuals, key_context);
        metadata.primary_key = KeyDescription::getKeyFromAST(projection_order_by, columns, virtuals, key_context);
        metadata.primary_key.definition_ast = nullptr;
    }

    /// Rename parent _part_offset to _parent_part_offset column
    if (can_hold_parent_part_offset && result.sample_block.has("_part_offset"))
    {
        auto new_column = result.sample_block.getByName("_part_offset");
        new_column.name = "_parent_part_offset";
        result.sample_block.erase("_part_offset");
        result.sample_block.insert(std::move(new_column));
        result.with_parent_part_offset = true;
        std::erase(result.required_columns, "_part_offset");
    }

    /// Track whether projection stores _block_number/_block_offset from the parent table.
    result.with_block_number = result.sample_block.has(BlockNumberColumn::name);
    result.with_block_offset = result.sample_block.has(BlockOffsetColumn::name);

    ColumnsDescription metadata_columns;
    for (const auto & column_with_type_name : result.sample_block)
    {
        if (column_with_type_name.column && isColumnConst(*column_with_type_name.column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Projections cannot contain constant columns: {}", column_with_type_name.name);

        /// Subcolumns can be used in projection only when the original column is used.
        /// A table column named like a subcolumn of another column (e.g. `a.size0` next to an `Array` column `a`)
        /// shadows that subcolumn, so it is stored in the projection as a column of its own.
        if (!columns.has(column_with_type_name.name) && columns.hasSubcolumn(GetColumnsOptions::All, column_with_type_name.name))
        {
            auto subcolumn = columns.getColumnOrSubcolumn(GetColumnsOptions::All, column_with_type_name.name);
            if (!result.sample_block.has(subcolumn.getNameInStorage()))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Projections cannot contain individual subcolumns: {}", column_with_type_name.name);
            /// Also remove this subcolumn from the required columns as we have the original column.
            std::erase_if(result.required_columns, [&](const String & column_name){ return column_name == column_with_type_name.name; });
        }
        else
        {
            ColumnDescription column_description(column_with_type_name.name, column_with_type_name.type);
            /// Carry over the parent column's DEFAULT so a column missing from a projection part written
            /// before the column was added reads the table default, not the column type's default.
            if (columns.has(column_with_type_name.name) && columns.get(column_with_type_name.name).default_desc.expression)
                column_description.default_desc = columns.get(column_with_type_name.name).default_desc;
            metadata_columns.add(std::move(column_description));
        }
    }

    setPartColumnCodecs(metadata_columns, columns);
    metadata.setColumns(std::move(metadata_columns));
    /// `partition_key` is the parent's, and a read through this projection materializes the parent's
    /// partition values, so the produced key is derived from the parent's columns.
    metadata.setVirtuals(createProjectionVirtuals(MergeTreeData::createVirtuals(partition_key, columns, query_context)));

    /// Initialize implicit-minmax skip indices from the effective projection-level MergeTree settings
    /// (defaults from the projection index plus any user-supplied WITH SETTINGS overrides).
    metadata.add_minmax_index_for_numeric_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_numeric_columns];
    metadata.add_minmax_index_for_string_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_string_columns];
    metadata.add_minmax_index_for_temporal_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_temporal_columns];
    metadata.add_minmax_index_for_block_number_column = projection_settings[MergeTreeSetting::add_minmax_index_for_block_number_column];
    metadata.add_minmax_index_for_block_offset_column = projection_settings[MergeTreeSetting::add_minmax_index_for_block_offset_column];
    metadata.addImplicitIndicesForVirtualColumns(query_context);
    for (const auto & column : metadata.columns)
    {
        /// A projection stores the ALIAS parent columns it selects, but inherits the parent's default,
        /// so the column keeps its ALIAS kind, and the alias expression is written in terms of the
        /// parent's columns, which the projection may not carry. Analyzing an index over such a column
        /// against the projection's own columns can then fail with `UNKNOWN_IDENTIFIER`, and whether
        /// it does depends on the session's `optimize_respect_aliases`, which would make the projection
        /// metadata nondeterministic. Skip these columns; the parent table still indexes them.
        if (column.default_desc.kind == ColumnDefaultKind::Alias)
            continue;
        metadata.addImplicitIndicesForColumn(column, query_context);
    }

    result.metadata = std::make_shared<StorageInMemoryMetadata>(metadata);
}

ProjectionDescription ProjectionDescription::getMinMaxCountProjection(
    const ColumnsDescription & columns,
    const ASTPtr & partition_columns,
    const Names & minmax_columns,
    const KeyDescription & primary_key,
    const KeyDescription & sorting_key,
    const KeyDescription * partition_key,
    const ContextPtr & query_context)
{
    ProjectionDescription result;

    auto select_query = make_intrusive<ASTProjectionSelectQuery>();
    ASTPtr select_expression_list = make_intrusive<ASTExpressionList>();
    /// The i-th min/max pair below is answered from slot i of the part min-max index, whose own order is
    /// derived the same way: from the partition key column names, never from the table column order.
    Names sorted_minmax_columns = minmax_columns;
    ::sort(sorted_minmax_columns.begin(), sorted_minmax_columns.end());
    for (const auto & column : sorted_minmax_columns)
    {
        select_expression_list->children.push_back(makeASTFunction("min", make_intrusive<ASTIdentifier>(column)));
        select_expression_list->children.push_back(makeASTFunction("max", make_intrusive<ASTIdentifier>(column)));
    }

    auto primary_key_asts = primary_key.expression_list_ast->children;
    if (!primary_key_asts.empty())
    {
        if (!sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[0])
        {
            select_expression_list->children.push_back(makeASTFunction("max", primary_key_asts.front()->clone()));
            select_expression_list->children.push_back(makeASTFunction("min", primary_key_asts.front()->clone()));
        }
        else
        {
            select_expression_list->children.push_back(makeASTFunction("min", primary_key_asts.front()->clone()));
            select_expression_list->children.push_back(makeASTFunction("max", primary_key_asts.front()->clone()));
        }
    }
    select_expression_list->children.push_back(makeASTFunction("count"));
    select_query->setExpression(ASTProjectionSelectQuery::Expression::SELECT, std::move(select_expression_list));

    if (partition_columns && !partition_columns->children.empty())
    {
        auto partition_columns_copy = partition_columns->clone();
        for (const auto & partition_column : partition_columns_copy->children)
            KeyDescription::moduloToModuloLegacyRecursive(partition_column);
        select_query->setExpression(ASTProjectionSelectQuery::Expression::GROUP_BY, std::move(partition_columns_copy));
    }

    result.definition_ast = select_query;
    result.name = MINMAX_COUNT_PROJECTION_NAME;
    result.query_ast = select_query->cloneToASTSelect();

    /// The values of the partition key have the time zone of background merges, as in `KeyDescription`.
    SessionTimezoneBlockerInThread session_timezone_blocker;
    auto [planner, source_columns] = planProjectionQuery(result, columns, partition_key, query_context);
    result.sample_block = planner.getHeaderOfAggregateProjection();

    for (const auto & key : planner.getAggregationKeys())
    {
        if (result.sample_block.has(key))
        {
            result.sample_block_for_keys.insert({nullptr, result.sample_block.getByName(key).type, key});
            result.partition_value_indices.push_back(result.sample_block.getPositionByName(key));
        }
    }

    /// If we have primary key and it's not in minmax_columns, it will be used as one additional minmax columns.
    if (!primary_key_asts.empty()
        && result.sample_block.columns()
            == 2 * (minmax_columns.size() + 1) /* minmax columns */ + 1 /* count() */
                + result.partition_value_indices.size() /* partition_columns */)
    {
        /// partition_expr1, partition_expr2, ..., min(p1), max(p1), min(p2), max(p2), ..., min(k1), max(k1), count()
        ///                                                                                              ^
        ///                                                                                           size - 2
        result.primary_key_max_column_name = *(result.sample_block.getNames().cend() - 2);
    }
    result.type = ProjectionDescription::Type::Aggregate;
    StorageInMemoryMetadata metadata;
    metadata.setColumns(ColumnsDescription(result.sample_block.getNamesAndTypesList()));
    metadata.setVirtuals(createProjectionVirtuals(MergeTreeData::createVirtuals(partition_key)));
    metadata.partition_key = KeyDescription::buildEmptyKey();
    metadata.sorting_key = KeyDescription::buildEmptyKey();
    metadata.primary_key = KeyDescription::buildEmptyKey();
    result.metadata = std::make_shared<StorageInMemoryMetadata>(metadata);
    return result;
}

void ProjectionDescription::insertRequiredColumn(Block & to, const Block & block, const String & name, const ColumnsDescription & columns)
{
    auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
    const auto * parent = column && column->isSubcolumn() ? block.findByName(column->getNameInStorage()) : nullptr;
    if (parent)
        to.insert(ColumnWithTypeAndName(
            parent->type->getSubcolumn(column->getSubcolumnName(), parent->column),
            parent->type->getSubcolumnType(column->getSubcolumnName()),
            name));
    else if (const auto * exact = block.findByName(name))
        to.insert(*exact);
}

StoragePtr ProjectionDescription::createQuerySource(const StorageInMemoryMetadata & table_metadata) const
{
    return createProjectionQuerySource(table_metadata.getColumns(), MergeTreeData::createVirtuals(&table_metadata.partition_key));
}

ProjectionDescription::KeyAndWhere
ProjectionDescription::getKeyAndWhere(const StorageInMemoryMetadata & table_metadata, const ContextPtr & context) const
{
    auto query_tree = buildProjectionQueryTree(query_ast, createQuerySource(table_metadata), createContextForStoredDefinition(context));
    const auto & query_node = query_tree->as<QueryNode &>();

    ConvertToASTOptions ast_options;
    ast_options.fully_qualified_identifiers = false;
    ast_options.use_source_expression_for_constants = true;

    auto key_node = query_node.hasOrderBy() ? getSortingKeyNode(query_node) : query_node.getGroupByNode();
    return {key_node->toAST(ast_options), query_node.hasWhere() ? query_node.getWhere()->toAST(ast_options) : nullptr};
}

Block ProjectionDescription::calculate(
    const Block & block,
    UInt64 starting_offset,
    const StorageInMemoryMetadata & table_metadata,
    ContextPtr context,
    const IColumnPermutation * perm_ptr) const
{
    if (index)
    {
        if (block.rows() > index->getMaxRows())
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot calculate projection index with {} rows, which exceeds the limit ({}) "
                "for projection index '{}' (Type: {}).",
                block.rows(),
                index->getMaxRows(),
                name,
                index->getName());
        }
        return index->calculate(*this, block, starting_offset, table_metadata, context, perm_ptr);
    }

    return calculateByQuery(block, starting_offset, table_metadata, context, perm_ptr);
}

Block ProjectionDescription::calculateByQuery(
    const Block & block,
    UInt64 starting_offset,
    const StorageInMemoryMetadata & table_metadata,
    ContextPtr context,
    const IColumnPermutation * perm_ptr) const
{
    /// Nothing to project from an empty block. This can happen when TTL deletes all rows during merge.
    /// Aggregate projections with constant GROUP BY keys (e.g., GROUP BY 0.674) would produce 1 row
    /// from 0 input rows, violating the ProjectionDataSink row count invariant.
    if (block.rows() == 0)
        return sample_block.cloneEmpty();

    /// Only keep required columns
    Block source_block;
    for (const auto & column : required_columns)
        source_block.insert(block.getByName(column));

    /// Create "_part_offset" column when needed for projection with parent part offsets
    if (with_parent_part_offset)
    {
        chassert(sample_block.has("_parent_part_offset"));
        chassert(!source_block.has("_part_offset"));
        auto uint64 = make_intrusive<DataTypeUInt64>();
        auto column = uint64->createColumn();
        auto & offset = assert_cast<ColumnUInt64 &>(*column).getData();
        offset.resize_exact(block.rows());
        if (perm_ptr)
        {
            /// Insertion path
            chassert(starting_offset == 0);
            for (size_t i = 0; i < block.rows(); ++i)
                offset[(*perm_ptr)[i]] = i;
        }
        else
        {
            /// Rebuilding path
            iota(offset.data(), offset.size(), starting_offset);
        }

        source_block.insert({std::move(column), std::move(uint64), "_part_offset"});
    }

    /// Drop lightweight-deleted rows, after `_part_offset` is generated so the survivors keep their parent offsets
    bool apply_deleted_mask = block.has(RowExistsColumn::name);
    /// Calculates the projection from all rows, as older versions did in some cases, so that tests can create such projection parts.
    fiu_do_on(FailPoints::projection_calculation_ignore_lightweight_delete_mask, { apply_deleted_mask = false; });
    if (apply_deleted_mask)
    {
        FilterDescription row_exists_filter(*block.getByName(RowExistsColumn::name).column);
        const size_t existing_rows = row_exists_filter.countBytesInFilter();
        if (existing_rows == 0)
            return sample_block.cloneEmpty();
        if (existing_rows != block.rows())
            for (auto & column : source_block)
                column.column = row_exists_filter.filter(*column.column, static_cast<ssize_t>(existing_rows));
    }

    /** A normal projection without `WHERE` stores the columns it requires as they are, so they are
      * taken from the source block directly.
      */
    if (type == ProjectionDescription::Type::Normal && !where_clause_ast)
    {
        Block projection_block;
        for (const auto & column : sample_block)
        {
            String source_column_name
                = with_parent_part_offset && column.name == "_parent_part_offset" ? String("_part_offset") : column.name;
            /// A subcolumn (required by the key of the projection) is taken from the column that the table gives
            /// the name, as the columns of the projection resolve it: `a.x.y` is the element `y` of a `Tuple`
            /// column `a.x`, not the path `x.y` of a `JSON` column `a`.
            auto source_column = source_block.has(source_column_name)
                ? source_block.getByName(source_column_name)
                : metadata->getColumns().getSubcolumnFromBlock(source_block, source_column_name);
            source_column.name = column.name;
            projection_block.insert(std::move(source_column));
        }
        return projection_block;
    }

    /// `_part_offset` is added above, so it is an ordinary column of the source block.
    ProjectionPlanner planner(query_ast, createQuerySource(table_metadata), createContextForStoredDefinition(context));
    auto plan = type == ProjectionDescription::Type::Aggregate
        ? planner.buildPlanForAggregateProjection(std::move(source_block))
        : planner.buildPlanForNormalProjection(std::move(source_block));

    auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context));
    builder->resize(1);

    // Generate aggregated blocks with rows less or equal than the original block.
    // There should be only one output block after this transformation.
    auto sink = std::make_shared<ProjectionDataSink>(builder->getSharedHeader(), block.rows());
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    pipeline.complete(sink);
    /// One block: run on the calling thread, so the thread-local state of the caller applies to the projection expressions.
    pipeline.setNumThreads(1);
    CompletedPipelineExecutor executor(pipeline);
    executor.execute();

    /// Always return the proper header, even if nothing was accumulated, in case the caller needs to use it
    Block projection_block = sink->isAccumulatedSomething() ? sink->getPort().getHeader().cloneWithColumns(sink->detachAccumulatedColumns())
                                                            : sink->getPort().getHeader().cloneEmpty();

    /// Rename parent _part_offset to _parent_part_offset column
    if (with_parent_part_offset)
    {
        chassert(projection_block.has("_part_offset"));
        chassert(!projection_block.has("_parent_part_offset"));

        auto new_column = projection_block.getByName("_part_offset");
        new_column.name = "_parent_part_offset";
        projection_block.erase("_part_offset");
        projection_block.insert(std::move(new_column));
    }

    /// The projection part is written by the names of the projection metadata, and the writer
    /// silently drops the columns which are not there. So a column missing from the result must not
    /// go unnoticed: it would write a projection part without that column, which is then read back
    /// as the default value of its type.
    for (const auto & column : sample_block)
        if (!projection_block.has(column.name))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Projection {} calculated the columns {} while its metadata describes the columns {}. It's a bug",
                name,
                projection_block.dumpNames(),
                sample_block.dumpNames());

    for (auto & col : projection_block)
        col.column = col.column->convertToFullColumnIfConst();

    /// The projection metadata (`sample_block`) is analyzed with the settings of the server, as a reload of the stored
    /// definition does, while the projection is calculated with the settings of the inserting or merging query, which the
    /// projection may depend on. Those settings may change the result types of the stored query, e.g. `compatibility` turns
    /// off `to_start_of_interval_preserves_argument_type`, and `toStartOfInterval` of a `DateTime64` then returns `DateTime`
    /// instead of the `DateTime64` of the metadata. Such a setting changes the values as well, not only the type (the
    /// `DateTime` result saturates out of its range, so different groups merge), and converting the calculated column to the
    /// type of the metadata would store a projection that disagrees with the table. So the calculation is refused.
    for (const auto & column : sample_block)
    {
        const auto & calculated = projection_block.getByName(column.name);
        if (!calculated.type->equals(*column.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Projection {} calculated the column {} of type {} while its metadata describes it as {}. "
                "A setting of the query changes the result type of the projection query, e.g. `compatibility` or "
                "`to_start_of_interval_preserves_argument_type`; run the query with the default value of that setting",
                name,
                column.name,
                calculated.type->getName(),
                column.type->getName());
    }

    return projection_block;
}


String ProjectionsDescription::toString() const
{
    if (empty())
        return {};

    ASTExpressionList list;
    for (const auto & projection : projections)
        list.children.push_back(projection.definition_ast);

    return list.formatIgnoringRedundantParentheses();
}

ProjectionsDescription ProjectionsDescription::parse(
    const String & str,
    const ColumnsDescription & columns,
    const KeyDescription * parent_partition_key,
    const ContextPtr & query_context,
    const StorageInMemoryMetadata * parent_metadata)
{
    ProjectionsDescription result;
    if (str.empty())
        return result;

    ParserProjectionDeclarationList parser;
    ASTPtr list = parseQuery(parser, str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    for (const auto & projection_ast : list->children)
    {
        auto projection = ProjectionDescription::getProjectionFromAST(
            projection_ast, columns, parent_partition_key, query_context, LoadingStrictnessLevel::ATTACH, parent_metadata);
        result.add(std::move(projection));
    }

    return result;
}

bool ProjectionsDescription::has(const String & projection_name) const
{
    return map.contains(projection_name);
}

const ProjectionDescription & ProjectionsDescription::get(const String & projection_name) const
{
    auto it = map.find(projection_name);
    if (it == map.end())
    {
        throw Exception(
            ErrorCodes::NO_SUCH_PROJECTION_IN_TABLE,
            "There is no projection {} in table{}",
            projection_name,
            getHintsMessage(projection_name));
    }

    return *(it->second);
}

void ProjectionsDescription::add(ProjectionDescription && projection, const String & after_projection, bool first, bool if_not_exists)
{
    if (has(projection.name))
    {
        if (if_not_exists)
            return;
        throw Exception(
            ErrorCodes::ILLEGAL_PROJECTION, "Cannot add projection {}: projection with this name already exists", projection.name);
    }

    for (const auto & definition_ast : unavailable)
    {
        if (definition_ast->as<const ASTProjectionDeclaration &>().name != projection.name)
            continue;
        if (if_not_exists)
            return;
        throw Exception(
            ErrorCodes::ILLEGAL_PROJECTION,
            "Cannot add projection {}: a projection with this name is declared but could not be analyzed when the table "
            "was loaded. Drop it first, or remove the cause recorded in the server log and restart the server",
            projection.name);
    }

    auto insert_it = projections.cend();

    if (first)
        insert_it = projections.cbegin();
    else if (!after_projection.empty())
    {
        auto it = std::find_if(
            projections.cbegin(),
            projections.cend(),
            [&after_projection](const auto & projection_) { return projection_.name == after_projection; });
        if (it != projections.cend())
            ++it;
        insert_it = it;
    }

    auto it = projections.insert(insert_it, std::move(projection));
    map[it->name] = it;
}

void ProjectionsDescription::remove(const String & projection_name, bool if_exists)
{
    auto it = map.find(projection_name);
    if (it == map.end())
    {
        for (auto unavailable_it = unavailable.begin(); unavailable_it != unavailable.end(); ++unavailable_it)
        {
            if ((*unavailable_it)->as<const ASTProjectionDeclaration &>().name != projection_name)
                continue;
            unavailable.erase(unavailable_it);
            return;
        }

        if (if_exists)
            return;

        throw Exception(
            ErrorCodes::NO_SUCH_PROJECTION_IN_TABLE,
            "There is no projection {} in table{}",
            projection_name,
            getHintsMessage(projection_name));
    }

    projections.erase(it->second);
    map.erase(it);
}

void ProjectionsDescription::addUnavailable(ASTPtr definition_ast)
{
    unavailable.push_back(std::move(definition_ast));
}

Names ProjectionsDescription::getUnavailableNames() const
{
    Names names;
    names.reserve(unavailable.size());
    for (const auto & definition_ast : unavailable)
        names.push_back(definition_ast->as<const ASTProjectionDeclaration &>().name);
    return names;
}

void ProjectionsDescription::replace(ProjectionDescription && projection)
{
    auto it = map.find(projection.name);
    if (it == map.end())
        throw Exception(
            ErrorCodes::NO_SUCH_PROJECTION_IN_TABLE,
            "There is no projection {} in table{}",
            projection.name,
            getHintsMessage(projection.name));

    *it->second = std::move(projection);
}

VectorWithMemoryTracking<String> ProjectionsDescription::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<String> names;
    names.reserve(map.size());
    for (const auto & pair : map)
        names.push_back(pair.first);
    return names;
}

}
