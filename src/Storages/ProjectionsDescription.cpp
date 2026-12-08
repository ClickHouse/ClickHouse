#include <Storages/ProjectionsDescription.h>
#include <DataTypes/DataTypeString.h>

#include <base/sort.h>
#include <Access/AccessControl.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/iota.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ApplyWithAliasVisitor.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Interpreters/misc.h>
#include <Interpreters/replaceAliasColumnsInQuery.h>
#include <Interpreters/replaceForPositionalArguments.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/QueryNode.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>
#include <Planner/AnalyzeExpression.h>
#include <Planner/PlannerProjection.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sources/NullSource.h>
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

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_PROJECTION;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_PROJECTION_IN_TABLE;
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_IDENTIFIER;
}

namespace Setting
{

extern const SettingsUInt64 distributed_group_by_no_merge;
extern const SettingsBool enable_global_with_statement;
extern const SettingsBool enable_positional_arguments;
extern const SettingsBool enable_positional_arguments_for_projections;
extern const SettingsUInt64 max_expanded_ast_elements;
extern const SettingsBool prefer_column_name_to_alias;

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

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo &,
        ContextPtr /*context*/,
        QueryProcessingStage::Enum /*processing_stage*/,
        size_t /*max_block_size*/,
        size_t /*num_streams*/) override
    {
        return Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names))));
    }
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

/// A projection part stores a persistent virtual column only when its query selects it, so only ephemeral ones are always available.
VirtualColumnsDescription createProjectionVirtuals(const KeyDescription * partition_key)
{
    VirtualColumnsDescription virtuals;
    for (const auto & virtual_column : MergeTreeData::createVirtuals(partition_key))
        if (virtual_column.isEphemeral())
            virtuals.add(virtual_column);

    return virtuals;
}

/// What the description of a projection takes from the analysis of its query.
struct ProjectionQueryAnalysis
{
    /// The columns of the table that the query reads.
    Names required_columns;
    /// The columns that a part of the projection stores.
    Block sample_block;
    /// The keys of the aggregation, without the constant ones.
    NamesAndTypesList aggregation_keys;
    bool has_aggregation = false;
};

/// `GLOBAL IN` over a list of values is an ordinary `IN`, and the stored column is named after the latter.
void replaceGlobalInOverValues(ASTPtr & ast)
{
    for (auto & child : ast->children)
        if (!child->as<ASTSelectQuery>())
            replaceGlobalInOverValues(child);

    auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || function->arguments->children.size() < 2)
        return;

    const auto & right_argument = function->arguments->children[1];
    if (!right_argument->as<ASTLiteral>() && !right_argument->as<ASTFunction>())
        return;

    if (function->name == "globalIn")
        function->name = "in";
    else if (function->name == "globalNotIn")
        function->name = "notIn";
    else if (function->name == "globalNullIn")
        function->name = "nullIn";
    else if (function->name == "globalNotNullIn")
        function->name = "notNullIn";
}

/// Replaces every `IN` with an expression that is never a constant, as the analysis of the keys has always seen it:
/// the stored parts of a projection were named by an analysis that has never built the sets, and replaced `IN` with
/// its `IgnoreSet` variant. So `IN` is not a constant even over a list of values and a constant left argument, but an
/// expression around it can still be, such as `0 AND (1 IN (1, 2))`.
void replaceInWithNonConstant(ASTPtr & ast)
{
    if (ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * function = ast->as<ASTFunction>(); function && functionIsInOrGlobalInOperator(function->name))
    {
        ast = makeASTFunction("materialize", make_intrusive<ASTLiteral>(static_cast<UInt8>(0)));
        return;
    }

    for (auto & child : ast->children)
        replaceInWithNonConstant(child);
}

/// The order in which the syntax analysis first meets each expression: the columns of the table in their
/// own order, then the expressions of `WHERE` and of `SELECT`, the arguments of a function before the function.
void collectExpressionPositions(const ASTPtr & ast, std::unordered_map<String, size_t> & positions)
{
    if (ast->as<ASTSelectQuery>())
        return;

    for (const auto & child : ast->children)
        collectExpressionPositions(child, positions);

    if (dynamic_cast<const ASTWithAlias *>(ast.get()))
        positions.emplace(ast->getColumnName(), positions.size());
}

/** Analyzes the query of a projection: rewrites it in place and tells which columns it reads and which
  * columns a part of the projection stores.
  *
  * A part stores every expression under the name of that expression in the rewritten query, and the
  * description of a projection is derived again from its definition each time the table is loaded.
  * So the query is rewritten by the same syntax rules (`TreeRewriter`) that named the columns of the
  * parts which exist already, and the stored columns keep the names, the types and the order that
  * those rules give.
  */
ProjectionQueryAnalysis analyzeProjectionQuery(
    ASTPtr & query_ast, const StoragePtr & source, QueryProcessingStage::Enum to_stage, const ContextPtr & query_context)
{
    auto context = Context::createCopy(query_context);

    /// The query has `SETTINGS` (see `ASTProjectionSelectQuery::cloneToASTSelect`): they keep the names of its expressions
    /// the same, whatever the settings of the session that creates the projection or loads the table are.
    if (ASTPtr query_settings = query_ast->as<ASTSelectQuery &>().settings())
        InterpreterSetQuery(query_settings, context).executeForCurrentContext(/*ignore_setting_constraints=*/ true);

    const Settings & settings = context->getSettingsRef();

    if (settings[Setting::enable_global_with_statement])
        ApplyWithAliasVisitor::visit(query_ast, settings[Setting::max_expanded_ast_elements]);
    ApplyWithSubqueryVisitor::visit(query_ast, settings[Setting::max_expanded_ast_elements]);

    auto metadata_snapshot = source->getInMemoryMetadataPtr(context, false);
    auto storage_snapshot = source->getStorageSnapshot(metadata_snapshot, context);

    /// The query has no `FROM`: it reads the columns of the source.
    std::vector<TableWithColumnNamesAndTypes> tables_with_columns;
    {
        const auto & source_columns = metadata_snapshot->getColumns();
        auto & table = tables_with_columns.emplace_back(DatabaseAndTableWithAlias{}, source_columns.getOrdinary());
        table.addHiddenColumns(source_columns.getMaterialized());
        table.addHiddenColumns(source_columns.getAliases());
        table.addHiddenColumns(
            metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::All).getNamesAndTypesList());
    }

    /// The optimizations of the AST are off, because they would remove aggregation keys from the result as constants.
    auto options = SelectQueryOptions{to_stage}.ignoreAlias().ignoreASTOptimizations();
    auto syntax_result
        = TreeRewriter(context).analyzeSelect(query_ast, TreeRewriterResult({}, source, storage_snapshot), options, tables_with_columns);

    replaceGlobalInOverValues(query_ast);

    auto & select_query = query_ast->as<ASTSelectQuery &>();

    ProjectionQueryAnalysis result;
    result.required_columns = syntax_result->requiredSourceColumns();
    Block source_header = storage_snapshot->getSampleBlockForColumns(result.required_columns);

    result.has_aggregation = !syntax_result->aggregates.empty() || select_query.groupBy();

    Names aggregation_key_names;
    if (ASTPtr group_by_ast = select_query.groupBy())
    {
        ASTs & key_asts = group_by_ast->children;

        if (settings[Setting::enable_positional_arguments])
            for (auto & key_ast : key_asts)
                replaceForPositionalArguments(key_ast, &select_query, ASTSelectQuery::Expression::GROUP_BY);

        /// The keys are analyzed to tell the constant ones, with no set of `IN` (see `replaceInWithNonConstant`).
        ASTPtr keys_without_sets = group_by_ast->clone();
        for (auto & key_ast : keys_without_sets->children)
            replaceInWithNonConstant(key_ast);
        auto keys_dag = analyzeExpressionToActionsDAG(
            keys_without_sets, syntax_result->required_source_columns, context,
            /*add_aliases=*/ false, /*project_result=*/ true, /*build_subquery_sets=*/ false);

        /// The names of the keys in `keys_dag`, by the name of each key.
        std::unordered_map<String, String> names_without_sets;
        for (size_t i = 0; i < key_asts.size(); ++i)
            names_without_sets.emplace(key_asts[i]->getColumnName(), keys_without_sets->children[i]->getColumnName());

        /// Only the initiator of a query removes the constant keys.
        bool remove_constant_keys
            = context->getClientInfo().distributed_depth == 0 || settings[Setting::distributed_group_by_no_merge] > 0;

        NameSet unique_keys;
        for (ssize_t i = 0; i < static_cast<ssize_t>(key_asts.size()); ++i)
        {
            ssize_t size = key_asts.size();

            const auto column_name = key_asts[i]->getColumnName();
            const auto * node = keys_dag.tryFindInOutputs(names_without_sets.at(column_name));
            if (!node)
                throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier (in GROUP BY): {}", column_name);

            /// A constant expression has a column.
            if (remove_constant_keys && node->column)
            {
                select_query.group_by_with_constant_keys = true;

                /// But the last key stays if there are no aggregate functions, otherwise there is nothing to aggregate by.
                if (!syntax_result->aggregates.empty() || size > 1)
                {
                    if (i + 1 < size)
                        key_asts[i] = std::move(key_asts.back());

                    key_asts.pop_back();

                    --i;
                    continue;
                }
            }

            if (unique_keys.insert(column_name).second)
                aggregation_key_names.push_back(column_name);
        }

        if (key_asts.empty())
        {
            select_query.setExpression(ASTSelectQuery::Expression::GROUP_BY, {});
            result.has_aggregation = !syntax_result->aggregates.empty();
        }
    }

    /// The `ALIAS` columns are not stored: the query reads the columns that they are calculated from.
    {
        const ColumnsDescription & source_columns = metadata_snapshot->getColumns();
        auto is_alias = [&](const String & column_name)
        {
            auto column_default = source_columns.getDefault(column_name);
            return column_default && column_default->kind == ColumnDefaultKind::Alias;
        };

        if (std::ranges::any_of(result.required_columns, is_alias))
        {
            ASTPtr required_columns_expression = make_intrusive<ASTExpressionList>();
            for (const auto & column_name : result.required_columns)
            {
                ASTPtr column_expression;
                if (is_alias(column_name))
                {
                    column_expression = source_columns.getDefault(column_name)->expression->clone();
                    /// An `ALIAS` column can read another one.
                    replaceAliasColumnsInQuery(column_expression, source_columns, syntax_result->array_join_result_to_source, context);
                    column_expression = addTypeConversionToAST(
                        std::move(column_expression), source_columns.get(column_name).type->getName(), source_columns.getAll(), context);
                    column_expression = setAlias(column_expression, column_name);
                }
                else
                    column_expression = make_intrusive<ASTIdentifier>(column_name);

                required_columns_expression->children.push_back(std::move(column_expression));
            }

            result.required_columns
                = TreeRewriter(context).analyze(required_columns_expression, {}, source, storage_snapshot)->requiredSourceColumns();
        }
    }

    if (to_stage == QueryProcessingStage::FetchColumns)
    {
        /// The part stores the columns of the table as they are.
        result.sample_block = std::move(source_header);
    }
    else if (!result.has_aggregation)
    {
        /// The part stores the results of the expressions of `SELECT`, as the calculation of the projection gives them.
        /// Only the names, the types and the constants are needed, so no function is called here: a function
        /// of a stored query may need what the creation or the loading of a table does not have, such as a user.
        ProjectionPlanner planner(query_ast, ColumnsDescription(source_header.getNamesAndTypesList()), context);
        auto columns = planner.getStoredColumnsOfNormalProjection();

        std::unordered_map<String, size_t> positions;
        for (const auto & column : syntax_result->required_source_columns)
            positions.emplace(column.name, positions.size());
        if (select_query.where())
            collectExpressionPositions(select_query.where(), positions);
        collectExpressionPositions(select_query.select(), positions);

        auto position_of = [&](const ColumnWithTypeAndName & column)
        {
            auto it = positions.find(column.name);
            return it == positions.end() ? positions.size() : it->second;
        };
        std::stable_sort(
            columns.begin(), columns.end(),
            [&](const ColumnWithTypeAndName & lhs, const ColumnWithTypeAndName & rhs) { return position_of(lhs) < position_of(rhs); });

        result.sample_block = Block(std::move(columns));
    }
    else
    {
        /// The part stores the keys and the states of the aggregate functions, as the calculation of the projection gives them.
        /// No function is called here either.
        ProjectionPlanner planner(query_ast, ColumnsDescription(source_header.getNamesAndTypesList()), context);
        Block header(planner.getStoredColumnsOfAggregateProjection());

        for (const auto & key_name : aggregation_key_names)
        {
            const auto & key = header.getByName(key_name);
            result.aggregation_keys.emplace_back(key.name, key.type);
            result.sample_block.insert({nullptr, key.type, key.name});
        }

        for (const auto & aggregate_ast : syntax_result->aggregates)
        {
            const auto & aggregate = header.getByName(aggregate_ast->getColumnName());
            result.sample_block.insert({nullptr, aggregate.type, aggregate.name});
        }
    }

    /// A constant keeps its column, so that the caller can tell it; the other columns are empty.
    for (auto & column : result.sample_block)
    {
        if (!column.column)
            column.column = column.type->createColumn();
        else if (!isColumnConst(*column.column))
            column.column = column.column->cloneEmpty();
    }

    return result;
}

}

ProjectionDescription ProjectionDescription::getProjectionFromAST(
    const ASTPtr & definition_ast,
    const ColumnsDescription & columns,
    const KeyDescription * partition_key,
    const ContextPtr & query_context,
    LoadingStrictnessLevel mode)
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

    ProjectionDescription result;
    result.definition_ast = projection_definition->clone();
    result.name = projection_definition->name;

    if (projection_definition->index)
    {
        chassert(projection_definition->type);
        result.index = ProjectionIndexFactory::instance().get(*projection_definition);
    }

    /// Compute effective MergeTree settings for the projection (defaults possibly contributed by
    /// the projection index, with user-supplied WITH SETTINGS overrides applied on top). This must
    /// happen before fillProjectionDescription[ByQuery] because the latter reconstructs settings
    /// from result.settings_changes to drive implicit-minmax skip-index creation.
    auto merge_tree_settings = result.index ? result.index->getDefaultSettings() : std::make_shared<MergeTreeSettings>();
    if (projection_definition->with_settings)
        merge_tree_settings->applyChanges(projection_definition->with_settings->changes, query_context, isLoadingFromExistingMetadata(mode));
    result.settings_changes = merge_tree_settings->changes();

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

        for (const auto & change : result.settings_changes)
        {
            if (!ALLOWED_PROJECTION_SETTINGS.contains(change.name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is not allowed for projections", change.name);
        }

        /// What `WITH SETTINGS` changes from the defaults this projection would otherwise have.
        auto default_settings = result.index ? result.index->getDefaultSettings() : std::make_shared<MergeTreeSettings>();
        query_context->checkMergeTreeSettingsConstraints(*default_settings, merge_tree_settings->changesFrom(*default_settings));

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

    StoragePtr storage = createProjectionQuerySource(columns, MergeTreeData::createVirtuals(partition_key));

    bool positional_arguments_for_projections = query_context->getSettingsRef()[Setting::enable_positional_arguments_for_projections];

    /// Force INITIAL_QUERY so that the Analyzer's replaceNodesWithPositionalArguments
    /// works correctly even in DatabaseReplicated mode (where query_kind == SECONDARY_QUERY).
    auto mut_context = Context::createCopy(query_context);
    mut_context->setSetting("enable_positional_arguments", positional_arguments_for_projections);
    /// Projection required-columns must always expand ALIAS columns, regardless of session settings.
    mut_context->setSetting("optimize_respect_aliases", true);
    /// Resolve aliases as a reload of the stored definition does, which analyzes it with the server settings.
    mut_context->setSetting(
        "prefer_column_name_to_alias", query_context->getGlobalContext()->getSettingsRef()[Setting::prefer_column_name_to_alias].value);
    /// A projection is always calculated locally. With parallel replicas the analysis treats the source as remote
    /// and replaces the right hand side of `GLOBAL IN` in the stored query in place with a temporary table, which
    /// does not exist when the projection is calculated. The context may be the global one (with the settings of the
    /// default profile) when the storage is created or attached, so a session setting cannot prevent it.
    mut_context->setSetting("enable_parallel_replicas", Field(0));
    /// The same as in `ProjectionPlanner`, which calculates the projection: the meaning of an aggregate function
    /// in the stored query does not depend on the settings.
    mut_context->setSetting("implicit_merge_of_aggregate_function_states", false);
    /// A projection is stored SQL: read table names in it as written.
    mut_context->setAllowCompoundTableIdentifierQualification(false);
    mut_context->setQueryKindInitial();
    /// The aggregates in a stored projection are not checked against the codec settings of the query
    /// (`IAggregateFunction::checkAllowedBySettings`). A fresh definition (`CREATE`, `ADD PROJECTION`) is checked against the
    /// settings of the query that defines it.
    if (!check_settings_of_query)
        markContextForStoredDefinition(mut_context);

    /// The same for the key expressions of the projection, which are analysed with the settings of `query_context` otherwise.
    ContextPtr key_context = check_settings_of_query ? query_context : createContextForStoredDefinition(query_context);

    bool is_aggregate = false;
    {
        /// Use all column names and types but as Ordinary columns for the Analyzer. This avoids
        /// QueryAnalyzer::initializeTableExpressionData eagerly resolving ALIAS column expressions
        /// (which may fail when session settings like allow_nonconst_timezone_arguments are unavailable,
        /// e.g. during ATTACH TABLE), while still allowing the projection query to reference any column
        /// including table-level ALIAS columns by name.
        StoragePtr analyzer_storage
            = createProjectionQuerySource(ColumnsDescription(columns.getAll()), MergeTreeData::createVirtuals(partition_key));

        auto query_tree = buildProjectionQueryTree(result.query_ast, analyzer_storage, mut_context);
        auto & query_node = query_tree->as<QueryNode &>();

        is_aggregate = query_node.hasGroupBy() || hasAggregateFunctionNodes(query_tree);

        ConvertToASTOptions ast_options;
        ast_options.fully_qualified_identifiers = false;

        /// Expand aliases in projection ORDER BY using the Analyzer-resolved query tree.
        /// cloneToASTSelect() appends the ORDER BY expression as the last SELECT child,
        /// so the last resolved projection column has aliases fully expanded.
        if (projection_order_by)
        {
            auto & projection_nodes = query_node.getProjection().getNodes();
            projection_order_by = projection_nodes.back()->toAST(ast_options);
            projection_order_by->setAlias({});
        }

        /// An identifier in `WHERE` may refer to an alias of the query, not to the column: the rows are filtered
        /// by the resolved `WHERE`, in which a substituted alias keeps its name.
        if (result.where_clause_ast)
            result.where_clause_ast = query_node.getWhere()->toAST(ast_options);
    }

    /// With `WHERE` the query runs to `WithMergeableState`, whose header holds the results of the `SELECT` expressions,
    /// so the `ORDER BY` appended to `SELECT` is replaced with the columns it reads: the part stores those, not its result.
    if (projection_order_by && result.where_clause_ast && !is_aggregate)
    {
        auto metadata_snapshot = storage->getInMemoryMetadataPtr(query_context, false);
        const auto virtuals = metadata_snapshot->virtuals;
        auto & select_list = result.query_ast->as<ASTSelectQuery &>().select()->children;
        select_list.pop_back();
        for (const auto & column :
             KeyDescription::getKeyFromAST(projection_order_by, columns, virtuals, key_context).expression->getRequiredColumns())
        {
            /// A column of the source table, which an alias of the same name does not replace.
            auto identifier = make_intrusive<ASTIdentifier>(column);
            IdentifierSemantic::setMembership(*identifier, 0);
            select_list.push_back(std::move(identifier));
        }
    }

    auto analysis = analyzeProjectionQuery(
        result.query_ast,
        storage,
        (is_aggregate || result.where_clause_ast) ? QueryProcessingStage::WithMergeableState : QueryProcessingStage::FetchColumns,
        mut_context);

    result.required_columns = std::move(analysis.required_columns);
    /// the syntax analysis can take an EPHEMERAL column as the smallest one, but a part does not store it
    std::erase_if(result.required_columns, [&](const String & column_name) { return columns.getEphemeral().contains(column_name); });
    /// the calculation counts the rows of the block, so the block needs a column
    if (result.required_columns.empty())
        result.required_columns.push_back(ExpressionActions::getSmallestColumn(columns.getAllPhysical()).name);
    result.sample_block = std::move(analysis.sample_block);

    StorageInMemoryMetadata metadata;
    metadata.partition_key = KeyDescription::buildEmptyKey();

    const auto & query_select = result.query_ast->as<const ASTSelectQuery &>();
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
        if (const auto & group_expression_list = query_select.groupBy())
        {
            ASTPtr order_expression;
            if (group_expression_list->children.size() == 1)
            {
                result.key_size = 1;
                order_expression = make_intrusive<ASTIdentifier>(group_expression_list->children.front()->getColumnName());
            }
            else
            {
                auto function_node = make_intrusive<ASTFunction>();
                function_node->name = "tuple";
                function_node->arguments = group_expression_list->clone();
                result.key_size = function_node->arguments->children.size();
                for (auto & child : function_node->arguments->children)
                    child = make_intrusive<ASTIdentifier>(child->getColumnName());
                function_node->children.push_back(function_node->arguments);
                order_expression = function_node;
            }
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
        for (const auto & key : analysis.aggregation_keys)
            result.sample_block_for_keys.insert({nullptr, key.type, key.name});
    }
    else
    {
        result.type = ProjectionDescription::Type::Normal;

        auto metadata_snapshot = storage->getInMemoryMetadataPtr(query_context, false);
        const auto virtuals = metadata_snapshot->virtuals;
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
        std::erase_if(result.required_columns, [](const String & s) { return s.contains("_part_offset"); });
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
        if (columns.hasSubcolumn(GetColumnsOptions::All, column_with_type_name.name))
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

    metadata.setColumns(std::move(metadata_columns));
    metadata.setVirtuals(createProjectionVirtuals(partition_key));

    /// Initialize implicit-minmax skip indices from the effective projection-level MergeTree settings
    /// (defaults from the projection index plus any user-supplied WITH SETTINGS overrides).
    metadata.add_minmax_index_for_numeric_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_numeric_columns];
    metadata.add_minmax_index_for_string_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_string_columns];
    metadata.add_minmax_index_for_temporal_columns = projection_settings[MergeTreeSetting::add_minmax_index_for_temporal_columns];
    metadata.add_minmax_index_for_block_number_column = projection_settings[MergeTreeSetting::add_minmax_index_for_block_number_column];
    metadata.add_minmax_index_for_block_offset_column = projection_settings[MergeTreeSetting::add_minmax_index_for_block_offset_column];
    metadata.addImplicitIndicesForVirtualColumns(query_context);
    for (const auto & column : metadata.columns)
        metadata.addImplicitIndicesForColumn(column, query_context);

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

    StoragePtr storage = createProjectionQuerySource(columns, MergeTreeData::createVirtuals(partition_key));
    auto analysis = analyzeProjectionQuery(result.query_ast, storage, QueryProcessingStage::WithMergeableState, query_context);
    result.required_columns = std::move(analysis.required_columns);
    result.sample_block = std::move(analysis.sample_block);

    std::set<size_t> constant_positions;
    for (size_t i = 0; i < result.sample_block.columns(); ++i)
    {
        if (typeid_cast<const ColumnConst *>(result.sample_block.getByPosition(i).column.get()))
            constant_positions.insert(i);
    }
    result.sample_block.erase(constant_positions);

    if (analysis.has_aggregation)
    {
        for (const auto & key : analysis.aggregation_keys)
        {
            if (result.sample_block.has(key.name))
            {
                result.sample_block_for_keys.insert({nullptr, key.type, key.name});
                result.partition_value_indices.push_back(result.sample_block.getPositionByName(key.name));
            }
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
    metadata.setVirtuals(createProjectionVirtuals(partition_key));
    metadata.partition_key = KeyDescription::buildEmptyKey();
    metadata.sorting_key = KeyDescription::buildEmptyKey();
    metadata.primary_key = KeyDescription::buildEmptyKey();
    result.metadata = std::make_shared<StorageInMemoryMetadata>(metadata);
    return result;
}

Block ProjectionDescription::calculate(
    const Block & block, UInt64 starting_offset, ContextPtr context, const IColumnPermutation * perm_ptr) const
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
        return index->calculate(*this, block, starting_offset, context, perm_ptr);
    }

    return calculateByQuery(block, starting_offset, context, perm_ptr);
}

Block ProjectionDescription::calculateByQuery(
    const Block & block, UInt64 starting_offset, ContextPtr context, const IColumnPermutation * perm_ptr) const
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
        auto uint64 = std::make_shared<DataTypeUInt64>();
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
    if (block.has(RowExistsColumn::name))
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
            auto source_column = source_block.getColumnOrSubcolumnByName(source_column_name);
            source_column.name = column.name;
            projection_block.insert(std::move(source_column));
        }
        return projection_block;
    }

    /// `_part_offset` is added above, so it is an ordinary column of the source block.
    ProjectionPlanner planner(query_ast, ColumnsDescription(source_block.getNamesAndTypesList()), context);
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
    const ContextPtr & query_context)
{
    ProjectionsDescription result;
    if (str.empty())
        return result;

    ParserProjectionDeclarationList parser;
    ASTPtr list = parseQuery(parser, str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    for (const auto & projection_ast : list->children)
    {
        auto projection = ProjectionDescription::getProjectionFromAST(projection_ast, columns, parent_partition_key, query_context);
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
