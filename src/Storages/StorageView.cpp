#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Access/User.h>
#include <Access/ViewDefinerDependencies.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Storages/AlterCommands.h>
#include <Storages/StorageView.h>
#include <Storages/StorageFactory.h>
#include <Storages/SelectQueryDescription.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Common/typeid_cast.h>
#include <base/sort.h>

#include <Core/Settings.h>

#include <QueryPipeline/Pipe.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/IProcessor.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>

#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Parsers/QueryParameterVisitor.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsMap additional_table_filters;
    extern const SettingsString parallel_replicas_custom_key;
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}


namespace
{

bool isNullableOrLcNullable(DataTypePtr type)
{
    if (type->isNullable())
        return true;

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return lc_type->getDictionaryType()->isNullable();

    return false;
}

/// Returns `true` if there are nullable column in src but corresponding column in dst is not
bool changedNullabilityOneWay(const Block & src_block, const Block & dst_block)
{
    std::unordered_map<String, bool> src_nullable;
    for (const auto & col : src_block)
        src_nullable[col.name] = isNullableOrLcNullable(col.type);

    for (const auto & col : dst_block)
    {
        if (!isNullableOrLcNullable(col.type) && src_nullable[col.name])
            return true;
    }
    return false;
}

bool hasJoin(const ASTSelectQuery & select)
{
    const auto & tables = select.tables();
    if (!tables || tables->children.size() < 2)
        return false;

    const auto & joined_table = tables->children[1]->as<ASTTablesInSelectQueryElement &>();
    return joined_table.table_join != nullptr;
}

bool hasJoin(const ASTSelectWithUnionQuery & ast)
{
    for (const auto & child : ast.list_of_selects->children)
    {
        if (const auto * select = child->as<ASTSelectQuery>(); select && hasJoin(*select))
            return true;
    }
    return false;
}

bool readsTableFunctionWithSecrets(const IAST & ast)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->table_function)
    {
        const auto * function = table_expression->table_function->as<ASTFunction>();
        /// A call of a parameterized view looks like a table function whose arguments are all masked.
        if (function && TableFunctionFactory::instance().isTableFunctionName(function->name)
            && function->hasSecretParts())
            return true;
    }
    for (const auto & child : ast.children)
        if (child && readsTableFunctionWithSecrets(*child))
            return true;
    return false;
}

/// Like a `DEFINER` body, such a body reads with an identity the invoker does not have.
void dropInvokerFiltersIfBodyReadsWithStoredCredentials(Context & view_context, const StorageInMemoryMetadata & metadata)
{
    if (metadata.sql_security_type == SQLSecurityType::DEFINER || metadata.sql_security_type == SQLSecurityType::NONE)
        return;
    const auto & settings = view_context.getSettingsRef();
    const bool has_filters = !settings[Setting::additional_table_filters].value.empty();
    const bool has_custom_key = view_context.canUseParallelReplicasCustomKey()
        || !settings[Setting::parallel_replicas_custom_key].value.empty();
    if (!has_filters && !has_custom_key)
        return;
    if (!StorageView::readsTableFunctionWithStoredCredentials(metadata))
        return;
    if (has_filters)
        view_context.resetSettingsToDefaultValue({"additional_table_filters"});
    if (has_custom_key)
    {
        view_context.setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
        view_context.setSetting("parallel_replicas_custom_key", String{});
    }
}

/** There are no limits on the maximum size of the result for the view.
  *  Since the result of the view is not the result of the entire query.
  */
ContextPtr getViewContext(ContextPtr context, const StorageSnapshotPtr & storage_snapshot)
{
    auto view_context = storage_snapshot->metadata->getSQLSecurityOverriddenContext(context);
    Settings view_settings = view_context->getSettingsCopy();
    view_settings[Setting::max_result_rows] = 0;
    view_settings[Setting::max_result_bytes] = 0;
    view_settings[Setting::extremes] = false;
    view_context->setSettings(view_settings);
    if (storage_snapshot->storage.getStorageID().database_name != ITableFunction::getDatabaseName())
        dropInvokerFiltersIfBodyReadsWithStoredCredentials(*view_context, *storage_snapshot->metadata);
    /// The view query is the inner query of the view:
    /// e.g. it must read the table itself, not the inserted block of a materialized view.
    view_context->setIsViewInnerQuery(true);
    return view_context;
}

/// Reads a view whose plan is hidden from the user (see `StorageView::isSealedForExplain`). The plan of the view is kept
/// inside this step rather than as its subtree: it is optimized on its own, and `EXPLAIN` shows this step alone.
class ReadFromSealedViewStep final : public ISourceStep
{
public:
    ReadFromSealedViewStep(QueryPlan view_plan_, const ContextPtr & view_context)
        : ISourceStep(view_plan_.getCurrentHeader())
        , view_plan(std::move(view_plan_))
        , optimization_settings(view_context)
    {
        view_plan.optimize(optimization_settings);
    }

    String getName() const override { return "ReadFromSealedView"; }

    QueryPlanStepPtr clone() const override
    {
        return std::unique_ptr<ReadFromSealedViewStep>(new ReadFromSealedViewStep(view_plan.clone(), optimization_settings));
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override
    {
        auto view_pipeline = view_plan.buildQueryPipeline(optimization_settings, settings, /*do_optimize=*/ false);
        QueryPlanResourceHolder resources;
        auto pipe = QueryPipelineBuilder::getPipe(std::move(*view_pipeline), resources);

        /// The processors name the steps they come from and carry their descriptions, which show up in
        /// `EXPLAIN PIPELINE graph = 1`. Attribute them to this step instead.
        for (const auto & processor : pipe.getProcessors())
        {
            processor->setQueryPlanStep(this);
            processor->setDescription({});
        }

        pipeline.init(std::move(pipe));
        pipeline.addResources(resources);
    }

    /// `getChildPlans` is deliberately left at the base implementation, which reports no child plans:
    /// it is what `EXPLAIN` walks.

    void describePipeline(FormatSettings &) const override {}

private:
    /// For `clone`: the plan is already optimized.
    ReadFromSealedViewStep(QueryPlan view_plan_, QueryPlanOptimizationSettings optimization_settings_)
        : ISourceStep(view_plan_.getCurrentHeader())
        , view_plan(std::move(view_plan_))
        , optimization_settings(std::move(optimization_settings_))
    {
    }

    QueryPlan view_plan;
    QueryPlanOptimizationSettings optimization_settings;
};

/// Whether the query runs with the identity the query of the view runs with: its definer, with the definer's default roles.
/// Such a query can read whatever the view reads.
bool runsAsDefiner(const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER || !metadata.definer)
        return false;

    /// A secondary query runs as the user the initiator was authenticated as (or as the cluster user),
    /// so only an initial query is known to have the definer's full identity.
    if (context->getClientInfo().query_kind != ClientInfo::QueryKind::INITIAL_QUERY)
        return false;

    /// By ID: users of different storages may share a name.
    const auto definer_id = context->getAccessControl().find<User>(*metadata.definer);
    const auto user = context->getAccess()->tryGetUser();
    if (!definer_id || !user || context->getUserID() != definer_id)
        return false;

    auto default_roles = user->granted_roles.findGranted(user->default_roles);
    auto current_roles = context->getCurrentRoles();
    ::sort(default_roles.begin(), default_roles.end());
    ::sort(current_roles.begin(), current_roles.end());
    return current_roles == default_roles;
}

/// Whether the plan of the view, which runs with the view's privileges, holds nothing new to the user.
/// That is the case for the definer, and for a user who could have created the same view: `SET DEFINER` on the
/// definer (or `ALLOW SQL SECURITY NONE` for a `NONE` view) is not enough for that, because `CREATE VIEW` also
/// checks the access of the creator to everything the query of the view reads. So the user must also be able
/// to read whatever any query can read: tables, dictionaries, table functions and named collections, and to
/// create a view in the database of this view.
bool canSeeViewPlan(const StorageID & view_id, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    const auto access = context->getAccess();

    if (metadata.sql_security_type == SQLSecurityType::NONE)
    {
        if (!access->isGranted(AccessType::ALLOW_SQL_SECURITY_NONE))
            return false;
    }
    else
    {
        if (!metadata.definer)
            return false;
        if (runsAsDefiner(metadata, context))
            return true;
        if (!access->isGranted(AccessType::SET_DEFINER, *metadata.definer))
            return false;
    }

    if (!access->isGranted(AccessType::CREATE_VIEW, view_id.getDatabaseName(), view_id.getTableName()))
        return false;

    return access->isGranted(AccessFlags(AccessType::SELECT) | AccessType::dictGet | AccessType::READ | AccessType::CREATE_TEMPORARY_TABLE
                             | AccessType::NAMED_COLLECTION);
}

}

StorageView::StorageView(
    const StorageID & table_id_,
    const ASTCreateQuery & query,
    const ColumnsDescription & columns_,
    const String & comment,
    bool is_parameterized_view_,
    bool converts_query_result_to_columns_)
    : IStorage(table_id_)
    , converts_query_result_to_columns(converts_query_result_to_columns_)
{
    StorageInMemoryMetadata storage_metadata;
    if (!is_parameterized_view_)
    {
        /// If CREATE query is to create parameterized view, then we dont want to set columns
        if (!query.isParameterizedView())
            storage_metadata.setColumns(columns_);
    }
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setComment(comment);
    if (query.sql_security)
        storage_metadata.setSQLSecurity(query.sql_security->as<ASTSQLSecurity &>());

    if (storage_metadata.sql_security_type == SQLSecurityType::DEFINER)
    {
        if (!storage_metadata.definer)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Cannot resolve DEFINER = CURRENT_USER of {} {} without a current user. "
                "If the definer is a user named `CURRENT_USER`, quote it in the stored definition",
                getName(), table_id_.getNameForLogs());
        ViewDefinerDependencies::instance().addViewDependency(*storage_metadata.definer, table_id_);
    }

    if (!query.select)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "SELECT query is not specified for {}", getName());
    SelectQueryDescription description;

    description.inner_query = query.select->ptr();

    NormalizeSelectWithUnionQueryVisitor::Data data{SetOperationMode::Unspecified};
    NormalizeSelectWithUnionQueryVisitor{data}.visit(description.inner_query);

    is_parameterized_view = is_parameterized_view_ || query.isParameterizedView();
    storage_metadata.setSelectQuery(description);
    setInMemoryMetadata(storage_metadata);
}

bool StorageView::isSealedForExplain(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    if (!context->isExplain())
        return false;

    if (metadata.sql_security_type != SQLSecurityType::DEFINER && metadata.sql_security_type != SQLSecurityType::NONE)
        return false;

    return !canSeeViewPlan(getStorageID(), metadata, context) && !canDisplaySecrets(context);
}

void StorageView::read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum /*processed_stage*/,
        const size_t /*max_block_size*/,
        const size_t /*num_streams*/)
{
    ASTPtr current_inner_query = storage_snapshot->metadata->getSelectQuery().inner_query;

    if (query_info.view_query)
    {
        if (!query_info.view_query->as<ASTSelectWithUnionQuery>())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected optimized VIEW query");
        current_inner_query = query_info.view_query->clone();
    }

    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    const bool sealed = isSealedForExplain(*storage_snapshot->metadata, context);

    if (context->getSettingsRef()[Setting::allow_experimental_analyzer])
    {
        auto view_context = getViewContext(context, storage_snapshot);
        /// The outer filter is used only to analyze the indexes of the inner tables. The plan of a sealed view is optimized
        /// on its own, so it does not get the filter.
        InterpreterSelectQueryAnalyzer interpreter(
            current_inner_query, view_context, options, column_names, sealed ? nullptr : query_info.filter_actions_dag.get());
        interpreter.addStorageLimits(*query_info.storage_limits);
        query_plan = std::move(interpreter).extractQueryPlan();
    }
    else
    {
        auto view_context = getViewContext(context, storage_snapshot);
        InterpreterSelectWithUnionQuery interpreter(current_inner_query, view_context, options, column_names);
        interpreter.addStorageLimits(*query_info.storage_limits);
        interpreter.buildQueryPlan(query_plan);
    }

    /// It's expected that the columns read from storage are not constant.
    /// Because method 'getSampleBlockForColumns' is used to obtain a structure of result in InterpreterSelectQuery.
    ActionsDAG materializing_actions(query_plan.getCurrentHeader()->getColumnsWithTypeAndName());
    materializing_actions.addMaterializingOutputActions(/*materialize_sparse=*/ true);

    auto materializing = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(materializing_actions));
    materializing->setStepDescription("Materialize constants after VIEW subquery");
    query_plan.addStep(std::move(materializing));

    /// And also convert to expected structure.
    const auto & expected_header = storage_snapshot->getSampleBlockForColumns(column_names);
    const auto & header = query_plan.getCurrentHeader();

    const auto * select_with_union = current_inner_query->as<ASTSelectWithUnionQuery>();
    if (!converts_query_result_to_columns && select_with_union && hasJoin(*select_with_union)
        && changedNullabilityOneWay(*header, expected_header))
    {
        throw DB::Exception(ErrorCodes::INCORRECT_QUERY,
                            "Query from view {} returned Nullable column having not Nullable type in structure. "
                            "If query from view has JOIN, it may be cause by different values of 'join_use_nulls' setting. "
                            "You may explicitly specify 'join_use_nulls' in 'CREATE VIEW' query to avoid this error",
                            getStorageID().getFullTableName());
    }

    auto convert_actions_dag = ActionsDAG::makeConvertingActions(
            header->getColumnsWithTypeAndName(),
            expected_header.getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            context);

    auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(convert_actions_dag));
    converting->setStepDescription("Convert VIEW subquery result to VIEW table structure");
    query_plan.addStep(std::move(converting));

    if (sealed)
    {
        auto view_context = getViewContext(context, storage_snapshot);
        const size_t max_threads = query_plan.getMaxThreads();
        const bool concurrency_control = query_plan.getConcurrencyControl();

        auto read_from_sealed_view = std::make_unique<ReadFromSealedViewStep>(std::move(query_plan), view_context);
        read_from_sealed_view->setStepDescription(
            getStorageID().getFullNameNotQuoted() + ", plan hidden without the displaySecretsInShowAndSelect privilege",
            context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
        query_plan = QueryPlan();
        query_plan.addStep(std::move(read_from_sealed_view));
        /// The view is read on the threads its plan was built for, as when the view is not sealed.
        query_plan.setMaxThreads(max_threads);
        query_plan.setConcurrencyControl(concurrency_control);
    }
}

void StorageView::drop()
{
    auto table_id = getStorageID();

    if (getInMemoryMetadataPtr()->sql_security_type == SQLSecurityType::DEFINER)
        ViewDefinerDependencies::instance().removeViewDependencies(table_id);
}

void StorageView::alter(
    const AlterCommands & params,
    ContextPtr context,
    AlterLockHolder &)
{
    auto table_id = getStorageID();
    StorageInMemoryMetadata new_metadata = getInMemoryMetadata();
    StorageInMemoryMetadata old_metadata = getInMemoryMetadata();
    params.apply(new_metadata, context);

    DatabaseCatalog::instance()
        .getDatabase(table_id.database_name)
        ->alterTable(context, table_id, new_metadata, /*validate_new_create_query=*/true);

    auto & instance = ViewDefinerDependencies::instance();
    if (old_metadata.sql_security_type == SQLSecurityType::DEFINER)
        instance.removeViewDependencies(table_id);

    if (new_metadata.sql_security_type == SQLSecurityType::DEFINER)
        instance.addViewDependency(*new_metadata.definer, table_id);

    setInMemoryMetadata(new_metadata);
}

static ASTTableExpression * getFirstTableExpression(ASTSelectQuery & select_query)
{
    if (!select_query.tables() || select_query.tables()->children.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No table expression in view select AST");

    auto * select_element = select_query.tables()->children[0]->as<ASTTablesInSelectQueryElement>();

    if (!select_element->table_expression)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect table expression");

    return select_element->table_expression->as<ASTTableExpression>();
}

void StorageView::replaceQueryParametersIfParameterizedView(ASTPtr & outer_query, const NameToNameMap & parameter_values)
{
    ReplaceQueryParameterVisitor visitor(parameter_values);
    visitor.visit(outer_query);
}

void StorageView::replaceWithSubquery(ASTSelectQuery & outer_query, ASTPtr view_query, ASTPtr & view_name, bool parameterized_view)
{
    ASTTableExpression * table_expression = getFirstTableExpression(outer_query);

    if (!table_expression->database_and_table_name)
    {
        /// If it's a view or merge table function, add a fake db.table name.
        /// For parameterized view, the function name is the db.view name, so add the function name
        if (table_expression->table_function)
        {
            auto table_function_name = table_expression->table_function->as<ASTFunction>()->name;
            if (table_function_name == "view" || table_function_name == "viewIfPermitted")
                table_expression->database_and_table_name = make_intrusive<ASTTableIdentifier>("__view");
            else if (table_function_name == "merge")
                table_expression->database_and_table_name = make_intrusive<ASTTableIdentifier>("__merge");
            else if (parameterized_view)
                table_expression->database_and_table_name = make_intrusive<ASTTableIdentifier>(table_function_name);

        }
        if (!table_expression->database_and_table_name)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect table expression");
    }

    DatabaseAndTableWithAlias db_table(table_expression->database_and_table_name);
    String alias = db_table.alias.empty() ? db_table.table : db_table.alias;

    view_name = table_expression->database_and_table_name;
    table_expression->database_and_table_name = {};
    table_expression->subquery = make_intrusive<ASTSubquery>(view_query);
    table_expression->subquery->setAlias(alias);

    for (auto & child : table_expression->children)
        if (child.get() == view_name.get())
            child = view_query;
        else if (child.get()
                 && child->as<ASTFunction>()
                 && table_expression->table_function
                 && table_expression->table_function->as<ASTFunction>()
                 && child->as<ASTFunction>()->name == table_expression->table_function->as<ASTFunction>()->name)
            child = view_query;
}

ASTPtr StorageView::restoreViewName(ASTSelectQuery & select_query, const ASTPtr & view_name)
{
    ASTTableExpression * table_expression = getFirstTableExpression(select_query);

    if (!table_expression->subquery)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect table expression");

    ASTPtr subquery = table_expression->subquery;
    table_expression->subquery = {};
    table_expression->database_and_table_name = view_name;

    for (auto & child : table_expression->children)
        if (child.get() == subquery.get())
            child = view_name;
    return subquery->children[0];
}

void StorageView::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /* local_context */) const
{
    for (const auto & command : commands)
    {
        if (!command.isCommentAlter() && command.type != AlterCommand::MODIFY_SQL_SECURITY)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}", command.type, getName());
    }
}

bool StorageView::readsTableFunctionWithStoredCredentials(const StorageInMemoryMetadata & metadata)
{
    const auto & query = metadata.getSelectQuery().inner_query;
    return query && readsTableFunctionWithSecrets(*query);
}

void registerStorageView(StorageFactory & factory)
{
    factory.registerStorage("View", [](const StorageFactory::Arguments & args)
    {
        if (args.query.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Specifying ENGINE is not allowed for a View");

        return std::make_shared<StorageView>(args.table_id, args.query, args.columns, args.comment);
    });
}

}
