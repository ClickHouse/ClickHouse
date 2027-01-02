#include <Access/AccessControl.h>
#include <Access/User.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Access/ContextAccess.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Storages/AlterCommands.h>
#include <Storages/StorageView.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFactory.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/SelectQueryDescription.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Common/CurrentThread.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/scope_guard_safe.h>
#include <Interpreters/PreparedSets.h>
#include <IO/WriteBufferFromString.h>
#include <base/sort.h>

#include <ranges>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Common/typeid_cast.h>

#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>

#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Parsers/QueryParameterVisitor.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Planner/findQueryForParallelReplicas.h>
#include <Databases/IDatabase.h>

namespace DB
{
namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsBool extremes;
    extern const SettingsBool final;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool parallel_replicas_allow_view_over_mergetree;
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsBool parallel_replicas_plan_based;
    extern const SettingsBool enable_positional_arguments;
    extern const SettingsSQLSecurityViewIsolation sql_security_view_isolation;
    extern const SettingsMap additional_table_filters;
    extern const SettingsString parallel_replicas_custom_key;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SAMPLING_NOT_SUPPORTED;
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

bool hasSubquery(const ASTPtr & expr)
{
    if (!expr)
    {
        return false;
    }
    if (expr->as<ASTSubquery>())
    {
        return true;
    }
    for (const auto & child : expr->children)
    {
        if (hasSubquery(child))
        {
            return true;
        }
    }
    return false;
}

/// Returns true if the expression contains an aggregate function anywhere in its tree.
bool hasAggregate(const ASTPtr & expr)
{
    if (!expr)
    {
        return false;
    }
    if (const auto * func = expr->as<ASTFunction>())
    {
        if (AggregateFunctionFactory::instance().isAggregateFunctionName(func->name))
        {
            return true;
        }
    }
    for (const auto & child : expr->children)
    {
        if (hasAggregate(child))
        {
            return true;
        }
    }
    return false;
}

/// Returns true if the expression contains a scalar subquery or a window function anywhere in its tree.
bool hasSubqueryOrWindow(const ASTPtr & expr)
{
    if (!expr)
    {
        return false;
    }
    if (expr->as<ASTSubquery>())
    {
        return true;
    }
    if (const auto * func = expr->as<ASTFunction>())
    {
        if (!func->window_name.empty() || func->window_definition)
        {
            return true;
        }
    }
    for (const auto & child : expr->children)
    {
        if (hasSubqueryOrWindow(child))
        {
            return true;
        }
    }
    return false;
}

/// Returns the underlying storage if the view's inner query is "trivial":
/// a plain SELECT of columns, expressions, or * from a single table, optionally with a simple WHERE
/// (no subqueries), and no other transformations. Scalar subqueries, window functions, and aggregate
/// functions in the SELECT list are not allowed.
/// Returns nullptr if any condition is not met.
StoragePtr tryGetTrivialViewUnderlyingStorage(const ASTPtr & inner_query, ContextPtr context)
{
    const auto * select_with_union = inner_query->as<ASTSelectWithUnionQuery>();
    if (!select_with_union || select_with_union->list_of_selects->children.size() != 1)
    {
        return nullptr;
    }

    const auto * select = select_with_union->list_of_selects->children[0]->as<ASTSelectQuery>();
    if (!select)
    {
        return nullptr;
    }

    /// Non-deterministic / server-local functions (hostName, nowInBlock, ...) inside the view
    /// body are intentionally not checked here: the body is read through StorageDistributed::read
    /// in both the pushdown and non-pushdown paths, so those expressions run on the shards either
    /// way. Only the outer query needs that gate, applied in PlannerJoinTree.cpp.
    ///
    /// A SETTINGS clause in the view body is rejected outright (fail close). Some query-level
    /// settings (notably `limit` and `offset`) are turned into QueryNode limit/offset by
    /// QueryTreeBuilder, so a body such as `SELECT id FROM dist SETTINGS limit = 1` would be limited
    /// once globally on the normal path but once per shard on the pushdown path, changing the
    /// result. Rather than enumerate every result-changing setting, disqualify any SETTINGS clause.
    /// GROUP BY ALL and LIMIT BY ALL set boolean flags (group_by_all / limit_by_all) while leaving the
    /// corresponding expression lists (groupBy() / limitBy()) empty, so the list checks above miss them
    /// and they must be checked via the flags. Like their explicit counterparts, they aggregate or
    /// limit per shard under the pushdown instead of once globally on the normal path, changing the
    /// result. The WITH TOTALS/ROLLUP/CUBE/GROUPING SETS modifiers are likewise aggregation markers,
    /// and limitByLength()/limitByOffset() carry the N/OFFSET of a LIMIT BY — all rejected fail-close.
    /// A `LIMIT [n] AFTER/UNTIL` range is applied once on the initiator on the normal path
    /// (StorageDistributed::getOptimizedQueryProcessingStageAnalyzer keeps the default stage for it), whereas
    /// the pushdown would apply it on every shard to that shard's rows, so it is rejected as well.
    ///
    /// ORDER BY ALL differs: the parser populates orderBy() with a placeholder `all` element in
    /// addition to setting order_by_all, so the orderBy() check above already rejects it (ORDER BY ALL
    /// with an outer LIMIT would otherwise let the coordinator return a shard-local first row instead
    /// of the globally first one). order_by_all is still checked here as defense-in-depth in case the
    /// body AST is ever produced without that placeholder.
    if (select->with() || select->prewhere()
        || (select->where() && hasSubquery(select->where()))
        || select->groupBy() || select->group_by_all
        || select->group_by_with_totals || select->group_by_with_rollup
        || select->group_by_with_cube || select->group_by_with_grouping_sets
        || select->having() || select->qualify()
        || select->orderBy() || select->order_by_all || select->shuffle
        || select->limitLength() || select->limitOffset()
        || select->limitAfter() || select->limitUntil()
        || select->limitBy() || select->limit_by_all
        || select->limitByLength() || select->limitByOffset()
        || select->distinct
        || select->settings())
    {
        return nullptr;
    }

    const auto select_expr_list = select->select();
    if (!select_expr_list)
    {
        return nullptr;
    }
    for (const auto & expr : select_expr_list->children)
    {
        if (const auto * asterisk = expr->as<ASTAsterisk>())
        {
            /// Column transformers (APPLY/REPLACE/EXCEPT) can carry aggregate, window, or
            /// non-deterministic expressions, making the view non-trivial.
            if (asterisk->transformers)
                return nullptr;
            continue;
        }
        if (const auto * qualified_asterisk = expr->as<ASTQualifiedAsterisk>())
        {
            if (qualified_asterisk->transformers)
                return nullptr;
            continue;
        }
        if (hasSubqueryOrWindow(expr) || hasAggregate(expr))
        {
            return nullptr;
        }
    }

    const auto tables = select->tables();
    /// Every JOIN and ARRAY JOIN clause is a separate element of this list.
    if (!tables || tables->children.size() != 1)
    {
        return nullptr;
    }

    const auto * table_element = tables->children[0]->as<ASTTablesInSelectQueryElement>();
    if (!table_element || !table_element->table_expression
        || table_element->table_join || table_element->array_join)
    {
        return nullptr;
    }

    const auto * table_expr = table_element->table_expression->as<ASTTableExpression>();
    if (!table_expr || !table_expr->database_and_table_name
        || table_expr->subquery || table_expr->table_function
        || table_expr->final || table_expr->sample_size)
    {
        return nullptr;
    }

    const auto * table_id_node = table_expr->database_and_table_name->as<ASTTableIdentifier>();
    if (!table_id_node)
    {
        return nullptr;
    }

    StorageID storage_id = table_id_node->getTableId();
    if (storage_id.database_name.empty())
    {
        storage_id.database_name = context->getCurrentDatabase();
    }

    return DatabaseCatalog::instance().tryGetTable(storage_id, context);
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
ContextMutablePtr getViewContext(
    ContextPtr context, const StorageSnapshotPtr & storage_snapshot, const StorageView * view, const ASTPtr & view_query, bool apply_final)
{
    auto view_context = storage_snapshot->metadata->getSQLSecurityOverriddenContext(context);
    /// `view_query` is null when the context is built only to hash the view's dependencies
    /// (`getModificationHash`): the body is not executed then, so it is not logged as a child row.
    if (view_query && context->hasQueryContext())
        context->getQueryContext()->addSQLSecurityOverriddenBody(view->getStorageID(), view_context, view_query);

    Settings view_settings = view_context->getSettingsCopy();

    /// With plan-based parallel replicas we always build local, so there is no need to disable parallel replicas
    if (context->canUseParallelReplicasOnInitiator() && view_settings[Setting::parallel_replicas_allow_view_over_mergetree]
        && !view_settings[Setting::parallel_replicas_plan_based])
    {
        if (auto storage = view->getUnderlyingMergeTreeStorageForParallelReplicas(context))
            view_settings[Setting::allow_experimental_parallel_reading_from_replicas] = Field{0};
    }

    view_settings[Setting::max_result_rows] = 0;
    view_settings[Setting::max_result_bytes] = 0;
    view_settings[Setting::extremes] = false;
    /// Only the caller's filter: a `DEFINER` or `NONE` body has dropped it and keeps the value of its own settings.
    if (storage_snapshot->metadata->sql_security_type != SQLSecurityType::DEFINER
        && storage_snapshot->metadata->sql_security_type != SQLSecurityType::NONE)
        view_settings[Setting::additional_result_filter] = "";
    if (apply_final)
        view_settings[Setting::final] = true;
    view_context->setSettings(view_settings);
    if (!view->isQueryTableFunctionArgument())
        dropInvokerFiltersIfBodyReadsWithStoredCredentials(*view_context, *storage_snapshot->metadata);
    view_context->setIsViewInnerQuery(true);
    /// The query of a table function such as `view` is a part of the query that calls it, not a stored definition.
    view_context->setAllowCompoundTableIdentifierQualification(view->isQueryTableFunctionArgument());
    /// A stored body is read as written; a `view(...)` argument follows the setting (inherited through the context).
    if (!view->isQueryTableFunctionArgument() && view_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        view_context->setSetting("enable_case_insensitive_syntax", false);
    return view_context;
}

/// Sets `SAMPLE` written on the view on the table that each `SELECT` of the view's query reads.
void applySampleToViewQuery(
    ASTSelectWithUnionQuery & query,
    const ASTSampleRatio::Rational & size,
    const std::optional<ASTSampleRatio::Rational> & offset,
    const StorageID & view_id)
{
    for (auto & child : query.list_of_selects->children)
    {
        if (auto * union_query = child->as<ASTSelectWithUnionQuery>())
        {
            applySampleToViewQuery(*union_query, size, offset, view_id);
            continue;
        }

        ASTTableExpression * table_expression = nullptr;
        if (auto * select = child->as<ASTSelectQuery>(); select && select->tables() && !select->tables()->children.empty())
        {
            const auto tables = select->tables();
            const auto & elements = tables->children;
            const auto * first = elements.front()->as<ASTTablesInSelectQueryElement>();
            const bool only_array_joins = std::all_of(elements.begin() + 1, elements.end(), [](const ASTPtr & element)
            {
                const auto * array_join = element->as<ASTTablesInSelectQueryElement>();
                return array_join && array_join->array_join && !array_join->table_join && !array_join->table_expression;
            });
            if (first && first->table_expression && only_array_joins)
                table_expression = first->table_expression->as<ASTTableExpression>();
        }

        if (!table_expression || !(table_expression->database_and_table_name || table_expression->table_function)
            || table_expression->sample_size)
            throw Exception(
                ErrorCodes::SAMPLING_NOT_SUPPORTED,
                "Storage {} doesn't support sampling: SAMPLE on a view requires every SELECT of its query to read one table, "
                "without JOIN and without its own SAMPLE",
                view_id.getFullNameNotQuoted());

        table_expression->sample_size = make_intrusive<ASTSampleRatio>(size);
        table_expression->children.push_back(table_expression->sample_size);
        if (offset)
        {
            table_expression->sample_offset = make_intrusive<ASTSampleRatio>(*offset);
            table_expression->children.push_back(table_expression->sample_offset);
        }
    }
}

/// Reads a sealed view (see `StorageView::isSealed`). The view's plan is a child plan of this step rather
/// than its subtree, so the optimizations of the outer query cannot see through it; it is optimized on its own.
/// The plan runs with the privileges of the view's definer and may hold values folded from data the invoker
/// cannot read, such as a scalar subquery over a private table, so EXPLAIN shows it only if `show_plan` is set.
class ReadFromSealedViewStep final : public ISourceStep
{
public:
    ReadFromSealedViewStep(QueryPlan view_plan_, const ContextPtr & view_context, bool show_plan_)
        : ISourceStep(view_plan_.getCurrentHeader())
        , view_plan(std::move(view_plan_))
        , optimization_settings(view_context)
        , show_plan(show_plan_)
    {
        /// The view's plan becomes a part of the outer pipeline, so parallel replicas, which ship the fragment
        /// of the outer plan around the read, cannot apply. A distributed plan is decided for the view's plan
        /// on its own, as for a child plan of `ReadFromMerge`: the outer plan cannot be distributed, because
        /// this step is not serializable, but the view's plan still can.
        optimization_settings.enable_parallel_replicas = false;
        optimization_settings.hide_projection_reject_reasons = !show_plan;
        view_plan.applyDistributedPlanFallbackToLocal(optimization_settings);
        view_plan.optimize(optimization_settings);
    }

    String getName() const override { return "ReadFromSealedView"; }

    QueryPlanStepPtr clone() const override
    {
        return std::unique_ptr<ReadFromSealedViewStep>(new ReadFromSealedViewStep(view_plan.clone(), optimization_settings, show_plan));
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override
    {
        pipeline = std::move(*view_plan.buildQueryPipeline(optimization_settings, settings, /*do_optimize=*/ false));

        /// The processors name the steps they come from and carry their descriptions, which show up in
        /// `EXPLAIN PIPELINE graph = 1` and in `system.processors_profile_log`. Attribute them to this step instead.
        if (!show_plan)
        {
            for (const auto & processor : pipeline.getProcessors())
            {
                processor->setQueryPlanStep(this);
                processor->setDescription({});
            }
        }
    }

    QueryPlanRawPtrs getChildPlans(bool for_explain) override
    {
        if (for_explain && !show_plan)
            return {};
        return {&view_plan};
    }

    /// `getBuiltChildPlans` is deliberately left at the base implementation, which reports no child plans.
    /// It is what the query plan captured into `system.query_log` walks, and that table is readable beyond
    /// the user who ran the query, so returning `view_plan` here would write a sealed view's internals into
    /// the log for readers that `show_plan` is meant to keep them from. The cost is that a sealed view is an
    /// opaque leaf of the captured plan.

    void describePipeline(FormatSettings & settings) const override
    {
        if (!show_plan)
            return;

        WriteBufferFromOwnString out;
        view_plan.explainPipeline(out, {.header = settings.write_header, .compact_repeated_processor_chains = settings.compact_repeated_processor_chains});

        const String indent(settings.offset + settings.base_indent, settings.indent_char);
        for (const auto line : std::views::split(std::string_view(out.str()), '\n'))
            if (!line.empty())
                settings.out << indent << std::string_view(line) << '\n';
    }

private:
    /// For `clone`: the plan is already optimized.
    ReadFromSealedViewStep(QueryPlan view_plan_, QueryPlanOptimizationSettings optimization_settings_, bool show_plan_)
        : ISourceStep(view_plan_.getCurrentHeader())
        , view_plan(std::move(view_plan_))
        , optimization_settings(std::move(optimization_settings_))
        , show_plan(show_plan_)
    {
    }

    QueryPlan view_plan;
    QueryPlanOptimizationSettings optimization_settings;
    bool show_plan;
};

/// The conditions of `outer_filter` that a sealed view applies inside its own plan: the atoms `column = constant` and
/// `column IN (constants)` of the top-level conjunction, where `column` is a copy of a column of the primary key or
/// of the partition key of the `MergeTree` table at the bottom of `view_plan`. Such an atom cannot throw, and from
/// the amount of data read the user learns only if the hidden rows have a key value that the user names.
std::optional<ActionsDAG> buildKeyConditionForSealedView(const ActionsDAG * outer_filter, const QueryPlan & view_plan)
{
    if (!outer_filter || outer_filter->getOutputs().empty())
        return {};

    /// The expressions between the result of the view and the read, from the top.
    VectorWithMemoryTracking<const ActionsDAG *> expressions;
    const auto * node = view_plan.getRootNode();
    while (node->children.size() == 1)
    {
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get()))
            expressions.push_back(&expression_step->getExpression());
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(node->step.get()))
            expressions.push_back(&filter_step->getExpression());
        else
            return {};
        node = node->children.front();
    }

    const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(node->step.get());
    if (!read_from_merge_tree)
        return {};

    const auto table_metadata = read_from_merge_tree->getStorageMetadata();
    NameSet key_columns;
    for (auto & name : table_metadata->getColumnsRequiredForPrimaryKey())
        key_columns.insert(std::move(name));
    for (auto & name : table_metadata->getColumnsRequiredForPartitionKey())
        key_columns.insert(std::move(name));

    const auto & view_header = *view_plan.getCurrentHeader();
    auto is_key_column = [&](const ActionsDAG::Node * input)
    {
        if (input->type != ActionsDAG::ActionType::INPUT)
            return false;

        const auto * view_column = view_header.findByName(input->result_name);
        if (!view_column || !view_column->type->equals(*input->result_type))
            return false;

        /// Every step has to pass the column through, possibly under another name.
        String name = input->result_name;
        for (const auto * expression : expressions)
        {
            const auto * output = expression->tryFindInOutputs(name);
            while (output && output->type == ActionsDAG::ActionType::ALIAS)
                output = output->children.front();
            if (!output || output->type != ActionsDAG::ActionType::INPUT)
                return false;
            name = output->result_name;
        }
        return key_columns.contains(name);
    };

    auto is_constant = [](const ActionsDAG::Node * constant)
    {
        return constant->type == ActionsDAG::ActionType::COLUMN && constant->column && isColumnConst(*constant->column);
    };

    /// A set of a subquery is filled while the query runs, so only a list of constants counts.
    auto is_constant_set = [](const ActionsDAG::Node * set)
    {
        if (set->type != ActionsDAG::ActionType::COLUMN || !set->column)
            return false;

        const IColumn * column = set->column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
            column = &column_const->getDataColumn();
        const auto * column_set = typeid_cast<const ColumnSet *>(column);
        return column_set && typeid_cast<const FutureSetFromTuple *>(column_set->getData().get());
    };

    ActionsDAG::NodeRawConstPtrs atoms;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(outer_filter->getOutputs().front()))
    {
        if (atom->type != ActionsDAG::ActionType::FUNCTION || atom->children.size() != 2)
            continue;

        const auto * left = atom->children[0];
        const auto * right = atom->children[1];
        const auto function_name = atom->function_base->getName();

        /// A comparison can throw for some pairs of types, e.g. on a string that is not a date.
        if (function_name == "equals" && ((is_key_column(left) && is_constant(right)) || (is_constant(left) && is_key_column(right)))
            && canBeMovedToTheFrontOfAndChain(atom))
            atoms.push_back(atom);
        else if (function_name == "in" && is_key_column(left) && is_constant_set(right))
            atoms.push_back(atom);
    }

    auto condition = ActionsDAG::buildFilterActionsDAG(atoms);
    if (!condition)
        return {};

    /// The query applies its whole filter to the result of the view again, so the columns stay.
    for (const auto * input : condition->getInputs())
        condition->getOutputs().push_back(input);
    return condition;
}

/// How the body of a `SQL SECURITY DEFINER` / `NONE` view is read, see `Context::getSQLSecurityViewIsolationOfBody`.
SQLSecurityViewIsolation getViewIsolation(const Context & view_context)
{
    if (auto isolation = view_context.getSQLSecurityViewIsolationOfBody())
        return *isolation;
    return view_context.getSettingsRef()[Setting::sql_security_view_isolation];
}

/// Whether the query runs with the identity the query of the view runs with: its definer, with the definer's default roles
/// and without a limit from the authentication method. Such a query can read whatever the view reads.
bool runsAsDefiner(const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER || !metadata.definer)
        return false;

    /// A secondary query runs as the user the initiator was authenticated as (or as the cluster user), without the limits of the
    /// initiator's credential, so only an initial query is known to have the definer's full identity.
    if (context->getClientInfo().query_kind != ClientInfo::QueryKind::INITIAL_QUERY || context->getAuthenticationGrants())
        return false;

    /// By ID: users of different storages may share a name.
    const auto definer_id = context->getAccessControl().find<User>(*metadata.definer);
    const auto user = context->getAccess()->tryGetUser();
    if (!definer_id || !user || context->getUserID() != definer_id)
        return false;

    auto default_roles = user->granted_roles.findGranted(user->default_roles);
    ::sort(default_roles.begin(), default_roles.end());
    /// The current and external roles together, sorted.
    return context->getCurrentRoles() == default_roles;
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

VirtualColumnsDescription StorageView::createVirtuals(VirtualsMaterializationPlace place)
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", place);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", place);
    return desc;
}

StorageView::StorageView(
    const StorageID & table_id_,
    const ASTCreateQuery & query,
    const ColumnsDescription & columns_,
    const String & comment,
    bool is_parameterized_view_,
    bool query_is_table_function_argument_,
    bool converts_query_result_to_columns_)
    : StorageWithCommonVirtualColumns(table_id_)
    , query_is_table_function_argument(query_is_table_function_argument_)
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

    storage_metadata.addDefinerDependency(table_id_);

    if (!query.select)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "SELECT query is not specified for {}", getName());
    SelectQueryDescription description;

    description.inner_query = query.select->ptr();

    NormalizeSelectWithUnionQueryVisitor::Data data{SetOperationMode::Unspecified};
    NormalizeSelectWithUnionQueryVisitor{data}.visit(description.inner_query);

    is_parameterized_view = is_parameterized_view_ || query.isParameterizedView();
    storage_metadata.setSelectQuery(description);
    storage_metadata.setVirtuals(createVirtuals(
        converts_query_result_to_columns ? VirtualsMaterializationPlace::Reader : VirtualsMaterializationPlace::Plan));
    setInMemoryMetadata(storage_metadata);
}

/// Build and resolve the view's inner query tree
/// Then find the leftmost underlying MT storage eligible for parallel replicas.
/// Returns nullptr if the view is too complex or resolution fails.
StoragePtr StorageView::getUnderlyingMergeTreeStorageForParallelReplicas(const ContextPtr & context) const
{
    if (isParameterizedView())
        return nullptr;

    /// When called from INSERT ... SELECT context, the context carries insertion table info.
    /// If we resolve the view's inner query with this context, table functions like file()
    /// may incorrectly infer schema from the insertion table (via use_structure_from_insertion_table_in_table_functions),
    /// poisoning the schema cache with wrong column names.
    if (context->hasInsertionTable())
        return nullptr;

    /// A sealed view is read through an opaque step, which parallel replicas cannot look into.
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    if (isSealed(*metadata_snapshot, context))
        return nullptr;

    auto inner_query_ast = metadata_snapshot->getSelectQuery().inner_query;

    /// A stored view body reads its names as written; only the query of a table function such as `view` is query text.
    ContextPtr build_context = context;
    if (!query_is_table_function_argument && context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
    {
        auto context_copy = Context::createCopy(context);
        context_copy->setSetting("enable_case_insensitive_syntax", false);
        build_context = std::move(context_copy);
    }

    QueryTreeNodePtr inner_query_tree;
    try
    {
        inner_query_tree = buildQueryTree(inner_query_ast->clone(), build_context);
        QueryTreePassManager pass_manager(build_context);
        addQueryTreePasses(
            pass_manager,
            /*only_analyze=*/ false,
            /*positional_arguments_already_resolved=*/ false,
            /*replaced_storage=*/ nullptr,
            /*view_source_in_subqueries=*/ false,
            /*allow_compound_table_identifier_qualification=*/ query_is_table_function_argument);
        pass_manager.runOnlyResolve(inner_query_tree);
        /// Each replica would expand the body itself, and a decorrelated subquery reads the table again.
        if (containsCorrelatedSubquery(inner_query_tree))
            return nullptr;
    }
    catch (const Exception &)
    {
        /// The view may reference table functions, use SQL SECURITY DEFINER,
        /// or have other constructs that prevent resolution with the current user's context.
        /// Example: 03667_view_with_s3_cluster_and_sql_security_definer.
        /// Just return nullptr to indicate the view is not suitable for this optimization.
        tryLogCurrentException(
            __func__, fmt::format("Failed to resolve inner query of view {}", getStorageID().getFullTableName()), LogsLevel::trace);
        return nullptr;
    }

    /// Recursively walk the resolved query tree to find the underlying MergeTree storage.
    /// For UNION nodes, all branches must be eligible.
    /// Returns nullptr if the view is not suitable for parallel replicas.
    /// Eligibility is decided with the context of the enclosing (sub)query: a SETTINGS clause
    /// inside the view body overrides the outer one and is what the replicas execute with.
    std::function<StoragePtr(const IQueryTreeNode *, const ContextPtr &)> find_storage
        = [&](const IQueryTreeNode * node, const ContextPtr & node_context) -> StoragePtr
    {
        ContextPtr current_context = node_context;
        while (node)
        {
            switch (node->getNodeType())
            {
                case QueryTreeNodeType::QUERY:
                {
                    const auto & query_node = node->as<QueryNode &>();
                    /// Only simple pass-through views are eligible. Any clause that changes
                    /// result semantics when evaluated per-replica must disqualify the view.
                    if (query_node.hasGroupBy() || query_node.hasHaving()
                        || query_node.hasWindow() || query_node.hasQualify()
                        || query_node.hasOrderBy() || query_node.isShuffle() || query_node.isDistinct()
                        || query_node.hasLimitByLimit() || query_node.hasLimitByOffset()
                        || query_node.hasLimitBy()
                        || query_node.hasLimit() || query_node.hasOffset()
                        || query_node.hasLimitAfter() || query_node.hasLimitUntil()
                        || hasWindowFunctionNodes(query_node.getProjectionNode()))
                        return nullptr;

                    current_context = query_node.getContext();
                    node = query_node.getJoinTreeNode().get();
                    break;
                }
                case QueryTreeNodeType::UNION:
                {
                    const auto & union_node = node->as<UnionNode &>();

                    /// Only UNION ALL is safe to parallelize.
                    if (union_node.getUnionMode() != SelectUnionMode::UNION_ALL)
                        return nullptr;

                    const auto & queries = union_node.getQueries().getNodes();
                    if (queries.empty())
                        return nullptr;

                    /// Check ALL branches of the UNION — not just the first one.
                    /// Every branch must resolve to an eligible MergeTree storage.
                    /// The branches may reference different tables, but if the same
                    /// table appears in multiple branches, reject it —
                    /// we avoid supporting it, since it requires to complicate parallel replicas protocol
                    /// and considered as not very practical case
                    const auto union_context = union_node.getContext();

                    StoragePtr result;
                    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> seen_ids;
                    for (const auto & query : queries)
                    {
                        auto branch_storage = find_storage(query.get(), union_context);
                        if (!branch_storage)
                            return nullptr;

                        if (!seen_ids.insert(branch_storage->getStorageID()).second)
                            return nullptr;

                        if (!result)
                            result = branch_storage;
                    }
                    return result;
                }
                case QueryTreeNodeType::TABLE:
                {
                    const auto & table_node = node->as<const TableNode &>();
                    const auto & storage = table_node.getStorage();

                    /// If the table is itself a view, recursively check its inner query.
                    const auto * nested_view = typeid_cast<const StorageView *>(storage.get());
                    if (nested_view)
                    {
                        /// A view is a parallel-replicas carrier only while the (sub)query reading it
                        /// allows a view over MergeTree: that same setting decides, per replica, whether
                        /// the expansion of this view keeps reading a share of the table or all of it.
                        if (!current_context->getSettingsRef()[Setting::parallel_replicas_allow_view_over_mergetree])
                            return nullptr;

                        return nested_view->getUnderlyingMergeTreeStorageForParallelReplicas(current_context);
                    }

                    if (!isTableNodeEligibleForParallelReplicas(table_node, storage, current_context))
                        return nullptr;

                    return table_node.getStorage();
                }
                default:
                    return nullptr;
            }
        }
        return nullptr;
    };

    return find_storage(inner_query_tree.get(), context);
}

bool StorageView::isSealed(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER && metadata.sql_security_type != SQLSecurityType::NONE)
        return false;

    return isSealed(metadata, context, metadata.getSQLSecurityOverriddenContext(context));
}

bool StorageView::isSealed(const StorageInMemoryMetadata & metadata, const ContextPtr & context, const ContextPtr & view_context) const
{
    if (metadata.sql_security_type != SQLSecurityType::DEFINER && metadata.sql_security_type != SQLSecurityType::NONE)
        return false;

    /// The definer (or the profile of a `NONE` view) decides, not the invoker: `getSQLSecurityOverriddenContext` records its
    /// value before applying the invoker's settings. It is `transparent` with a `compatibility` before 26.10.
    if (getViewIsolation(*view_context) == SQLSecurityViewIsolation::UNSEALED)
        return false;

    /// A row policy of the invoker on the view itself hides rows too, even though it is applied above the read.
    if (getEffectiveRowPolicyFilter(*this, context))
        return true;

    const auto & inner_query = metadata.getSelectQuery().inner_query;
    auto storage = tryGetTrivialViewUnderlyingStorage(inner_query, context);
    if (!storage || !storage->isMergeTree())
        return true;

    const auto & select = inner_query->as<ASTSelectWithUnionQuery &>().list_of_selects->children.front()->as<ASTSelectQuery &>();
    if (select.where())
        return true;

    /// A transparent view is inlined into the invoker's plan, so `EXPLAIN` shows its expressions.
    /// Only a projection of stored columns reveals nothing beyond what the view returns: any other expression
    /// (including an `ALIAS` column of the table, which `*` may expand to) can carry constants such as keys.
    const auto storage_metadata = storage->getInMemoryMetadataPtr(context, false);
    const auto & columns = storage_metadata->getColumns();
    for (const auto & expr : select.select()->children)
    {
        if (expr->as<ASTAsterisk>() || expr->as<ASTQualifiedAsterisk>())
        {
            if (!columns.getAliases().empty())
                return true;
            continue;
        }
        const auto * identifier = expr->as<ASTIdentifier>();
        if (!identifier || !columns.tryGetPhysical(identifier->name()))
            return true;
    }

    /// A row policy of the view's context on the table is applied inside the read, so the projection still hides rows.
    return getEffectiveRowPolicyFilter(*storage, view_context) != nullptr;
}

bool StorageView::isReadByDefiner(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    /// A row policy on the view itself restricts even the definer, so the view stays sealed then.
    return runsAsDefiner(metadata, context) && !getEffectiveRowPolicyFilter(*this, context);
}

bool StorageView::isSealedOnlyForExplain(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    if (!context->isExplain())
        return false;

    if (metadata.sql_security_type != SQLSecurityType::DEFINER && metadata.sql_security_type != SQLSecurityType::NONE)
        return false;

    /// With `sql_security_view_isolation = 'transparent'` the definer keeps the plan visible, as before 26.10.
    auto view_context = metadata.getSQLSecurityOverriddenContext(context);
    if (getViewIsolation(*view_context) == SQLSecurityViewIsolation::UNSEALED)
        return false;

    if (isSealed(metadata, context, view_context) && !isReadByDefiner(metadata, context))
        return false;

    return !canSeeViewPlan(getStorageID(), metadata, context) && !canDisplaySecrets(context);
}

StoragePtr StorageView::tryGetUnderlyingDistributed(const StorageSnapshotPtr & snapshot, ContextPtr context) const
{
    /// A `DEFINER` view is never pushed down, sealed or not: the pushed-down read would run as the invoker.
    if (is_parameterized_view || snapshot->metadata->sql_security_type == SQLSecurityType::DEFINER
        || isSealed(*snapshot->metadata, context))
    {
        return nullptr;
    }
    const auto & inner_query = snapshot->metadata->getSelectQuery().inner_query;
    auto underlying = tryGetTrivialViewUnderlyingStorage(inner_query, context);
    if (!underlying || !typeid_cast<const StorageDistributed *>(underlying.get()))
    {
        return nullptr;
    }
    return underlying;
}

void StorageView::readImpl(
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

    const auto & metadata = *storage_snapshot->metadata;
    if (auto sample_size = query_info.getSampleSizeRatio())
    {
        /// The query of a `DEFINER` or `NONE` view runs with other privileges than the reader's, and its sample
        /// would tell the reader the values of the sampling key, which the view may not show.
        if ((metadata.sql_security_type == SQLSecurityType::DEFINER || metadata.sql_security_type == SQLSecurityType::NONE)
            && !runsAsDefiner(metadata, context))
            throw Exception(
                ErrorCodes::SAMPLING_NOT_SUPPORTED,
                "Storage {} doesn't support sampling: the query of the view runs with the privileges of another user",
                getStorageID().getFullNameNotQuoted());

        /// The query of the metadata is shared by all reads of the view.
        if (!query_info.view_query)
            current_inner_query = current_inner_query->clone();
        applySampleToViewQuery(
            current_inner_query->as<ASTSelectWithUnionQuery &>(), *sample_size, query_info.getSampleOffsetRatio(), getStorageID());
    }

    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    auto view_context = getViewContext(context, storage_snapshot, this, current_inner_query, query_info.isFinal());
    const bool sealed = (isSealed(metadata, context, view_context) && !isReadByDefiner(metadata, context))
        || isSealedOnlyForExplain(metadata, context);
    /// An inlined body is a part of the outer plan, whose fallback decision reads the outer query's record.
    if (!sealed)
        view_context->shareDistributedPlanLocalObject(*context);

    /// `_table` and `_database` are the columns of the query of these names if it has them, and otherwise the names of the
    /// table and of its database, which are added below (see `converts_query_result_to_columns`).
    Names query_column_names = column_names;
    if (converts_query_result_to_columns
        && std::ranges::any_of(column_names, [](const String & name) { return name == "_table" || name == "_database"; }))
    {
        const auto query_header = InterpreterSelectQueryAnalyzer::getSampleBlock(current_inner_query, view_context, options);
        std::erase_if(
            query_column_names,
            [&](const String & name) { return (name == "_table" || name == "_database") && !query_header->has(name); });
    }

    {
        /// The outer filter is used only to analyze the indexes of the inner tables,
        /// but for a sealed view it would skip data by the values of the rows the view hides.
        InterpreterSelectQueryAnalyzer interpreter(
            current_inner_query, view_context, options, query_column_names, sealed ? nullptr : query_info.filter_actions_dag.get());
        interpreter.addStorageLimits(*query_info.storage_limits);
        query_plan = std::move(interpreter).extractQueryPlan();
        /// The plan owns the body's query context: its steps hold it only weakly, and the optimizer records projections into it.
        query_plan.addInterpreterContext(view_context);
    }

    if (sealed && getViewIsolation(*view_context) == SQLSecurityViewIsolation::KEY_LOOKUP)
    {
        if (auto key_condition = buildKeyConditionForSealedView(query_info.filter_actions_dag.get(), query_plan))
        {
            String filter_column_name = key_condition->getOutputs().front()->result_name;
            auto key_filter = std::make_unique<FilterStep>(
                query_plan.getCurrentHeader(), std::move(*key_condition), std::move(filter_column_name), /*remove_filter_column_=*/ true);
            key_filter->setStepDescription("Key conditions of the query that reads the view");
            query_plan.addStep(std::move(key_filter));
        }
    }

    /// And also convert to expected structure.
    const auto & expected_header = storage_snapshot->getSampleBlockForColumns(column_names);

    /// A virtual column, or a declared column of its name, that the query does not return is the name of the table or of its
    /// database (see `converts_query_result_to_columns`).
    if (converts_query_result_to_columns)
    {
        const auto & result_header = *query_plan.getCurrentHeader();
        ActionsDAG add_names(result_header.getColumnsWithTypeAndName());
        bool added = false;
        const auto table_id = getStorageID();
        for (const auto & [column_name, value] : {std::pair<String, String>{"_table", table_id.table_name}, {"_database", table_id.database_name}})
        {
            if (!expected_header.has(column_name) || result_header.has(column_name))
            {
                continue;
            }
            auto type = make_intrusive<DataTypeString>();
            const auto & node = add_names.addColumn(type->createColumnConst(0, value), type, column_name);
            add_names.getOutputs().push_back(&node);
            added = true;
        }
        if (added)
        {
            auto step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(add_names));
            step->setStepDescription("Add the names of the table and of its database that the query of the view does not return");
            query_plan.addStep(std::move(step));
        }
    }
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
            context, false, false, nullptr, nullptr, false);

    auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(convert_actions_dag));
    converting->setStepDescription("Convert VIEW subquery result to VIEW table structure");
    query_plan.addStep(std::move(converting));

    if (sealed)
    {
        const bool show_plan = canSeeViewPlan(getStorageID(), metadata, context) || canDisplaySecrets(context);
        const size_t max_threads = query_plan.getMaxThreads();
        const bool concurrency_control = query_plan.getConcurrencyControl();

        auto read_from_sealed_view = std::make_unique<ReadFromSealedViewStep>(std::move(query_plan), view_context, show_plan);
        read_from_sealed_view->setStepDescription(
            show_plan ? getStorageID().getFullNameNotQuoted()
                      : getStorageID().getFullNameNotQuoted() + ", plan hidden without the displaySecretsInShowAndSelect privilege",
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
    const auto metadata_handle = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    metadata_handle->removeDefinerDependency(getStorageID());
}

void StorageView::alter(
    const AlterCommands & params,
    ContextPtr context,
    AlterLockHolder &,
    DDLGuardPtr &)
{
    auto table_id = getStorageID();
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, context);

    DatabaseCatalog::instance()
        .getDatabase(table_id.database_name)
        ->alterTable(context, table_id, new_metadata, /*validate_new_create_query=*/true);

    new_metadata.updateDefinerDependency(table_id);
    setInMemoryMetadata(new_metadata);
}

std::optional<UInt128> StorageView::getModificationHash(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    static constexpr size_t max_view_nesting_depth = 32;
    static thread_local std::unordered_set<const IStorage *> views_being_hashed;
    if (views_being_hashed.size() >= max_view_nesting_depth)
        return {};
    if (!views_being_hashed.insert(this).second)
        return {};
    SCOPE_EXIT({ views_being_hashed.erase(this); });

    /// A parameterized view is not readable without its parameters, so it has no stable dependency set.
    if (is_parameterized_view)
        return {};

    /// An `Ordinary`-database view has no incarnation-safe identity.
    if (!getStorageID().hasUUID())
        return {};

    /// `system.tables.modification_hash` introspection requires only `SELECT` on the row's table, so it
    /// must not observe, through this view's effective context, the churn of sources the caller cannot
    /// read. The wrapper engines (`Merge`, the local shard of `Distributed`) reach this view from a row
    /// whose own storage is not a view, so the fail-close lives here rather than in the caller.
    if (isModificationHashIntrospection()
        && storage_snapshot->metadata->sql_security_type
        && *storage_snapshot->metadata->sql_security_type != SQLSecurityType::INVOKER)
        return {};

    try
    {
        const auto & inner_query = storage_snapshot->metadata->getSelectQuery().inner_query;
        if (!inner_query)
            return {};

        /// Hash dependencies under the same context that executes the view query: the SQL-security
        /// overridden context, normalized exactly like the read path normalizes it (`getViewContext`).
        /// Hashing the raw overridden context instead would fold in settings the view never runs with.
        /// The stored query's own `SETTINGS` apply on top of it when the view is read, so hash under them as well:
        /// a profile value that the stored query overrides does not change a row, and a source view reached
        /// from here reads under these settings too. `RefreshTask` hashes the sources of a refresh the same way.
        /// `view_context` is kept alive: under `SQL SECURITY DEFINER` / `NONE` it can be the query context of the copy.
        const auto view_context = getViewContext(query_context, storage_snapshot, this, /*view_query=*/ nullptr, /*apply_final=*/ false);
        auto effective_context = Context::createCopy(view_context);
        InterpreterSetQuery::applySettingsFromQuery(inner_query->clone(), effective_context);

        /// An `additional_table_filters` entry keyed by the view itself applies to the rows it returns: the
        /// planner of the query that reads the view folds it into that query's `WHERE`, parsing it from
        /// that query's own settings (`parseAdditionalFilterAstIfNeeded`). So the entry applies only when
        /// it is in the caller's settings, which the caller's own hash covers already. `effective_context`
        /// carries them only when the body runs with the caller's settings (a legacy or `INVOKER` view).
        /// Under `SQL SECURITY DEFINER` / `NONE` it carries the effective reader's profile instead, whose
        /// entries keyed by the view are never applied: hashing them would let a profile change that
        /// returns the same rows move the hash. The bare name matches only when this view is in the
        /// current database of the reading query.
        const auto & sql_security_type = storage_snapshot->metadata->sql_security_type;
        const bool body_runs_with_caller_settings = !sql_security_type || *sql_security_type == SQLSecurityType::INVOKER;
        const NameSet own_names = body_runs_with_caller_settings
            ? getNamesMatchableByAdditionalTableFilters(getStorageID(), query_context)
            : NameSet{};

        auto referenced_tables_hash = computeQueryReferencedTablesModificationHash(inner_query, effective_context, &own_names);
        if (!referenced_tables_hash)
            return {};

        /// The check of the stored query text inside `computeQueryReferencedTablesModificationHash` cannot see
        /// non-determinism that is known only after the functions are resolved: the overload resolver of
        /// `arrayReduce('groupArraySample(1)', ...)` is deterministic, the function it builds is not, and an
        /// unseeded aggregate function such as `groupArraySample(1)(x)` is not a regular function at all. A query
        /// that reads this view resolves its body only behind the view boundary, where the planner check of the
        /// outer query does not look, and `system.tables` does not plan a query at all. So resolve the body here,
        /// under the same effective context, and fail closed like the planner does. A `STREAM` read is outside the
        /// contract of the hash as well: it reads only the safe streaming prefix, which can grow without any change
        /// of the parts that the hash covers.
        auto inner_query_tree = buildQueryTree(inner_query->clone(), effective_context);
        QueryTreePassManager pass_manager(effective_context);
        addQueryTreePasses(
            pass_manager,
            /*only_analyze=*/ true,
            /*positional_arguments_already_resolved=*/ false,
            /*replaced_storage=*/ nullptr,
            /*view_source_in_subqueries=*/ false,
            /*allow_compound_table_identifier_qualification=*/ false);
        pass_manager.runOnlyResolve(inner_query_tree);
        if (queryTreeHasNonDeterministicFunction(inner_query_tree) || queryTreeHasStreamRead(inner_query_tree))
            return {};

        SipHash hash;
        hash.update(getStorageID().uuid);
        hash.update(storage_snapshot->metadata->getColumns().toString(/*include_comments=*/ false));
        /// `getMetadataVersionForModificationHash` is deliberately not folded: every input that determines
        /// the rows of a view (its columns, stored query, effective security and settings, and the loop-free
        /// hashes of the tables it reads) is folded directly, so a definition that returns to an earlier
        /// state returns the same rows and may repeat the earlier hash. Folding the version would instead
        /// move the hash on an `ALTER TABLE ... MODIFY QUERY` that only changes operational `SETTINGS` of
        /// the stored query, which the normalization below leaves out on purpose.
        /// Canonicalized, so that a semantic no-op such as spelling out the default `SQL SECURITY
        /// INVOKER` on a legacy view, or a `MODIFY DEFINER` under `INVOKER` / `NONE`, does not move
        /// the hash: `getSQLSecurityOverriddenContext` reads neither.
        updateHashWithEffectiveSQLSecurity(hash, *storage_snapshot->metadata);
        /// The effective reader's settings can change the rows this view returns (for example,
        /// a definer's read limits), so a settings-profile update must invalidate consistency users.
        /// Purely operational settings are left out: a definer's profile carries them without
        /// changing a single row.
        /// An `additional_table_filters` entry keyed by neither the view nor a table it reads is left out.
        auto additional_table_filters_matchable_names = collectNamesMatchableByAdditionalTableFilters(inner_query, effective_context, &own_names);
        updateHashWithRowAffectingSettings(
            hash,
            effective_context->getSettingsRef(),
            additional_table_filters_matchable_names ? &*additional_table_filters_matchable_names : nullptr);
        /// The operational entries of the stored query's own `SETTINGS` are left out as well.
        updateHashWithQueryIgnoringOperationalSettings(
            hash, *inner_query, additional_table_filters_matchable_names ? &*additional_table_filters_matchable_names : nullptr);
        hash.update(*referenced_tables_hash);
        return hash.get128();
    }
    catch (...)
    {
        /// Ok to fail closed: if a dependency cannot be inspected, cached data must not be reused.
        return {};
    }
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
            if (table_function_name == "view" || table_function_name == "viewIfPermitted" || table_function_name == "eval")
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

void registerStorageView(StorageFactory & factory);
void registerStorageView(StorageFactory & factory)
{
    factory.registerStorage("View", [](const StorageFactory::Arguments & args)
    {
        if (args.query.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Specifying ENGINE is not allowed for a View");

        /// Resolve INTERSECT/EXCEPT precedence before constructing StorageView.
        /// StorageView's constructor runs NormalizeSelectWithUnionQueryVisitor which
        /// does not understand INTERSECT/EXCEPT modes and would incorrectly drop
        /// SELECT branches connected by these operators.
        /// This is needed when the AST is freshly parsed from stored metadata
        /// (e.g. during ATTACH) and has not been through executeQuery's visitors.
        /// For already-processed ASTs (e.g. from CREATE VIEW via executeQuery),
        /// this is a safe no-op since INTERSECT/EXCEPT modes have already been
        /// converted to ASTSelectIntersectExceptQuery nodes.
        if (args.query.select)
        {
            auto context = args.getContext();
            SelectIntersectExceptQueryVisitor::Data data{
                context->getSettingsRef()[Setting::intersect_default_mode],
                context->getSettingsRef()[Setting::except_default_mode]};
            auto select = args.query.select->ptr();
            SelectIntersectExceptQueryVisitor{data}.visit(select);
        }

        return std::make_shared<StorageView>(args.table_id, args.query, args.columns, args.comment);
    },
    SecretArgumentsSpec{},
    {.stores_no_table_data = true},
    Documentation{
        .description = R"DOCS_MD(
Used for implementing views (for more information, see the `CREATE VIEW query`). It does not store data, but only stores the specified `SELECT` query. When reading from a table, it runs this query (and deletes all unnecessary columns from the query).
)DOCS_MD",
        .syntax = "CREATE VIEW name AS SELECT ...",
        .related = {"MaterializedView"}});
}

bool StorageView::readsTableFunctionWithStoredCredentials(const StorageInMemoryMetadata & metadata)
{
    const auto & query = metadata.getSelectQuery().inner_query;
    return query && readsTableFunctionWithSecrets(*query);
}

ContextPtr StorageView::getViewSubqueryContext(ContextPtr context, const StorageSnapshotPtr &storage_snapshot)
{
    auto view_context = storage_snapshot->metadata->getSQLSecurityOverriddenContext(context);
    Settings view_settings = view_context->getSettingsCopy();
    view_settings[Setting::max_result_rows] = 0;
    view_settings[Setting::max_result_bytes] = 0;
    view_settings[Setting::extremes] = false;
    view_context->setSettings(view_settings);
    /// The inlined view body is the inner query of the view, just like in `getViewContext`:
    /// e.g. it must read the table itself, not the inserted block of a materialized view.
    view_context->setIsViewInnerQuery(true);
    /// The view body is stored SQL: read table names in it as written.
    view_context->setAllowCompoundTableIdentifierQualification(false);
    if (view_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        view_context->setSetting("enable_case_insensitive_syntax", false);
    return view_context;
}

}
