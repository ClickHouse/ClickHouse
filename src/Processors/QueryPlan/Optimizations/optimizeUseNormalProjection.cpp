#include <Core/Settings.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Columns/ColumnConst.h>
#include <Common/FailPoint.h>
#include <Common/quoteString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Interpreters/Context.h>
#include <Functions/FunctionFactory.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IAST.h>
#include <Storages/MergeTree/WhatIf/HypotheticalProjection.h>

#include <unordered_map>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

namespace Setting
{
    extern const SettingsString preferred_optimize_projection_name;
    extern const SettingsBool force_optimize_projection;
    extern const SettingsBool prefer_optimize_projection;
    extern const SettingsBool optimize_use_projection_filtering;
    extern const SettingsFloat optimize_projection_skip_index_ratio;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char parallel_replicas_skip_aggregate_projection_on_follower[];
}

}

namespace DB::QueryPlanOptimizations
{

/// Extract AND-connected conjuncts from an AST expression tree.
/// For example, (a = 1 AND b = 2 AND c = 3) yields {a = 1, b = 2, c = 3}.
static void extractConjunctsFromAST(const ASTPtr & expr, VectorWithMemoryTracking<ASTPtr> & result)
{
    if (const auto * func = expr->as<ASTFunction>(); func && func->name == "and" && func->arguments)
    {
        for (const auto & child : func->arguments->children)
            extractConjunctsFromAST(child, result);
    }
    else
    {
        result.push_back(expr);
    }
}

/// Strip a leading analyzer table qualifier (e.g. `__table1.`) from a column name.
/// The analyzer decorates input column names with a per-table-expression qualifier that is
/// absent from the projection's WHERE AST, so it must be ignored when comparing identifiers.
static std::string_view stripTableQualifier(std::string_view name)
{
    static constexpr std::string_view prefix = "__table";
    if (!name.starts_with(prefix))
        return name;

    size_t pos = prefix.size();
    while (pos < name.size() && isdigit(static_cast<unsigned char>(name[pos])))
        ++pos;

    if (pos > prefix.size() && pos < name.size() && name[pos] == '.')
        return name.substr(pos + 1);

    return name;
}

/// Structurally compare a query-filter DAG node against a projection-WHERE AST conjunct.
///
/// Textual comparison of names is unreliable here: the analyzer decorates query-filter DAG
/// `result_name`s with table qualifiers (`__table1.event_type`) and literal type suffixes
/// (`'pageview'_String`), none of which appear in the projection's WHERE AST. So we compare
/// the structure instead, conservatively:
///   - FUNCTION    vs ASTFunction:   same function name and positionally matching arguments;
///   - INPUT       vs ASTIdentifier: same column name, ignoring a leading `__tableN.` qualifier;
///   - COLUMN const vs ASTLiteral:   the same constant (`isConstantOfLiteral`).
/// ALIAS nodes are unwrapped first. Any other node kind, or a mismatch, yields false.
///
/// This may reject some valid equivalences (e.g. reordered commutative arguments, or a predicate
/// rewritten by the analyzer), but it never accepts a predicate that is not literally present in
/// the query filter — preserving the conservative containment guarantee.
static bool matchDAGNodeToAST(const ActionsDAG::Node * node, const ASTPtr & ast)
{
    while (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
        node = node->children.front();

    if (const auto * func = ast->as<ASTFunction>())
    {
        if (node->type != ActionsDAG::ActionType::FUNCTION || !node->function_base)
            return false;
        if (node->function_base->getName() != func->name)
            return false;

        const auto & ast_args = func->arguments ? func->arguments->children : ASTs{};
        if (node->children.size() != ast_args.size())
            return false;

        for (size_t i = 0; i < ast_args.size(); ++i)
            if (!matchDAGNodeToAST(node->children[i], ast_args[i]))
                return false;

        return true;
    }

    if (const auto * ident = ast->as<ASTIdentifier>())
    {
        if (node->type != ActionsDAG::ActionType::INPUT)
            return false;
        return stripTableQualifier(node->result_name) == ident->name();
    }

    if (const auto * literal = ast->as<ASTLiteral>())
        return isConstantOfLiteral(*node, literal->value);

    return false;
}

/// Recursively check if an AST tree contains any aliases.
/// If the projection WHERE uses aliases, textual conjunct matching becomes unsafe
/// because the same expression may have different canonical representations when aliased.
static bool containsAliases(const ASTPtr & expr)
{
    if (!expr)
        return false;

    if (!expr->tryGetAlias().empty())
        return true;

    for (const auto & child : expr->children)
    {
        if (containsAliases(child))
            return true;
    }

    return false;
}

/// Recursively check if an AST tree contains calls to non-deterministic functions
/// by querying function metadata via FunctionFactory.
/// Non-deterministic predicates (rand(), now(), nowInBlock(), etc.) evaluate differently
/// at materialization time vs query time, so textual conjunct matching is unsound for them.
static bool containsNonDeterministicFunctions(const ASTPtr & expr, ContextPtr context)
{
    if (!expr)
        return false;

    if (const auto * func = expr->as<ASTFunction>())
    {
        /// Use FunctionFactory metadata instead of a hardcoded blacklist.
        /// This automatically covers all current and future non-deterministic functions.
        /// IFunctionOverloadResolver provides isDeterministic() and isDeterministicInScopeOfQuery()
        /// without needing to resolve argument types.
        auto resolver = FunctionFactory::instance().tryGet(func->name, context);
        if (resolver)
        {
            if (!resolver->isDeterministic() || !resolver->isDeterministicInScopeOfQuery())
                return true;
        }
        else
        {
            /// Unknown function — conservatively treat as non-deterministic.
            return true;
        }
    }

    for (const auto & child : expr->children)
    {
        if (containsNonDeterministicFunctions(child, context))
            return true;
    }

    return false;
}

/// Check whether a query's WHERE condition logically implies a projection's WHERE condition.
/// Uses CNF conjunct containment: every conjunct of the projection's WHERE must appear
/// (as a textually identical sub-expression) among the conjuncts of the query's WHERE.
///
/// Both sides are compared using canonical column-name representations:
/// - Projection WHERE conjuncts use ASTPtr::getColumnName() (canonical AST serialization)
/// - Query filter conjuncts use ActionsDAG::Node::result_name (set by the analyzer)
/// These produce identical strings for semantically equivalent expressions.
///
/// Safety guards:
/// 1. Reject if projection WHERE contains aliases (may differ from analyzer representation)
/// 2. Reject if projection WHERE contains non-deterministic functions (unsafe for implication)
/// 3. Reject if projection has a non-empty WITH clause (aliases referenced by identifier in WHERE
///    won't be detected by `containsAliases` and could cause false-positive matches)
///
/// This is a conservative check — it may reject some valid cases (e.g., range implications),
/// but it is safe: it will never incorrectly accept a query that doesn't match the projection.
static bool doesQueryFilterImplyProjectionWhere(
    const ActionsDAG::Node * query_filter_node,
    const ASTPtr & projection_where,
    const ASTPtr & projection_query_ast,
    ContextPtr context)
{
    if (!projection_where)
        return true; /// No projection filter = always applicable

    if (!query_filter_node)
        return false; /// Projection has filter but query doesn't

    /// Safety guard 1: reject if projection WHERE contains any aliases.
    /// Aliases could cause the canonical column-name to differ from the analyzer's
    /// result_name, leading to false positive implication matches.
    if (containsAliases(projection_where))
        return false;

    /// Safety guard 2: reject if projection WHERE contains non-deterministic functions.
    /// Such expressions evaluate differently at materialization time vs query time,
    /// so textual equality does not imply semantic equivalence.
    if (containsNonDeterministicFunctions(projection_where, context))
        return false;

    /// Safety guard 3: reject if the projection has a non-empty WITH clause.
    /// An alias of the SELECT list is safe: the projection WHERE is the resolved one.
    if (projection_query_ast)
    {
        if (const auto * projection_select = projection_query_ast->as<ASTSelectQuery>())
        {
            if (projection_select->with())
                return false;
        }
    }

    /// Extract projection's WHERE conjuncts from the AST.
    VectorWithMemoryTracking<ASTPtr> proj_conjuncts;
    extractConjunctsFromAST(projection_where, proj_conjuncts);

    /// Unwrap a leading ALIAS wrapper before splitting conjuncts. `QueryDAG::build` wraps the
    /// query filter in an ALIAS named `_projection_filter`, and `extractConjunctionAtoms` only
    /// descends into `and` functions, not aliases. Without unwrapping, a top-level `and` stays
    /// hidden behind the alias, so the stricter-`AND` case would yield a single `and(...)` atom
    /// instead of its individual conjuncts.
    const auto * filter_root = query_filter_node;
    while (filter_root->type == ActionsDAG::ActionType::ALIAS && !filter_root->children.empty())
        filter_root = filter_root->children.front();

    /// Extract query's filter conjuncts using ClickHouse's built-in DAG utility.
    /// This is the same function used by the filter pushdown optimizer.
    auto query_atoms = ActionsDAG::extractConjunctionAtoms(filter_root);

    /// Every projection conjunct must structurally match at least one query conjunct.
    for (const auto & proj_conj : proj_conjuncts)
    {
        bool found = std::any_of(
            query_atoms.begin(),
            query_atoms.end(),
            [&](const auto * atom) { return matchDAGNodeToAST(atom, proj_conj); });

        if (!found)
            return false;
    }

    return true;
}

/// Normal projection analysis result in case it can be applied.
/// For now, it is empty.
/// Normal projection can fully replace the table read only if it contains all required source columns.
/// Otherwise it may still be used for projection filtering (part/row pruning) when optimize_use_projection_filtering is on.
/// It would not be hard to support pre-computed expressions and filtration.
struct NormalProjectionCandidate : public ProjectionCandidate
{
};

static std::optional<ActionsDAG> makeMaterializingDAG(const Block & proj_header, const Block & main_header)
{
    /// Materialize constants in case we don't have it in output header.
    /// This may happen e.g. if we have PREWHERE.

    size_t num_columns = main_header.columns();
    /// This is an error; will have block structure mismatch later.
    if (proj_header.columns() != num_columns)
        return {};

    VectorWithMemoryTracking<size_t> const_positions;
    for (size_t i = 0; i < num_columns; ++i)
    {
        auto col_proj = proj_header.getByPosition(i).column;
        auto col_main = main_header.getByPosition(i).column;
        bool is_proj_const = col_proj && isColumnConst(*col_proj);
        bool is_main_proj = col_main && isColumnConst(*col_main);
        if (is_proj_const && !is_main_proj)
            const_positions.push_back(i);
    }

    if (const_positions.empty())
        return {};

    ActionsDAG dag;
    auto & outputs = dag.getOutputs();
    for (const auto & col : proj_header.getColumnsWithTypeAndName())
        outputs.push_back(&dag.addInput(col));

    for (auto pos : const_positions)
    {
        auto & output = outputs[pos];
        output = &dag.materializeNode(*output);
    }

    return dag;
}

UseProjectionsResult optimizeUseNormalProjections(
    Stack & stack,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    UseProjectionsResult result;
    const auto & frame = stack.back();

    auto * reading = typeid_cast<ReadFromMergeTree *>(frame.node->step.get());
    if (!reading)
        return result;

    const auto metadata = reading->getStorageMetadata();
    const auto & projections = metadata->projections;

    VectorWithMemoryTracking<const ProjectionDescription *> normal_projections;
    for (const auto & projection : projections)
        if (projection.type == ProjectionDescription::Type::Normal)
            normal_projections.push_back(&projection);
    /// the optimization of aggregate projections weighs a hypothetical aggregate projection
    auto hypothetical = reading->getHypotheticalProjection();
    if (hypothetical && hypothetical->projection.type != ProjectionDescription::Type::Normal)
        hypothetical = nullptr;
    if (hypothetical)
    {
        normal_projections.push_back(&hypothetical->projection);
        hypothetical->outcome = {};
        hypothetical->outcome.weighed = true;
    }

    auto reject_all = [&](const String & reason)
    {
        rejectProjections(result.projection_reject_reasons, normal_projections, {}, reason);
        if (hypothetical)
        {
            hypothetical->outcome.rejected_for_query = true;
            recordHypotheticalOutcome(*hypothetical, result, nullptr, false);
        }
        return std::move(result);
    };

    if (normal_projections.empty())
        return result;

    if (auto can_use = canUseProjectionForReadingStep(reading); !can_use)
        return reject_all(can_use.error());

    /// Test hook: make a parallel-replicas follower skip the projection short-circuit (see the same
    /// failpoint in optimizeUseAggregateProjections). Gated on the follower predicate so it never
    /// affects the initiator's plan.
    fiu_do_on(FailPoints::parallel_replicas_skip_aggregate_projection_on_follower,
    {
        if (reading->isParallelReplicasLocalPlanForFollower())
            return reject_all("skipped on a parallel replicas follower by a failpoint");
    });

    auto iter = stack.rbegin();
    while (std::next(iter) != stack.rend())
    {
        iter = std::next(iter);

        if (!typeid_cast<FilterStep *>(iter->node->step.get()) && !typeid_cast<ExpressionStep *>(iter->node->step.get()))
            break;
    }

    /// Dangling query plan node. This might be generated by StorageMerge.
    if (iter->node->step.get() == reading)
        return reject_all("the read is a dangling node of a Merge table");

    /// Projection can be usable if it will satisfy requested order by.
    const SortingStep * outer_sorting_step = nullptr;
    if (auto * sort = typeid_cast<SortingStep *>(iter->node->step.get()))
        if (sort->getType() == SortingStep::Type::Full)
            outer_sorting_step = sort;

    ContextPtr context = reading->getContext();
    const auto all_normal_projections = normal_projections;
    filterProjectionCandidates(normal_projections, context->getSettingsRef()[Setting::preferred_optimize_projection_name].value);
    rejectProjections(result.projection_reject_reasons, all_normal_projections, normal_projections, "the setting preferred_optimize_projection_name names another projection");

    Names required_columns = reading->getAllColumnNames();

    /// If `with_parent_part_offset` is true and the required columns include `_part_offset`,
    /// we need to remap it to `_parent_part_offset`. This ensures that the projection's
    /// ActionsDAG reads from the correct column and generates `_part_offset` in the output.
    bool with_parent_part_offset = std::any_of(
        normal_projections.begin(), normal_projections.end(), [](const auto & projection) { return projection->with_parent_part_offset; });
    bool need_parent_part_offset = false;
    if (with_parent_part_offset)
    {
        /// required_columns contains unique column names
        for (auto & name : required_columns)
        {
            if (name == "_part_offset")
            {
                name = "_parent_part_offset";
                need_parent_part_offset = true;
                break;
            }
        }
    }

    QueryDAG query;
    {
        auto & child = iter->node->children[iter->next_child - 1];
        if (!query.build(*child))
            return reject_all("the steps between the read and its consumer cannot be rewritten onto a projection");

        if (need_parent_part_offset)
        {
            ActionsDAG rename_dag;
            const auto * node = &rename_dag.addInput("_parent_part_offset", make_intrusive<DataTypeUInt64>());
            node = &rename_dag.addAlias(*node, "_part_offset");
            rename_dag.getOutputs() = {node};

            if (query.dag)
                query.dag = ActionsDAG::merge(std::move(rename_dag), *std::move(query.dag));
            else
                query.dag = std::move(rename_dag);
        }

        if (query.dag)
            query.dag->removeUnusedActions();
    }

    const bool relax_projection_checks = context->getSettingsRef()[Setting::force_optimize_projection] || context->getSettingsRef()[Setting::prefer_optimize_projection];

    /// A normal projection can help in two ways:
    ///     1. Pruning rows via a filter
    ///     2. Providing data already in the order required by an outer ORDER BY (read-in-order).
    const bool has_filter = query.dag && query.filter_node;
    const bool can_use_sort_order = outer_sorting_step && optimization_settings.read_in_order;
    const bool helps_nothing = !has_filter && !can_use_sort_order;
    if (hypothetical)
        hypothetical->outcome.nothing_to_serve = helps_nothing;
    if (!relax_projection_checks && helps_nothing)
        return reject_all("the query has neither a filter nor an ORDER BY a projection could serve");

    ListWithMemoryTracking<NormalProjectionCandidate> candidates;
    NormalProjectionCandidate * best_candidate = nullptr;

    const auto & query_info = reading->getQueryInfo();
    /// Even over the row limit, this is the analysis the read executes with: the projections below prune it, not a copy of it.
    auto parent_reading_select_result = reading->getAnalyzedResult();
    if (!parent_reading_select_result)
        parent_reading_select_result = reading->selectRangesToRead();
    if (hypothetical)
        hypothetical->outcome.parent_read = parent_reading_select_result->parts_with_ranges;

    if (!relax_projection_checks)
    {
        /// /// Nothing to read. Ignore projections.
        if (parent_reading_select_result->parts_with_ranges.empty())
            return reject_all("the read selects no parts");
    }

    /// The projection read applies the filter in PREWHERE, and the reader fills the defaults of missing columns after it.
    const auto & parts_to_read = parent_reading_select_result->parts_with_ranges;
    if (has_filter && QueryPlanOptimizations::hasStatefulDefaultOfMissingColumns(*reading, parts_to_read, required_columns))
        return reject_all("a column with a stateful default is missing in some part, and the filter would run before the default");

    PartitionIdToMaxBlockPtr max_added_blocks = getMaxAddedBlocks(reading);

    auto logger = getLogger("optimizeUseNormalProjections");

    const auto & table_columns = metadata->getColumns();
    auto has_all_required_columns = [&](const ProjectionDescription * projection)
    {
        for (const auto & col : required_columns)
        {
            if (!projection->providesColumn(col, table_columns))
                return false;
        }

        return true;
    };

    /// A lazy read reads more columns of the rows of the read by their part offsets. Read from a projection instead, the
    /// rows of a part are addressed by the offsets in the parent part where the projection has them, and else by the
    /// offsets in the projection part, which the lazy read then reads its columns from. See `LazyMaterializingRows`.
    auto can_serve_lazy_read = [&](const ProjectionDescription * projection)
    {
        if (!reading->hasLazilyReadColumns() || (need_parent_part_offset && projection->with_parent_part_offset))
            return true;

        /// The lazy read reads the columns from the projection part, so the projection has to provide them with the
        /// same identity as the columns read eagerly: a projection that stores only an `Array` column `a` does not
        /// provide a column `a.size0` of the table.
        return std::ranges::all_of(
            reading->getColumnsReadLazily(), [&](const auto & column) { return projection->providesColumn(column, table_columns); });
    };

    auto projection_sort_order_useful = [&](const ProjectionDescription * projection)
    {
        if (!outer_sorting_step)
            return false;

        if (!optimization_settings.read_in_order)
            return false;

        return getInputOrderIfReadInOrderIsUseful(
                   *outer_sorting_step,
                   projection->metadata->getSortingKey(),
                   *iter->node->children[iter->next_child - 1])
            != nullptr;
    };

    bool optimize_use_projection_filtering = context->getSettingsRef()[Setting::optimize_use_projection_filtering];
    auto projection_query_info = query_info;
    projection_query_info.prewhere_info = nullptr;
    /// Clear row_level_filter - it will be included in the prewhere_info below via splitAndFillPrewhereInfo.
    /// The QueryDAG::build() already collected the RLS filter into query.dag/filter_nodes.
    /// Keeping row_level_filter here would cause it to be applied twice and fail because
    /// the projection's sample block doesn't necessarily match the original table's layout.
    projection_query_info.row_level_filter = nullptr;
    if (query.dag && query.filter_node)
        projection_query_info.filter_actions_dag = std::make_unique<ActionsDAG>(query.dag->clone());

    /// Derive the projection `PREWHERE` before candidate analysis, not only for the winning candidate
    /// below. `analyzeProjectionCandidate` and `filterPartsAndCollectProjectionCandidates` consult the
    /// query condition cache (through `estimateNumMarksToRead`), and the entries a projection read
    /// writes are keyed by the condition of its `PREWHERE` - so without a `PREWHERE` here the analysis
    /// probes the plain `WHERE` key only, and a warm query (in particular a repeated
    /// `ORDER BY ... LIMIT n` whose granules the TopK read already excluded) cannot reuse them and
    /// picks its plan from cold mark counts.
    ///
    /// The split depends only on `query.dag` and `query.filter_node`, which are the same for every
    /// candidate, so the condition hash computed here is exactly the one the winning read is built
    /// with below. It is derived from a *clone* because `splitAndFillPrewhereInfo` consumes the DAG,
    /// while `query.dag` and `query.filter_node` must stay intact for the candidate loop (and for the
    /// real split below, whose result is what the read actually executes).
    if (query.dag && query.filter_node)
    {
        ActionsDAG::NodeMapping old_to_new_nodes;
        auto filter_dag_clone = query.dag->clone(old_to_new_nodes);
        const auto * filter_node_clone = old_to_new_nodes.at(query.filter_node);
        auto analysis_prewhere_info = std::make_shared<PrewhereInfo>();
        QueryPlanOptimizations::splitAndFillPrewhereInfo(
            analysis_prewhere_info,
            true, /// Always remove since this filter node is generated for projection reading
            std::move(filter_dag_clone),
            filter_node_clone->result_name,
            {filter_node_clone},
            {filter_node_clone});
        projection_query_info.prewhere_info = std::move(analysis_prewhere_info);
    }

    auto empty_mutations_snapshot = reading->getMutationsSnapshot()->cloneEmpty();

    auto ratio = static_cast<double>(context->getSettingsRef()[Setting::optimize_projection_skip_index_ratio]);
    if (ratio < 0 || ratio > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting optimize_projection_skip_index_ratio should be >= 0 and <= 1 ({})", ratio);

    /// Filtering projections are recorded once the parent part set is final.
    /// Part pruning has already changed that set, so it counts even when a full projection later
    /// replaces the parent branch. Row filtering counts only for parts the parent read still executes.
    struct FilteringProjectionUse
    {
        String name;
        bool pruned_parts = false;
        UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> row_filtered_parts;
    };
    VectorWithMemoryTracking<FilteringProjectionUse> filtering_projections;

    auto set_filtering_description = [&](const String & name, const char * description)
    {
        for (auto & stat : parent_reading_select_result->projection_stats)
        {
            if (stat.name == name)
                stat.description = description;
        }
        for (auto & stat : parent_reading_select_result->index_stats)
        {
            if (stat.type == ReadFromMergeTree::IndexType::Projection && stat.name == name)
                stat.description = description;
        }
    };

    /// `parent_read_may_be_rewritten` is set when this call applies a full projection and leaves the
    /// parent read in the plan. The caller then optimizes that read again, and the next rewrite can
    /// replace the parts a row filter would scan. Part pruning has already removed parts, so it
    /// counts now. A row filter counts only once this read will not be rewritten again.
    auto commit_filtering_projections = [&](bool parent_read_may_be_rewritten)
    {
        const auto & surviving_parts = parent_reading_select_result->parts_with_ranges;
        for (const auto & use : filtering_projections)
        {
            const bool row_filter_survives = std::any_of(surviving_parts.begin(), surviving_parts.end(), [&](const auto & part)
            {
                return use.row_filtered_parts.contains(part.data_part.get());
            });
            const bool pruned_earlier = std::any_of(
                parent_reading_select_result->projection_stats.begin(),
                parent_reading_select_result->projection_stats.end(),
                [&](const auto & stat) { return stat.name == use.name && stat.filtered_parts > 0; });
            const bool pruned = use.pruned_parts || pruned_earlier;

            if (!pruned && !row_filter_survives)
            {
                /// Analyzed, but neither effect is in the final plan. Drop the index entry so
                /// EXPLAIN indexes does not claim the filter runs on the remaining parent read.
                std::erase_if(parent_reading_select_result->index_stats, [&](const auto & stat)
                {
                    return stat.type == ReadFromMergeTree::IndexType::Projection && stat.name == use.name;
                });
                set_filtering_description(use.name, "Projection has been analyzed, but it does not filter the final read");
                continue;
            }

            /// The row filter was attached to parts a full projection has since taken over.
            /// Only the part pruning still affects the plan.
            if (pruned && !row_filter_survives && !use.row_filtered_parts.empty())
                set_filtering_description(use.name, "Projection has been analyzed and is used for part-level filtering");

            if (!pruned && parent_read_may_be_rewritten)
                continue;

            result.used_filtering_projections.insert(use.name);
            if (!query_info.is_internal && context->hasQueryContext())
            {
                context->getQueryContext()->addQueryAccessInfo(Context::QualifiedProjectionName
                {
                    .storage_id = reading->getMergeTreeData().getStorageID(),
                    .projection_name = use.name,
                });
            }
        }
    };

    /// Phase 1: analyze every viable projection candidate. We do not yet compare any candidate
    /// against the base-table read cost; that comparison is deferred until after the best candidate
    /// is chosen so the (potentially expensive) skip-index refinement of the parent runs at most
    /// once and only when it can actually change the decision.
    for (const auto * projection : normal_projections)
    {
        /// Skip projections whose WHERE condition is not implied by the query's filter (Issue #74234).
        /// A projection with WHERE stores only a subset of rows, so we can only use it
        /// if the query's filter guarantees it won't need rows outside that subset.
        if (projection->where_clause_ast)
        {
            if (!doesQueryFilterImplyProjectionWhere(query.filter_node, projection->where_clause_ast, projection->query_ast, context))
            {
                LOG_DEBUG(logger, "Projection {} skipped: query WHERE does not imply projection WHERE", projection->name);
                result.projection_reject_reasons.try_emplace(projection->name, "the query WHERE does not imply the projection WHERE");
                /// the query alone decides it, so WHATIF does not read data for this projection
                if (hypothetical && projection == &hypothetical->projection)
                    hypothetical->outcome.rejected_for_query = true;
                continue;
            }
        }

        const bool has_columns = has_all_required_columns(projection);
        if (!has_columns || !can_serve_lazy_read(projection))
        {
            result.projection_reject_reasons.try_emplace(projection->name,
                has_columns ? "some columns of the read are read lazily by their part offsets, and the projection has neither those "
                              "columns nor the offsets of the parent part"
                            : "the projection does not contain all columns required by the query");

            /// Check if projection can be used to filter parts or building projection index filters
            if (query.filter_node && optimize_use_projection_filtering)
            {
                MergeTreeDataSelectExecutor reader(reading->getMergeTreeData(), projection);
                if (auto effect = filterPartsAndCollectProjectionCandidates(
                        *reading,
                        *projection,
                        reader,
                        empty_mutations_snapshot,
                        *parent_reading_select_result,
                        projection_query_info,
                        query.filter_node,
                        context))
                {
                    filtering_projections.push_back(FilteringProjectionUse{
                        .name = projection->name,
                        .pruned_parts = effect->pruned_parts,
                        .row_filtered_parts = std::move(effect->row_filtered_parts),
                    });
                }
            }

            continue;
        }

        auto & candidate = candidates.emplace_back();
        candidate.projection = projection;

        /// A lazy read made before reads its columns from the projection parts, unless it reads the parent parts by the
        /// offsets the projection stores, see `can_serve_lazy_read`.
        const bool lazy_read_from_projection_parts
            = reading->hasLazilyReadColumns() && !(need_parent_part_offset && projection->with_parent_part_offset);

        MergeTreeDataSelectExecutor reader(reading->getMergeTreeData(), projection);
        bool analyzed = analyzeProjectionCandidate(
            candidate,
            reader,
            reading->getMutationsSnapshot(),
            empty_mutations_snapshot,
            required_columns,
            metadata,
            *parent_reading_select_result,
            projection_query_info,
            reading->getTopKFilterInfo(),
            reading->isQueryConditionCacheAllowed(),
            reading->isTopKPrewhereQueryConditionCacheAllowed(),
            context,
            hypothetical.get(),
            lazy_read_from_projection_parts ? reading->getColumnsReadLazily() : Names{});

        /// Covering candidates prune parent parts in `analyzeProjectionCandidate`. Count that
        /// pruning even when the candidate is later rejected as a read because it did not beat
        /// the remaining base cost.
        if (candidate.filtered_parts > 0)
        {
            filtering_projections.push_back(FilteringProjectionUse{
                .name = projection->name,
                .pruned_parts = true,
                .row_filtered_parts = {},
            });
        }

        if (!analyzed)
        {
            result.projection_reject_reasons.try_emplace(projection->name, "no selected part has the projection materialized, or its analysis exceeded the read limits");
            continue;
        }

        auto & stat = parent_reading_select_result->projection_stats.emplace_back();
        stat.name = candidate.projection->name;
        for (const auto & index_stat : candidate.merge_tree_projection_select_result_ptr->index_stats)
        {
            if (index_stat.type == ReadFromMergeTree::IndexType::PrimaryKey)
            {
                stat.condition = index_stat.condition;
                stat.search_algorithm = index_stat.search_algorithm;
            }
        }
        stat.selected_parts = candidate.selected_parts;
        stat.selected_marks = candidate.selected_marks;
        stat.selected_ranges = candidate.selected_ranges;
        stat.selected_rows = candidate.selected_rows;
        stat.filtered_parts = candidate.filtered_parts;
        candidate.stat = &stat;

        LOG_DEBUG(logger, "Projection {} analyzed: {} marks, projection condition {}",
            candidate.projection->name, candidate.sum_marks, stat.condition);

        /// `forced` matters only with `relax_projection_checks`, which disables the skip-index pass below,
        /// so the primary-key-only parent estimate is the final one here.
        if (hypothetical && projection == &hypothetical->projection)
        {
            const size_t parent_reading_marks = parent_reading_select_result->selected_marks;
            const bool sort_order_helps = projection_sort_order_useful(projection);
            const bool worse_by_cost = !projectionBeatsParent(candidate.sum_marks, parent_reading_marks, sort_order_helps);
            hypothetical->outcome.forced = relax_projection_checks && (helps_nothing || worse_by_cost);
            hypothetical->outcome.serves_order = sort_order_helps;
        }
    }

    /// `analyzeProjectionCandidate` removes from the parent read the parts whose projection ranges are
    /// empty, so a candidate analyzed earlier can still count such parts in `sum_marks` when it is not
    /// materialized on them (`parent_parts`). The chosen projection reads only the surviving parent
    /// parts (see `filterPartsByProjection` below), so recompute every candidate's parent contribution
    /// from the surviving ranges before the candidates are compared with each other. Otherwise the
    /// ranking depends on the declaration order of the projections.
    auto refresh_candidate_costs = [&]
    {
        UnorderedMapWithMemoryTracking<const IMergeTreeDataPart *, size_t> parent_marks_by_part;
        for (const auto & part : parent_reading_select_result->parts_with_ranges)
            parent_marks_by_part[part.data_part.get()] = part.getMarksCount();

        for (auto & candidate : candidates)
        {
            if (!candidate.stat || candidate.parent_parts.empty())
                continue;

            candidate.sum_marks = candidate.merge_tree_projection_select_result_ptr->selected_marks;
            for (const auto * part : candidate.parent_parts)
            {
                if (auto it = parent_marks_by_part.find(part); it != parent_marks_by_part.end())
                    candidate.sum_marks += it->second;
            }
        }
    };

    /// Phase 2: pick the candidate with the smallest sum_marks. Break ties by preferring a
    /// candidate whose sort order matches the query's ORDER BY.
    auto choose_best_candidate = [&]
    {
        best_candidate = nullptr;
        for (auto & candidate : candidates)
        {
            if (!candidate.stat)
                continue;

            bool sort_order_helps = projection_sort_order_useful(candidate.projection);
            if (best_candidate == nullptr
                || candidate.sum_marks < best_candidate->sum_marks
                || (candidate.sum_marks == best_candidate->sum_marks && sort_order_helps && !projection_sort_order_useful(best_candidate->projection)))
                best_candidate = &candidate;
        }
    };
    refresh_candidate_costs();
    choose_best_candidate();

    if (!best_candidate)
    {
        if (hypothetical)
            recordHypotheticalOutcome(*hypothetical, result, findCandidate(candidates, &hypothetical->projection), false);
        commit_filtering_projections(false);
        return result;
    }

    /// Phase 3: compare the best candidate against the parent's primary-key-only read estimate.
    /// When use_skip_indexes_on_data_read is enabled, the parent's mark count was estimated by
    /// primary-key analysis only — skip indexes are deferred to data-read time. If the best
    /// candidate's sum_marks is greater than optimize_projection_skip_index_ratio times the
    /// parent's mark count, refine the parent estimate by applying skip-index filtering now so
    /// the comparison reflects the marks that will actually be read from the parent.
    size_t parent_reading_marks = parent_reading_select_result->selected_marks;
    LOG_DEBUG(logger, "Best projection {} has marks {}, parent marks {}, ratio {}, projection condition {}",
        best_candidate->projection->name, best_candidate->sum_marks, parent_reading_marks, ratio, best_candidate->stat->condition);

    /// Whether phase 4 accepts a candidate against the parent estimate, see the criteria there.
    auto beats_parent = [&](const NormalProjectionCandidate & candidate)
    {
        return projectionBeatsParent(candidate.sum_marks, parent_reading_marks, projection_sort_order_useful(candidate.projection));
    };

    /// The pass is driven only by the base table's deferred skip indexes and the ratio: a projection
    /// can win against the primary-key-only estimate because of its sort order or its granularity
    /// even when its own primary key does not help with the filter.
    ///
    /// The pass can only lower the parent estimate, so it is pointless for a candidate that the
    /// primary-key-only estimate already rejects: it would only cost the index analysis at planning
    /// time and a second evaluation of the skip indexes at data-read time. In particular, with
    /// `optimize_projection_skip_index_ratio = 1` (the value `compatibility` with versions before 26.10
    /// sets) the pass never runs and the decision is the primary-key-only comparison.
    ///
    /// The setting `use_skip_indexes_on_data_read` alone does not mean the parent deferred its skip
    /// indexes: `supportsSkipIndexesOnDataRead` turns the deferral off for JOINs, `max_rows_to_read`
    /// with `read_overflow_mode = 'throw'`, pending mutations and vector similarity indexes, and then
    /// the parent analysis has already applied the skip indexes. Check the flag the analysis recorded,
    /// so that such reads do not run the skip indexes a second time.
    const double refine_above = static_cast<double>(parent_reading_marks) * ratio;
    const bool refine = beats_parent(*best_candidate) && static_cast<double>(best_candidate->sum_marks) > refine_above;
    /// `EXPLAIN WHATIF` also weighs the other mark counts that its projection can have, so it needs the refined estimate always
    if (!relax_projection_checks
        && (refine || hypothetical)
        && query.filter_node != nullptr)
    {
        const auto * parent_indexes = reading->getIndexes() ? &*reading->getIndexes() : nullptr;
        if (parent_indexes != nullptr
            && parent_indexes->use_skip_indexes
            && parent_indexes->use_skip_indexes_on_data_read
            && !parent_indexes->skip_indexes.useful_indices.empty())
        {
            /// Copy the parent's Indexes and disable the data-read deferral so that
            /// filterPartsByPrimaryKeyAndSkipIndexes applies the skip indexes immediately.
            /// PK filtering has already been done, hence pass use_primary_key = false.
            ReadFromMergeTree::Indexes indexes_for_skip_pass = *parent_indexes;
            indexes_for_skip_pass.use_skip_indexes_on_data_read = false;

            ReadFromMergeTree::AnalysisResult tmp_result;
            ReadFromMergeTree::IndexStats tmp_index_stats;
            const std::optional<TopKFilterInfo> no_top_k;
            const auto reader_settings = MergeTreeReaderSettings::createFromContext(context);

            MergeTreeDataSelectExecutor::IndexAnalysisContext filter_context
            {
                .metadata_snapshot = reading->getStorageMetadata(),
                .mutations_snapshot = reading->getMutationsSnapshot(),
                .query_info = query_info,
                .context = context,
                .indexes = indexes_for_skip_pass,
                .index_read_tasks = {},
                .top_k_filter_info = no_top_k,
                .reader_settings = reader_settings,
                .log = logger,
                .num_streams = reading->getNumStreams(),
                .find_exact_ranges = false,
                .is_parallel_reading_from_replicas = false,
                /// With `has_projections`, exceeding the row limits does not throw but sets `tmp_result.exceeded_row_limits`.
                .has_projections = true,
                .check_row_limits = true,
                .use_primary_key = false,
                .result = tmp_result,
            };

            auto filtered_parts = MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(
                filter_context,
                parent_reading_select_result->parts_with_ranges,
                tmp_index_stats);

            size_t total_marks_after_skip = 0;
            size_t total_ranges_after_skip = 0;
            size_t total_rows_after_skip = 0;
            for (const auto & part : filtered_parts)
            {
                total_marks_after_skip += part.ranges.getNumberOfMarks();
                total_ranges_after_skip += part.ranges.size();
                total_rows_after_skip += part.getRowsCount();
            }

            if (hypothetical)
                hypothetical->outcome.deferred_skip_indexes = HypotheticalProjection::Outcome::DeferredSkipIndexes{
                    .above = static_cast<UInt64>(refine_above),
                    .marks_before = parent_reading_marks,
                    .marks_after = tmp_result.exceeded_row_limits ? parent_reading_marks : std::min(parent_reading_marks, total_marks_after_skip)};

            /// A parent read that still exceeds `max_rows_to_read` after the skip indexes is unusable,
            /// so it cannot beat the projection: keep the primary-key-only estimate.
            if (tmp_result.exceeded_row_limits)
            {
                LOG_DEBUG(logger,
                    "Parent read still exceeds the row limits after skip index filtering; "
                    "keeping the primary-key-only estimate of {} marks for projection candidate comparison",
                    parent_reading_marks);
            }
            else if (refine && total_marks_after_skip < parent_reading_marks)
            {
                LOG_DEBUG(logger,
                    "Parent marks reduced from {} to {} after skip index filtering; "
                    "using refined count for projection candidate comparison",
                    parent_reading_marks, total_marks_after_skip);
                size_t filtered_parts_count = filtered_parts.size();
                /// The next line is the key - it updates "in-place" the parts + ranges after skip index filtering
                parent_reading_select_result->parts_with_ranges = std::move(filtered_parts);
                parent_reading_select_result->selected_parts = filtered_parts_count;
                parent_reading_select_result->selected_ranges = total_ranges_after_skip;
                parent_reading_select_result->selected_marks = total_marks_after_skip;
                parent_reading_select_result->selected_rows = total_rows_after_skip;
                parent_reading_marks = total_marks_after_skip;

                /// A partially materialized projection also reads the parts that lack it from the
                /// parent, and its sum_marks counted them with the primary-key-only estimate.
                /// Recompute these costs from the refined ranges and choose the best candidate again.
                refresh_candidate_costs();
                choose_best_candidate();
            }
        }
    }

    if (hypothetical)
        hypothetical->outcome.parent_marks = parent_reading_marks;

    bool best_sort_order_helps = projection_sort_order_useful(best_candidate->projection);

    /// A parent read still over the row limits after the projections pruned its parts throws,
    /// so it cannot beat the projection whatever its mark count. The rows are checked instead of `isUsable`,
    /// because the exact count optimization clears `exceeded_row_limits` for the remaining read.
    const auto [limits, leaf_limits] = MergeTreeDataSelectExecutor::getRowLimits(*context, query_info);
    const size_t parent_reading_rows = parent_reading_select_result->selected_rows;
    const bool parent_exceeds_row_limits = (limits.max_rows && parent_reading_rows > limits.max_rows)
        || (leaf_limits.max_rows && parent_reading_rows > leaf_limits.max_rows);
    const bool compare_with_parent = !relax_projection_checks && !parent_exceeds_row_limits;

    /// Phase 4: apply the rejection criteria with the (possibly refined) parent mark count.
    /// Consider projections with equal read cost only if:
    /// - `force_optimize_projection` or `prefer_optimize_projection` is enabled, or
    /// - the parent reading's `selected_marks` becomes zero, or
    /// - the projection's sort order matches the query's ORDER BY,
    bool best_rejected = false;
    if (compare_with_parent && !projectionBeatsParent(best_candidate->sum_marks, parent_reading_marks, best_sort_order_helps))
    {
        auto message = best_candidate->sum_marks > parent_reading_marks
            ? PreformattedMessage::create(
                "Projection {} is usable but requires reading {} marks, which is not better than the original table with {} marks",
                best_candidate->projection->name,
                best_candidate->sum_marks,
                parent_reading_marks)
            : PreformattedMessage::create(
                "Projection {} is usable but requires reading {} marks and does not help with sorting, which is not better than the original table",
                best_candidate->projection->name,
                best_candidate->sum_marks);
        best_candidate->stat->description = message.text;
        result.projection_reject_reasons.try_emplace(best_candidate->projection->name, best_candidate->stat->description);
        LOG_DEBUG(logger, message);
        best_rejected = true;
    }

    /// Update stat descriptions for the remaining candidates so EXPLAIN PROJECTIONS = 1 has full info.
    /// When the best candidate is rejected, every other analyzed candidate has sum_marks >= best
    /// and is rejected for the same "not better than original" reason.
    for (const auto & candidate : candidates)
    {
        if (&candidate == best_candidate)
            continue;
        if (!candidate.stat || !candidate.stat->description.empty())
            continue;

        auto message = best_rejected
            ? PreformattedMessage::create(
                "Projection {} is usable but requires reading {} marks, which is not better than the original table with {} marks",
                candidate.projection->name,
                candidate.sum_marks,
                parent_reading_marks)
            : PreformattedMessage::create(
                "Projection {} is usable but requires reading {} marks, which is less efficient than projection {} with {} marks",
                candidate.projection->name,
                candidate.sum_marks,
                best_candidate->projection->name,
                best_candidate->sum_marks);
        candidate.stat->description = message.text;
        result.projection_reject_reasons.try_emplace(candidate.projection->name, candidate.stat->description);
        LOG_DEBUG(logger, message);
    }

    if (best_rejected)
    {
        if (hypothetical)
            recordHypotheticalOutcome(*hypothetical, result, findCandidate(candidates, &hypothetical->projection), false);
        commit_filtering_projections(false);
        return result;
    }

    chassert(best_candidate->stat);
    chassert(best_candidate->stat->description.empty());
    auto selected_message = PreformattedMessage::create(
        "Projection {} is selected as the best with {} marks to read, while the original table requires scanning {} marks",
        best_candidate->projection->name,
        best_candidate->sum_marks,
        parent_reading_select_result->selected_marks);
    best_candidate->stat->description = selected_message.text;
    LOG_DEBUG(logger, selected_message);

    if (hypothetical)
    {
        const auto * own = findCandidate(candidates, &hypothetical->projection);
        recordHypotheticalOutcome(*hypothetical, result, own, own == best_candidate);
        /// never read a hypothetical projection
        if (best_candidate->projection == &hypothetical->projection)
        {
            commit_filtering_projections(false);
            return result;
        }
    }

    auto storage_snapshot = reading->getStorageSnapshot();
    auto proj_snapshot = std::make_shared<StorageSnapshot>(storage_snapshot->storage, best_candidate->projection->metadata);

    /// Enables PREWHERE on projections to improve read efficiency and leverage query condition cache.
    if (query.dag && query.filter_node)
    {
        /// Replace the analysis-only `PREWHERE` built above (same shape, but derived from a clone of
        /// the filter DAG) with the one the read executes, which owns the nodes of `query.dag`.
        projection_query_info.prewhere_info = std::make_shared<PrewhereInfo>();
        query.dag = QueryPlanOptimizations::splitAndFillPrewhereInfo(
            projection_query_info.prewhere_info,
            true, /// Always remove since this filter node is generated for projection reading
            std::move(*query.dag),
            query.filter_node->result_name,
            {query.filter_node},
            {query.filter_node});
    }

    MergeTreeDataSelectExecutor reader(reading->getMergeTreeData(), best_candidate->projection);
    auto projection_reading = reader.readFromParts(
        /*parts=*/{},
        reading->getMutationsSnapshot()->cloneEmpty(),
        required_columns,
        proj_snapshot,
        projection_query_info,
        context,
        reading->getMaxBlockSize(),
        reading->getNumStreams(),
        max_added_blocks,
        best_candidate->merge_tree_projection_select_result_ptr,
        reading->isParallelReadingEnabled(),
        reading->getParallelReadingExtension());

    /// `tryOptimizeTopK` runs in the first optimization pass, so this rewrite can replace a read that
    /// is already stamped for TopK filtering. Carry the stamp and the query condition cache gate over,
    /// otherwise the projection read would degrade into an apparent plain read: with
    /// `use_query_condition_cache_for_top_k = 0` its reader would write plain-keyed cache entries the
    /// setting is supposed to gate off, and with the setting enabled it would write threshold-dependent
    /// entries under unsalted keys. The part-set salt in `condition_hash` was folded from the parent
    /// parts, and the projection parts are in one-to-one correspondence with them, so the copied value
    /// discriminates projection entries equally well. (The analysis-side consult is gated separately,
    /// by passing the stamp into `analyzeProjectionCandidate` above.)
    ///
    /// Likewise, `registerLeftSideIndexAnalysisSecondPass` has already attached the join runtime filter
    /// descriptors for the second-pass granule pruning to the replaced read. Carry them over as well,
    /// otherwise a JOIN whose left side is served from a normal projection would silently lose the
    /// pruning that `enable_join_runtime_filters_index_analysis` asks for. Each descriptor is re-checked
    /// against the projection's own primary key and skip indexes and dropped if it cannot prune there.
    if (projection_reading)
    {
        if (auto * projection_reading_step = typeid_cast<ReadFromMergeTree *>(projection_reading.get()))
        {
            projection_reading_step->copyTopKFilterInfoAndQueryConditionCacheGate(*reading);
            projection_reading_step->copyJoinRuntimeFilterIndexAnalysisDescriptors(*reading);
            /// The projection parts keep the numbering of their parent parts, so the lazy read of the read reads their rows.
            /// The lazy read made before addresses them by `_part_offset`, which the projection gives as the offsets of the
            /// parent part where it stores them, see above. A lazy read made after this has the offsets of the projection.
            projection_reading_step->shareLazyReadOf(*reading);
            if (const auto & lazy_read_rows = reading->getLazyReadRows();
                lazy_read_rows && need_parent_part_offset && best_candidate->projection->with_parent_part_offset)
                lazy_read_rows->projection_parts_by_parent_part_offsets = true;
        }
    }

    /// The parent read keeps all its parts until the projection read is wired in below, so that a rejection reads them all.
    const auto & parent_parts_with_ranges = parent_reading_select_result->parts_with_ranges;
    bool has_parent_parts = std::any_of(parent_parts_with_ranges.begin(), parent_parts_with_ranges.end(),
        [&](const auto & part) { return best_candidate->parent_parts.contains(part.data_part.get()); });

    /// Only the initiator should read the projection to avoid potential data duplication.
    const bool is_local_plan_for_initiator = reading->isParallelReplicasLocalPlanForInitiator();
    bool should_skip_projection_reading_on_remote_replicas = reading->isParallelReadingEnabled() && !is_local_plan_for_initiator && has_parent_parts;
    /// True when the projection read is replaced by a prepared source that does not announce the
    /// base-table stream itself. See the announcement call below.
    bool projection_replaced_with_prepared_source = false;
    if (!projection_reading || should_skip_projection_reading_on_remote_replicas)
    {
        Pipe pipe(std::make_shared<NullSource>(std::make_shared<const Block>(proj_snapshot->getSampleBlockForColumns(required_columns))));
        if (projection_query_info.prewhere_info)
        {
            auto filter_actions = std::make_shared<ExpressionActions>(std::move(projection_query_info.prewhere_info->prewhere_actions));
            pipe.addSimpleTransform(
                [&](const SharedHeader & header)
                {
                    return std::make_shared<FilterTransform>(
                        header,
                        filter_actions,
                        projection_query_info.prewhere_info->prewhere_column_name,
                        projection_query_info.prewhere_info->remove_prewhere_column);
                });
        }
        projection_reading = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
        projection_replaced_with_prepared_source = true;
    }

    if (has_parent_parts && is_local_plan_for_initiator)
        fallbackToLocalProjectionReading(projection_reading);

    /// `reading` is detached below without running initializePipeline(), so announce its empty read
    /// set here instead (same guard as optimizeUseAggregateProjections; issue #110518).
    if (projection_replaced_with_prepared_source && !has_parent_parts && reading->isParallelReadingEnabled())
        reading->announceEmptyReadRangesToCoordinatorIfInitiator();

    projection_reading->setStepDescription(best_candidate->projection->name, optimization_settings.max_step_description_length);

    auto & projection_reading_node = nodes.emplace_back(QueryPlan::Node{.step = std::move(projection_reading)});
    auto * next_node = &projection_reading_node;

    if (query.dag)
    {
        auto & expr_or_filter_node = nodes.emplace_back();
        expr_or_filter_node.step = std::make_unique<ExpressionStep>(projection_reading_node.step->getOutputHeader(), std::move(*query.dag));
        expr_or_filter_node.step->setStepDescription(query.description, optimization_settings.max_step_description_length);
        expr_or_filter_node.children.push_back(&projection_reading_node);
        next_node = &expr_or_filter_node;
    }

    if (!has_parent_parts)
    {
        /// All parts are taken from projection
        iter->node->children[iter->next_child - 1] = next_node;
    }
    else
    {
        const auto & main_stream = iter->node->children[iter->next_child - 1]->step->getOutputHeader();
        const auto * proj_stream = &next_node->step->getOutputHeader();

        if (auto materializing = makeMaterializingDAG(**proj_stream, *main_stream))
        {
            auto converting = std::make_unique<ExpressionStep>(*proj_stream, std::move(*materializing));
            proj_stream = &converting->getOutputHeader();
            auto & expr_node = nodes.emplace_back();
            expr_node.step = std::move(converting);
            expr_node.children.push_back(next_node);
            next_node = &expr_node;
        }

        /// Verify headers are compatible before creating the Union.
        /// If they differ (e.g., different columns due to different query DAGs being applied),
        /// skip this optimization to avoid "Block structure mismatch" errors.
        if (!blocksHaveEqualStructure(*main_stream, **proj_stream))
        {
            result.projection_reject_reasons.try_emplace(best_candidate->projection->name, "the projection stream and the table stream have different headers");
            commit_filtering_projections(false);
            return result;
        }

        auto & union_node = nodes.emplace_back();
        SharedHeaders input_headers = {main_stream, *proj_stream};
        union_node.step = std::make_unique<UnionStep>(std::move(input_headers));
        union_node.children = {iter->node->children[iter->next_child - 1], next_node};
        iter->node->children[iter->next_child - 1] = &union_node;
    }

    /// Filter out parts in parent_ranges that overlap with those already read by the best candidate projection
    filterPartsByProjection(*parent_reading_select_result, best_candidate->parent_parts);

    if (!query_info.is_internal && context->hasQueryContext())
    {
        context->getQueryContext()->addQueryAccessInfo(Context::QualifiedProjectionName
        {
            .storage_id = reading->getMergeTreeData().getStorageID(),
            .projection_name = best_candidate->projection->name,
        });
    }

    /// Here we remove last steps from stack to be able to optimize again.
    stack.resize(iter.base() - stack.begin());
    result.applied_projection = best_candidate->projection->name;
    /// `has_parent_parts` is whether the parent branch stays in the plan. It does not say whether a
    /// filtering projection already removed parts, so commit from the final part set either way.
    /// Row filters stay uncounted while that branch will be optimized again.
    commit_filtering_projections(has_parent_parts);

    /// The parent step is no longer in the plan, and EXPLAIN only visits steps that are.
    /// Part-pruning records stay on the surviving projection read, with the parent part and
    /// granule counts kept out of that read's own funnel.
    /// Skip the covering projection that *is* this read: its analysis belongs on the parent, and
    /// copying it here made `EXPLAIN indexes` / `EXPLAIN projections` describe the replacement
    /// read as if it were still a parent-level filter.
    if (!has_parent_parts)
    {
        if (auto * surviving_reading = typeid_cast<ReadFromMergeTree *>(projection_reading_node.step.get()))
        {
            auto surviving = surviving_reading->getOrCreateAnalyzedResult();
            const String & applied_name = best_candidate->projection->name;
            for (const auto & stat : parent_reading_select_result->index_stats)
            {
                if (stat.type != ReadFromMergeTree::IndexType::Projection)
                    continue;
                if (stat.name == applied_name)
                    continue;

                surviving->part_level_projection_index_stats.push_back(stat);
                for (const auto & projection_stat : parent_reading_select_result->projection_stats)
                {
                    if (projection_stat.name == stat.name)
                    {
                        surviving->projection_stats.push_back(projection_stat);
                        break;
                    }
                }
            }
        }
    }
    return result;
}

}
