#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <Storages/MergeTree/WhatIf/HypotheticalProjection.h>
#include <Columns/ColumnConst.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IAST.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>

#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Sources/NullSource.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorSum.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/StorageDummy.h>
#include <Storages/VirtualColumnUtils.h>
#include <Planner/PlannerExpressionAnalysis.h>
#include <Planner/PlannerProjection.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/GatherFunctionQuantileVisitor.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/ProjectionsDescription.h>

#include <algorithm>
#include <unordered_map>

namespace DB
{
namespace Setting
{
    extern const SettingsBool cast_keep_nullable;
    extern const SettingsBool force_optimize_projection;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsBool prefer_optimize_projection;
    extern const SettingsString preferred_optimize_projection_name;
    extern const SettingsBool use_statistics_for_min_max_aggregation;
    extern const SettingsBool use_statistics_for_sum_avg_aggregation;
    extern const SettingsBool use_primary_key_for_group_by_count;
    extern const SettingsUInt64 min_rows_to_count_from_primary_key;
}

namespace FailPoints
{
    extern const char parallel_replicas_skip_aggregate_projection_on_follower[];
}
}

namespace DB::QueryPlanOptimizations
{

/// ---- BEGIN: Predicate-implication helpers (shared logic with optimizeUseNormalProjection.cpp) ----

/// Extract AND-connected conjuncts from an AST expression tree.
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

        const ASTs empty;
        const auto & ast_args = func->arguments ? func->arguments->children : empty;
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

static bool containsAliases(const ASTPtr & expr)
{
    if (!expr)
        return false;
    if (!expr->tryGetAlias().empty())
        return true;
    for (const auto & child : expr->children)
        if (containsAliases(child))
            return true;
    return false;
}

static bool containsNonDeterministicFunctions(const ASTPtr & expr, ContextPtr context)
{
    if (!expr)
        return false;
    if (const auto * func = expr->as<ASTFunction>())
    {
        auto resolver = FunctionFactory::instance().tryGet(func->name, context);
        if (resolver)
        {
            if (!resolver->isDeterministic() || !resolver->isDeterministicInScopeOfQuery())
                return true;
        }
        else
            return true;
    }
    for (const auto & child : expr->children)
        if (containsNonDeterministicFunctions(child, context))
            return true;
    return false;
}

/// Check whether a query's WHERE condition logically implies a projection's WHERE condition.
static bool doesQueryFilterImplyProjectionWhere(
    const ActionsDAG::Node * query_filter_node,
    const ASTPtr & projection_where,
    const ASTPtr & projection_query_ast,
    ContextPtr context)
{
    if (!projection_where)
        return true;
    /// the rows of a projection are filtered with the server's `cast_keep_nullable`, and a filter of an enclosing
    /// query, which can have another value, must have the types that it gives
    if (context->getSettingsRef()[Setting::cast_keep_nullable] != context->getGlobalContext()->getSettingsRef()[Setting::cast_keep_nullable])
        return false;
    if (!query_filter_node)
        return false;

    if (containsAliases(projection_where))
        return false;
    if (containsNonDeterministicFunctions(projection_where, context))
        return false;

    if (projection_query_ast)
    {
        if (const auto * projection_select = projection_query_ast->as<ASTSelectQuery>())
        {
            if (projection_select->with())
                return false;
        }
    }

    VectorWithMemoryTracking<ASTPtr> proj_conjuncts;
    extractConjunctsFromAST(projection_where, proj_conjuncts);

    const auto * filter_root = query_filter_node;
    while (filter_root->type == ActionsDAG::ActionType::ALIAS && !filter_root->children.empty())
        filter_root = filter_root->children.front();

    auto query_atoms = ActionsDAG::extractConjunctionAtoms(filter_root);

    for (const auto & proj_conj : proj_conjuncts)
    {
        bool found = std::any_of(
            query_atoms.begin(),
            query_atoms.end(),
            [&](const auto * atom) { return matchDAGNodeToAST(atom, proj_conj) && hasTypesOfContext(*atom, context); });
        if (!found)
            return false;
    }

    return true;
}

/// Build a residual query filter by removing conjuncts already covered by the projection's WHERE.
/// Returns nullptr if all query conjuncts are covered (no residual filter needed).
static const ActionsDAG::Node * buildResidualFilterNode(
    const ActionsDAG::Node * query_filter_node,
    const ASTPtr & projection_where,
    ActionsDAG & dag,
    const ContextPtr & context)
{
    if (!query_filter_node || !projection_where)
        return query_filter_node;

    const auto * filter_root = query_filter_node;
    while (filter_root->type == ActionsDAG::ActionType::ALIAS && !filter_root->children.empty())
        filter_root = filter_root->children.front();

    auto query_atoms = ActionsDAG::extractConjunctionAtomsInWrittenOrder(filter_root);

    VectorWithMemoryTracking<ASTPtr> proj_conjuncts;
    extractConjunctsFromAST(projection_where, proj_conjuncts);

    /// Keep only query atoms that do NOT match any projection-WHERE conjunct.
    ActionsDAG::NodeRawConstPtrs residual_atoms;
    for (const auto * atom : query_atoms)
    {
        bool matched = std::any_of(
            proj_conjuncts.begin(),
            proj_conjuncts.end(),
            [&](const ASTPtr & proj_conj) { return matchDAGNodeToAST(atom, proj_conj) && hasTypesOfContext(*atom, context); });
        if (!matched)
            residual_atoms.push_back(atom);
    }

    if (residual_atoms.size() == query_atoms.size())
        return query_filter_node; /// Nothing was stripped

    if (residual_atoms.empty())
        return nullptr; /// All conjuncts matched — no residual filter

    if (residual_atoms.size() == 1)
        return residual_atoms.front();

    /// Combine remaining atoms with AND.
    FunctionOverloadResolverPtr func_builder_and =
        std::make_unique<FunctionToOverloadResolverAdaptor>(
            std::make_shared<FunctionAnd>());

    return &dag.addFunction(func_builder_and, std::move(residual_atoms), {});
}

/// ---- END: Predicate-implication helpers ----

using DAGIndex = UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *>;
static DAGIndex buildDAGIndex(const ActionsDAG & dag)
{
    DAGIndex index;
    for (const auto * output : dag.getOutputs())
        index.emplace(output->result_name, output);

    return index;
}

/// Required analysis info from aggregate projection.
struct AggregateProjectionInfo
{
    std::optional<ActionsDAG> before_aggregation;
    /// the keys under the names of the columns of the projection part, they are not outputs of before_aggregation
    ActionsDAG::NodeRawConstPtrs keys;
    AggregateDescriptions aggregates;

    /// A context copy from interpreter which was used for analysis.
    /// Just in case it is used by some function.
    ContextPtr context;
};

/// Get required info from aggregate projection.
/// Ideally, this should be pre-calculated and stored inside ProjectionDescription.
static AggregateProjectionInfo getAggregatingProjectionInfo(
    const ProjectionDescription & projection,
    const StorageInMemoryMetadata & table_metadata,
    const ContextPtr & context,
    const Block & key_virtual_columns)
{
    ProjectionPlanner projection_planner(projection.query_ast, projection.createQuerySource(table_metadata), createContextForStoredDefinition(context));

    AggregateProjectionInfo info;
    info.context = projection_planner.getContext();
    info.before_aggregation = projection_planner.buildBeforeAggregationActions(info.keys);
    info.aggregates = projection_planner.getAggregates();

    /// Add part/partition virtual columns to projection aggregation keys.
    /// We can do it because projection is stored for every part separately.
    for (const auto & virt_column : key_virtual_columns)
    {
        const auto * input = &info.before_aggregation->addInput(virt_column.name, virt_column.type);
        info.before_aggregation->getOutputs().push_back(input);
        info.keys.push_back(input);
    }

    return info;
}

struct AggregateFunctionMatch
{
    const AggregateDescription * description = nullptr;
    DataTypes argument_types;
};

using AggregateFunctionMatches = VectorWithMemoryTracking<AggregateFunctionMatch>;

/// Here we try to match aggregate functions from the query to
/// aggregate functions from projection.
static std::optional<AggregateFunctionMatches> matchAggregateFunctions(
    const AggregateProjectionInfo & info,
    const AggregateDescriptions & aggregates,
    const MatchedTrees::Matches & matches,
    const DAGIndex & query_index,
    const DAGIndex & proj_index)
{
    AggregateFunctionMatches res;

    /// Index (projection agg function name) -> pos. The singular and plural
    /// spellings of a quantile function share a state, and so share a key.
    UnorderedMapWithMemoryTracking<std::string, VectorWithMemoryTracking<size_t>> projection_aggregate_functions;
    for (size_t i = 0; i < info.aggregates.size(); ++i)
        projection_aggregate_functions[GatherFunctionQuantileData::toFusedNameOrSelf(info.aggregates[i].function->getName())].push_back(i);

    for (const auto & aggregate : aggregates)
    {
        /// Get a list of candidates by name first.
        auto it = projection_aggregate_functions.find(GatherFunctionQuantileData::toFusedNameOrSelf(aggregate.function->getName()));
        if (it == projection_aggregate_functions.end())
            return {};

        size_t num_args = aggregate.argument_names.size();

        DataTypes argument_types;
        argument_types.reserve(num_args);

        auto & candidates = it->second;
        bool found_match = false;

        for (size_t idx : candidates)
        {
            argument_types.clear();
            const auto & candidate = info.aggregates[idx];

            /// In some cases it's possible only to check that states are equal,
            /// e.g. for quantile(0.3)(...) and quantile(0.5)(...).
            ///
            /// Note we already checked that aggregate function names are equal
            /// (or are spellings of one quantile function), so that functions
            /// sum(...) and sumIf(...) with equal states will not match.
            if (!candidate.function->getStateType()->equals(*aggregate.function->getStateType()))
                continue;

            /// This is a special case for the function count().
            /// We can assume that 'count(expr) == count()' if expr is not nullable,
            /// which can be verified by simply casting to `AggregateFunctionCount *`.
            if (typeid_cast<const AggregateFunctionCount *>(aggregate.function.get())
                && typeid_cast<const AggregateFunctionCount *>(candidate.function.get()))
            {
                /// we can ignore arguments for count()
                found_match = true;
                res.push_back({&candidate, DataTypes()});
                break;
            }

            /// Now, function names and types matched.
            /// Next, match arguments from DAGs.

            if (num_args != candidate.argument_names.size())
                continue;

            size_t next_arg = 0;
            while (next_arg < num_args)
            {
                const auto & query_name = aggregate.argument_names[next_arg];
                const auto & proj_name = candidate.argument_names[next_arg];

                auto jt = query_index.find(query_name);
                auto kt = proj_index.find(proj_name);

                /// This should not happen ideally.
                if (jt == query_index.end() || kt == proj_index.end())
                    break;

                const auto * query_node = jt->second;
                const auto * proj_node = skipAliases(kt->second);

                auto mt = matches.find(query_node);
                if (mt == matches.end())
                    break;

                const auto & node_match = mt->second;
                if (node_match.node != proj_node || node_match.monotonicity)
                    break;

                argument_types.push_back(query_node->result_type);
                ++next_arg;
            }

            if (next_arg < aggregate.argument_names.size())
                continue;

            found_match = true;
            res.push_back({&candidate, std::move(argument_types)});
            break;
        }

        if (!found_match)
            return {};
    }

    return res;
}

static void appendAggregateFunctions(
    ActionsDAG & proj_dag,
    const AggregateDescriptions & aggregates,
    const AggregateFunctionMatches & matched_aggregates)
{
    UnorderedMapWithMemoryTracking<const AggregateDescription *, const ActionsDAG::Node *> inputs;

    /// Just add all the aggregates to dag inputs.
    auto & proj_dag_outputs =  proj_dag.getOutputs();
    size_t num_aggregates = aggregates.size();
    for (size_t i = 0; i < num_aggregates; ++i)
    {
        const auto & aggregate = aggregates[i];
        const auto & match = matched_aggregates[i];
        auto type = make_intrusive<DataTypeAggregateFunction>(aggregate.function, match.argument_types, aggregate.parameters);

        /// The type of the state stored in the projection, as the aggregation header builds it. It can differ from the
        /// query's (e.g. `quantile(0.3)` in projection and `quantile(0.5)` in query), and then the cast below makes
        /// the states carry the function of the query.
        auto & input = inputs[match.description];
        if (!input)
            input = &proj_dag.addInput(
                match.description->column_name,
                make_intrusive<DataTypeAggregateFunction>(match.description->function, match.argument_types, match.description->parameters));

        const auto * node = input;

        if (!DataTypeAggregateFunction::strictEquals(type, node->result_type))
            /// Cast to aggregate types specified in query if it's not
            /// strictly the same as the one specified in projection. This
            /// is required to generate correct results during finalization.
            node = &proj_dag.addCast(*node, type, aggregate.column_name, nullptr);
        else if (node->result_name != aggregate.column_name)
            node = &proj_dag.addAlias(*node, aggregate.column_name);

        proj_dag_outputs.push_back(node);
    }
}

static std::optional<ActionsDAG> analyzeAggregateProjection(
    const AggregateProjectionInfo & info,
    const QueryDAG & query,
    const DAGIndex & query_index,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    size_t max_set_size_for_match)
{
    auto proj_index = buildDAGIndex(*info.before_aggregation);

    MatchedTrees::Matches matches = matchTrees(
        info.before_aggregation->getOutputs(), *query.dag, false /* check_monotonicity */, max_set_size_for_match);
    auto matched_aggregates = matchAggregateFunctions(info, aggregates, matches, query_index, proj_index);
    if (!matched_aggregates)
        return {};

    ActionsDAG::NodeRawConstPtrs query_key_nodes;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> proj_key_nodes;
    /// A key of the projection can be an alias of an expression. A query expression matches the expression,
    /// and the name of the alias is the name of the column in the projection part.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> proj_key_outputs;

    {
        /// Just, filling the set above.

        for (const auto * key : info.keys)
        {
            const auto * key_node = skipAliases(key);
            proj_key_nodes.insert(key_node);
            proj_key_outputs.emplace(key_node, key);
        }

        query_key_nodes.reserve(keys.size() + 1);

        /// We need to add filter column to keys set.
        /// It should be computable from projection keys.
        /// It will be removed in FilterStep.
        if (query.filter_node)
            query_key_nodes.push_back(query.filter_node);

        for (const auto & key : keys)
        {
            auto it = query_index.find(key);
            /// This should not happen ideally.
            if (it == query_index.end())
                return {};

            query_key_nodes.push_back(it->second);
        }
    }

    /// A projection row stands for a group of rows, so the keys and the filter are computed once per group.
    for (const auto * node : query_key_nodes)
        if (!VirtualColumnUtils::isDeterministicInScopeOfQuery(node))
            return {};

    /// Here we want to match query keys with projection keys.
    /// Query key can be any expression depending on projection keys.
    auto new_inputs = resolveMatchedInputs(matches, proj_key_nodes, query_key_nodes);
    if (!new_inputs)
        return {};

    for (auto & [_, proj_key_node] : *new_inputs)
        proj_key_node = proj_key_outputs.at(proj_key_node);

    auto proj_dag = ActionsDAG::foldActionsByProjection(*new_inputs, query_key_nodes);
    appendAggregateFunctions(proj_dag, aggregates, *matched_aggregates);
    return proj_dag;
}


struct AggregateProjectionCandidate : public ProjectionCandidate
{
    AggregateProjectionInfo info;

    /// Actions which need to be applied to columns from projection
    /// in order to get all the columns required for aggregation.
    ActionsDAG dag;

    /// Whether this candidate's DAG includes a filter output (first output).
    /// False when a filtered projection's WHERE fully covers the query filter
    /// (residual is empty), so the DAG has no filter column.
    bool has_filter = false;
};

struct MinMaxProjectionCandidate
{
    AggregateProjectionCandidate candidate;
    Block block;
};

/// Name of the input of `PrimaryKeyCountCandidate::dag` that takes the `count` states, as `count` is named in a projection.
static constexpr const char * PRIMARY_KEY_COUNT_COLUMN_NAME = "count()";

/// `GROUP BY` keys computed from leading primary key columns, with only `count` aggregates.
struct PrimaryKeyCountCandidate
{
    /// Inputs are primary key columns and `PRIMARY_KEY_COUNT_COLUMN_NAME`, outputs are the query keys and aggregates.
    ActionsDAG dag;
    /// Number of leading primary key columns that must not change in a counted granule.
    size_t prefix_size = 0;
};

/// An aggregate that can be answered for the parts that have column statistics materialized: `count` from the
/// number of rows, `min`, `max`, `sum`, `avg` and `sumCount` from the statistics.
struct StatisticsAggregate
{
    enum class Kind : UInt8
    {
        Min,
        Max,
        Count,
        Sum,
        /// `avg` and `sumCount`, whose states are the sum and the count.
        SumAndCount,
    };

    Kind kind;

    /// Physical column the aggregate is computed over (empty for `count()`).
    String column_name = {};

    /// The Field type the statistics values must have to be exact. Legacy statistics stored
    /// min/max as Float64 for any column type; such values are rejected as potentially lossy.
    Field::Types::Which expected_field_type = Field::Types::Null;

    const AggregateDescription * aggregate = nullptr;

    /// The aggregates skip NULLs, so over a `Nullable` column a part is answered from the values of
    /// its non-NULL rows, and needs the NULL count that `basic` statistics record.
    bool is_nullable = false;

    /// The aggregate is `sum(not(column.null))`, the form `optimize_functions_to_subcolumns` gives `count(column)`
    /// over a `Nullable` column: a `Count` whose state is that of `sum`, and takes the count as the sum.
    bool counts_null_map = false;

    [[nodiscard]] bool isSum() const { return kind == Kind::Sum || kind == Kind::SumAndCount; }
};

struct AggregateProjectionCandidates
{
    VectorWithMemoryTracking<AggregateProjectionCandidate> real;
    std::optional<MinMaxProjectionCandidate> minmax_projection;

    /// If set, try to count the granules with constant `GROUP BY` keys from the primary index.
    std::optional<PrimaryKeyCountCandidate> primary_key_count;

    /// This flag means that DAG for projection candidate should be used in FilterStep.
    bool has_filter = false;

    /// The value of `optimize_constant_columns_after_filter` of the original filters, for the replacement FilterStep.
    std::optional<bool> optimize_constant_columns_after_filter;

    /// If not empty, try to find exact ranges from parts to speed up trivial count queries.
    String only_count_column;

    /// If not empty, try to answer the aggregation from per-part column statistics.
    VectorWithMemoryTracking<StatisticsAggregate> statistics_aggregates;

    /// Why each projection that was not used could not be used.
    UnorderedMapWithMemoryTracking<String, String> reject_reasons;
};

/// Check if the whole aggregation can be answered from per-part column statistics: there is no
/// `GROUP BY` and no filter, and every aggregate is `count`, or a `StatisticsAggregate` over a physical column
/// whose declared statistics track it for the column type (`canStatisticsTrackMinMax`, `canStatisticsTrackSum`).
///
/// Statistics describe the physical rows of a part as they were written, so anything that changes
/// the visible rows or values at read time disables the optimization: lightweight deletes, pending
/// ALTER MODIFY/RENAME/DROP COLUMN mutations (checked per part), the delete bitmap of a unique-key table, and masking
/// policies.
/// (Pending data mutations and patch parts are already rejected by canUseProjectionForReadingStep,
/// and FINAL together with SAMPLE are rejected there as well.)
static VectorWithMemoryTracking<StatisticsAggregate> getStatisticsAggregates(
    const AggregatingStep & aggregating,
    ReadFromMergeTree & reading,
    const StorageMetadataPtr & metadata,
    const DAGIndex & query_index,
    const ContextPtr & context)
{
    const bool use_min_max = context->getSettingsRef()[Setting::use_statistics_for_min_max_aggregation];
    const bool use_sum_avg = context->getSettingsRef()[Setting::use_statistics_for_sum_avg_aggregation];
    if (!use_min_max && !use_sum_avg)
        return {};

    if (!aggregating.getParams().keys.empty())
        return {};

    const auto & aggregates = aggregating.getParams().aggregates;
    if (aggregates.empty())
        return {};

    const auto & query_info = reading.getQueryInfo();
    if (query_info.prewhere_info || query_info.row_level_filter || query_info.filter_actions_dag)
        return {};

    /// TODO(unique-key): support statistics-based answers; they don't see the delete bitmap.
    if (metadata->hasUniqueKey())
        return {};

    if (reading.getMergeTreeData().hasEnabledMaskingPolicies(context))
        return {};

    /// Pending alter and metadata mutations are checked per part in `makeBlockFromStatistics`:
    /// the counters of the snapshot also include finished mutations kept for `system.mutations`,
    /// which must not disable the optimization for the parts they were already applied to.
    auto mutations_snapshot = reading.getMutationsSnapshot();
    if (mutations_snapshot->hasLightweightDeletedMask())
        return {};

    const auto & columns = metadata->getColumns();

    VectorWithMemoryTracking<StatisticsAggregate> result;
    result.reserve(aggregates.size());

    for (const auto & aggregate : aggregates)
    {
        if (!aggregate.parameters.empty())
            return {};

        const bool is_count = typeid_cast<const AggregateFunctionCount *>(aggregate.function.get());
        if (is_count && aggregate.argument_names.empty())
        {
            result.push_back({.kind = StatisticsAggregate::Kind::Count, .aggregate = &aggregate});
            continue;
        }

        const auto & function_name = aggregate.function->getName();
        auto kind = StatisticsAggregate::Kind::Count;
        if (function_name == "min")
            kind = StatisticsAggregate::Kind::Min;
        else if (function_name == "max")
            kind = StatisticsAggregate::Kind::Max;
        else if (function_name == "sum")
            kind = StatisticsAggregate::Kind::Sum;
        else if (function_name == "avg" || function_name == "sumCount")
            kind = StatisticsAggregate::Kind::SumAndCount;
        else if (function_name != "count")
            return {};

        const bool is_min_max = kind == StatisticsAggregate::Kind::Min || kind == StatisticsAggregate::Kind::Max;
        if (!(is_min_max ? use_min_max : use_sum_avg))
            return {};

        if (aggregate.argument_names.size() != 1)
            return {};

        auto it = query_index.find(aggregate.argument_names.front());
        if (it == query_index.end())
            return {};

        const auto * node = it->second;
        while (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
            node = node->children.front();

        /// `optimize_functions_to_subcolumns` rewrites `count(column)` over a `Nullable` column into
        /// `sum(not(column.null))`, which reads the null map subcolumn: the count of the non-NULL rows.
        const ColumnDescription * column = nullptr;
        bool counts_null_map = false;
        if (kind == StatisticsAggregate::Kind::Sum && node->type == ActionsDAG::ActionType::FUNCTION
            && node->function_base && node->function_base->getName() == "not" && node->children.size() == 1)
        {
            const auto * null_map = node->children.front();
            while (null_map->type == ActionsDAG::ActionType::ALIAS && !null_map->children.empty())
                null_map = null_map->children.front();

            static constexpr std::string_view null_map_suffix = ".null";
            if (null_map->type == ActionsDAG::ActionType::INPUT && WhichDataType(null_map->result_type).isUInt8()
                && null_map->result_name.ends_with(null_map_suffix) && !columns.has(null_map->result_name))
            {
                column = columns.tryGet(null_map->result_name.substr(0, null_map->result_name.size() - null_map_suffix.size()));
                if (!column || !column->type->isNullable())
                    return {};
                /// The type reserves the name: a tuple element cannot be named `null` (see `DataTypeTuple`), and no
                /// other type with named subcolumns can be inside `Nullable`.
                chassert(column->type->tryGetSubcolumnInfo("null")
                    && SerializationNullable::isNullMapSubcolumn(column->type->tryGetSubcolumnInfo("null")->substreams_path));
                kind = StatisticsAggregate::Kind::Count;
                counts_null_map = true;
            }
        }

        if (!counts_null_map)
        {
            if (node->type != ActionsDAG::ActionType::INPUT)
                return {};

            column = columns.tryGet(node->result_name);
            if (!column || !column->type->equals(*node->result_type)
                || !column->type->equals(*aggregate.function->getArgumentTypes().front()))
                return {};
        }

        if (column->type->lowCardinality())
            return {};

        /// Only `basic` statistics record the NULL count that the aggregates over a `Nullable` column need.
        const bool is_nullable = column->type->isNullable();
        if (is_nullable && !column->statistics.types_to_desc.contains(StatisticsType::Basic))
            return {};

        /// Like the trivial count optimization, `count(column)` is the number of rows, minus the NULL count of a
        /// `Nullable` column (`count(expr)` was declined above, because its argument has to be evaluated, and that can
        /// throw). The column is kept to check that a part stores it: otherwise a read evaluates its `DEFAULT`, which
        /// can throw.
        Field::Types::Which expected_field_type = Field::Types::Null;
        if (kind != StatisticsAggregate::Kind::Count && !is_min_max)
        {
            if (!column->statistics.types_to_desc.contains(StatisticsType::Basic) || !canStatisticsTrackSum(column->type))
                return {};
        }
        else if (is_min_max)
        {
            if (!column->statistics.types_to_desc.contains(StatisticsType::MinMax)
                && !column->statistics.types_to_desc.contains(StatisticsType::Basic))
                return {};

            /// `basic` is declared for every column type, but it records min/max only for numeric-like
            /// columns, so a `String` column with the default `auto_statistics_types` passes the check
            /// above while no part will ever provide min/max. Decline here instead of loading the
            /// estimates of every part before falling back to a normal read.
            if (!canStatisticsTrackMinMax(column->type))
                return {};

            expected_field_type = removeNullable(column->type)->getDefault().getType();
        }

        result.push_back({
            .kind = kind,
            .column_name = column->name,
            .expected_field_type = expected_field_type,
            .aggregate = &aggregate,
            .is_nullable = is_nullable,
            .counts_null_map = counts_null_map});
    }

    return result;
}

/// The implicit `minmax_count` projection aggregates only with `min`, `max` and `count`
/// (`ProjectionDescription::getMinMaxCountProjection`), and `matchAggregateFunctions` pairs a query
/// aggregate with a projection one by function name (merging only quantile spellings), so no other name can ever match.
static bool canMinMaxCountProjectionMatchAggregates(const AggregateDescriptions & aggregates)
{
    for (const auto & aggregate : aggregates)
    {
        const auto & name = aggregate.function->getName();
        if (name != "min" && name != "max" && name != "count")
            return false;
    }
    return true;
}

/// `compareAt` equality of these types is `GROUP BY` equality, unlike floats with different `NaN` payloads.
static bool isIndexEqualityGroupByEquality(const DataTypePtr & type)
{
    WhichDataType which(removeNullable(removeLowCardinality(type)));
    return which.isInteger() || which.isDecimal() || which.isStringOrFixedString() || which.isDateOrDate32OrDateTimeOrDateTime64()
        || which.isEnum() || which.isUUID() || which.isIPv4() || which.isIPv6();
}

/// Match the `GROUP BY` keys to plain columns of the primary key, and the aggregates to `count`.
static std::optional<PrimaryKeyCountCandidate> getPrimaryKeyCountCandidate(
    QueryDAG & query,
    const DAGIndex & query_index,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context,
    size_t max_set_size_for_match)
{
    const auto & primary_key = metadata->getPrimaryKey();
    if (std::ranges::contains(primary_key.column_names, PRIMARY_KEY_COUNT_COLUMN_NAME))
        return {};

    AggregateProjectionInfo info;
    info.before_aggregation = primary_key.expression->getActionsDAG().clone();
    info.keys = info.before_aggregation->findInOutputs(primary_key.column_names);
    AggregateDescription count;
    count.function = std::make_shared<AggregateFunctionCount>(DataTypes{});
    count.column_name = PRIMARY_KEY_COUNT_COLUMN_NAME;
    info.aggregates.push_back(std::move(count));
    info.context = context;

    /// Counted granules are inside the exact ranges, where the filter is true, so the filter is not matched.
    const auto * filter_node = std::exchange(query.filter_node, nullptr);
    auto dag = analyzeAggregateProjection(info, query, query_index, keys, aggregates, max_set_size_for_match);
    query.filter_node = filter_node;
    if (!dag)
        return {};

    size_t prefix_size = 0;
    for (const auto * input : dag->getInputs())
    {
        if (input->result_name == PRIMARY_KEY_COUNT_COLUMN_NAME)
            continue;

        /// The index holds key expressions as computed at insert, so only plain columns give the values.
        size_t pos = std::ranges::find(primary_key.column_names, input->result_name) - primary_key.column_names.begin();
        if (pos == primary_key.column_names.size() || info.keys[pos]->type != ActionsDAG::ActionType::INPUT
            || !isIndexEqualityGroupByEquality(input->result_type))
            return {};
        prefix_size = std::max(prefix_size, pos + 1);
    }

    if (prefix_size == 0)
        return {};

    return PrimaryKeyCountCandidate{.dag = std::move(*dag), .prefix_size = prefix_size};
}

static AggregateProjectionCandidates getAggregateProjectionCandidates(
    QueryPlan::Node & node,
    AggregatingStep & aggregating,
    ReadFromMergeTree & reading,
    const PartitionIdToMaxBlockPtr & max_added_blocks,
    bool allow_implicit_projections,
    bool allow_primary_key_count,
    size_t max_set_size_for_match,
    VectorWithMemoryTracking<const ProjectionDescription *> agg_projections)
{
    const auto & keys = aggregating.getParams().keys;
    const auto & aggregates = aggregating.getParams().aggregates;
    const auto metadata = reading.getStorageMetadata();
    Block key_virtual_columns = reading.getMergeTreeData().getHeaderWithVirtualsForFilter(metadata);

    AggregateProjectionCandidates candidates;

    ContextPtr context = reading.getContext();

    bool can_use_minmax_projection = allow_implicit_projections
        && metadata->minmax_count_projection
        && !reading.getMutationsSnapshot()->hasLightweightDeletedMask()
        && canMinMaxCountProjectionMatchAggregates(aggregates);
    bool can_use_statistics = allow_implicit_projections && keys.empty();
    bool can_use_primary_key_count = allow_implicit_projections && allow_primary_key_count
        && context->getSettingsRef()[Setting::use_primary_key_for_group_by_count]
        && !keys.empty()
        && metadata->hasPrimaryKey()
        && std::ranges::all_of(
            aggregates, [](const auto & aggregate) { return typeid_cast<const AggregateFunctionCount *>(aggregate.function.get()); })
        && !reading.isParallelReadingEnabled()
        && !reading.getMergeTreeData().hasEnabledMaskingPolicies(context);

    if (!can_use_minmax_projection && !can_use_statistics && !can_use_primary_key_count && agg_projections.empty())
        return candidates;

    QueryDAG dag;
    if (!dag.build(*node.children.front()))
    {
        rejectProjections(candidates.reject_reasons, agg_projections, {}, "the steps between the aggregation and the read cannot be rewritten onto a projection");
        return candidates;
    }

    auto query_index = buildDAGIndex(*dag.dag);

    candidates.has_filter = dag.filter_node;
    candidates.optimize_constant_columns_after_filter = dag.optimize_constant_columns_after_filter;
    /// We can't use minmax projection if filter has non-deterministic functions.
    if (dag.filter_node && !VirtualColumnUtils::isDeterministicInScopeOfQuery(dag.filter_node))
    {
        can_use_minmax_projection = false;
        can_use_primary_key_count = false;
    }

    if (can_use_minmax_projection)
    {
        const auto * projection = &*(metadata->minmax_count_projection);
        auto info = getAggregatingProjectionInfo(*projection, *metadata, context, key_virtual_columns);
        if (auto proj_dag = analyzeAggregateProjection(info, dag, query_index, keys, aggregates, max_set_size_for_match))
        {
            AggregateProjectionCandidate candidate{.info = std::move(info), .dag = std::move(*proj_dag)};
            candidate.has_filter = (dag.filter_node != nullptr);

            auto block = reading.getMergeTreeData().getMinMaxCountProjectionBlock(
                metadata,
                candidate.dag.getRequiredColumnsNames(),
                (dag.filter_node ? &*dag.dag : nullptr),
                reading.getParts(),
                max_added_blocks.get(),
                context);

            // minmax_count_projection cannot be used when there is no data to process, because
            // it will produce incorrect result during constant aggregation.
            // See https://github.com/ClickHouse/ClickHouse/issues/36728
            if (!block.empty())
            {
                MinMaxProjectionCandidate minmax;
                minmax.candidate = std::move(candidate);
                minmax.block = std::move(block);
                minmax.candidate.projection = projection;
                candidates.minmax_projection.emplace(std::move(minmax));
            }
            else
                candidates.reject_reasons.try_emplace(projection->name, "the implicit projection has no parts to read");
        }
        else
        {
            candidates.reject_reasons.try_emplace(projection->name, "the implicit projection cannot compute the aggregation keys and functions of the query");

            /// Trivial count optimization only applies after @can_use_minmax_projection.
            if (keys.empty() && aggregates.size() == 1 && typeid_cast<const AggregateFunctionCount *>(aggregates[0].function.get()))
                candidates.only_count_column = aggregates[0].column_name;
        }
    }

    if (!candidates.minmax_projection)
    {
        const auto all_agg_projections = agg_projections;
        filterProjectionCandidates(agg_projections, context->getSettingsRef()[Setting::preferred_optimize_projection_name].value);
        rejectProjections(candidates.reject_reasons, all_agg_projections, agg_projections, "the setting preferred_optimize_projection_name names another projection");

        candidates.real.reserve(agg_projections.size());
        for (const auto * projection : agg_projections)
        {
            /// Skip projections whose WHERE condition is not implied by the query's filter.
            if (projection->where_clause_ast)
            {
                if (!doesQueryFilterImplyProjectionWhere(dag.filter_node, projection->where_clause_ast, projection->query_ast, context))
                {
                    candidates.reject_reasons.try_emplace(projection->name, "the query WHERE does not imply the projection WHERE");
                    continue;
                }
            }

            /// When the projection has a WHERE, strip the implied conjuncts from the query
            /// filter so that analyzeAggregateProjection does not require the filter column
            /// to be computable from projection keys (it is already satisfied by the projection).
            const auto * original_filter = dag.filter_node;
            if (projection->where_clause_ast && dag.filter_node && dag.dag)
                dag.filter_node = buildResidualFilterNode(original_filter, projection->where_clause_ast, *dag.dag, context);

            auto info = getAggregatingProjectionInfo(*projection, *metadata, context, key_virtual_columns);
            if (auto proj_dag = analyzeAggregateProjection(info, dag, query_index, keys, aggregates, max_set_size_for_match))
            {
                AggregateProjectionCandidate candidate{.info = std::move(info), .dag = std::move(*proj_dag)};
                candidate.projection = projection;
                candidate.has_filter = (dag.filter_node != nullptr);
                candidates.real.emplace_back(std::move(candidate));
            }
            else
                candidates.reject_reasons.try_emplace(projection->name, "the projection cannot compute the aggregation keys and functions of the query");

            dag.filter_node = original_filter;
        }
    }

    if (can_use_primary_key_count && !candidates.minmax_projection)
        candidates.primary_key_count
            = getPrimaryKeyCountCandidate(dag, query_index, keys, aggregates, metadata, context, max_set_size_for_match);

    /// When no projection can serve the aggregation, try to answer it directly
    /// from per-part column statistics.
    if (can_use_statistics && !candidates.minmax_projection && candidates.real.empty()
        && candidates.only_count_column.empty() && !dag.filter_node)
    {
        candidates.statistics_aggregates
            = getStatisticsAggregates(aggregating, reading, metadata, query_index, context);
    }

    return candidates;
}

static AggregateProjectionCandidates getAggregateProjectionCandidates(
    QueryPlan::Node & node,
    DistinctStep & distinct,
    ReadFromMergeTree & reading,
    size_t max_set_size_for_match,
    VectorWithMemoryTracking<const ProjectionDescription *> agg_projections)
{
    const auto metadata = reading.getStorageMetadata();
    Block key_virtual_columns = reading.getMergeTreeData().getHeaderWithVirtualsForFilter(metadata);

    ContextPtr context = reading.getContext();

    AggregateProjectionCandidates candidates;

    if (agg_projections.empty())
        return candidates;

    QueryDAG dag;
    if (!dag.build(*node.children.front()))
    {
        rejectProjections(candidates.reject_reasons, agg_projections, {}, "the steps between the aggregation and the read cannot be rewritten onto a projection");
        return candidates;
    }

    auto query_index = buildDAGIndex(*dag.dag);
    candidates.has_filter = dag.filter_node;
    candidates.optimize_constant_columns_after_filter = dag.optimize_constant_columns_after_filter;

    /// The header is passed through, so a replacement must reproduce all of it, positions included.
    const Names keys = distinct.getOutputHeader()->getNames();

    /// Prefer the user specified projection if any.
    const auto all_agg_projections = agg_projections;
    filterProjectionCandidates(agg_projections, context->getSettingsRef()[Setting::preferred_optimize_projection_name].value);
    rejectProjections(candidates.reject_reasons, all_agg_projections, agg_projections, "the setting preferred_optimize_projection_name names another projection");

    AggregateDescriptions aggregates; // Empty for DISTINCT
    candidates.real.reserve(agg_projections.size());

    /// Only select a projection that can compute every column of the output header.
    for (const auto * projection : agg_projections)
    {
        /// Skip projections whose WHERE condition is not implied by the query's filter.
        if (projection->where_clause_ast)
        {
            if (!doesQueryFilterImplyProjectionWhere(dag.filter_node, projection->where_clause_ast, projection->query_ast, context))
            {
                candidates.reject_reasons.try_emplace(projection->name, "the query WHERE does not imply the projection WHERE");
                continue;
            }
        }

        /// Strip implied conjuncts from the query filter (see aggregation path above).
        const auto * original_filter = dag.filter_node;
        if (projection->where_clause_ast && dag.filter_node && dag.dag)
            dag.filter_node = buildResidualFilterNode(original_filter, projection->where_clause_ast, *dag.dag, context);

        auto info = getAggregatingProjectionInfo(*projection, *metadata, context, key_virtual_columns);
        if (auto proj_dag = analyzeAggregateProjection(info, dag, query_index, keys, aggregates, max_set_size_for_match))
        {
            AggregateProjectionCandidate candidate{.info = std::move(info), .dag = std::move(*proj_dag)};
            candidate.projection = projection;
            candidate.has_filter = (dag.filter_node != nullptr);
            candidates.real.emplace_back(std::move(candidate));
        }
        else
            candidates.reject_reasons.try_emplace(projection->name, "the projection cannot compute the DISTINCT columns of the query");

        dag.filter_node = original_filter;
    }

    return candidates;
}

/// Pseudo projection name used to indicate exact count optimization
static constexpr const char * EXACT_COUNT_PROJECTION_NAME = "_exact_count_projection";

/// Pseudo projection name used to indicate aggregation from column statistics
static constexpr const char * STATISTICS_PROJECTION_NAME = "_statistics_projection";

/// Pseudo projection name used to indicate counting from the primary index
static constexpr const char * PRIMARY_KEY_COUNT_PROJECTION_NAME = "_primary_key_count_projection";

/// Compute the states of the aggregate functions over the parts whose column statistics
/// can answer them exactly, and remove such parts from `remaining_select_result`. Returns a block
/// with one row of aggregate function states, or an empty block if no part could be covered.
static Block makeBlockFromStatistics(
    const VectorWithMemoryTracking<StatisticsAggregate> & stats_aggregates,
    ReadFromMergeTree::AnalysisResult & remaining_select_result,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context,
    const LoggerPtr & logger)
{
    VectorWithMemoryTracking<Field> folded_values(stats_aggregates.size());
    /// The rows the aggregate is computed over: all the rows of the covered parts, less the NULLs of a `Nullable` column.
    VectorWithMemoryTracking<UInt64> folded_non_null_rows(stats_aggregates.size());
    size_t covered_parts = 0;
    size_t covered_rows = 0;
    size_t covered_marks = 0;
    size_t covered_ranges = 0;

    /// The columns whose estimates are needed, so that only their statistics are read.
    NameSet required_columns;
    for (const auto & stats_aggregate : stats_aggregates)
        if (stats_aggregate.kind != StatisticsAggregate::Kind::Count || stats_aggregate.is_nullable)
            required_columns.insert(stats_aggregate.column_name);

    auto & parts_with_ranges = remaining_select_result.parts_with_ranges;

    /// The estimates of the parts whose statistics may answer the query, loaded in parallel and released once
    /// consumed; `std::nullopt` for a part that is read instead.
    VectorWithMemoryTracking<std::optional<Estimates>> parts_estimates(parts_with_ranges.size());
    auto part_may_use_statistics = [&](size_t part_index)
    {
        const auto & part_with_ranges = parts_with_ranges[part_index];
        const auto & part = part_with_ranges.data_part;

        /// A lightweight delete mask hides rows that the statistics still account for.
        if (part->hasLightweightDelete())
            return false;

        /// Pending alter mutations (MODIFY COLUMN) and metadata mutations (RENAME/DROP COLUMN) are
        /// applied at read time by AlterConversions, so the column data (and statistics) physically
        /// stored in the part may not describe the column the query reads: `DROP COLUMN b, ADD COLUMN b`
        /// must read as the new default, and a name freed by a drop can be taken over by a rename
        /// (see test 04872).
        if (MergeTreeDataSelectExecutor::partHasPendingAlterOrMetadataMutations(part, mutations_snapshot))
            return false;

        /// Part-level statistics can only answer a full-part read.
        if (part->index_granularity->getRowsCountInRanges(part_with_ranges.ranges) != part->rows_count)
            return false;

        /// An empty part has no extremes, but `getExtremes` reports zeros for it. Read it instead;
        /// it contributes nothing to the result anyway.
        return part->rows_count != 0;
    };

    /// Returns false only if `only_from_memory` and the estimates of the part need reads from disk.
    auto load_part_estimates = [&](size_t part_index, bool only_from_memory)
    {
        if (!part_may_use_statistics(part_index))
            return true;

        const auto & part = parts_with_ranges[part_index].data_part;
        try
        {
            /// An empty set would mean all columns, but `count` needs no statistics.
            if (required_columns.empty())
                parts_estimates[part_index] = Estimates{};
            else if (!only_from_memory)
                parts_estimates[part_index] = part->getEstimates(required_columns);
            else if (auto estimates = part->tryGetEstimatesFromMemory(required_columns))
                parts_estimates[part_index] = std::move(*estimates);
            else
                return false;
        }
        catch (const Exception &)
        {
            tryLogCurrentException(logger, fmt::format(
                "Failed to load statistics for part {}, reading it instead", part->name), LogsLevel::debug);
        }
        return true;
    };

    auto part_covered_by_statistics = [&](const RangesInDataPart & part_with_ranges, const Estimates & estimates)
    {
        const auto & part = part_with_ranges.data_part;

        VectorWithMemoryTracking<const Field *> part_values(stats_aggregates.size(), nullptr);
        VectorWithMemoryTracking<UInt64> part_non_null_rows(stats_aggregates.size(), part->rows_count);
        for (size_t i = 0; i < stats_aggregates.size(); ++i)
        {
            const auto & stats_aggregate = stats_aggregates[i];
            if (stats_aggregate.column_name.empty())
                continue;

            /// The statistics describe the values as they are stored in the part. When the part stores
            /// the column with a different type, a read converts the values to the current type, even
            /// without a pending mutation in the snapshot (e.g. with `apply_mutations_on_fly = 0` or
            /// after `KILL MUTATION`). A conversion that keeps the representation (e.g. an extended
            /// `Enum`) leaves the values, and so the statistics, valid. A part without the column
            /// (added after the part was written) is read, so that its `DEFAULT` is evaluated.
            /// A column that the part does not hold is not taken for a subcolumn of another column named like it.
            auto part_column = part->tryGetColumnForTable(stats_aggregate.column_name, metadata->getColumns());
            const auto * metadata_column = metadata->getColumns().tryGet(stats_aggregate.column_name);
            if (!part_column || !metadata_column
                || !isRepresentationPreservingConversion(part_column->type.get(), metadata_column->type.get()))
                return false;

            if (stats_aggregate.kind == StatisticsAggregate::Kind::Count && !stats_aggregate.is_nullable)
                continue;

            auto it = estimates.find(stats_aggregate.column_name);
            if (it == estimates.end())
                return false;

            const auto & estimate = it->second;

            /// Statistics that describe a different number of rows than the part cannot be trusted.
            if (estimate.rows_count != part->rows_count)
                return false;

            if (stats_aggregate.is_nullable)
            {
                /// Statistics written before the NULL count was recorded have none.
                if (!estimate.estimated_null_count || *estimate.estimated_null_count > part->rows_count)
                    return false;

                part_non_null_rows[i] = part->rows_count - *estimate.estimated_null_count;
            }

            /// `count` needs no value, and a part of NULLs only has none: it records no min/max.
            if (stats_aggregate.kind == StatisticsAggregate::Kind::Count || part_non_null_rows[i] == 0)
                continue;

            const auto & value = stats_aggregate.isSum() ? estimate.estimated_sum
                : stats_aggregate.kind == StatisticsAggregate::Kind::Min ? estimate.estimated_min
                : estimate.estimated_max;

            /// Reject legacy statistics whose min/max were stored lossy (as Float64 for any column type).
            if (!value || (!stats_aggregate.isSum() && value->getType() != stats_aggregate.expected_field_type))
                return false;

            part_values[i] = &*value;
        }

        for (size_t i = 0; i < stats_aggregates.size(); ++i)
        {
            if (!part_values[i])
                continue;

            auto & folded = folded_values[i];
            bool is_min = stats_aggregates[i].kind == StatisticsAggregate::Kind::Min;
            const Field & value = *part_values[i];

            /// `min`/`max` skip `NaN` and return it only when every value is `NaN`, and a part
            /// whose values are all `NaN` reports `NaN` as both of its extremes, so fold the
            /// per-part extrema with the same rule as `SingleValueDataFixed::setIfGreater`
            /// and `SingleValueDataFixed::setIfSmaller` instead of the raw `Field` ordering.
            if (folded.isNull() || isNaNField(folded))
                folded = value;
            else if (stats_aggregates[i].isSum())
                applyVisitor(FieldVisitorSum(value), folded);
            else if (!isNaNField(value) && (is_min ? value < folded : folded < value))
                folded = value;
        }

        for (size_t i = 0; i < stats_aggregates.size(); ++i)
            folded_non_null_rows[i] += part_non_null_rows[i];

        ++covered_parts;
        covered_rows += part->rows_count;
        covered_marks += part_with_ranges.ranges.getNumberOfMarks();
        covered_ranges += part_with_ranges.ranges.size();
        return true;
    };

    RangesInDataParts parts_to_read;
    auto consume_part_estimates = [&](size_t part_index)
    {
        auto & part_with_ranges = parts_with_ranges[part_index];
        const auto estimates = std::move(parts_estimates[part_index]);
        if (!estimates || !part_covered_by_statistics(part_with_ranges, *estimates))
            parts_to_read.push_back(std::move(part_with_ranges));
    };

    /// `count` alone reads nothing, so there is nothing to parallelize then.
    MergeTreeData::loadStatisticsOfPartsInParallel(
        parts_with_ranges.size(),
        required_columns.empty() ? 1 : static_cast<size_t>(context->getSettingsRef()[Setting::max_threads]),
        [&](size_t part_index) { return load_part_estimates(part_index, /* only_from_memory = */ true); },
        [&](size_t part_index) { load_part_estimates(part_index, /* only_from_memory = */ false); },
        consume_part_estimates);
    parts_with_ranges = std::move(parts_to_read);

    if (covered_parts == 0)
        return {};

    remaining_select_result.selected_parts = parts_with_ranges.size();
    remaining_select_result.selected_marks -= covered_marks;
    remaining_select_result.selected_rows -= covered_rows;
    remaining_select_result.selected_ranges -= covered_ranges;
    /// The original result may have exceeded_row_limits set because the full table scan was over
    /// the limit. The reduced result will be re-checked during execution.
    remaining_select_result.exceeded_row_limits = false;

    auto & stat = remaining_select_result.projection_stats.emplace_back();
    stat.name = STATISTICS_PROJECTION_NAME;
    stat.selected_parts = covered_parts;
    stat.selected_marks = covered_marks;
    stat.selected_ranges = covered_ranges;
    stat.selected_rows = covered_rows;
    stat.filtered_parts = covered_parts;
    auto message = PreformattedMessage::create(
        "Aggregation from column statistics is applied: {} parts with {} rows are answered from statistics. Remaining parts to read: {}",
        covered_parts, covered_rows, parts_with_ranges.size());
    stat.description = message.text;
    LOG_DEBUG(logger, message);

    Block block;
    for (size_t i = 0; i < stats_aggregates.size(); ++i)
    {
        const auto & stats_aggregate = stats_aggregates[i];
        const auto & function = stats_aggregate.aggregate->function;

        auto column = ColumnAggregateFunction::create(function);
        Arena & arena = column->createOrGetArena();
        column->insertDefault();
        auto * place = column->getData().back();

        /// Over a `Nullable` column with no non-NULL rows, the state stays as created, and the result is NULL.
        if (stats_aggregate.kind == StatisticsAggregate::Kind::Count || stats_aggregate.isSum())
        {
            /// Unlike for min/max, `add` cannot build the state from the value: the sum may not fit in the argument
            /// type (the sum of an `Int16` column is an `Int64`), and the state of `avg` and `sumCount` also holds the
            /// number of rows. `count` takes only the rows, and as the sum when its state is that of `sum`.
            if (folded_non_null_rows[i] != 0)
                function->setSumAndCount(
                    place,
                    stats_aggregate.counts_null_map ? Field(folded_non_null_rows[i]) : folded_values[i],
                    folded_non_null_rows[i]);
        }
        else if (folded_values[i].isNull())
        {
            chassert(stats_aggregate.is_nullable && folded_non_null_rows[i] == 0);
        }
        else
        {
            auto value_column
                = function->getArgumentTypes().front()->createColumnConst(1, folded_values[i])->convertToFullColumnIfConst();
            const auto * value_column_ptr = value_column.get();
            function->add(place, &value_column_ptr, 0, &arena);
        }

        block.insert(ColumnWithTypeAndName(
            std::move(column),
            make_intrusive<DataTypeAggregateFunction>(function, function->getArgumentTypes(), stats_aggregate.aggregate->parameters),
            stats_aggregate.aggregate->column_name));
    }

    return block;
}

/// The number of leading positions in [from, to) on which `pred` holds, when it holds on a prefix of them.
template <typename Predicate>
static size_t countPrefix(size_t from, size_t to, Predicate && pred)
{
    const size_t size = to - from;
    /// `pred` holds on the first `holds` positions, and fails on position `fails - 1` unless it is past them.
    size_t holds = 0;
    size_t step = 1;
    while (holds + step <= size && pred(from + holds + step - 1))
    {
        holds += step;
        step *= 2;
    }
    for (size_t fails = std::min(holds + step, size + 1); fails - holds > 1;)
    {
        size_t middle = holds + (fails - holds) / 2;
        if (pred(from + middle - 1))
            holds = middle;
        else
            fails = middle;
    }
    return holds;
}

/// Count the runs of granules in which the primary key prefix does not change: index rows `g` and `g + 1` bound the rows of granule `g`.
/// Cuts them from `remaining_select_result` and returns one row of keys and `count` state per run, or an empty block if counting does not pay.
static Block makeBlockFromPrimaryKey(
    const PrimaryKeyCountCandidate & candidate,
    bool has_filter,
    ReadFromMergeTree::AnalysisResult & remaining_select_result,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context,
    const LoggerPtr & logger)
{
    const auto & settings = context->getSettingsRef();
    auto & parts_with_ranges = remaining_select_result.parts_with_ranges;

    struct PartCount
    {
        /// The prefix values of the counted runs, one entry per run and primary key column.
        /// The index is released when the part is analyzed, so indexes of different parts are not retained together.
        std::vector<std::vector<Field>> counted_prefix_values;
        MarkRanges counted;
        MarkRanges to_read;
        size_t rows_to_read = 0;
    };
    VectorWithMemoryTracking<PartCount> part_counts(parts_with_ranges.size());

    /// Leaving the regular aggregation pays only when most rows are counted, so stop once more than half are left to read.
    const size_t max_rows_to_read = remaining_select_result.selected_rows / 2;
    /// A shorter run is read, because splitting the read around it costs more than reading it.
    const size_t min_rows_to_count = settings[Setting::min_rows_to_count_from_primary_key];
    std::atomic<size_t> rows_to_read = 0;

    auto count_part = [&](size_t part_index)
    {
        const auto & part_with_ranges = parts_with_ranges[part_index];
        const auto & part = part_with_ranges.data_part;
        auto & part_count = part_counts[part_index];

        auto add_to_read = [&](const MarkRange & range)
        {
            part_count.rows_to_read += part->index_granularity->getRowsCountInRange(range);
            auto & to_read = part_count.to_read;
            if (!to_read.empty() && to_read.back().end == range.begin)
                to_read.back().end = range.end;
            else
                to_read.push_back(range);
        };

        /// A lightweight delete hides rows, and a pending alter changes the values, that the index does not know about.
        /// A part with fewer rows than a counted run is read without loading its index.
        IMergeTreeDataPart::IndexPtr index_ptr;
        if (part_with_ranges.getRowsCount() >= min_rows_to_count && !part->hasLightweightDelete()
            && !MergeTreeDataSelectExecutor::partHasPendingAlterOrMetadataMutations(part, mutations_snapshot))
            index_ptr = part->getIndex();

        /// The index can keep fewer columns in memory, see `primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`.
        if (!index_ptr || index_ptr->size() < candidate.prefix_size)
        {
            for (const auto & range : part_with_ranges.ranges)
                add_to_read(range);
        }
        else
        {
            const auto & index = *index_ptr;
            const auto & granularity = *part->index_granularity;
            /// It includes the final mark, which holds the last row of the part, when the part has one.
            const size_t index_rows = index.front()->size();
            auto same_prefix = [&](size_t lhs, size_t rhs)
            {
                for (size_t i = 0; i < candidate.prefix_size; ++i)
                    if (index[i]->compareAt(lhs, rhs, *index[i], 1) != 0)
                        return false;
                return true;
            };

            const auto & exact_ranges = part_with_ranges.exact_ranges;
            size_t exact_range = 0;
            for (const auto & range : part_with_ranges.ranges)
            {
                size_t mark = range.begin;
                while (mark < range.end)
                {
                    /// With a filter, only the granules in which the primary key analysis proves it true for every row.
                    size_t end = range.end;
                    bool can_count = true;
                    if (has_filter)
                    {
                        while (exact_range < exact_ranges.size() && exact_ranges[exact_range].end <= mark)
                            ++exact_range;
                        can_count = exact_range < exact_ranges.size() && exact_ranges[exact_range].begin <= mark;
                        if (exact_range < exact_ranges.size())
                            end = std::min(end, can_count ? exact_ranges[exact_range].end : exact_ranges[exact_range].begin);
                    }

                    size_t next = end;
                    if (can_count)
                    {
                        /// Granule `g` is counted if index rows `g` and `g + 1` are equal, so a run from `mark` ends at a row up to `max_last`.
                        /// A long enough run reaches row `target`, the first one at least `min_rows_to_count` rows after row `mark`.
                        const size_t max_last = std::min(end, index_rows - 1);
                        const size_t mark_row = granularity.getMarkStartingRow(mark);
                        const size_t target = mark + 1 + countPrefix(mark + 1, max_last + 1,
                            [&](size_t row) { return granularity.getMarkStartingRow(row) - mark_row < min_rows_to_count; });

                        if (target <= max_last && same_prefix(mark, target))
                        {
                            /// The index is sorted, so the run ends at the last row equal to row `mark`.
                            const size_t last = target + countPrefix(target + 1, max_last + 1, [&](size_t row) { return same_prefix(mark, row); });
                            auto & counted = part_count.counted;
                            if (!counted.empty() && counted.back().end == mark)
                                counted.back().end = last;
                            else
                                counted.emplace_back(mark, last);
                            mark = last;
                            continue;
                        }

                        /// No long enough run starts before the first row equal to row `target`.
                        if (target <= max_last)
                            next = mark + 1 + countPrefix(mark + 1, target + 1, [&](size_t row) { return !same_prefix(row, target); });
                    }

                    add_to_read({mark, next});
                    if (rows_to_read.load(std::memory_order_relaxed) + part_count.rows_to_read > max_rows_to_read)
                        return false;
                    mark = next;
                }
            }
        }

        /// Keep only the prefix values of the counted runs: the index itself is released with this function.
        if (!part_count.counted.empty() && index_ptr)
        {
            part_count.counted_prefix_values.reserve(part_count.counted.size());
            for (const auto & run : part_count.counted)
            {
                std::vector<Field> values;
                values.reserve(candidate.prefix_size);
                for (size_t pos = 0; pos < candidate.prefix_size; ++pos)
                {
                    Field value;
                    (*(*index_ptr)[pos]).get(run.begin, value);
                    values.push_back(std::move(value));
                }
                part_count.counted_prefix_values.push_back(std::move(values));
            }
        }

        return rows_to_read.fetch_add(part_count.rows_to_read, std::memory_order_relaxed) + part_count.rows_to_read <= max_rows_to_read;
    };

    std::atomic<bool> declined = false;
    MergeTreeDataSelectExecutor::analyzePartsInParallel(parts_with_ranges, settings, [&](size_t part_index)
    {
        if (count_part(part_index))
            return true;
        declined.store(true, std::memory_order_relaxed);
        return false;
    });
    if (declined)
        return {};

    size_t counted_rows = 0;
    for (size_t part_index = 0; part_index < parts_with_ranges.size(); ++part_index)
        counted_rows += parts_with_ranges[part_index].data_part->index_granularity->getRowsCountInRanges(part_counts[part_index].counted);
    if (counted_rows == 0 || counted_rows < rows_to_read)
        return {};

    const auto & inputs = candidate.dag.getInputs();
    const auto & key_column_names = metadata->getPrimaryKey().column_names;

    MutableColumns columns;
    /// The position in the primary key of the column of each input, or none for the input of `count` states.
    VectorWithMemoryTracking<std::optional<size_t>> key_positions;
    for (const auto * input : inputs)
    {
        columns.push_back(input->result_type->createColumn());
        if (input->result_name == PRIMARY_KEY_COUNT_COLUMN_NAME)
            key_positions.emplace_back();
        else
            key_positions.emplace_back(std::ranges::find(key_column_names, input->result_name) - key_column_names.begin());
    }

    size_t counted_parts = 0;
    size_t counted_ranges = 0;
    size_t counted_marks = 0;

    for (size_t part_index = 0; part_index < parts_with_ranges.size(); ++part_index)
    {
        auto & part_with_ranges = parts_with_ranges[part_index];
        auto & part_count = part_counts[part_index];

        /// Adjacent counted granules share the prefix values, so each run is one row.
        for (size_t run_idx = 0; run_idx < part_count.counted.size(); ++run_idx)
        {
            const auto & run = part_count.counted[run_idx];
            size_t rows = part_with_ranges.data_part->index_granularity->getRowsCountInRange(run);
            for (size_t i = 0; i < inputs.size(); ++i)
            {
                if (key_positions[i])
                {
                    columns[i]->insert(part_count.counted_prefix_values[run_idx][*key_positions[i]]);
                }
                else
                {
                    auto & count_column = assert_cast<ColumnAggregateFunction &>(*columns[i]);
                    count_column.insertDefault();
                    AggregateFunctionCount::set(count_column.getData().back(), rows);
                }
            }
            counted_marks += run.getNumberOfMarks();
        }

        if (!part_count.counted.empty())
            ++counted_parts;
        counted_ranges += part_count.counted.size();
        remaining_select_result.selected_ranges += part_count.to_read.size();
        remaining_select_result.selected_ranges -= part_with_ranges.ranges.size();
        part_with_ranges.ranges = std::move(part_count.to_read);
        part_with_ranges.exact_ranges = std::move(part_count.counted);
    }

    remaining_select_result.selected_marks -= counted_marks;
    remaining_select_result.selected_rows -= counted_rows;

    size_t filtered_parts = std::erase_if(parts_with_ranges, [](const auto & part_with_ranges) { return part_with_ranges.ranges.empty(); });
    remaining_select_result.selected_parts = parts_with_ranges.size();
    /// The original result may have exceeded_row_limits set because the full table scan was over
    /// the limit. The reduced result will be re-checked during execution.
    remaining_select_result.exceeded_row_limits = false;
    remaining_select_result.exact_ranges_excluded = true;

    auto & stat = remaining_select_result.projection_stats.emplace_back();
    stat.name = PRIMARY_KEY_COUNT_PROJECTION_NAME;
    stat.selected_parts = counted_parts;
    stat.selected_marks = counted_marks;
    stat.selected_ranges = counted_ranges;
    stat.selected_rows = counted_rows;
    stat.filtered_parts = filtered_parts;
    auto message = PreformattedMessage::create(
        "Count by primary key is applied: {} granules with {} rows are counted from the primary index. Filtered parts: {}",
        counted_marks, counted_rows, filtered_parts);
    stat.description = message.text;
    LOG_DEBUG(logger, message);

    Block block;
    for (size_t i = 0; i < inputs.size(); ++i)
        block.insert(ColumnWithTypeAndName(std::move(columns[i]), inputs[i]->result_type, inputs[i]->result_name));
    return block;
}

static QueryPlan::Node * findReadingStep(QueryPlan::Node & node)
{
    IQueryPlanStep * step = node.step.get();
    if (auto * /*reading*/ _ = typeid_cast<ReadFromMergeTree *>(step))
        return &node;

    if (node.children.size() != 1)
        return nullptr;

    if (typeid_cast<ExpressionStep *>(step) || typeid_cast<FilterStep *>(step))
        return findReadingStep(*node.children.front());

    return nullptr;
}

/// Whether `LIMIT` is over the aggregation at the top of the stack, through expressions and a sort,
/// so that `tryOptimizeGroupByTopK` may make its read a top-K read later. If so, `sorting` is the sort, if any.
static bool isUnderLimit(const Stack & stack, const SortingStep *& sorting)
{
    for (size_t i = stack.size() - 1; i > 0; --i)
    {
        const auto * step = stack[i - 1].node->step.get();
        if (typeid_cast<const LimitStep *>(step))
            return true;
        if (const auto * sorting_step = typeid_cast<const SortingStep *>(step))
            sorting = sorting_step;
        else if (!typeid_cast<const ExpressionStep *>(step))
            return false;
    }
    return false;
}

UseProjectionsResult optimizeUseAggregateProjections(
    const Stack & stack,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    auto & node = *stack.back().node;
    UseProjectionsResult result;
    if (node.children.size() != 1)
        return result;

    auto * aggregating = typeid_cast<AggregatingStep *>(node.step.get());
    auto * distinct = typeid_cast<DistinctStep *>(node.step.get());
    if (!aggregating && !distinct)
        return result;

    QueryPlan::Node * reading_node = findReadingStep(*node.children.front());
    if (!reading_node)
        return result;

    auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());
    if (!reading)
        return result;

    VectorWithMemoryTracking<const ProjectionDescription *> agg_projections;
    for (const auto & projection : reading->getStorageMetadata()->projections)
        if (projection.type == ProjectionDescription::Type::Aggregate)
            agg_projections.push_back(&projection);

    /// a hypothetical aggregate projection of `EXPLAIN WHATIF`, the optimization weighs it but never reads it
    auto hypothetical = reading->getHypotheticalProjection();
    if (hypothetical && hypothetical->projection.type != ProjectionDescription::Type::Aggregate)
        hypothetical = nullptr;
    const ProjectionDescription * hypothetical_projection = hypothetical ? &hypothetical->projection : nullptr;
    if (hypothetical)
    {
        agg_projections.push_back(hypothetical_projection);
        hypothetical->outcome = {};
        hypothetical->outcome.weighed = true;
    }

    auto reject_all = [&](const String & reason)
    {
        rejectProjections(result.projection_reject_reasons, agg_projections, {}, reason);
        if (hypothetical)
        {
            hypothetical->outcome.rejected_for_query = true;
            recordHypotheticalOutcome(*hypothetical, result, nullptr, false);
        }
        return std::move(result);
    };

    if (aggregating && !aggregating->canUseProjection())
        return reject_all("this kind of aggregation cannot be served by a projection");

    /// A merge-only step already consumes aggregate states; requesting projection merge mode for it again makes no sense.
    if (aggregating && aggregating->getParams().only_merge)
        return reject_all("the aggregation only merges states");

    if (auto can_use = canUseProjectionForReadingStep(reading); !can_use)
        return reject_all(can_use.error());

    /// The rows of an aggregate projection are not rows of the table, which a lazy read could read more columns of.
    if (reading->hasLazilyReadColumns())
        return reject_all("some columns of the read are read lazily by their part offsets");

    /// Test hook: make a parallel-replicas follower skip the aggregate-projection short-circuit so it
    /// plans a real read while the initiator still short-circuits. This deterministically manufactures the
    /// initiator/follower plan divergence that a homogeneous single-server test cluster cannot otherwise
    /// produce, reproducing the "unknown stream" coordinator abort. Gated on the follower predicate so it
    /// never affects the initiator's plan.
    fiu_do_on(FailPoints::parallel_replicas_skip_aggregate_projection_on_follower,
    {
        if (reading->isParallelReplicasLocalPlanForFollower())
            return reject_all("skipped on a parallel replicas follower by a failpoint");
    });

    PartitionIdToMaxBlockPtr max_added_blocks = getMaxAddedBlocks(reading);

    const SortingStep * sorting = nullptr;
    const bool is_under_limit = isUnderLimit(stack, sorting);
    /// Read in order, an aggregation under `LIMIT` with `ORDER BY` its keys stops after the first groups
    /// (see `optimizeLimitForAggregationInOrder`), which is faster than counting the other granules from the primary index.
    const bool stops_after_first_groups = aggregating && is_under_limit && sorting && optimization_settings.aggregation_in_order
        && optimization_settings.optimize_aggregation_in_order_limit
        && std::ranges::all_of(
            sorting->getSortDescription(),
            [&](const auto & column) { return std::ranges::contains(aggregating->getParams().keys, column.column_name); });

    const size_t max_set_size_for_match = optimization_settings.max_set_size_for_projection_match;
    auto candidates
        = (distinct ? getAggregateProjectionCandidates(node, *distinct, *reading, max_set_size_for_match, agg_projections)
                    : getAggregateProjectionCandidates(
                          node,
                          *aggregating,
                          *reading,
                          max_added_blocks,
                          optimization_settings.optimize_use_implicit_projections,
                          !stops_after_first_groups,
                          max_set_size_for_match,
                          agg_projections));

    result.projection_reject_reasons = std::move(candidates.reject_reasons);

    /// the matching rejects a projection for the query, whatever the parts
    if (hypothetical && result.projection_reject_reasons.contains(hypothetical_projection->name))
    {
        hypothetical->outcome.rejected_for_query = true;
        recordHypotheticalOutcome(*hypothetical, result, nullptr, false);
    }

    auto logger = getLogger("optimizeUseAggregateProjections");
    const auto & query_info = reading->getQueryInfo();
    const auto metadata = reading->getStorageMetadata();
    ContextPtr context = reading->getContext();
    AggregateProjectionCandidate * best_candidate = nullptr;

    /// Stores row count from exact ranges of parts.
    size_t exact_count = 0;
    /// Stores one row of aggregate function states computed from column statistics.
    Block statistics_block;
    /// Stores the keys and `count` states of the granules counted from the primary index.
    Block primary_key_count_block;
    ReadFromMergeTree::AnalysisResultPtr parent_reading_select_result;
    ReadFromMergeTree::AnalysisResultPtr inexact_ranges_select_result;
    if (candidates.minmax_projection)
    {
        best_candidate = &candidates.minmax_projection->candidate;
        if (hypothetical)
        {
            hypothetical->outcome.rejected_for_query = true;
            hypothetical->outcome.reason = "the implicit projection of min, max and count serves the query";
        }
    }
    else if (!candidates.statistics_aggregates.empty())
    {
        parent_reading_select_result = reading->getAnalyzedResult();
        if (!parent_reading_select_result)
            parent_reading_select_result = reading->selectRangesToRead(false);

        if (parent_reading_select_result->parts_with_ranges.empty())
            return reject_all("the read selects no parts");

        /// Copy parent analysis result to isolate modifications. This result will store the
        /// remaining parts (without statistics), to be used for normal reading.
        inexact_ranges_select_result = std::make_shared<ReadFromMergeTree::AnalysisResult>(*parent_reading_select_result);
        statistics_block = makeBlockFromStatistics(
            candidates.statistics_aggregates, *inexact_ranges_select_result,
            reading->getMutationsSnapshot(), metadata, context, logger);

        if (statistics_block.empty())
            return result;
    }
    else if (!candidates.real.empty() || !candidates.only_count_column.empty() || candidates.primary_key_count)
    {
        parent_reading_select_result = reading->getAnalyzedResult();
        auto analyzed_result_before = parent_reading_select_result;
        bool find_exact_ranges = !candidates.only_count_column.empty() || candidates.primary_key_count.has_value();
        if (!parent_reading_select_result || (!parent_reading_select_result->has_exact_ranges && find_exact_ranges))
            parent_reading_select_result = reading->selectRangesToRead(find_exact_ranges);
        if (hypothetical)
            hypothetical->outcome.parent_read = parent_reading_select_result->parts_with_ranges;

        const bool relax_projection_checks = context->getSettingsRef()[Setting::force_optimize_projection] || context->getSettingsRef()[Setting::prefer_optimize_projection];

        if (!relax_projection_checks)
        {
            /// Nothing to read. Ignore projections.
            if (parent_reading_select_result->parts_with_ranges.empty())
                return reject_all("the read selects no parts");
        }

        /// Try to identify ranges that can be exactly counted using primary key analysis.
        if (!candidates.only_count_column.empty())
        {
            /// Copy parent analysis result to isolate modifications during exact count optimization. This result will
            /// store the remaining inexact ranges (not covered by exact analysis), to be used for for normal reading
            /// and count calculation.
            inexact_ranges_select_result = std::make_shared<ReadFromMergeTree::AnalysisResult>(*parent_reading_select_result);
            inexact_ranges_select_result->exact_ranges_excluded = true;
            auto & parent_parts_with_ranges = inexact_ranges_select_result->parts_with_ranges;
            size_t exact_ranges_count = 0;
            size_t exact_ranges_parts = 0;
            size_t exact_ranges_marks = 0;

            for (auto & part_with_ranges : parent_parts_with_ranges)
            {
                MarkRanges new_ranges;
                auto & ranges = part_with_ranges.ranges;
                const auto & exact_ranges = part_with_ranges.exact_ranges;
                if (exact_ranges.empty())
                    continue;

                size_t i = 0;
                size_t len = exact_ranges.size();
                exact_ranges_count += len;
                exact_ranges_parts += 1;
                exact_ranges_marks += exact_ranges.getNumberOfMarks();
                for (auto & range : ranges)
                {
                    while (i < len && exact_ranges[i].begin < range.end)
                    {
                        chassert(exact_ranges[i].begin >= range.begin);
                        chassert(exact_ranges[i].end <= range.end);

                        /// Found some marks which are not exact
                        if (range.begin < exact_ranges[i].begin)
                            new_ranges.emplace_back(range.begin, exact_ranges[i].begin);

                        range.begin = exact_ranges[i].end;
                        inexact_ranges_select_result->selected_marks -= exact_ranges[i].end - exact_ranges[i].begin;
                        size_t range_rows = part_with_ranges.data_part->index_granularity->getRowsCountInRange(exact_ranges[i]);
                        inexact_ranges_select_result->selected_rows -= range_rows;
                        exact_count += range_rows;
                        ++i;
                    }

                    /// Current range still contains some marks which are not exact
                    if (range.begin < range.end)
                        new_ranges.emplace_back(range);
                }
                chassert(i == len);

                inexact_ranges_select_result->selected_ranges += new_ranges.size();
                inexact_ranges_select_result->selected_ranges -= part_with_ranges.ranges.size();
                part_with_ranges.ranges = std::move(new_ranges);
            }

            auto & stat = inexact_ranges_select_result->projection_stats.emplace_back();
            stat.name = EXACT_COUNT_PROJECTION_NAME;
            for (const auto & index_stat : inexact_ranges_select_result->index_stats)
            {
                if (index_stat.type == ReadFromMergeTree::IndexType::PrimaryKey)
                {
                    stat.condition = index_stat.condition;
                    stat.search_algorithm = index_stat.search_algorithm;
                }
            }

            stat.selected_parts = exact_ranges_parts;
            stat.selected_marks = exact_ranges_marks;
            stat.selected_ranges = exact_ranges_count;
            stat.selected_rows = exact_count;
            stat.filtered_parts
                = std::erase_if(parent_parts_with_ranges, [&](const auto & part_with_ranges) { return part_with_ranges.ranges.empty(); });

            auto message = PreformattedMessage::create(
                "Exact count optimization is applied: {} ranges with exact row count {}. Filtered parts: {}",
                stat.selected_ranges,
                stat.selected_rows,
                stat.filtered_parts);
            stat.description = message.text;

            LOG_DEBUG(logger, message);

            inexact_ranges_select_result->selected_parts = parent_parts_with_ranges.size();
            /// The original result may have exceeded_row_limits set because the full table scan
            /// was over the limit.  After subtracting exact ranges the remaining rows are fewer,
            /// so clear the flag — the reduced result will be re-checked during execution.
            inexact_ranges_select_result->exceeded_row_limits = false;
            if (parent_parts_with_ranges.empty())
            {
                chassert(inexact_ranges_select_result->selected_marks == 0);
                chassert(inexact_ranges_select_result->selected_rows == 0);
                chassert(inexact_ranges_select_result->selected_ranges == 0);
            }
        }

        auto empty_mutations_snapshot = reading->getMutationsSnapshot()->cloneEmpty();

        /// If there are remaining parts to read, attempt to select the best candidate.
        if (!parent_reading_select_result->parts_with_ranges.empty() || relax_projection_checks)
        {
            for (auto & candidate : candidates.real)
            {
                auto required_column_names = candidate.dag.getRequiredColumnsNames();

                auto projection_query_info = query_info;
                projection_query_info.prewhere_info = nullptr;
                projection_query_info.row_level_filter = nullptr;
                /// `candidate.dag` is the projection-rewrite DAG. Its first output is a real `WHERE` /
                /// `PREWHERE` filter predicate only when this candidate has a (residual) filter
                /// (`candidate.has_filter`); otherwise — either the query has no filter, or the projection's
                /// own `WHERE` fully covers it — the first output is a projection key column. Part selection
                /// in `MergeTreeDataSelectExecutor::estimateNumMarksToRead` treats
                /// `filter_actions_dag->getOutputs().front()` as a filter predicate for primary-key and
                /// skip-index analysis, so installing the rewrite DAG as the pruning filter when there is no
                /// real filter would make it prune on a bare key column (e.g. since #89222 a numeric key
                /// column is read as `key != 0`), which is wrong. See #89222.
                projection_query_info.filter_actions_dag = candidate.has_filter
                    ? std::make_unique<ActionsDAG>(candidate.dag.clone())
                    : nullptr;

                MergeTreeDataSelectExecutor reader(reading->getMergeTreeData(), candidate.projection);
                bool analyzed = analyzeProjectionCandidate(
                    candidate,
                    reader,
                    reading->getMutationsSnapshot(),
                    empty_mutations_snapshot,
                    required_column_names,
                    metadata,
                    *parent_reading_select_result,
                    projection_query_info,
                    reading->getTopKFilterInfo(),
                    reading->isQueryConditionCacheAllowed(),
                    reading->isTopKPrewhereQueryConditionCacheAllowed(),
                    context,
                    candidate.projection == hypothetical_projection ? hypothetical.get() : nullptr);

                if (!analyzed)
                {
                    result.projection_reject_reasons.try_emplace(candidate.projection->name, "no selected part has the projection materialized, or its analysis exceeded the read limits");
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

                size_t parent_reading_marks = parent_reading_select_result->selected_marks;
                if (candidate.projection == hypothetical_projection)
                {
                    hypothetical->outcome.forced
                        = relax_projection_checks && !projectionBeatsParent(candidate.sum_marks, parent_reading_marks, true);
                    hypothetical->outcome.parent_marks = parent_reading_marks;
                }
                if (!relax_projection_checks && !projectionBeatsParent(candidate.sum_marks, parent_reading_marks, true))
                {
                    auto message = PreformattedMessage::create(
                        "Projection {} is usable but requires reading {} marks, which is not better than the original table with {} marks",
                        candidate.projection->name,
                        candidate.sum_marks,
                        parent_reading_marks);
                    stat.description = message.text;

                    result.projection_reject_reasons.try_emplace(candidate.projection->name, stat.description);
                    LOG_DEBUG(logger, message);
                    continue;
                }

                if (best_candidate == nullptr || best_candidate->sum_marks > candidate.sum_marks)
                    best_candidate = &candidate;
            }
        }

        if (!best_candidate && candidates.primary_key_count)
        {
            /// Like for the exact count, the copy keeps the ranges that are not counted, to be read.
            inexact_ranges_select_result = std::make_shared<ReadFromMergeTree::AnalysisResult>(*parent_reading_select_result);
            primary_key_count_block = makeBlockFromPrimaryKey(
                *candidates.primary_key_count, candidates.has_filter, *inexact_ranges_select_result,
                reading->getMutationsSnapshot(), metadata, context, logger);
        }

        /// No suitable projection found, and neither exact count nor count by primary key is used.
        if (!best_candidate && exact_count == 0 && primary_key_count_block.empty())
        {
            /// A top-K read analyzes its ranges with the top-K filter, so it must not get the analysis made here.
            /// On a shard the top-K is already set on the aggregation, with no `LIMIT` above it.
            if (candidates.primary_key_count && optimization_settings.enable_group_by_top_k_optimization
                && (is_under_limit || (aggregating && aggregating->getParams().top_k)))
                reading->setAnalyzedResult(std::move(analyzed_result_before));
            if (hypothetical)
                recordHypotheticalOutcome(*hypothetical, result, findCandidate(candidates.real, hypothetical_projection), false);
            return result;
        }
    }
    else
    {
        return result;
    }

    /// Identify projections selected as the best candidates and update their stat descriptions with appropriate logging
    if (best_candidate)
    {
        for (const auto & candidate : candidates.real)
        {
            chassert(parent_reading_select_result);

            if (&candidate == best_candidate)
            {
                chassert(candidate.stat);
                chassert(candidate.stat->description.empty());
                auto message = PreformattedMessage::create(
                    "Projection {} is selected as the best with {} marks to read, while the original table requires scanning {} marks",
                    candidate.projection->name,
                    candidate.sum_marks,
                    parent_reading_select_result->selected_marks);
                candidate.stat->description = message.text;
                LOG_DEBUG(logger, message);
            }
            else if (candidate.stat && candidate.stat->description.empty())
            {
                auto message = PreformattedMessage::create(
                    "Projection {} is usable but requires reading {} marks, which is less efficient than projection {} with {} marks",
                    candidate.projection->name,
                    candidate.sum_marks,
                    best_candidate->projection->name,
                    best_candidate->sum_marks);
                candidate.stat->description = message.text;
                result.projection_reject_reasons.try_emplace(candidate.projection->name, candidate.stat->description);
                LOG_DEBUG(logger, message);
            }
        }
    }

    if (hypothetical)
    {
        const auto * own = findCandidate(candidates.real, hypothetical_projection);
        recordHypotheticalOutcome(*hypothetical, result, own, own == best_candidate);
        /// never read a hypothetical projection
        if (best_candidate && best_candidate->projection == hypothetical_projection)
            return result;
    }

    QueryPlanStepPtr projection_reading;
    bool has_parent_parts = false;
    /// True when the minmax/exact-count short-circuit fully replaces `reading` with a prepared source
    /// (no projection read of its own to carry the parallel-replicas announcement). See the announcement
    /// call after the branch below.
    bool short_circuited_with_prepared_source = false;
    String selected_projection_name;
    if (best_candidate)
        selected_projection_name = best_candidate->projection->name;

    const bool use_primary_key_count = !primary_key_count_block.empty();
    const bool is_local_plan_for_initiator = reading->isParallelReplicasLocalPlanForInitiator();
    bool is_parallel_reading_on_remote_replicas = reading->isParallelReadingEnabled() && !is_local_plan_for_initiator;
    /// Add reading from projection step.
    if (candidates.minmax_projection)
    {
        /// The min-max projection optimization modifies ReadFromMergeTree to ReadFromPreparedSource.
        /// -------------------------------------------------------------------------------------------------
        ///  ReadFromMergeTree  ---is replaced by--->       ReadFromPreparedSource (_minmax_count_projection)
        /// -------------------------------------------------------------------------------------------------
        /// When parallel replicas is enabled, only the initiator should read the min-max projection to avoid data duplication.
        Pipe pipe;
        if (!is_parallel_reading_on_remote_replicas)
            pipe = Pipe(
                std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(candidates.minmax_projection->block))));
        else
            pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(candidates.minmax_projection->block.cloneEmpty())));
        projection_reading = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
        has_parent_parts = false;
        short_circuited_with_prepared_source = true;
    }
    else if (!statistics_block.empty())
    {
        /// Aggregation from column statistics: like the exact count optimization
        /// below, the block with aggregate function states is a prepared source, and the parts
        /// without statistics (if any) are read normally.
        /// When parallel replicas is enabled, only the initiator should read the block to avoid data duplication.
        chassert(inexact_ranges_select_result);

        Pipe pipe;
        if (!is_parallel_reading_on_remote_replicas)
            pipe = Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(statistics_block))));
        else
            pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(statistics_block.cloneEmpty())));
        projection_reading = std::make_unique<ReadFromPreparedSource>(std::move(pipe));

        selected_projection_name = STATISTICS_PROJECTION_NAME;
        has_parent_parts = !inexact_ranges_select_result->parts_with_ranges.empty();
        if (has_parent_parts)
            reading->setAnalyzedResult(std::move(inexact_ranges_select_result));
        else
            short_circuited_with_prepared_source = true;
    }
    else if (use_primary_key_count)
    {
        /// Count by primary key: like the exact count below, the block with keys and `count` states is a prepared
        /// source, and the granules that are not counted are read. It is declined with parallel replicas.
        chassert(inexact_ranges_select_result);

        projection_reading = std::make_unique<ReadFromPreparedSource>(
            Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(primary_key_count_block)))));

        selected_projection_name = PRIMARY_KEY_COUNT_PROJECTION_NAME;
        has_parent_parts = !inexact_ranges_select_result->parts_with_ranges.empty();
        if (has_parent_parts)
            reading->setAnalyzedResult(std::move(inexact_ranges_select_result));
        else
            short_circuited_with_prepared_source = true;
    }
    else if (best_candidate == nullptr)
    {
        /// Exact count optimization.
        chassert(exact_count > 0);
        chassert(inexact_ranges_select_result);

        auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});

        Block block_with_count{
            {createSingleCountStateColumn(agg_count, exact_count),
             make_intrusive<DataTypeAggregateFunction>(agg_count, DataTypes{}, Array{}),
             candidates.only_count_column}};

        /// The exact count optimization may modify the `ReadFromMergeTree` to use `ReadFromPreparedSource`.
        /// ---------------------------if parent parts have been partially filtered------------------------
        ///                                             AggregatingProjection
        ///  ReadFromMergeTree  ---is replaced by--->       ReadFromMergeTree
        ///                                                 ReadFromPreparedSource (_exact_count_projection)
        /// ------------------------------------------------------------------------------------------------
        /// When parallel replicas is enabled, only the initiator should read the exact count projection to avoid data duplication.
        Pipe pipe;
        if (!is_parallel_reading_on_remote_replicas)
            pipe = Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(block_with_count))));
        else
            pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(block_with_count.cloneEmpty())));
        projection_reading = std::make_unique<ReadFromPreparedSource>(std::move(pipe));

        selected_projection_name = EXACT_COUNT_PROJECTION_NAME;
        has_parent_parts = !inexact_ranges_select_result->parts_with_ranges.empty();
        if (has_parent_parts)
            reading->setAnalyzedResult(std::move(inexact_ranges_select_result));
        else
            short_circuited_with_prepared_source = true;
    }
    else
    {
        chassert(parent_reading_select_result);
        auto storage_snapshot = reading->getStorageSnapshot();
        auto proj_snapshot = std::make_shared<StorageSnapshot>(storage_snapshot->storage, best_candidate->projection->metadata);
        auto projection_query_info = query_info;
        projection_query_info.prewhere_info = nullptr;
        projection_query_info.row_level_filter = nullptr;
        projection_query_info.filter_actions_dag = nullptr;

        MergeTreeDataSelectExecutor reader(reading->getMergeTreeData(), best_candidate->projection);
        projection_reading = reader.readFromParts(
            /* parts = */ {},
            reading->getMutationsSnapshot()->cloneEmpty(),
            best_candidate->dag.getRequiredColumnsNames(),
            proj_snapshot,
            projection_query_info,
            context,
            reading->getMaxBlockSize(),
            reading->getNumStreams(),
            max_added_blocks,
            best_candidate->merge_tree_projection_select_result_ptr,
            reading->isParallelReadingEnabled(),
            reading->getParallelReadingExtension());

        /// Filter out parts in parent_ranges that overlap with those already read by the best candidate projection
        filterPartsByProjection(*parent_reading_select_result, best_candidate->parent_parts);
        has_parent_parts = !parent_reading_select_result->parts_with_ranges.empty();

        /// Only the initiator should read the projection to avoid potential data duplication.
        bool should_skip_projection_reading_on_remote_replicas = is_parallel_reading_on_remote_replicas && has_parent_parts;
        if (!projection_reading || should_skip_projection_reading_on_remote_replicas)
        {
            Pipe pipe(std::make_shared<NullSource>(std::make_shared<const Block>(
                proj_snapshot->getSampleBlockForColumns(best_candidate->dag.getRequiredColumnsNames()))));
            projection_reading = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
            /// The projection read that would have announced the base-table stream is gone (the stored
            /// projection selected no ranges, or reads only on the initiator). If no parent parts remain
            /// either, `reading` is detached below with nothing left to announce.
            short_circuited_with_prepared_source = true;
        }

        if (has_parent_parts && is_local_plan_for_initiator)
            fallbackToLocalProjectionReading(projection_reading);
    }

    /// `reading` is detached below without running initializePipeline(), so announce its empty read
    /// set here instead (issue #110518).
    if (short_circuited_with_prepared_source && !has_parent_parts && reading->isParallelReadingEnabled())
        reading->announceEmptyReadRangesToCoordinatorIfInitiator();

    if (!query_info.is_internal && context->hasQueryContext())
    {
        context->getQueryContext()->addQueryAccessInfo(Context::QualifiedProjectionName
        {
            .storage_id = reading->getMergeTreeData().getStorageID(),
            .projection_name = selected_projection_name,
        });
    }

    projection_reading->setStepDescription(selected_projection_name, optimization_settings.max_step_description_length);
    auto & projection_reading_node = nodes.emplace_back(QueryPlan::Node{.step = std::move(projection_reading)});

    /// Root node of optimized child plan using @projection_name
    QueryPlan::Node * aggregate_projection_node = nullptr;

    if (best_candidate)
    {
        aggregate_projection_node = &nodes.emplace_back();

        if (candidates.has_filter && best_candidate->has_filter)
        {
            /// Copy the name: the FilterStep constructor may fold and prune the node it belongs to
            const String result_name = best_candidate->dag.getOutputs().front()->result_name;
            auto filter_step = std::make_unique<FilterStep>(
                projection_reading_node.step->getOutputHeader(),
                std::move(best_candidate->dag),
                result_name,
                true);
            filter_step->setOptimizeConstantColumnsAfterFilter(candidates.optimize_constant_columns_after_filter);
            aggregate_projection_node->step = std::move(filter_step);
        }
        else
            aggregate_projection_node->step
                = std::make_unique<ExpressionStep>(projection_reading_node.step->getOutputHeader(), std::move(best_candidate->dag));

        aggregate_projection_node->children.push_back(&projection_reading_node);
    }
    else if (use_primary_key_count)
    {
        aggregate_projection_node = &nodes.emplace_back();
        aggregate_projection_node->step = std::make_unique<ExpressionStep>(
            projection_reading_node.step->getOutputHeader(), std::move(candidates.primary_key_count->dag));
        aggregate_projection_node->children.push_back(&projection_reading_node);
    }
    else /// trivial count optimization
    {
        aggregate_projection_node = &projection_reading_node;
    }

    const auto & projection_header = aggregate_projection_node->step->getOutputHeader();

    QueryPlan::Node * source_node = aggregate_projection_node;

    if (aggregating)
    {
        if (has_parent_parts)
            node.step = aggregating->convertToAggregatingProjection(projection_header);
        else
            aggregating->requestOnlyMergeForAggregateProjection(projection_header);
    }
    else
    {
        /// For DISTINCT, handle potential type mismatches between the projection
        /// output and the expected types. This can happen when removeTrivialWrappers
        /// strips materialize/identity from the query DAG, causing the query to match
        /// a projection whose column types differ in LowCardinality wrapping.
        const auto & expected_header = node.step->getOutputHeader();
        if (blocksHaveEqualStructure(*projection_header, *expected_header))
        {
            if (!has_parent_parts)
                node.step->updateInputHeader(projection_header);
        }
        else
        {
            auto converting = ActionsDAG::makeConvertingActions(
                projection_header->getColumnsWithTypeAndName(),
                expected_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                context);
            auto & converting_node = nodes.emplace_back();
            converting_node.step = std::make_unique<ExpressionStep>(
                projection_header, std::move(converting));
            converting_node.children.push_back(aggregate_projection_node);
            source_node = &converting_node;
        }
    }

    if (has_parent_parts)
    {
        if (aggregating)
        {
            node.children.push_back(source_node);
        }
        else
        {
            /// Some parts have no projection data. DistinctStep must see rows from both readings
            /// to return the correct set of distinct values; union them into its single input.
            auto * main_node = node.children.front();
            SharedHeaders input_headers = {
                main_node->step->getOutputHeader(),
                source_node->step->getOutputHeader(),
            };
            auto & union_node = nodes.emplace_back();
            union_node.step = std::make_unique<UnionStep>(std::move(input_headers));
            union_node.children = {main_node, source_node};
            node.children.front() = &union_node;
        }
    }
    else
        node.children.front() = source_node;

    result.applied_projection = std::move(selected_projection_name);
    return result;
}

}
