#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>

#include <Common/EquivalenceClasses.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <Columns/ColumnConst.h>

#include <Core/Joins.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/PreparedSets.h>

#include <Parsers/SelectUnionMode.h>

#include <Planner/Planner.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerJoinsLogical.h>
#include <Planner/Utils.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/FractionalOffsetStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/NegativeOffsetStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>

#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/IStorage.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{

extern const int NOT_IMPLEMENTED;
extern const int LOGICAL_ERROR;

}

namespace Setting
{

extern const SettingsBool correlated_subqueries_substitute_equivalent_expressions;
extern const SettingsBool correlated_subqueries_use_in_memory_buffer;
extern const SettingsBool join_use_nulls;
extern const SettingsBool make_distributed_plan;
extern const SettingsBool use_variant_as_common_type;
extern const SettingsDecorrelationJoinKind correlated_subqueries_default_join_kind;
extern const SettingsMaxThreads max_threads;
extern const SettingsNonZeroUInt64 max_block_size;

}

void CorrelatedSubtrees::assertEmpty(std::string_view reason) const
{
    if (notEmpty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Correlated subqueries {} are not supported", reason);
}

bool correlatedSubqueryInputIsAlwaysBuffered(const ContextPtr & context)
{
    auto buffers = [](const Settings & settings_to_check)
    {
        return settings_to_check[Setting::correlated_subqueries_use_in_memory_buffer]
            && settings_to_check[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::RIGHT
            && !settings_to_check[Setting::make_distributed_plan];
    };
    return buffers(context->getSettingsRef())
        && (!context->hasQueryContext() || buffers(context->getQueryContext()->getSettingsRef()));
}

namespace
{

/// The joins built during decorrelation are internal implementation details, not user joins, so
/// the user's join size limits must not apply to them. In particular, under join_overflow_mode =
/// 'break' a size limit lets the build side stop early and drop rows, which both yields a wrong
/// subquery result and lets the probe side start before the build side has fully consumed its
/// input (the source of the ChunkBuffer / runtime-filter "before all inputs are finished" logical
/// errors). Run such joins unbounded with THROW.
void makeInternalDecorrelationJoinUnbounded(JoinStepLogical & join_step)
{
    auto & join_settings = join_step.getJoinSettings();
    join_settings.max_rows_in_join = 0;
    join_settings.max_bytes_in_join = 0;
    join_settings.join_overflow_mode = OverflowMode::THROW;
}

using CorrelatedPlanStepMap = std::unordered_map<QueryPlan::Node *, bool>;

CorrelatedPlanStepMap buildCorrelatedPlanStepMap(QueryPlan & correlated_query_plan)
{
    CorrelatedPlanStepMap result;

    struct State
    {
        QueryPlan::Node * node;
        bool processed_children = false;
    };

    std::vector<State> nodes_to_process{ { .node = correlated_query_plan.getRootNode() } };
    while (!nodes_to_process.empty())
    {
        size_t current_index = nodes_to_process.size() - 1;
        if (nodes_to_process[current_index].processed_children)
        {
            auto * current = nodes_to_process[current_index].node;

            auto & value = result[current];
            value = current->step->hasCorrelatedExpressions();

            for (auto * child : current->children)
                value |= result[child];

            nodes_to_process.pop_back();
        }
        else
        {
            for (auto * child : nodes_to_process[current_index].node->children)
                nodes_to_process.push_back({ .node = child });
            nodes_to_process[current_index].processed_children = true;
        }
    }

    return result;
}

/// A column name with its type for equivalence tracking. The planner assigns unique names
/// to columns, so hash and equality use only the name. The type is a payload used by the
/// substitution to build a conversion between the types of equivalent columns.
struct ColumnWithType
{
    String name;
    DataTypePtr type;

    bool operator==(const ColumnWithType & other) const { return name == other.name; }
};

struct ColumnWithTypeHash
{
    size_t operator()(const ColumnWithType & column) const { return std::hash<String>{}(column.name); }
};

using ColumnEquivalenceClasses = EquivalenceClasses<ColumnWithType, ColumnWithTypeHash>;

/// Per-UNION-arm decorrelation scope (see the UnionStep handler): equivalence classes from one
/// arm must not leak into another, while usage restrictions inherited from shared ancestor
/// steps apply to every arm.
struct DecorrelationScope
{
    ColumnEquivalenceClasses equivalence_classes;
    /// Correlated identifiers used in this scope anywhere except the recorded equality
    /// conjuncts. Substituting them would evaluate those expressions on the inner values
    /// (including rows that never match any outer value), so e.g. a division that is safe
    /// over the outer domain could throw.
    std::unordered_set<String> identifiers_used_outside_equalities;
};

struct DecorrelationContext
{
    const CorrelatedSubquery & correlated_subquery;
    const PlannerContextPtr & planner_context;
    QueryPlan query_plan; // LHS plan
    QueryPlan correlated_query_plan;
    CorrelatedPlanStepMap correlated_plan_steps;
    /// Scope stack for subqueries. Equivalence classes should not be propagated
    /// to the subqueries of the JOIN or UNION steps.
    std::vector<DecorrelationScope> scope_stack;
    /// Whether the optimizer will turn the referenced input subplan into an in-memory ChunkBuffer.
    /// Decided once here (see decorrelateQueryPlan); buildLogicalJoin uses it to pick the join kind.
    bool uses_in_memory_buffer = false;
    /// Whether the correlated columns of the decorrelated plan may come from the distinct outer values, where `NULL`
    /// is a value. Otherwise they are equal inner columns, which the retained `equals` filter never lets be `NULL`.
    bool uses_correlated_domain = false;
    /// Whether a scalar subquery adds the missing groups of its aggregates (see canRestoreEmptyGroupsOfScalarSubquery).
    bool restores_empty_groups_of_scalar_subquery = false;
    /// The aggregation whose result is the result of the scalar subquery, whose missing groups are filled after the JOIN
    /// to generate result stream instead of being restored (see findCountingAggregateOfScalarSubqueryResult).
    const QueryPlan::Node * aggregate_filled_after_result_join = nullptr;
    /// Aggregations of an `EXISTS` whose missing groups the `HAVING` above rejects anyway (see filterRejectsGroupWithoutRows).
    std::unordered_set<const QueryPlan::Node *> aggregates_with_rejected_empty_groups = {};
};

/// How to convert an equivalent column to exactly the correlated column type.
struct SubstitutionConversion
{
    /// The base types differ and do not embed losslessly: an exactness-checking cast is needed.
    bool needs_accurate_cast = false;
    /// Rows whose value cannot match any correlated-typed value must be dropped up front.
    bool needs_null_prefilter = false;
    /// 0 = same type, 1 = lossless conversion, 2 = conversion with a pre-filter. Lower is better.
    size_t rank = 0;
};

/// Classifies the conversion of an equivalent member column to the correlated column type.
/// `Nullable` and `LowCardinality` are value-transparent wrappers, so only the base types
/// base(T) = removeNullable(removeLowCardinality(T)) decide. Returns std::nullopt when the member
/// is unusable for substitution.
std::optional<SubstitutionConversion> classifySubstitutionConversion(const DataTypePtr & member_type, const DataTypePtr & correlated_type)
{
    SubstitutionConversion conversion;

    auto member_base = removeNullable(removeLowCardinality(member_type));
    auto correlated_base = removeNullable(removeLowCardinality(correlated_type));

    /// A float correlated column is unusable for ANY substitution, exact-type members included.
    /// Float representations are not unique (`equals` merges `-0.0` and `+0.0`, hash joins and
    /// aggregation compare bitwise), and an exact-type float member may be linked to the correlated
    /// column through cross-type equalities that the non-substituted plan evaluates with `equals`
    /// semantics (e.g. `i.a = o.x AND i.a = i.b` with an `Int32` bridge: the fallback keeps the
    /// outer `-0.0`, the reconstructed `+0.0` does not hash-join with it). The equivalence classes
    /// are flat, so a bridged member cannot be told apart from a direct one.
    if (isFloat(correlated_base))
        return std::nullopt;

    /// `Bool` is a custom-named `UInt8` and `IDataType::equals` does not distinguish them, so a
    /// plain `UInt8` member would take the exact/equal-base paths and alias a value like `2`
    /// into the `Bool` correlated column, breaking the value domain expressions and optimizers
    /// assume; the cross-base cast is unfaithful too (`accurateCastOrNull` into `Bool` maps every
    /// non-zero value to `true`). The custom name is load-bearing: reconstruction into `Bool`
    /// requires a `Bool` member.
    if ((isBool(correlated_base) || isSimpleAggregateFunctionOfBool(*correlated_base))
        && member_base->getName() != correlated_base->getName())
        return std::nullopt;

    /// `IDataType::equals` compares the storage type and ignores semantically significant
    /// attributes (`DateTime` timezones, custom names such as `Bool`), so the full type names are
    /// compared instead: an aliased column keeps the member's attributes, and e.g. `toHour` over a
    /// correlated `DateTime('UTC')` reconstructed from a `DateTime('Asia/Tokyo')` member would
    /// change meaning. Attribute-mismatched pairs fall through to the cross-base branch, whose
    /// `isNativeNumber` check rejects them (CROSS JOIN fallback — conservative; a lossless
    /// timezone-reinterpreting `CAST` could be a future improvement).
    if (member_type->getName() == correlated_type->getName())
        return conversion;

    if (member_base->getName() != correlated_base->getName())
    {
        if (!isNativeNumber(member_base) || !isNativeNumber(correlated_base))
            return std::nullopt;
        auto supertype = tryGetLeastSupertype(DataTypes{member_base, correlated_base});
        if (!supertype)
            return std::nullopt;
        /// A widening into the correlated base is lossless; anything else must be checked per value.
        conversion.needs_accurate_cast = !supertype->equals(*correlated_base);
    }

    conversion.needs_null_prefilter = conversion.needs_accurate_cast
        || (isNullableOrLowCardinalityNullable(member_type) && !isNullableOrLowCardinalityNullable(correlated_type));
    conversion.rank = conversion.needs_null_prefilter ? 2 : 1;
    return conversion;
}

/// Whether an equality between columns of these two types may be recorded as an equivalence
/// (see the recording site for the full reasoning: wrapper-transparent equal bases, or native
/// numbers with a least supertype — pairs whose comparison semantics are consistent with CAST).
bool isRecordableEquivalencePair(const DataTypePtr & lhs_type, const DataTypePtr & rhs_type)
{
    auto lhs_base = removeNullable(removeLowCardinality(lhs_type));
    auto rhs_base = removeNullable(removeLowCardinality(rhs_type));
    bool equal_bases = lhs_base->equals(*rhs_base);
    bool safe_number_pair = isNativeNumber(lhs_base) && isNativeNumber(rhs_base)
        && tryGetLeastSupertype(DataTypes{lhs_base, rhs_base}) != nullptr;
    return equal_bases || safe_number_pair;
}

/// A renaming of a correlated column to an equivalent column of the decorrelated subplan.
struct ExpressionRenaming
{
    const ActionsDAG::Node * source;
    String correlated_name;
    DataTypePtr correlated_type;
    SubstitutionConversion conversion;
};

/// Builds accurateCastOrNull(node, 'TypeName'): NULL for values that do not convert exactly,
/// the result type is Nullable(target_type), with the storage type of a `SimpleAggregateFunction`.
const ActionsDAG::Node & addAccurateCastOrNull(
    ActionsDAG & dag,
    const ActionsDAG::Node & node,
    const DataTypePtr & target_type,
    const ContextPtr & query_context)
{
    auto type_name = removeSimpleAggregateFunction(target_type, node.result_type)->getName();
    auto type_name_column = DataTypeString().createColumnConst(0, type_name);
    /// The name is prefixed to avoid a collision with a column of the subplan header.
    const auto & type_name_node = dag.addColumn(std::move(type_name_column), make_intrusive<DataTypeString>(), "__correlated_cast_type_" + type_name);
    return dag.addFunction(FunctionFactory::instance().get("accurateCastOrNull", query_context), {&node, &type_name_node}, {});
}

/// Collects correlated identifiers (PLACEHOLDER nodes) whose uses are not limited to the recorded
/// equality conjuncts. The allowed consumers are exactly the recorded equality nodes; any other
/// edge into a placeholder, and any placeholder that is itself an output (e.g. a projection column,
/// the filter column, or a bare conjunct consumed by the `and` combiner), counts as a use.
void collectIdentifiersUsedOutsideEqualities(
    const ActionsDAG & dag,
    const std::unordered_set<const ActionsDAG::Node *> & recorded_equalities,
    std::unordered_set<String> & result)
{
    for (const auto & node : dag.getNodes())
    {
        if (recorded_equalities.contains(&node))
            continue;
        for (const auto * child : node.children)
        {
            if (child->type == ActionsDAG::ActionType::PLACEHOLDER)
                result.insert(child->result_name);
        }
    }

    for (const auto * output : dag.getOutputs())
    {
        if (output->type == ActionsDAG::ActionType::PLACEHOLDER)
            result.insert(output->result_name);
    }
}

/// Traces an arm-local column into one union arm: the caller maps the union output column to the
/// arm positionally; this function only follows the arm's correlated single-child chain down to
/// the uncorrelated boundary (the substitution point), translating the name through pure renames.
/// Returns the boundary column or std::nullopt when the column is computed, dropped, or the chain
/// contains a step that may change row identity.
std::optional<ColumnWithType> traceUnionColumnIntoArm(
    QueryPlan::Node * arm_root,
    const String & arm_column_name,
    CorrelatedPlanStepMap & correlated_plan_steps)
{
    String name = arm_column_name;
    QueryPlan::Node * node = arm_root;

    while (correlated_plan_steps[node])
    {
        if (auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get()))
        {
            const ActionsDAG::Node * output_node = nullptr;
            for (const auto * output : expression_step->getExpression().getOutputs())
            {
                if (output->result_name == name)
                {
                    output_node = output;
                    break;
                }
            }
            if (!output_node)
                return std::nullopt;
            while (output_node->type == ActionsDAG::ActionType::ALIAS)
                output_node = output_node->children.front();
            /// Anything but a plain input is a computed column.
            if (output_node->type != ActionsDAG::ActionType::INPUT)
                return std::nullopt;
            name = output_node->result_name;
        }
        else if (typeid_cast<FilterStep *>(node->step.get()))
        {
            /// Names pass through unchanged (the filter only adds/removes its filter column).
        }
        else
        {
            /// Aggregation, nested union, or anything that may rename or regroup.
            return std::nullopt;
        }

        chassert(!node->children.empty());
        if (node->children.empty())
            return std::nullopt;
        node = node->children.front();
    }

    const auto & boundary_header = node->step->getOutputHeader();
    if (!boundary_header->has(name))
        return std::nullopt;
    return ColumnWithType{name, boundary_header->getByName(name).type};
}

/// Correlated subquery is represented by implicit dependent join operator.
/// This function builds a query plan to evaluate correlated subquery by
/// pushing dependent join down and replacing it with CROSS JOIN.
/// Either context can be the one that builds the QueryPlanOptimizationSettings and creates the
/// buffer, so neither alone is authoritative: keep the protection when either would buffer.
bool referencedInputUsesInMemoryBuffer(const DecorrelationContext & context)
{
    auto would_buffer = [](const Settings & settings_to_check)
    {
        return settings_to_check[Setting::correlated_subqueries_use_in_memory_buffer]
            && settings_to_check[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::RIGHT;
    };
    const auto & settings = context.planner_context->getQueryContext()->getSettingsRef();
    const auto top_level_context = context.planner_context->getQueryContext();
    return would_buffer(settings)
        || (top_level_context->hasQueryContext() && would_buffer(top_level_context->getQueryContext()->getSettingsRef()));
}

/// Whether the referenced outer input is certainly read once from an in-memory buffer by every reference, in either
/// context. Otherwise a reference may clone and execute the outer plan again, which can produce different rows
/// (`rand`) or fail for a source that cannot be cloned.
bool referencedInputAlwaysUsesInMemoryBuffer(const DecorrelationContext & context)
{
    return correlatedSubqueryInputIsAlwaysBuffered(context.planner_context->getQueryContext());
}

/// The distinct values of the correlated columns in the outer plan (the domain of the correlated subquery),
/// read through a reference to the outer plan. Simulates the Duplicate Eliminating Join. Runs with the
/// default-constructed step settings: internal unbounded limits, so that a user's `max_rows_in_distinct` /
/// `distinct_overflow_mode` can never truncate the domain, and no external `DISTINCT`.
QueryPlan buildCorrelatedDomainPlan(DecorrelationContext & context)
{
    context.uses_in_memory_buffer = referencedInputUsesInMemoryBuffer(context);
    context.uses_correlated_domain = true;
    context.query_plan.addStep(std::make_unique<CommonSubplanStep>(context.query_plan.getCurrentHeader()));

    auto buffer_header = std::make_shared<Block>();
    const auto & input_header = context.query_plan.getCurrentHeader();
    for (const auto & column : context.correlated_subquery.correlated_column_identifiers)
    {
        /// Decorrelation runs inside-out, and the correlated inputs of an intermediate scope are
        /// injected later, so for some shapes of nested correlated subqueries the correlated column
        /// is not in the outer query plan yet at this point. Reject those with a clear error instead
        /// of failing deep inside with `NOT_FOUND_COLUMN_IN_BLOCK`.
        if (!input_header->has(column))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Correlated subquery is not supported yet, because the correlated column '{}' is not "
                "available in the outer query plan at this point. Available columns: {}",
                column,
                input_header->dumpNames());
        buffer_header->insert(input_header->getByName(column));
    }

    QueryPlan domain_plan;
    domain_plan.addStep(std::make_unique<CommonSubplanReferenceStep>(
        buffer_header,
        context.query_plan.getRootNode(),
        context.correlated_subquery.correlated_column_identifiers));
    domain_plan.getRootNode()->step->setStepDescription("Input for " + context.correlated_subquery.action_node_name, 100);

    domain_plan.addStep(std::make_unique<DistinctStep>(
        domain_plan.getCurrentHeader(),
        DistinctStep::Settings{},
        /*limit_hint_=*/0,
        context.correlated_subquery.correlated_column_identifiers,
        /*pre_distinct_=*/false));

    return domain_plan;
}

/** A correlated aggregate without a user `GROUP BY` yields exactly one row per outer row, also when the
  * filtered inner relation is empty for that outer row: `SELECT count() FROM t WHERE t.k = outer.k` is `0`
  * then, not "no row". Decorrelation turns such an aggregate into `GROUP BY correlated_columns`, which has
  * no group for an outer value without inner rows, so a `LEFT JOIN LATERAL` would null-extend the outer
  * row and an `INNER JOIN LATERAL` would drop it.
  *
  * To restore the missing groups, the aggregate input is outer-joined with the distinct correlated values
  * of the outer plan: an outer value without inner rows becomes one filler row whose `marker` is zero (the
  * join fills unmatched columns with defaults, never with NULLs). The caller wraps every aggregate into
  * the `-If(marker)` combinator, so the filler row opens its group without contributing to any aggregate
  * state and the group yields the empty-set result, exactly like an uncorrelated aggregate over no rows.
  * After the join the correlated columns come from the domain side, which is present for every group;
  * the copies on the inner side are renamed out of the way and consumed by the aggregation.
  */
QueryPlan addMissingCorrelatedGroupsToAggregateInput(
    DecorrelationContext & context,
    QueryPlan aggregate_input_plan,
    const String & marker_name)
{
    const auto & settings = context.planner_context->getQueryContext()->getSettingsRef();
    const auto & correlated_columns = context.correlated_subquery.correlated_column_identifiers;

    auto get_inner_column_name = [&](const String & column_name) -> String
    {
        return fmt::format("{}.{}", context.correlated_subquery.action_node_name, column_name);
    };

    {
        ActionsDAG dag(aggregate_input_plan.getCurrentHeader()->getNamesAndTypesList());
        ActionsDAG::NodeRawConstPtrs new_outputs;
        for (const auto * input : dag.getInputs())
        {
            if (std::ranges::contains(correlated_columns, input->result_name))
                new_outputs.push_back(&dag.addAlias(*input, get_inner_column_name(input->result_name)));
            else
                new_outputs.push_back(input);
        }
        auto marker_type = make_intrusive<DataTypeUInt8>();
        new_outputs.push_back(&dag.materializeNode(dag.addColumn(marker_type->createColumnConst(0, 1u), marker_type, marker_name)));
        dag.getOutputs() = std::move(new_outputs);

        auto marker_step = std::make_unique<ExpressionStep>(aggregate_input_plan.getCurrentHeader(), std::move(dag));
        marker_step->setStepDescription("Mark the present rows of the correlated aggregate input");
        aggregate_input_plan.addStep(std::move(marker_step));
    }

    QueryPlan lhs_plan = std::move(aggregate_input_plan);
    QueryPlan rhs_plan = buildCorrelatedDomainPlan(context);

    using ColumnNameGetter = std::function<String(const String &)>;
    ColumnNameGetter get_lhs_column_name = get_inner_column_name;
    ColumnNameGetter get_rhs_column_name = [](const String & column_name) -> String { return column_name; };

    /// Every domain row is kept, so the domain side is the preserved side of the outer join. A buffered
    /// referenced input has to stay on the right side of a join (see buildLogicalJoin).
    JoinKind join_kind = JoinKind::Right;
    if (settings[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::LEFT && !context.uses_in_memory_buffer)
    {
        std::swap(lhs_plan, rhs_plan);
        std::swap(get_lhs_column_name, get_rhs_column_name);
        join_kind = JoinKind::Left;
    }
    /// Without a shared buffer the domain is another evaluation of the outer plan, which can produce other values
    /// (`rand()`), so the input rows whose values it lacks are kept as well.
    bool keep_all_input_rows = !referencedInputAlwaysUsesInMemoryBuffer(context);
    if (keep_all_input_rows)
        join_kind = JoinKind::Full;

    auto lhs_plan_header = lhs_plan.getCurrentHeader();
    auto rhs_plan_header = rhs_plan.getCurrentHeader();

    JoinExpressionActions join_expression_actions(
        lhs_plan_header->getColumnsWithTypeAndName(),
        rhs_plan_header->getColumnsWithTypeAndName());

    VectorWithMemoryTracking<JoinActionRef> predicates;
    for (const auto & column_name : correlated_columns)
    {
        VectorWithMemoryTracking<JoinActionRef> eq_arguments;
        eq_arguments.push_back(join_expression_actions.findNode(get_lhs_column_name(column_name), /* is_input= */ true));
        eq_arguments.push_back(join_expression_actions.findNode(get_rhs_column_name(column_name), /* is_input= */ true));
        /// The keys identify a correlated domain tuple, where `NULL` is a value like any other (`DISTINCT` and
        /// `GROUP BY` treat it so), hence the null-safe comparison.
        predicates.push_back(JoinActionRef::transform(eq_arguments, JoinActionRef::AddFunction(JoinConditionOperator::NullSafeEquals)));
    }

    NameSet output_columns;
    output_columns.insert_range(lhs_plan_header->getNames());
    output_columns.insert_range(rhs_plan_header->getNames());

    /// The sorts of a merge join must not drop rows: a dropped group would be restored as an empty one.
    SortingStep::Settings sorting_settings(settings);
    sorting_settings.size_limits = {};

    /// `use_nulls` is false regardless of `join_use_nulls`: the filler rows must get the default `0` in the
    /// marker column, and their other inner columns are never read by the `-If` aggregates.
    auto domain_join = std::make_unique<JoinStepLogical>(
        lhs_plan_header,
        rhs_plan_header,
        JoinOperator(join_kind, JoinStrictness::All, JoinLocality::Unspecified, std::move(predicates)),
        std::move(join_expression_actions),
        output_columns,
        UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>{},
        /*use_nulls_=*/false,
        JoinSettings(settings, context.planner_context->getQueryContext()->getJoinAnalyzeMode()),
        std::move(sorting_settings));
    domain_join->setStepDescription("JOIN to restore the empty groups of the correlated aggregate");
    makeInternalDecorrelationJoinUnbounded(*domain_join);
    /// An internal join, so the user's `join_algorithm` list must not decide whether it can run (like in buildLogicalJoin).
    auto & domain_join_settings = domain_join->getJoinSettings();
    if (!JoinCommon::canBeExecutedByEnabledAlgorithm(domain_join_settings, join_kind, JoinStrictness::All))
        domain_join_settings.join_algorithms = {JoinAlgorithm::HASH};

    QueryPlan result_plan;
    QueryPlanPtrs plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(lhs_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(rhs_plan)));
    result_plan.unitePlans(std::move(domain_join), {std::move(plans)});

    if (keep_all_input_rows)
    {
        /// An input row without a domain row has defaults in the domain columns: it keeps its own correlated values.
        const auto & query_context = context.planner_context->getQueryContext();
        ActionsDAG dag(result_plan.getCurrentHeader()->getNamesAndTypesList());
        const auto & marker = dag.findInOutputs(marker_name);
        for (auto & output : dag.getOutputs())
        {
            if (!std::ranges::contains(correlated_columns, output->result_name))
                continue;

            const auto & input_value = dag.findInOutputs(get_inner_column_name(output->result_name));
            const auto * value = &dag.addFunction(FunctionFactory::instance().get("if", query_context), {&marker, &input_value, output}, {});
            output = &dag.addCast(*value, output->result_type, output->result_name, query_context);
        }

        auto values_step = std::make_unique<ExpressionStep>(result_plan.getCurrentHeader(), std::move(dag));
        values_step->setStepDescription("Take the correlated values of the input rows without a domain row");
        result_plan.addStep(std::move(values_step));
    }

    return result_plan;
}

/// An aggregate that counts (`count`, `uniq`, which `aggregate_functions_null_for_empty` keeps non-Nullable) into a
/// number, which is 0, the default of its type, over an empty input (`quantiles` gives an array `[nan]`).
bool countsToDefaultOverEmptyInput(const AggregateDescription & aggregate)
{
    if (!isNumber(aggregate.function->getResultType()))
        return false;
    auto properties = AggregateFunctionFactory::instance().tryGetProperties(
        aggregate.function->getName(), NullsAction::EMPTY, aggregate.function->getArgumentTypes());
    if (properties && properties->returns_default_when_only_null)
        return true;

    /// `uniqCombined*` (targets of `count_distinct_implementation`, also under combinators like `-If`) lack the
    /// property, because it would change their result type for a Nullable argument, but also count 0 over an empty input.
    auto base_function = aggregate.function;
    while (base_function->getNestedFunction())
        base_function = base_function->getNestedFunction();
    return base_function->getName() == "uniqCombined" || base_function->getName() == "uniqCombined64";
}

/// For a scalar subquery the missing groups are added after the aggregation, so the domain join reads the groups
/// instead of the input rows. A missing group gets the type defaults as its aggregate values.
QueryPlan addMissingCorrelatedGroupsToAggregateResult(DecorrelationContext & context, QueryPlan aggregate_plan)
{
    auto header = aggregate_plan.getCurrentHeader();
    String marker_name = "__correlated_aggregate_result_marker_" + context.correlated_subquery.action_node_name;
    auto result_plan = addMissingCorrelatedGroupsToAggregateInput(context, std::move(aggregate_plan), marker_name);

    ActionsDAG dag(result_plan.getCurrentHeader()->getNamesAndTypesList());
    ActionsDAG::NodeRawConstPtrs outputs;
    for (const auto & column : *header)
        outputs.push_back(&dag.findInOutputs(column.name));
    dag.getOutputs() = std::move(outputs);

    auto step = std::make_unique<ExpressionStep>(result_plan.getCurrentHeader(), std::move(dag));
    step->setStepDescription("Keep the columns of the correlated aggregate");
    result_plan.addStep(std::move(step));
    return result_plan;
}

/// Every correlated aggregate without keys must count: a missing row of any other one would change the input of an
/// aggregate above it, which the restore would then evaluate over the wrong rows. The restore joins the groups with the
/// domain of the outer rows, so the outer input must be buffered: a clone of the outer plan could read other rows.
/// The aggregate filled after the result join (`filled_after_result_join`) needs no restore join, so only the others need the buffer.
bool canRestoreEmptyGroupsOfScalarSubquery(const DecorrelationContext & context, const QueryPlan::Node * filled_after_result_join)
{
    const bool restore_reads_buffer = referencedInputAlwaysUsesInMemoryBuffer(context);
    if (!restore_reads_buffer && !filled_after_result_join)
        return false;

    for (const auto & [node, is_correlated] : context.correlated_plan_steps)
    {
        const auto * aggregating_step = typeid_cast<const AggregatingStep *>(node->step.get());
        if (!is_correlated || !aggregating_step)
            continue;
        const auto & params = aggregating_step->getAggregatorParameters();
        if (params.keys.empty() && !params.empty_result_for_aggregation_by_empty_set
            && ((node != filled_after_result_join && !restore_reads_buffer)
                || !std::ranges::all_of(params.aggregates, countsToDefaultOverEmptyInput)))
            return false;
    }
    return true;
}

/// The keyless correlated aggregation whose counting aggregate is the result of the scalar subquery as is: only aliases
/// (and the final cast to Nullable) are above it, so no step can drop or change its row. Its missing group then needs no
/// restore join: an outer row without a group gets `NULL` from the JOIN to generate result stream, which a count never
/// yields otherwise, so it is replaced by the empty-input value 0 after that join (see fillEmptyGroupAfterResultJoin).
/// This avoids buffering the outer input for the domain and a second join for the most common shape, `(SELECT count() ...)`.
const QueryPlan::Node * findCountingAggregateOfScalarSubqueryResult(DecorrelationContext & context)
{
    const auto & plan = context.correlated_query_plan;
    const auto & header = *plan.getCurrentHeader();
    if (header.columns() != 1)
        return nullptr;

    String column_name = header.getByPosition(0).name;
    QueryPlan::Node * node = plan.getRootNode();
    while (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        /// An `arrayJoin` in the step can drop the row of a nonempty group, whose result must then stay `NULL`.
        if (expression_step->getExpression().hasArrayJoin())
            return nullptr;
        const auto * output = expression_step->getExpression().tryFindInOutputs(column_name);
        if (!output)
            return nullptr;
        while (true)
        {
            if (output->type == ActionsDAG::ActionType::ALIAS)
                output = output->children.front();
            else if (output->type == ActionsDAG::ActionType::FUNCTION && output->function_base
                && output->function_base->getName() == "_CAST" && !output->children.empty()
                && removeNullable(output->result_type)->equals(*output->children.front()->result_type))
                output = output->children.front();
            else
                break;
        }
        if (output->type != ActionsDAG::ActionType::INPUT || node->children.size() != 1)
            return nullptr;
        column_name = output->result_name;
        node = node->children.front();
    }

    const auto * aggregating_step = typeid_cast<const AggregatingStep *>(node->step.get());
    if (!aggregating_step || !context.correlated_plan_steps[node] || aggregating_step->isGroupingSets())
        return nullptr;
    const auto & params = aggregating_step->getAggregatorParameters();
    if (!params.keys.empty() || params.empty_result_for_aggregation_by_empty_set)
        return nullptr;
    for (const auto & aggregate : params.aggregates)
        if (aggregate.column_name == column_name)
            return countsToDefaultOverEmptyInput(aggregate) ? node : nullptr;
    return nullptr;
}

/// Replace the `NULL` of an outer row without a group of the counting aggregate (see
/// findCountingAggregateOfScalarSubqueryResult) by its empty-input value, the default of its type.
void fillEmptyGroupAfterResultJoin(QueryPlan & query_plan, const CorrelatedSubquery & correlated_subquery, const ContextPtr & query_context)
{
    ActionsDAG dag(query_plan.getCurrentHeader()->getNamesAndTypesList());
    auto & outputs = dag.getOutputs();
    auto it = std::ranges::find_if(outputs, [&](const auto * output) { return output->result_name == correlated_subquery.action_node_name; });
    if (it == outputs.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Result column '{}' of the scalar subquery is not found", correlated_subquery.action_node_name);

    const auto * result_node = *it;
    auto result_type = result_node->result_type;
    auto nested_type = removeNullable(result_type);
    const auto * default_node = &dag.addColumn(
        nested_type->createColumnConstWithDefaultValue(1), nested_type, "__correlated_count_of_empty_group");
    const auto * filled_node = &dag.addFunction(FunctionFactory::instance().get("ifNull", query_context), {result_node, default_node}, {});
    *it = &dag.addCast(*filled_node, result_type, correlated_subquery.action_node_name, query_context);

    auto step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(dag));
    step->setStepDescription("Fill the count of the empty correlated group");
    query_plan.addStep(std::move(step));
}

/// A group without rows has `count() = 0`; other aggregates and correlated values are unknown here.
bool filterRejectsGroupWithoutRows(const FilterStep & filter_step, const AggregatingStep & aggregating_step)
{
    const auto & dag = filter_step.getExpression();
    if (QueryPlanOptimizations::isSensitiveToEvaluationCount(dag))
        return false;

    /// A function that depends on more than its argument values (`isConstant`, `dictGet`) is unknown.
    for (const auto & node : dag.getNodes())
    {
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return function.isDeterministic(); }))
            return false;
    }

    ActionsDAG::IntermediateExecutionResult values;

    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::PLACEHOLDER)
            values.emplace(&node, ColumnWithTypeAndName{nullptr, node.result_type, node.result_name});
    }

    const auto & aggregates = aggregating_step.getParams().aggregates;
    for (const auto * input : dag.getInputs())
    {
        bool is_count = std::ranges::any_of(aggregates, [&](const AggregateDescription & aggregate)
        {
            return aggregate.column_name == input->result_name && aggregate.function->getName() == "count"
                && aggregate.function->getResultType()->equals(*input->result_type);
        });
        if (!is_count)
            continue;

        /// A full column, as at runtime: over a constant NULL a function skips computing the value `assumeNotNull` reads.
        auto column = input->result_type->createColumn();
        column->insertDefault();
        values.emplace(input, ColumnWithTypeAndName{std::move(column), input->result_type, input->result_name});
    }

    return QueryPlanOptimizations::filterResultForInputValues(dag, filter_step.getFilterColumnName(), std::move(values))
        == QueryPlanOptimizations::FilterResult::FALSE;
}

QueryPlan decorrelateQueryPlan(DecorrelationContext & context, QueryPlan::Node * node);

/// An equality above a step that keeps a number of rows per evaluation (`LIMIT`, `OFFSET`) does not
/// constrain the rows the step chooses from, so its equivalences must not be used below the step.
QueryPlan decorrelateRowLimitingStepInput(DecorrelationContext & context, QueryPlan::Node * input)
{
    DecorrelationScope input_scope;
    input_scope.identifiers_used_outside_equalities = context.scope_stack.back().identifiers_used_outside_equalities;
    context.scope_stack.push_back(std::move(input_scope));
    auto decorrelated_input = decorrelateQueryPlan(context, input);
    context.scope_stack.pop_back();
    return decorrelated_input;
}

/// The decorrelation gives a step more input columns and connects its inputs to them by names.
/// The planner built the step, so the step reads by names already.
template <typename Step>
void checkStepReadsByNames(const Step & step)
{
    if (!step.readsByNames())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot decorrelate step {}: its inputs do not read the header [{}] by names. DAG:\n{}",
            step.getName(), step.getInputHeaders().front()->dumpNames(), step.getExpression().dumpDAG());
}

QueryPlan decorrelateQueryPlan(
    DecorrelationContext & context,
    QueryPlan::Node * node
)
{
    if (!context.correlated_plan_steps[node])
    {
        /// The rest of the query plan doesn't use any correlated columns.
        const auto & settings = context.planner_context->getQueryContext()->getSettingsRef();

        if (settings[Setting::correlated_subqueries_substitute_equivalent_expressions])
        {
            const auto & query_context = context.planner_context->getQueryContext();
            const auto & decorrelated_plan_header = node->step->getOutputHeader();
            ActionsDAG dag(decorrelated_plan_header->getNamesAndTypesList());
            auto & outputs = dag.getOutputs();

            std::unordered_map<std::string_view, const ActionsDAG::Node *> decorrelated_nodes_names;
            for (const auto * output : outputs)
                decorrelated_nodes_names[output->result_name] = output;

            /// Find possible renamings for all correlated columns
            std::vector<ExpressionRenaming> expression_renamings;
            for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
            {
                /// A use outside the recorded equalities would be evaluated on the substituted inner
                /// values, including rows that never match any outer value (e.g. a division that is
                /// safe over the outer domain could throw), so such identifiers are never substituted.
                if (context.scope_stack.back().identifiers_used_outside_equalities.contains(correlated_column_identifier))
                    continue;

                /// Hash and equality use only the name, so the type may be left empty for the lookup.
                auto equivalence_class = context.scope_stack.back().equivalence_classes.getClass(ColumnWithType{correlated_column_identifier, nullptr});
                if (!equivalence_class)
                    continue;

                /// The type of the correlated placeholder. The substituted column must have exactly
                /// this type: decorrelated DAGs above declare it for their inputs, and a column of a
                /// different runtime type would be a logical error during execution.
                DataTypePtr correlated_type;
                for (const auto & member : *equivalence_class)
                {
                    if (member.name == correlated_column_identifier)
                    {
                        correlated_type = member.type;
                        break;
                    }
                }
                chassert(correlated_type != nullptr);
                if (!correlated_type)
                    continue;

                std::optional<ExpressionRenaming> best_renaming;
                for (const auto & member : *equivalence_class)
                {
                    auto it = decorrelated_nodes_names.find(member.name);
                    if (it == decorrelated_nodes_names.end())
                        continue;
                    /// Harden against a name collision with an unrelated column of the subplan.
                    if (!it->second->result_type->equals(*member.type))
                        continue;

                    auto conversion = classifySubstitutionConversion(member.type, correlated_type);
                    if (!conversion)
                        continue;

                    if (!best_renaming || conversion->rank < best_renaming->conversion.rank)
                        best_renaming = ExpressionRenaming{it->second, correlated_column_identifier, correlated_type, *conversion};

                    if (best_renaming->conversion.rank == 0)
                        break;
                }

                if (best_renaming)
                    expression_renamings.push_back(std::move(*best_renaming));
            }

            /// If all columns from outer query have equivalent expressions in the current subplan,
            /// we can safely replace them and avoid introduction of CROSS JOIN.
            if (context.correlated_subquery.correlated_column_identifiers.size() == expression_renamings.size())
            {
                auto & function_factory = FunctionFactory::instance();

                bool needs_prefilter = false;
                for (const auto & renaming : expression_renamings)
                {
                    needs_prefilter |= renaming.conversion.needs_null_prefilter;

                    const ActionsDAG::Node * substituted = renaming.source;
                    if (renaming.conversion.needs_accurate_cast)
                        substituted = &addAccurateCastOrNull(
                            dag, *substituted, removeNullable(removeLowCardinality(renaming.correlated_type)), query_context);
                    /// `assumeNotNull` (and `accurateCastOrNull`) is used instead of a throwing `CAST`
                    /// deliberately: the plan optimizer may merge the pre-filter and this expression
                    /// into a single step, which computes expressions on the not-yet-filtered rows, so
                    /// the conversion must not throw on rows the filter drops. The final `CAST` below
                    /// never sees a NULL it cannot represent for the same reason.
                    if (isNullableOrLowCardinalityNullable(substituted->result_type) && !isNullableOrLowCardinalityNullable(renaming.correlated_type))
                        substituted = &dag.addFunction(function_factory.get("assumeNotNull", query_context), {substituted}, {});
                    /// The remaining difference is a lossless wrapper change or numeric widening.
                    /// The named cast also serves as the renaming alias.
                    /// Compare full type names like classifySubstitutionConversion does: `IDataType::equals` cannot
                    /// tell `Bool` from `UInt8`, and aliasing would smuggle the member's custom name into the
                    /// correlated column (e.g. `toString` would render `true` instead of `1`). The `CAST` is an
                    /// identity on the values for such storage-equal pairs.
                    if (substituted->result_type->getName() != renaming.correlated_type->getName())
                        substituted = &dag.addCast(*substituted, renaming.correlated_type, renaming.correlated_name, query_context);
                    else
                        substituted = &dag.addAlias(*substituted, renaming.correlated_name);

                    chassert(substituted->result_type->getName() == renaming.correlated_type->getName());
                    outputs.push_back(substituted);
                }

                auto result_plan = context.correlated_query_plan.extractSubplan(node);

                if (needs_prefilter)
                {
                    /// Rows whose member value is NULL or does not convert exactly to the correlated
                    /// type can never satisfy the recorded equality (a top-level AND-conjunct of an
                    /// ancestor FilterStep), so they are dropped up front. This guarantees the
                    /// default values produced by assumeNotNull for such rows never exist in any
                    /// downstream step: under filter/expression step merging and short-circuit
                    /// settings, the retained recorded equality itself is evaluated on the
                    /// not-yet-filtered rows.
                    /// The retained recorded equality would still drop these rows by itself, but
                    /// only after downstream expressions computed on the garbage values.
                    ActionsDAG filter_dag(decorrelated_plan_header->getNamesAndTypesList());
                    ActionsDAG::NodeRawConstPtrs conditions;
                    std::unordered_set<String> deduplicated_conditions;
                    for (const auto & renaming : expression_renamings)
                    {
                        if (!renaming.conversion.needs_null_prefilter)
                            continue;

                        DataTypePtr cast_target;
                        String condition_key = renaming.source->result_name;
                        if (renaming.conversion.needs_accurate_cast)
                        {
                            /// The same member may be converted to different types for different
                            /// correlated columns, so the target type is a part of the key.
                            cast_target = removeNullable(removeLowCardinality(renaming.correlated_type));
                            condition_key += '\0';
                            condition_key += cast_target->getName();
                        }
                        if (!deduplicated_conditions.insert(condition_key).second)
                            continue;

                        const ActionsDAG::Node * checked = &filter_dag.findInOutputs(renaming.source->result_name);
                        if (cast_target)
                            checked = &addAccurateCastOrNull(filter_dag, *checked, cast_target, query_context);
                        conditions.push_back(&filter_dag.addFunction(function_factory.get("isNotNull", query_context), {checked}, {}));
                    }

                    const auto * filter_condition = conditions.front();
                    if (conditions.size() > 1)
                        filter_condition = &filter_dag.addFunction(function_factory.get("and", query_context), std::move(conditions), {});

                    /// An explicit unique name: an auto-generated function name could collide with an
                    /// existing column of the subplan header.
                    String filter_column_name = "__correlated_not_null_" + context.correlated_subquery.action_node_name;
                    filter_dag.getOutputs().push_back(&filter_dag.addAlias(*filter_condition, filter_column_name));

                    auto filter_step = std::make_unique<FilterStep>(
                        result_plan.getCurrentHeader(), std::move(filter_dag), filter_column_name, /*remove_filter_column_=*/true);
                    filter_step->setStepDescription("Filter values of expressions equivalent to correlated columns that cannot match");
                    result_plan.addStep(std::move(filter_step));
                }

                auto renaming_step = std::make_unique<ExpressionStep>(result_plan.getCurrentHeader(), std::move(dag));
                renaming_step->setStepDescription("Renaming correlated columns to equivalent expressions in subquery");
                result_plan.addStep(std::move(renaming_step));
                return result_plan;
            }
        }
        QueryPlan lhs_plan = context.correlated_query_plan.extractSubplan(node);

        /// The inner subplan can have zero output columns when it only contributes cardinality (e.g. an
        /// EXISTS body reduced to a bare filter). Such a relation loses its row count on the streamed side
        /// of a join (Block::rows() == 0 with no columns), so the join would drop all rows. Add a
        /// materialized placeholder column to carry the row count across the join; it is stripped again
        /// right after the join (see below) so it stays internal to this branch.
        std::optional<String> row_marker_name;
        if (lhs_plan.getCurrentHeader()->columns() == 0)
        {
            ActionsDAG marker_dag(lhs_plan.getCurrentHeader()->getNamesAndTypesList());
            auto marker_type = make_intrusive<DataTypeUInt8>();
            auto marker_column = marker_type->createColumnConst(0, 0u);
            row_marker_name = "__correlated_subquery_row_marker_" + context.correlated_subquery.action_node_name;
            marker_dag.getOutputs() = { &marker_dag.materializeNode(marker_dag.addColumn(std::move(marker_column), marker_type, *row_marker_name)) };

            auto marker_step = std::make_unique<ExpressionStep>(lhs_plan.getCurrentHeader(), std::move(marker_dag));
            marker_step->setStepDescription("Row marker for zero-column correlated subquery body");
            lhs_plan.addStep(std::move(marker_step));
        }

        auto default_join_kind = settings[Setting::correlated_subqueries_default_join_kind];
        QueryPlan rhs_plan = buildCorrelatedDomainPlan(context);

        if (default_join_kind == DecorrelationJoinKind::LEFT)
            std::swap(lhs_plan, rhs_plan);

        auto lhs_plan_header = lhs_plan.getCurrentHeader();
        auto rhs_plan_header = rhs_plan.getCurrentHeader();

        JoinExpressionActions join_expression_actions(
            lhs_plan_header->getColumnsWithTypeAndName(),
            rhs_plan_header->getColumnsWithTypeAndName());

        NameSet output_columns;
        output_columns.insert_range(lhs_plan_header->getNames());
        output_columns.insert_range(rhs_plan_header->getNames());

        auto decorrelated_join = std::make_unique<JoinStepLogical>(
            /*left_header_=*/lhs_plan_header,
            /*right_header_=*/rhs_plan_header,
            JoinOperator(JoinKind::Cross),
            std::move(join_expression_actions),
            output_columns,
            UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>{},
            settings[Setting::join_use_nulls],
            JoinSettings(settings, context.planner_context->getQueryContext()->getJoinAnalyzeMode()),
            SortingStep::Settings(settings));
        decorrelated_join->setStepDescription("JOIN to evaluate correlated expression");
        makeInternalDecorrelationJoinUnbounded(*decorrelated_join);
        /// `query_plan_merge_filter_into_join_condition` can turn this join into an `ALL INNER` one with keys.
        auto & decorrelated_join_settings = decorrelated_join->getJoinSettings();
        if (!JoinCommon::canBeExecutedByEnabledAlgorithm(decorrelated_join_settings, JoinKind::Inner, JoinStrictness::All))
            decorrelated_join_settings.join_algorithms = {JoinAlgorithm::HASH};

        /// Add CROSS JOIN to combine data streams from left and right plans.
        QueryPlan result_plan;

        QueryPlanPtrs plans;
        plans.emplace_back(std::make_unique<QueryPlan>(std::move(lhs_plan)));
        plans.emplace_back(std::make_unique<QueryPlan>(std::move(rhs_plan)));

        result_plan.unitePlans(std::move(decorrelated_join), {std::move(plans)});

        /// Drop the row marker now that it has carried the row count across the join. It must not
        /// leave this branch: the ExpressionStep/FilterStep decorrelation handlers restore unused
        /// inputs, which would otherwise propagate the marker up to a UnionStep and make correlated
        /// UNION arms have mismatched widths. After the join the domain columns carry the row count,
        /// so removing the marker leaves at least one column and is safe.
        if (row_marker_name)
        {
            ActionsDAG drop_marker_dag(result_plan.getCurrentHeader()->getNamesAndTypesList());
            ActionsDAG::NodeRawConstPtrs kept_outputs;
            for (const auto * input : drop_marker_dag.getInputs())
                if (input->result_name != *row_marker_name)
                    kept_outputs.push_back(input);
            drop_marker_dag.getOutputs() = std::move(kept_outputs);

            auto drop_marker_step = std::make_unique<ExpressionStep>(result_plan.getCurrentHeader(), std::move(drop_marker_dag));
            drop_marker_step->setStepDescription("Drop row marker for zero-column correlated subquery body");
            result_plan.addStep(std::move(drop_marker_step));
        }

        return result_plan;
    }

    if (auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get()))
    {
        checkStepReadsByNames(*expression_step);

        /// Any correlated placeholder use in a projection expression is a use.
        collectIdentifiersUsedOutsideEqualities(
            expression_step->getExpression(), {}, context.scope_stack.back().identifiers_used_outside_equalities);

        /// Record pure renames as equivalences: an alias output is the same value as its underlying
        /// input (identical type), and equalities above a renaming step reference the renamed column
        /// (e.g. a derived table's identifier over a union output). The union-arm seeding below relies
        /// on these edges to translate such equalities to the union output names.
        for (const auto * output : expression_step->getExpression().getOutputs())
        {
            const auto * source = output;
            while (source->type == ActionsDAG::ActionType::ALIAS)
                source = source->children.front();
            if (source->type != ActionsDAG::ActionType::INPUT || source->result_name == output->result_name)
                continue;
            context.scope_stack.back().equivalence_classes.add(
                ColumnWithType{output->result_name, output->result_type},
                ColumnWithType{source->result_name, source->result_type});
        }

        auto decorrelated_query_plan = decorrelateQueryPlan(context, node->children.front());

        auto input_header = decorrelated_query_plan.getCurrentHeader();

        expression_step->decorrelate(input_header);

        decorrelated_query_plan.addStep(std::move(node->step));
        return decorrelated_query_plan;
    }
    if (auto * filter_step = typeid_cast<FilterStep *>(node->step.get()))
    {
        checkStepReadsByNames(*filter_step);

        auto * child = node->children.front();
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(child->step.get()))
        {
            /// `LATERAL` always restores: the probe sees the group alone, while the runtime `HAVING` sees a block of groups.
            if (context.correlated_subquery.kind == CorrelatedSubqueryKind::EXISTS && aggregating->getParams().keys.empty()
                && filterRejectsGroupWithoutRows(*filter_step, *aggregating))
                context.aggregates_with_rejected_empty_groups.insert(child);
        }

        const auto & dag = filter_step->getExpression();
        auto * predicate = const_cast<ActionsDAG::Node *>(&filter_step->getFilterNode());
        auto conjuncts_list = getConjunctsList(predicate);
        std::unordered_set<const ActionsDAG::Node *> recorded_equality_nodes;
        for (const auto * conjunct : conjuncts_list)
        {
            bool is_equality = conjunct->type == ActionsDAG::ActionType::FUNCTION && conjunct->function_base->getName() == "equals";
            if (is_equality)
            {
                const auto & arguments = conjunct->children;
                if (arguments.size() != 2)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Correlated subquery equality predicate must have exactly two arguments, but has {}",
                        arguments.size());

                const auto & lhs_type = arguments[0]->result_type;
                const auto & rhs_type = arguments[1]->result_type;

                /// Substitution can compensate for a nullability difference (the equality rejects NULLs),
                /// and for native-number pairs with a least supertype: for them `equals` is mathematically
                /// exact (so equivalence is transitive across a class) and accurateCastOrNull is
                /// exactness-checking. `LowCardinality` and `Nullable` are value-transparent wrappers,
                /// so only the base types decide. Anything else (Decimal vs Float, String vs
                /// FixedString, ...) has comparison semantics that are not consistent with CAST, so it
                /// is not recorded. Substitution is additionally restricted in `classifySubstitutionConversion`:
                /// float correlated bases are never substituted (signed zero), and `Bool` correlated
                /// bases only from `Bool` members (the custom name is load-bearing). Substitution also
                /// requires the identifier to have no uses outside the recorded equalities
                /// (see `identifiers_used_outside_equalities`).
                if (!isRecordableEquivalencePair(lhs_type, rhs_type))
                    continue;

                context.scope_stack.back().equivalence_classes.add(
                    ColumnWithType{arguments[0]->result_name, lhs_type},
                    ColumnWithType{arguments[1]->result_name, rhs_type});
                recorded_equality_nodes.insert(conjunct);
            }
        }
        /// An `equals` conjunct that failed the recording type guard is not an allowed consumer:
        /// its identifiers stay unsubstituted (conservative — substitution could change that
        /// equality's evaluation).
        collectIdentifiersUsedOutsideEqualities(
            dag, recorded_equality_nodes, context.scope_stack.back().identifiers_used_outside_equalities);

        auto decorrelated_query_plan = decorrelateQueryPlan(context, node->children.front());
        auto input_header = decorrelated_query_plan.getCurrentHeader();

        filter_step->decorrelate(input_header);

        decorrelated_query_plan.addStep(std::move(node->step));
        return decorrelated_query_plan;
    }
    if (auto * union_step = typeid_cast<UnionStep *>(node->step.get()))
    {
        /// Subplans must be decorrelated separately, because every subquery in the UNION step
        /// can have its own equivalence classes. The equivalence classes in one subquery
        /// should not be visible by another subquery. Example:
        ///
        /// SELECT *
        /// FROM t
        /// WHERE EXISTS (
        ///     SELECT *
        ///     FROM t1
        ///     WHERE t.x = t1.x
        ///     UNION ALL
        ///     SELECT *
        ///     FROM t2
        ///     WHERE t.x = t2.y
        /// )
        const auto & settings = context.planner_context->getQueryContext()->getSettingsRef();
        auto process_isolated_subplan = [](
            DecorrelationContext & current_context,
            QueryPlan::Node * subplan_root,
            const SharedHeader & union_output_header
        ) -> QueryPlan
        {
            /// Fresh equivalence classes: an equality inside one arm must not enable substitution in a
            /// sibling. The usage set is inherited: a use recorded by a step shared above the union
            /// receives the arm's substituted column through the union output, so it must disable
            /// substitution in every arm. The copy keeps uses discovered inside one arm local to it.
            DecorrelationScope child_scope;
            child_scope.identifiers_used_outside_equalities = current_context.scope_stack.back().identifiers_used_outside_equalities;

            /// A parent-scope equality on a union output column (e.g. `u.x = o.x` above the union)
            /// constrains each arm's rows exactly like an arm-local equality would: for the arm's rows the
            /// union output IS the arm column, and the retained parent conjunct keeps filtering after
            /// decorrelation. Seed the arm scope with the parent members translated to arm-local names so
            /// the arm can substitute; the type guard is re-checked against the traced boundary type
            /// (union type coercion may differ per arm).
            for (const auto & correlated_column_identifier : current_context.correlated_subquery.correlated_column_identifiers)
            {
                auto parent_class = current_context.scope_stack.back().equivalence_classes.getClass(
                    ColumnWithType{correlated_column_identifier, nullptr});
                if (!parent_class)
                    continue;

                DataTypePtr identifier_type;
                for (const auto & member : *parent_class)
                {
                    if (member.name == correlated_column_identifier)
                    {
                        identifier_type = member.type;
                        break;
                    }
                }
                chassert(identifier_type != nullptr);
                if (!identifier_type)
                    continue;

                for (const auto & member : *parent_class)
                {
                    if (member.name == correlated_column_identifier)
                        continue;
                    /// The union aligns arms positionally; arm headers may use different column identifiers.
                    if (!union_output_header->has(member.name))
                        continue;
                    size_t position = union_output_header->getPositionByName(member.name);
                    const auto & arm_header = subplan_root->step->getOutputHeader();
                    if (position >= arm_header->columns())
                        continue;
                    const auto & arm_column = arm_header->getByPosition(position);
                    auto traced = traceUnionColumnIntoArm(subplan_root, arm_column.name, current_context.correlated_plan_steps);
                    if (!traced)
                        continue;
                    if (!isRecordableEquivalencePair(traced->type, identifier_type))
                        continue;
                    child_scope.equivalence_classes.add(*traced, ColumnWithType{correlated_column_identifier, identifier_type});
                }
            }

            current_context.scope_stack.push_back(std::move(child_scope));
            auto decorrelated_isolated_plan = decorrelateQueryPlan(current_context, subplan_root);
            current_context.scope_stack.pop_back();
            return decorrelated_isolated_plan;
        };

        /// A UnionStep can have any number of inputs; every arm must be decorrelated.
        SharedHeaders query_plans_headers;
        QueryPlanPtrs child_plans;
        query_plans_headers.reserve(node->children.size());
        child_plans.reserve(node->children.size());
        for (auto * child : node->children)
        {
            auto decorrelated_child_plan = process_isolated_subplan(context, child, node->step->getOutputHeader());
            query_plans_headers.push_back(decorrelated_child_plan.getCurrentHeader());
            child_plans.emplace_back(std::make_unique<QueryPlan>(std::move(decorrelated_child_plan)));
        }

        Block union_common_header = buildCommonHeaderForUnion(
            query_plans_headers,
            SelectUnionMode::UNION_ALL,
            settings[Setting::use_variant_as_common_type]); // Union mode doesn't matter here
        addConvertingToCommonHeaderActionsIfNeeded(child_plans, union_common_header, query_plans_headers, context.planner_context->getQueryContext());

        union_step->updateInputHeaders(std::move(query_plans_headers));

        QueryPlan result_plan;
        result_plan.unitePlans(std::move(node->step), std::move(child_plans));

        return result_plan;
    }
    if (auto * aggeregating_step = typeid_cast<AggregatingStep *>(node->step.get()))
    {
        /// At entry the parameters are the user's — the decorrelation appends its own keys only
        /// afterwards. A correlated identifier among the user's keys or aggregate arguments is a
        /// use outside the recorded equalities.
        {
            const auto & user_params = aggeregating_step->getAggregatorParameters();
            for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
            {
                bool used = std::ranges::contains(user_params.keys, correlated_column_identifier);
                for (const auto & aggregate : user_params.aggregates)
                    used = used || std::ranges::contains(aggregate.argument_names, correlated_column_identifier);
                if (used)
                    context.scope_stack.back().identifiers_used_outside_equalities.insert(correlated_column_identifier);
            }
        }

        auto decorrelated_query_plan = decorrelateQueryPlan(context, node->children.front());
        auto input_header = decorrelated_query_plan.getCurrentHeader();

        if (aggeregating_step->isGroupingSets())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Decorrelation of GROUP BY GROUPING SETS is not supported yet");

        const auto & original_aggregator_params = aggeregating_step->getAggregatorParameters();

        Names new_keys = original_aggregator_params.keys;
        for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
        {
            new_keys.push_back(correlated_column_identifier);
        }

        AggregateDescriptions new_aggregates = original_aggregator_params.aggregates;

        /// An aggregate without user keys yields one row per outer row even over an empty input (see
        /// addMissingCorrelatedGroupsToAggregateInput). With `empty_result_for_aggregation_by_empty_set` the
        /// user asked for no row over an empty input, which is what the plain `GROUP BY correlated_columns`
        /// already produces. A scalar subquery restores them only when all its aggregates count; otherwise the missing
        /// group stays NULL.
        bool yields_row_over_empty_input = original_aggregator_params.keys.empty()
            && !original_aggregator_params.empty_result_for_aggregation_by_empty_set;
        bool restore_empty_groups = context.correlated_subquery.kind != CorrelatedSubqueryKind::SCALAR
            && yields_row_over_empty_input && !context.aggregates_with_rejected_empty_groups.contains(node);
        bool restore_empty_groups_after_aggregation = context.restores_empty_groups_of_scalar_subquery && yields_row_over_empty_input
            && node != context.aggregate_filled_after_result_join;
        if (restore_empty_groups)
        {
            String marker_name = "__correlated_aggregate_input_marker_" + context.correlated_subquery.action_node_name;
            decorrelated_query_plan = addMissingCorrelatedGroupsToAggregateInput(context, std::move(decorrelated_query_plan), marker_name);
            input_header = decorrelated_query_plan.getCurrentHeader();

            /// An identical nested combinator (`sumIfIf`) is rejected by the aggregate function factory, so
            /// the marker is folded into the filter of an aggregate that already ends with `-If` instead.
            const auto & query_context = context.planner_context->getQueryContext();
            ActionsDAG filter_dag(input_header->getNamesAndTypesList());
            const auto * marker_node = &filter_dag.findInOutputs(marker_name);
            bool has_folded_filters = false;

            auto marker_type = make_intrusive<DataTypeUInt8>();
            for (size_t aggregate_index = 0; aggregate_index < new_aggregates.size(); ++aggregate_index)
            {
                auto & aggregate = new_aggregates[aggregate_index];
                if (aggregate.function->getName().ends_with("If") && !aggregate.argument_names.empty())
                {
                    const auto & filter_type = aggregate.function->getArgumentTypes().back();
                    /// A `Nullable(Nothing)` condition passes no row, the filler rows included.
                    if (filter_type->onlyNull())
                        continue;
                    const auto & filter_node = filter_dag.findInOutputs(aggregate.argument_names.back());
                    const auto * combined = &filter_dag.addFunction(
                        FunctionFactory::instance().get("and", query_context), {&filter_node, marker_node}, {});
                    String combined_name = fmt::format("{}_{}", marker_name, aggregate_index);
                    combined = &filter_dag.addCast(*combined, filter_type, combined_name, query_context);
                    filter_dag.getOutputs().push_back(combined);
                    aggregate.argument_names.back() = combined_name;
                    has_folded_filters = true;
                    continue;
                }

                /// The factory builds the -If form with the same handling of Nullable arguments as for a user
                /// query; wrapping an already Null-adapted function by hand breaks on Nullable arguments.
                DataTypes argument_types = aggregate.function->getArgumentTypes();
                argument_types.push_back(marker_type);
                AggregateFunctionProperties properties;
                auto function_with_marker = AggregateFunctionFactory::instance().get(
                    aggregate.function->getName() + "If", NullsAction::EMPTY, argument_types, aggregate.parameters, properties);
                if (function_with_marker->getResultType()->equals(*aggregate.function->getResultType()))
                {
                    aggregate.function = std::move(function_with_marker);
                    aggregate.argument_names.push_back(marker_name);
                    continue;
                }

                /// The -If form can put the Nullable adapter outside of the function (e.g. outside of -State), which
                /// changes the result type. The -Array form nests the function itself: a filler row passes empty arrays.
                DataTypes array_argument_types;
                for (size_t argument_index = 0; argument_index < aggregate.argument_names.size(); ++argument_index)
                {
                    const auto & argument_node = filter_dag.findInOutputs(aggregate.argument_names[argument_index]);
                    const auto & array_node = filter_dag.addFunction(
                        FunctionFactory::instance().get("arrayWithConstant", query_context),
                        {marker_node, &argument_node},
                        fmt::format("{}_{}_{}", marker_name, aggregate_index, argument_index));
                    filter_dag.getOutputs().push_back(&array_node);
                    aggregate.argument_names[argument_index] = array_node.result_name;
                    array_argument_types.push_back(array_node.result_type);
                }
                auto array_function = AggregateFunctionFactory::instance().get(
                    aggregate.function->getName() + "Array", NullsAction::EMPTY, array_argument_types, aggregate.parameters, properties);
                if (!array_function->getResultType()->equals(*aggregate.function->getResultType()))
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The -Array form of aggregate function {} has result type {} instead of {}",
                        aggregate.function->getName(), array_function->getResultType()->getName(),
                        aggregate.function->getResultType()->getName());
                aggregate.function = std::move(array_function);
                has_folded_filters = true;
            }

            if (has_folded_filters)
            {
                auto filter_step = std::make_unique<ExpressionStep>(input_header, std::move(filter_dag));
                filter_step->setStepDescription("Apply the correlated aggregate input marker to the aggregate arguments");
                decorrelated_query_plan.addStep(std::move(filter_step));
                input_header = decorrelated_query_plan.getCurrentHeader();
            }
        }

        auto new_aggregator_params = original_aggregator_params.cloneWithKeysAndAggregates(
            new_keys, new_aggregates, original_aggregator_params.only_merge);

        /// The correlated columns are hidden keys: the user's `max_rows_to_group_by` would count groups over all
        /// outer rows at once instead of within one evaluation of the subquery.
        /// Without user keys one evaluation has exactly one group, so the limit can never be exceeded there and is
        /// dropped: a correlated subquery without `GROUP BY` must not throw or be truncated because of the outer rows.
        /// With a user `GROUP BY` the limit is not enforced per correlated-key partition. With `throw` it bounds the
        /// total number of groups of all evaluations, which can only throw earlier than a per-evaluation limit and
        /// never changes the result. `any` / `break` would silently drop groups of unrelated outer rows, so they are
        /// rejected.
        if (original_aggregator_params.keys.empty())
        {
            new_aggregator_params.max_rows_to_group_by = 0;
            new_aggregator_params.group_by_overflow_mode = OverflowMode::THROW;
        }
        else if (original_aggregator_params.max_rows_to_group_by != 0
            && original_aggregator_params.group_by_overflow_mode != OverflowMode::THROW)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "`group_by_overflow_mode` other than `throw` with a nonzero `max_rows_to_group_by` is not supported "
                "for `GROUP BY` in a correlated subquery, because the limit cannot be applied within one evaluation "
                "of the subquery");
        }

        auto result_step = std::make_unique<AggregatingStep>(
            std::move(input_header),
            std::move(new_aggregator_params),
            aggeregating_step->getGroupingSetsParamsList(),
            aggeregating_step->getFinal(),
            aggeregating_step->getMaxBlockSize(),
            aggeregating_step->getMaxBlockSizeForAggregationInOrder(),
            aggeregating_step->getMergeThreads(),
            aggeregating_step->getTemporaryDataMergeThreads(),
            false /*storage_has_evenly_distributed_read_*/,
            aggeregating_step->isGroupByUseNulls(),
            SortDescription{} /*sort_description_for_merging_*/,
            SortDescription{} /*group_by_sort_description_*/,
            aggeregating_step->shouldProduceResultsInBucketOrder(),
            aggeregating_step->usingMemoryBoundMerging(),
            aggeregating_step->explicitSortingRequired()
        );
        result_step->setStepDescription(*aggeregating_step);

        decorrelated_query_plan.addStep(std::move(result_step));

        if (restore_empty_groups_after_aggregation)
            decorrelated_query_plan = addMissingCorrelatedGroupsToAggregateResult(context, std::move(decorrelated_query_plan));

        return decorrelated_query_plan;
    }
    if (auto * sorting_step = typeid_cast<SortingStep *>(node->step.get()))
    {
        auto decorrelated_query_plan = decorrelateQueryPlan(context, node->children.front());
        auto input_header = decorrelated_query_plan.getCurrentHeader();

        /// Prepend correlated columns to the sort description so that sorting
        /// happens within each group of correlated values.
        SortDescription new_description;
        for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
            new_description.push_back(SortColumnDescription{correlated_column_identifier});

        for (const auto & col : sorting_step->getSortDescription())
            new_description.push_back(col);

        const auto & settings = context.planner_context->getQueryContext()->getSettingsRef();
        SortingStep::Settings sort_settings(settings);
        /// The sort runs over the combined stream of all correlated keys, so `max_rows_to_sort` / `max_bytes_to_sort`
        /// count rows of all evaluations of the subquery instead of within one of them. With `throw` this bounds the
        /// total work and can only throw earlier than a per-evaluation limit; `break` would truncate the rows of
        /// unrelated outer rows and change the result, so it is rejected.
        if (sort_settings.size_limits.hasLimits() && sort_settings.size_limits.overflow_mode != OverflowMode::THROW)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "`sort_overflow_mode` other than `throw` with nonzero `max_rows_to_sort` or `max_bytes_to_sort` is not "
                "supported for `ORDER BY` in a correlated subquery, because the limits cannot be applied within one "
                "evaluation of the subquery");

        /// Do not pass the original limit — in the decorrelated plan, the limit
        /// semantics change from "global top N" to "top N per group" which is
        /// handled by the subsequent LimitByStep.
        auto result_step = std::make_unique<SortingStep>(
            input_header,
            std::move(new_description),
            /*limit_=*/0,
            std::move(sort_settings));
        result_step->setStepDescription(*sorting_step);

        decorrelated_query_plan.addStep(std::move(result_step));
        return decorrelated_query_plan;
    }
    if (auto * limit_step = typeid_cast<LimitStep *>(node->step.get()))
    {
        if (limit_step->withTies())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Correlated subquery decorrelation does not support LIMIT ... WITH TIES");

        auto decorrelated_query_plan = decorrelateRowLimitingStepInput(context, node->children.front());
        auto input_header = decorrelated_query_plan.getCurrentHeader();

        /// Convert `LIMIT N OFFSET M` into `LIMIT N OFFSET M BY correlated_columns`.
        /// This gives us "top N per group (skipping M)" semantics after decorrelation.
        Names limit_by_columns;
        limit_by_columns.reserve(context.correlated_subquery.correlated_column_identifiers.size());
        for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
            limit_by_columns.push_back(correlated_column_identifier);

        auto result_step = std::make_unique<LimitByStep>(
            input_header,
            LimitByStep::Settings::forInternalStep(context.planner_context->getQueryContext()->getSettingsRef()),
            limit_step->getLimit(),
            limit_step->getOffset(),
            std::move(limit_by_columns),
            /// Keep draining the input after the limit is reached when the original `LIMIT` did so
            /// (for `exact_rows_before_limit` and `WITH TOTALS`).
            limit_step->alwaysReadTillEnd());
        result_step->setStepDescription("LIMIT BY for decorrelated correlated subquery");

        decorrelated_query_plan.addStep(std::move(result_step));
        return decorrelated_query_plan;
    }
    if (auto * offset_step = typeid_cast<OffsetStep *>(node->step.get()))
    {
        auto decorrelated_query_plan = decorrelateRowLimitingStepInput(context, node->children.front());
        auto input_header = decorrelated_query_plan.getCurrentHeader();

        /// A bare `OFFSET M` (without `LIMIT`) becomes `LIMIT <unbounded> OFFSET M BY correlated_columns`,
        /// which skips the first M rows of each evaluation of the subquery. `LimitByTransform` saturates
        /// `length + offset`, so the maximal length keeps every row after the offset.
        Names limit_by_columns;
        limit_by_columns.reserve(context.correlated_subquery.correlated_column_identifiers.size());
        for (const auto & correlated_column_identifier : context.correlated_subquery.correlated_column_identifiers)
            limit_by_columns.push_back(correlated_column_identifier);

        auto result_step = std::make_unique<LimitByStep>(
            input_header,
            LimitByStep::Settings::forInternalStep(context.planner_context->getQueryContext()->getSettingsRef()),
            std::numeric_limits<UInt64>::max(),
            offset_step->getOffset(),
            std::move(limit_by_columns));
        result_step->setStepDescription("OFFSET BY for decorrelated correlated subquery");

        decorrelated_query_plan.addStep(std::move(result_step));
        return decorrelated_query_plan;
    }
    if (typeid_cast<NegativeOffsetStep *>(node->step.get()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Correlated subquery decorrelation does not support a negative OFFSET");
    if (typeid_cast<FractionalOffsetStep *>(node->step.get()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Correlated subquery decorrelation does not support a fractional OFFSET");
    if (auto * delayed_creating_sets_step = typeid_cast<DelayedCreatingSetsStep *>(node->step.get()))
    {
        /** The sets this step builds are subqueries of their own: they cannot reference a correlated column,
          * which is only in scope inside the subquery body, so decorrelating the body below and rebuilding the
          * step over the result is all that is needed. The step does not change the header, and the rebuilt
          * one is turned into a `CreatingSets` step by `addPlansForSets` wherever it sits in the plan, exactly
          * as the copy `filterPushDown` makes of it is.
          *
          * A predicate like `dictGet('d', 'attr', key) >= 42` inside a correlated subquery gets one: the
          * `optimize_inverse_dictionary_lookup` rewrite turns it into a membership test against a set the pass
          * builds, and the subquery plan then carries the step that builds it.
          *
          * The analyzer rejects a correlated `IN` argument outright (`Correlated subqueries are not supported
          * as IN function arguments yet`), so a set source reaching here is not expected to be correlated.
          * Still check it - and the sets nested inside it - rather than rely on that gate: we only rebuild the
          * step over the decorrelated body, so a correlated set source would stay correlated and later be
          * optimized and executed standalone by `addPlansForSets`, hitting a `PLACEHOLDER` logical error
          * instead of this clean message.
          */
        auto reject_if_correlated = [](const QueryPlan & set_plan)
        {
            if (planHasCorrelatedExpressions(set_plan))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot decorrelate query, because a set built by the 'DelayedCreatingSets' step is correlated");
        };

        for (const auto & future_set : delayed_creating_sets_step->getSets())
        {
            if (!future_set)
                continue;

            const auto * set_source = future_set->getQueryPlan();
            if (!set_source)
                continue;

            reject_if_correlated(*set_source);
            forEachSubquerySet(
                set_source,
                [&](FutureSetFromSubquery & nested_set)
                {
                    if (const auto * nested_source = nested_set.getQueryPlan())
                        reject_if_correlated(*nested_source);
                    return true;
                });
        }

        auto decorrelated_query_plan = decorrelateQueryPlan(context, node->children.front());

        auto result_step = std::make_unique<DelayedCreatingSetsStep>(
            decorrelated_query_plan.getCurrentHeader(),
            delayed_creating_sets_step->detachSets(),
            delayed_creating_sets_step->getNetworkTransferLimits(),
            delayed_creating_sets_step->getPreparedSetsCache());
        result_step->setStepDescription(*delayed_creating_sets_step);

        decorrelated_query_plan.addStep(std::move(result_step));

        return decorrelated_query_plan;
    }
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Cannot decorrelate query, because '{}' step is not supported",
        node->step->getName());
}

void buildRenamingForScalarSubquery(
    QueryPlan & query_plan,
    const CorrelatedSubquery & correlated_subquery
)
{
    ActionsDAG dag(query_plan.getCurrentHeader()->getNamesAndTypesList());
    const auto * result_node = &dag.findInOutputs(correlated_subquery.action_node_name);

    ActionsDAG::NodeRawConstPtrs new_outputs{ result_node };
    new_outputs.reserve(correlated_subquery.correlated_column_identifiers.size() + 1);

    for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
    {
        new_outputs.push_back(&dag.addAlias(dag.findInOutputs(column_name), fmt::format("{}.{}", correlated_subquery.action_node_name, column_name)));
    }

    dag.getOutputs() = std::move(new_outputs);

    auto expression_step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(dag));
    expression_step->setStepDescription("Create renaming actions for scalar subquery");
    query_plan.addStep(std::move(expression_step));
}

void buildExistsResultExpression(
    QueryPlan & query_plan,
    const CorrelatedSubquery & correlated_subquery,
    bool project_only_correlated_columns
)
{
    ActionsDAG dag(query_plan.getCurrentHeader()->getNamesAndTypesList());
    auto result_type = make_intrusive<DataTypeUInt8>();
    auto column = result_type->createColumnConst(0, 1);
    const auto * exists_result = &dag.materializeNode(dag.addColumn(std::move(column), result_type, correlated_subquery.action_node_name));

    if (project_only_correlated_columns)
    {
        ActionsDAG::NodeRawConstPtrs new_outputs;
        new_outputs.reserve(correlated_subquery.correlated_column_identifiers.size() + 1);

        for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
        {
            new_outputs.push_back(&dag.addAlias(dag.findInOutputs(column_name), fmt::format("{}.{}", correlated_subquery.action_node_name, column_name)));
        }
        new_outputs.push_back(exists_result);

        dag.getOutputs() = std::move(new_outputs);
    }
    else
    {
        dag.addOrReplaceInOutputs(*exists_result);
    }

    auto expression_step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(dag));
    expression_step->setStepDescription("Create result for always true EXISTS expression");
    query_plan.addStep(std::move(expression_step));
}

/// For LATERAL JOIN: project the decorrelated plan to only the subquery's projection columns
/// (renamed to outer planner identifiers) and the correlated columns (renamed with prefix).
/// This bridges the gap between the subquery planner's internal identifiers and the outer
/// planner's expected column identifiers.
void buildProjectionForLateralSubquery(
    QueryPlan & query_plan,
    const CorrelatedSubquery & correlated_subquery,
    const PlannerContextPtr & planner_context
)
{
    auto * query_node = correlated_subquery.query_tree->as<QueryNode>();
    auto * union_node_ptr = correlated_subquery.query_tree->as<UnionNode>();

    if (!query_node && !union_node_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "LATERAL JOIN right side must be a QueryNode or UnionNode");

    NamesAndTypes projection_columns;
    if (query_node)
        projection_columns = query_node->getProjectionColumns();
    else
        projection_columns = union_node_ptr->computeProjectionColumns();

    const auto & table_expression_data = planner_context->getTableExpressionDataOrThrow(correlated_subquery.query_tree);

    ActionsDAG dag(query_plan.getCurrentHeader()->getNamesAndTypesList());
    auto & outputs = dag.getOutputs();

    /// Build lookup for correlated column names
    std::unordered_set<std::string_view> correlated_names(
        correlated_subquery.correlated_column_identifiers.begin(),
        correlated_subquery.correlated_column_identifiers.end());

    /// Build lookup from output node name to the DAG node.
    /// For same-named outputs the first one wins, like everywhere else in the planner
    /// (`TableExpressionData` and `projectOnlyUsedColumns` keep the first binding of a name).
    std::unordered_map<std::string, const ActionsDAG::Node *> name_to_output_node;
    for (const auto * output : outputs)
        name_to_output_node.emplace(output->result_name, output);

    ActionsDAG::NodeRawConstPtrs new_outputs;

    /// Add projection columns, renamed to outer planner identifiers.
    /// The subquery planner produces output columns with bare projection names (e.g., `id`, `amount`).
    /// The outer planner expects them with qualified identifiers (e.g., `__table2.id`, `__table2.amount`).
    /// A duplicate projection name maps to the same identifier, so it is added only once.
    std::unordered_set<std::string_view> added_projection_names;
    for (const auto & col : projection_columns)
    {
        const auto * identifier = table_expression_data.getColumnIdentifierOrNull(col.name);
        if (!identifier)
            continue; /// Column not referenced by outer query, skip

        if (!added_projection_names.insert(col.name).second)
            continue;

        auto it = name_to_output_node.find(col.name);
        if (it != name_to_output_node.end())
        {
            new_outputs.push_back(&dag.addAlias(*it->second, *identifier));
        }
    }

    /// Add correlated columns with prefix for the join condition
    for (const auto * output : outputs)
    {
        if (correlated_names.contains(output->result_name))
        {
            new_outputs.push_back(&dag.addAlias(*output,
                fmt::format("{}.{}", correlated_subquery.action_node_name, output->result_name)));
        }
    }

    dag.getOutputs() = std::move(new_outputs);

    auto expression_step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(dag));
    expression_step->setStepDescription("Project and rename LATERAL JOIN subquery columns");
    query_plan.addStep(std::move(expression_step));
}

/// Build the final logical join for LATERAL JOIN.
/// Similar to buildLogicalJoin but uses ALL strictness and includes all subquery columns.
QueryPlan buildLogicalJoinForLateral(
    const PlannerContextPtr & planner_context,
    QueryPlan input_stream_plan,
    QueryPlan decorrelated_plan,
    const CorrelatedSubquery & correlated_subquery,
    bool uses_in_memory_buffer,
    JoinKind lateral_join_kind
)
{
    auto lhs_plan_header = decorrelated_plan.getCurrentHeader();
    auto rhs_plan_header = input_stream_plan.getCurrentHeader();

    /// Reject nested correlated shapes whose correlated column is missing from the plans being joined,
    /// the same way as `buildLogicalJoin`, rather than failing with `NOT_FOUND_COLUMN_IN_BLOCK` below.
    for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
    {
        if (!rhs_plan_header->has(column_name)
            || !lhs_plan_header->has(fmt::format("{}.{}", correlated_subquery.action_node_name, column_name)))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "LATERAL JOIN is not supported yet, because the correlated column '{}' is not "
                "available in the outer query plan at this point. Available columns: {}",
                column_name,
                rhs_plan_header->dumpNames());
    }

    using ColumnNameGetter = std::function<String(const String &)>;
    ColumnNameGetter get_lhs_column_name = [&](const String & column_name) -> String {
        return fmt::format("{}.{}", correlated_subquery.action_node_name, column_name);
    };
    ColumnNameGetter get_rhs_column_name = [&](const String & column_name) -> String {
        return column_name;
    };

    auto lhs_plan = std::move(decorrelated_plan);
    auto rhs_plan = std::move(input_stream_plan);

    /// Include all columns from both sides
    NameSet output_columns;
    output_columns.insert_range(rhs_plan_header->getNames());
    output_columns.insert_range(lhs_plan_header->getNames());

    const auto & settings = planner_context->getQueryContext()->getSettingsRef();

    /// A buffered referenced input (SaveSubqueryResultToBuffer / ReadFromCommonBuffer) requires the
    /// reader to run after the writer finished, which is only guaranteed when the input stream stays
    /// on the right side of the join, so keep that layout when a buffer is created.
    if (settings[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::LEFT && !uses_in_memory_buffer)
    {
        std::swap(lhs_plan, rhs_plan);
        std::swap(lhs_plan_header, rhs_plan_header);
        std::swap(get_lhs_column_name, get_rhs_column_name);
    }

    JoinExpressionActions join_expression_actions(
        lhs_plan_header->getColumnsWithTypeAndName(),
        rhs_plan_header->getColumnsWithTypeAndName());

    VectorWithMemoryTracking<JoinActionRef> predicates;
    for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
    {
        VectorWithMemoryTracking<JoinActionRef> eq_arguments;
        eq_arguments.push_back(join_expression_actions.findNode(get_lhs_column_name(column_name), /* is_input= */ true));
        eq_arguments.push_back(join_expression_actions.findNode(get_rhs_column_name(column_name), /* is_input= */ true));
        /// The keys match an outer row to its correlated domain tuple, not the user's `=` predicate: an outer row
        /// with a `NULL` correlated value has its own evaluation of the subquery (e.g. `count()` = 0), so compare
        /// null-safely.
        auto eq_node = JoinActionRef::transform(eq_arguments, JoinActionRef::AddFunction(JoinConditionOperator::NullSafeEquals));
        predicates.push_back(std::move(eq_node));
    }

    /// Determine the physical join kind based on the LATERAL JOIN semantics:
    /// - INNER/CROSS LATERAL: use INNER join (drop outer rows without matches)
    /// - LEFT LATERAL: use LEFT or RIGHT based on decorrelation direction (preserve all outer rows)
    JoinKind join_kind_to_use = JoinKind::Inner;
    if (lateral_join_kind != JoinKind::Inner && lateral_join_kind != JoinKind::Cross)
        join_kind_to_use = (uses_in_memory_buffer || settings[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::RIGHT)
            ? JoinKind::Right : JoinKind::Left;

    /// Respect the join_use_nulls setting: when enabled (default), unmatched columns
    /// in LEFT/RIGHT joins are filled with NULLs; when disabled, with type defaults.
    bool use_nulls = settings[Setting::join_use_nulls];
    auto result_join = std::make_unique<JoinStepLogical>(
        lhs_plan_header,
        rhs_plan_header,
        JoinOperator(join_kind_to_use, JoinStrictness::All, JoinLocality::Unspecified, std::move(predicates)),
        std::move(join_expression_actions),
        output_columns,
        UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>{},
        use_nulls,
        JoinSettings(settings, planner_context->getQueryContext()->getJoinAnalyzeMode()),
        SortingStep::Settings(settings));
    result_join->setStepDescription("LATERAL JOIN");

    /// This is a user join, so its size limits still apply. As for any hash join, they limit the physical
    /// build side, which is not necessarily the lateral subquery: in the buffered layout and with the default
    /// `correlated_subqueries_default_join_kind = 'right'` it is the outer input stream (the buffered layout
    /// cannot be changed, see above). The join matches the rows of all evaluations of the
    /// subquery to all outer rows at once, so under join_overflow_mode = 'break' it could stop early and
    /// silently drop outer rows unrelated to the one that overflowed. In the buffered layout the build side
    /// is the buffered input stream, so stopping early would also let the lateral side read the buffer before
    /// its writer finished. Enforce the limits with THROW instead.
    result_join->getJoinSettings().join_overflow_mode = OverflowMode::THROW;

    /// Reordering protection for the buffered case whose layout was pinned above.
    if (uses_in_memory_buffer)
    {
        auto & join_algorithms = result_join->getJoinSettings().join_algorithms;
        /// Remove algorithms that are not compatible with in-memory buffering
        /// of correlated subquery input: the input stream must be fully evaluated
        /// before the lateral subquery side is executed.
        std::erase_if(join_algorithms, [](auto join_algorithm) { return join_algorithm != JoinAlgorithm::HASH; });
        if (join_algorithms.empty())
            join_algorithms = {JoinAlgorithm::HASH};
        /// Forbid reordering of this JOIN step. Child subplans still can be reordered and optimized.
        result_join->setOptimized();
    }
    else
    {
        /// Without the buffer the user's `join_algorithm` list is kept, unless none of its algorithms can run this join.
        auto & join_settings = result_join->getJoinSettings();
        if (!JoinCommon::canBeExecutedByEnabledAlgorithm(join_settings, join_kind_to_use, JoinStrictness::All))
            join_settings.join_algorithms = {JoinAlgorithm::HASH};
    }

    QueryPlan result_plan;

    QueryPlanPtrs plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(lhs_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(rhs_plan)));

    result_plan.unitePlans(std::move(result_join), {std::move(plans)});
    return result_plan;
}

QueryPlan buildLogicalJoin(
    const PlannerContextPtr & planner_context,
    QueryPlan input_stream_plan,
    QueryPlan decorrelated_plan,
    const CorrelatedSubquery & correlated_subquery,
    bool uses_in_memory_buffer,
    bool uses_correlated_domain
)
{
    auto lhs_plan_header = decorrelated_plan.getCurrentHeader();
    auto rhs_plan_header = input_stream_plan.getCurrentHeader();

    /// The same situation as in `decorrelateQueryPlan`, which rejects it on the path where it buffers
    /// the outer stream: for some shapes of nested correlated subqueries the correlated column is not
    /// in the plans being joined here, because decorrelation runs inside-out while the correlated
    /// inputs of an intermediate scope are injected later. Without a buffer the plan lands here
    /// instead, so reject it the same way rather than failing deep inside the join's actions DAG with
    /// `NOT_FOUND_COLUMN_IN_BLOCK`.
    for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
    {
        if (!rhs_plan_header->has(column_name)
            || !lhs_plan_header->has(fmt::format("{}.{}", correlated_subquery.action_node_name, column_name)))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Correlated subquery is not supported yet, because the correlated column '{}' is not "
                "available in the outer query plan at this point. Available columns: {}",
                column_name,
                rhs_plan_header->dumpNames());
    }

    using ColumnNameGetter = std::function<String(const String &)>;
    ColumnNameGetter get_lhs_column_name = [&](const String & column_name) -> String {
        return fmt::format("{}.{}", correlated_subquery.action_node_name, column_name);
    };
    ColumnNameGetter get_rhs_column_name = [&](const String & column_name) -> String {
        return column_name;
    };

    auto lhs_plan = std::move(decorrelated_plan);
    auto rhs_plan = std::move(input_stream_plan);

    NameSet output_columns;
    output_columns.insert_range(rhs_plan_header->getNames());
    output_columns.insert(correlated_subquery.action_node_name);

    const auto & settings = planner_context->getQueryContext()->getSettingsRef();

    /// A buffered referenced input (SaveSubqueryResultToBuffer / ReadFromCommonBuffer) requires the
    /// reader to run after the writer finished, which only JoinKind::Right guarantees, so force it when
    /// a buffer is created (the join kind does not change the result). Whether a buffer is created is
    /// decided in decorrelateQueryPlan and passed in here, so the layout always matches the actual
    /// buffer decision (issue #108521).
    if (settings[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::LEFT && !uses_in_memory_buffer)
    {
        std::swap(lhs_plan, rhs_plan);
        std::swap(lhs_plan_header, rhs_plan_header);
        std::swap(get_lhs_column_name, get_rhs_column_name);
    }

    JoinExpressionActions join_expression_actions(
        lhs_plan_header->getColumnsWithTypeAndName(),
        rhs_plan_header->getColumnsWithTypeAndName());

    VectorWithMemoryTracking<JoinActionRef> predicates;
    for (const auto & column_name : correlated_subquery.correlated_column_identifiers)
    {
        VectorWithMemoryTracking<JoinActionRef> eq_arguments;
        eq_arguments.push_back(join_expression_actions.findNode(get_lhs_column_name(column_name), /* is_input= */ true));
        eq_arguments.push_back(join_expression_actions.findNode(get_rhs_column_name(column_name), /* is_input= */ true));
        /// A `NULL` domain value has its own evaluation of the subquery, which must match the outer rows with `NULL`.
        auto key_operator = uses_correlated_domain && isNullableOrLowCardinalityNullable(eq_arguments.front().getType())
            ? JoinConditionOperator::NullSafeEquals
            : JoinConditionOperator::Equals;
        auto eq_node = JoinActionRef::transform(eq_arguments, JoinActionRef::AddFunction(key_operator));
        predicates.push_back(std::move(eq_node));
    }

    auto join_kind_to_use = (uses_in_memory_buffer || settings[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::RIGHT) ? JoinKind::Right : JoinKind::Left;

    /// The sorts of a merge join must not drop rows: an outer row would lose its subquery result, and a dropped group
    /// of a counting aggregate would be filled as an empty one (see fillEmptyGroupAfterResultJoin).
    SortingStep::Settings sorting_settings(settings);
    sorting_settings.size_limits = {};

    /// Add ANY OUTER JOIN
    auto result_join = std::make_unique<JoinStepLogical>(
        lhs_plan_header,
        rhs_plan_header,
        JoinOperator(join_kind_to_use, JoinStrictness::Any, JoinLocality::Unspecified, std::move(predicates)),
        std::move(join_expression_actions),
        output_columns,
        UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>{},
        /*join_use_nulls=*/false,
        JoinSettings(settings, planner_context->getQueryContext()->getJoinAnalyzeMode()),
        std::move(sorting_settings));
    result_join->setStepDescription("JOIN to generate result stream");
    makeInternalDecorrelationJoinUnbounded(*result_join);

    /// Reordering protection for the buffered case whose layout was forced to JoinKind::Right above.
    if (uses_in_memory_buffer)
    {
        auto & join_algorithms = result_join->getJoinSettings().join_algorithms;
        /// Remove algorithms that are not compatible with in-memory buffering
        /// of correlated subquery input.
        /// We must be sure that the input stream is fully evaluated
        /// before the correlated subquery is executed.
        std::erase_if(join_algorithms, [](auto join_algorithm) { return join_algorithm != JoinAlgorithm::HASH; });
        /// This JOIN is an internal decorrelation detail, so the user-facing `join_algorithm` list must not
        /// decide whether it can run at all: with `auto` or a merge-only list nothing would survive the filter
        /// and `chooseJoinAlgorithm` would throw `NOT_IMPLEMENTED`. Force the compatible algorithms instead.
        if (join_algorithms.empty())
            join_algorithms = {JoinAlgorithm::HASH};
        /// Forbid reordering of this JOIN step. Child subplans still can be reordered and optimized.
        result_join->setOptimized();
    }
    else
    {
        /// For the same reason, the user-facing `join_algorithm` list must not decide whether this
        /// internal join can run at all: the sort-merge algorithms cannot execute an `ANY RIGHT` join,
        /// and `partial_merge` does not do `ANY` beyond `INNER`/`LEFT`, so a correlated subquery under
        /// `join_algorithm = 'partial_merge'` used to fail with `NOT_IMPLEMENTED`. Add the algorithms
        /// that can execute the join the decorrelation just built.
        auto & join_settings = result_join->getJoinSettings();
        if (!JoinCommon::canBeExecutedByEnabledAlgorithm(join_settings, join_kind_to_use, JoinStrictness::Any))
            join_settings.join_algorithms = {JoinAlgorithm::HASH};
    }

    QueryPlan result_plan;

    QueryPlanPtrs plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(lhs_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(rhs_plan)));

    result_plan.unitePlans(std::move(result_join), {std::move(plans)});
    return result_plan;
}

Planner buildPlannerForCorrelatedSubquery(
    const PlannerContextPtr & planner_context,
    const CorrelatedSubquery & correlated_subquery,
    const SelectQueryOptions & select_query_options
)
{
    auto subquery_options = select_query_options.subquery();
    auto global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    /// Register table expression data for correlated columns sources in the global context.
    /// Table expression data would be reused because it can't be initialized
    /// during plan construction for correlated subquery.
    global_planner_context->collectTableExpressionDataForCorrelatedColumns(correlated_subquery.query_tree, planner_context);

    Planner subquery_planner(
        correlated_subquery.query_tree,
        subquery_options,
        std::move(global_planner_context));
    subquery_planner.buildQueryPlanIfNeeded();

    return subquery_planner;
}

void addStepForResultRenaming(
    const CorrelatedSubquery & correlated_subquery,
    QueryPlan & correlated_subquery_plan,
    const PlannerContextPtr & planner_context
)
{
    const auto & header = correlated_subquery_plan.getCurrentHeader();
    const auto & subquery_result_columns = header->getColumnsWithTypeAndName();

    if (subquery_result_columns.size() != 1)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected to get only 1 result column of correlated subquery, but got {}",
            subquery_result_columns.size());

    const auto & result_column = subquery_result_columns[0];
    auto expected_result_type = correlated_subquery.query_tree->getResultType();
    /// Scalar correlated subquery must return nullable result. See method `QueryNode::getResultType()` for details.
    const auto & result_type = result_column.type;
    if (!expected_result_type->equals(*makeNullableOrLowCardinalityNullableSafe(
            isNullableOrLowCardinalityNullable(result_type) ? result_type : removeSimpleAggregateFunction(result_type))))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected {} as correlated subquery result, but got {}",
            expected_result_type->getName(),
            result_column.type->getName());

    ActionsDAG dag(subquery_result_columns);

    const ActionsDAG::Node * result_node = nullptr;
    if (!expected_result_type->equals(*result_column.type))
    {
        result_node = &dag.addCast(
            *dag.getOutputs()[0],
            expected_result_type,
            correlated_subquery.action_node_name,
            planner_context->getQueryContext());
    }
    else
    {
        result_node = &dag.addAlias(*dag.getOutputs()[0], correlated_subquery.action_node_name);
    }

    dag.getOutputs() = { result_node };

    auto expression_step = std::make_unique<ExpressionStep>(header, std::move(dag));
    expression_step->setStepDescription("Create correlated subquery result alias");
    correlated_subquery_plan.addStep(std::move(expression_step));
}

}

/* Build query plan for correlated subquery using decorrelation algorithm
 * on top of relational algebra operators proposed by TU Munich researchers
 * Thomas Neumann and Alfons Kemper.
 *
 * Original research paper "Unnesting Arbitrary Queries": https://cs.emis.de/LNI/Proceedings/Proceedings241/383.pdf
 * See also a follow-up paper, "Improving Unnesting of Complex Queries": https://dl.gi.de/items/b9df4765-d1b0-4267-a77c-4ce4ab0ee62d
 *
 * NOTE: ClickHouse does not explicitly build SQL query into relational algebra expression.
 * Instead, it produces a query plan where almost every step has an analog from relational algebra.
 * This function implements a decorrelation algorithm using the ClickHouse query plan.
 *
 * TODO: Support decorrelation of all kinds of query plan steps.
 */
void buildQueryPlanForCorrelatedSubquery(
    const PlannerContextPtr & planner_context,
    QueryPlan & query_plan,
    const CorrelatedSubquery & correlated_subquery,
    const SelectQueryOptions & select_query_options)
{
    auto * query_node = correlated_subquery.query_tree->as<QueryNode>();  /// NOLINT(clang-analyzer-deadcode.DeadStores)
    auto * union_node = correlated_subquery.query_tree->as<UnionNode>();  /// NOLINT(clang-analyzer-deadcode.DeadStores)
    chassert(query_node != nullptr && query_node->isCorrelated() || union_node != nullptr && union_node->isCorrelated());

    switch (correlated_subquery.kind)
    {
        case DB::CorrelatedSubqueryKind::SCALAR:
        {
            Planner subquery_planner = buildPlannerForCorrelatedSubquery(planner_context, correlated_subquery, select_query_options);
            /// Logical plan for correlated subquery
            auto & correlated_query_plan = subquery_planner.getQueryPlan();

            addStepForResultRenaming(correlated_subquery, correlated_query_plan, planner_context);

            /// Mark all query plan steps if they or their subplans contain usage of correlated subqueries.
            /// It's needed to identify the moment when dependent join can be replaced by CROSS JOIN.
            auto correlated_step_map = buildCorrelatedPlanStepMap(correlated_query_plan);

            auto correlated_plan = std::move(subquery_planner).extractQueryPlan();
            /// Propagate interpreter contexts (e.g. for table functions like `url()`) to the parent plan,
            /// so they stay alive after decorrelation destroys the correlated plan, and the decision
            /// contexts, so they follow the parent's distributed-plan decision.
            query_plan.takeContextsFrom(correlated_plan);

            DecorrelationContext context{
                .correlated_subquery = correlated_subquery,
                .planner_context = planner_context,
                .query_plan = std::move(query_plan),
                .correlated_query_plan = std::move(correlated_plan),
                .correlated_plan_steps = std::move(correlated_step_map),
                .scope_stack = { DecorrelationScope{} }
            };

            const auto * counting_aggregate = findCountingAggregateOfScalarSubqueryResult(context);
            context.restores_empty_groups_of_scalar_subquery = canRestoreEmptyGroupsOfScalarSubquery(context, counting_aggregate);
            if (context.restores_empty_groups_of_scalar_subquery)
                context.aggregate_filled_after_result_join = counting_aggregate;
            auto decorrelated_plan = decorrelateQueryPlan(context, context.correlated_query_plan.getRootNode());
            buildRenamingForScalarSubquery(decorrelated_plan, correlated_subquery);

            /// Use LEFT OUTER JOIN to produce the result plan.
            query_plan = buildLogicalJoin(
                planner_context,
                std::move(context.query_plan),
                std::move(decorrelated_plan),
                correlated_subquery,
                context.uses_in_memory_buffer,
                context.uses_correlated_domain);
            if (context.aggregate_filled_after_result_join)
                fillEmptyGroupAfterResultJoin(query_plan, correlated_subquery, planner_context->getQueryContext());
            break;
        }
        case CorrelatedSubqueryKind::EXISTS:
        {
            Planner subquery_planner = buildPlannerForCorrelatedSubquery(planner_context, correlated_subquery, select_query_options);
            /// Logical plan for correlated subquery
            auto & correlated_query_plan = subquery_planner.getQueryPlan();

            /// For EXISTS expression we can remove plan steps that doesn't change the number of result rows.
            /// It may also result in non-correlated subquery plan
            /// Example:
            /// SELECT * FROM numbers(1) WHERE EXISTS (SELECT a = number FROM table)
            if (optimizePlanForExists(correlated_query_plan, /*is_correlated=*/true))
            {
                /// Subquery always produces at least 1 row.
                buildExistsResultExpression(query_plan, correlated_subquery, /*project_only_correlated_columns=*/false);
                return;
            }

            /// Mark all query plan steps if they or their subplans contain usage of correlated subqueries.
            /// It's needed to identify the moment when dependent join can be replaced by CROSS JOIN.
            auto correlated_step_map = buildCorrelatedPlanStepMap(correlated_query_plan);

            auto correlated_plan = std::move(subquery_planner).extractQueryPlan();
            /// Propagate interpreter contexts (e.g. for table functions like `url()`) to the parent plan,
            /// so they stay alive after decorrelation destroys the correlated plan, and the decision
            /// contexts, so they follow the parent's distributed-plan decision.
            query_plan.takeContextsFrom(correlated_plan);

            DecorrelationContext context{
                .correlated_subquery = correlated_subquery,
                .planner_context = planner_context,
                .query_plan = std::move(query_plan),
                .correlated_query_plan = std::move(correlated_plan),
                .correlated_plan_steps = std::move(correlated_step_map),
                .scope_stack = { DecorrelationScope{} }
            };

            auto decorrelated_plan = decorrelateQueryPlan(context, context.correlated_query_plan.getRootNode());
            /// Add a 'exists(<table expression id>)' expression that is always true.
            buildExistsResultExpression(decorrelated_plan, correlated_subquery, /*project_only_correlated_columns=*/true);

            /// Use LEFT OUTER JOIN to produce the result plan.
            /// If there's no corresponding rows from the right side, 'exists(<table expression id>)' would be replaced by default value (false).
            query_plan = buildLogicalJoin(
                planner_context,
                std::move(context.query_plan),
                std::move(decorrelated_plan),
                correlated_subquery,
                context.uses_in_memory_buffer,
                context.uses_correlated_domain);
            break;
        }
        case CorrelatedSubqueryKind::LATERAL_JOIN:
        {
            Planner subquery_planner = buildPlannerForCorrelatedSubquery(planner_context, correlated_subquery, select_query_options);
            auto & correlated_query_plan = subquery_planner.getQueryPlan();

            auto correlated_step_map = buildCorrelatedPlanStepMap(correlated_query_plan);

            auto correlated_plan = std::move(subquery_planner).extractQueryPlan();
            /// Propagate interpreter contexts (e.g. for table functions like `url()`) to the parent plan,
            /// so they stay alive after decorrelation destroys the correlated plan, and the decision
            /// contexts, so they follow the parent's distributed-plan decision.
            query_plan.takeContextsFrom(correlated_plan);

            DecorrelationContext context{
                .correlated_subquery = correlated_subquery,
                .planner_context = planner_context,
                .query_plan = std::move(query_plan),
                .correlated_query_plan = std::move(correlated_plan),
                .correlated_plan_steps = std::move(correlated_step_map),
                .scope_stack = { DecorrelationScope{} }
            };

            auto decorrelated_plan = decorrelateQueryPlan(context, context.correlated_query_plan.getRootNode());

            /// Project to only needed columns and rename to outer planner identifiers
            buildProjectionForLateralSubquery(decorrelated_plan, correlated_subquery, planner_context);

            /// Use ALL OUTER JOIN to produce the result plan (LATERAL can return multiple rows per left row)
            query_plan = buildLogicalJoinForLateral(
                planner_context,
                std::move(context.query_plan),
                std::move(decorrelated_plan),
                correlated_subquery,
                context.uses_in_memory_buffer,
                correlated_subquery.lateral_join_kind);
            break;
        }
    }
}

}
