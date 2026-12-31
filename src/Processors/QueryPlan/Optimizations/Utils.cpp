#include "config.h"

#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/IColumn.h>
#include <Core/InterpolateDescription.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BroadcastReceiveStep.h>
#include <Processors/QueryPlan/BroadcastSendStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherReceiveStep.h>
#include <Processors/QueryPlan/GatherSendStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LazyReadReplacingFinalStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromQueryResultCacheStep.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ShuffleReceiveStep.h>
#include <Processors/QueryPlan/ShuffleSendStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Storages/StorageMerge.h>

#include <algorithm>
#include <optional>
#include <utility>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB
{

bool isPassthroughActions(const ActionsDAG & actions_dag)
{
    return actions_dag.getOutputs() == actions_dag.getInputs() && actions_dag.trivial();
}

template <typename Step, typename ...Args>
bool makeExpressionNodeOnTopOfImpl(
    QueryPlan::Node & node, ActionsDAG actions_dag, QueryPlan::Nodes & nodes,
    DescriptionHolderPtr step_description, Args && ...args)
{
    const auto & header = node.step->getOutputHeader();
    if (!header && !actions_dag.getInputs().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create ExpressionStep on top of node without header, dag: {}", actions_dag.dumpDAG());

    QueryPlanStepPtr step = std::make_unique<Step>(header, std::move(actions_dag), std::forward<Args>(args)...);

    if (step_description)
        step_description->setStepDescription(*step);

    auto * new_node = &nodes.emplace_back(std::move(node));
    node = QueryPlan::Node{std::move(step), {new_node}};
    return true;
}

bool makeExpressionNodeOnTopOf(QueryPlan::Node & node, ActionsDAG actions_dag, QueryPlan::Nodes & nodes, DescriptionHolderPtr step_description)
{
    return makeExpressionNodeOnTopOfImpl<ExpressionStep>(node, std::move(actions_dag), nodes, std::move(step_description));
}

bool makeFilterNodeOnTopOf(
    QueryPlan::Node & node, ActionsDAG actions_dag, const String & filter_column_name, bool remove_filer,
    QueryPlan::Nodes & nodes, DescriptionHolderPtr step_description)
{
    if (filter_column_name.empty())
        return makeExpressionNodeOnTopOfImpl<ExpressionStep>(node, std::move(actions_dag), nodes, std::move(step_description));
    return makeExpressionNodeOnTopOfImpl<FilterStep>(node, std::move(actions_dag), nodes, std::move(step_description), filter_column_name, remove_filer);
}

namespace QueryPlanOptimizations
{

FilterResult getFilterResult(const ColumnWithTypeAndName & column)
{
    if (!column.column)
        return FilterResult::UNKNOWN;

    if (!column.type->canBeUsedInBooleanContext())
        return FilterResult::UNKNOWN;

    return column.column->getBool(0) ? FilterResult::TRUE : FilterResult::FALSE;
}

bool canProduceTotals(QueryPlan::Node & root)
{
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        auto * step = node->step.get();

        /// `ReadFromMerge` builds its nested plans when asked, so it is not asked and is assumed to produce totals.
        if (typeid_cast<const TotalsHavingStep *>(step) || typeid_cast<const ReadFromMerge *>(step))
            return true;
        if (const auto * remote = typeid_cast<const ReadFromRemote *>(step); remote && remote->hasTotals())
            return true;
        if (const auto * cache = typeid_cast<const ReadFromQueryResultCacheStep *>(step); cache && cache->hasTotals())
            return true;

        /// An aggregation drops the totals of its input.
        if (typeid_cast<const AggregatingStep *>(step) || typeid_cast<const MergingAggregatedStep *>(step))
            continue;

        for (auto * child : node->children)
            stack.push_back(child);

        /// `LazyReadReplacingFinalStep` builds its nested plan when asked; it reads one source without totals.
        if (typeid_cast<const LazyReadReplacingFinalStep *>(step))
            continue;
        for (auto * child_plan : step->getChildPlans(/*for_explain=*/ false))
            if (child_plan)
                stack.push_back(child_plan->getRootNode());
    }
    return false;
}

bool readsExchange(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        const auto * step = node->step.get();
        if (typeid_cast<const GatherReceiveStep *>(step) || typeid_cast<const ShuffleReceiveStep *>(step)
            || typeid_cast<const BroadcastReceiveStep *>(step))
            return true;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return false;
}

bool isExchangeEndpointStep(const IQueryPlanStep & step)
{
    return typeid_cast<const ShuffleSendStep *>(&step) || typeid_cast<const GatherSendStep *>(&step)
        || typeid_cast<const BroadcastSendStep *>(&step) || typeid_cast<const ShuffleReceiveStep *>(&step)
        || typeid_cast<const GatherReceiveStep *>(&step) || typeid_cast<const BroadcastReceiveStep *>(&step);
}

static bool isNotReadySetColumn(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::COLUMN || !node.column)
        return false;

    const ColumnSet * column_set = checkAndGetColumn<const ColumnSet>(&node.column->getDataColumn());
    if (!column_set)
        return false;

    auto future_set = column_set->getData();
    return !future_set || !future_set->get();
}

bool dagContainsNonReadySet(const ActionsDAG & dag)
{
    for (const auto & node : dag.getNodes())
    {
        if (isNotReadySetColumn(node))
            return true;
    }
    return false;
}

bool canHoistGatherThroughStep(const IQueryPlanStep & step)
{
    const ActionsDAG * dag = nullptr;
    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        dag = &expression->getExpression();
    else if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        dag = &filter->getExpression();
    else if (!typeid_cast<const BuildRuntimeFilterStep *>(&step))
        return false;

    /// Per-block functions (rowNumberInAllBlocks, blockNumber, nowInBlock, ...) depend on the whole block
    /// stream; below a gather they would run per shard and produce different values.
    return !(dag && dagContainsNonDeterministicFunction(*dag));
}

bool dagContainsNonDeterministicFunction(const ActionsDAG & dag)
{
    /// We are interested in functions that are non-deterministic *within* a single query --
    /// i.e. functions whose per-row output cannot be predicted from a single plan-time
    /// evaluation. `rand`, `rowNumberInAllBlocks`, `blockNumber`, `nowInBlock` etc. fall in
    /// this group. Functions like `now`/`today`/`yesterday`/`currentUser` are not
    /// deterministic across queries (`isDeterministic() == false`) but they return the same
    /// value for all rows in a single query (`isDeterministicInScopeOfQuery() == true`), so
    /// the optimizer can soundly use their plan-time value and they should NOT block the
    /// JOIN-conversion rewrite.
    /// The walk also looks inside the lambdas of the DAG - a non-deterministic call that depends on a
    /// lambda argument lives in the lambda's own `ActionsDAG`, not in this one - which is what
    /// `allNodeFunctions` covers, including a lambda that constant folding turned into a `COLUMN` node.
    for (const auto & node : dag.getNodes())
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); }))
            return true;
    return false;
}

bool hasExchange(const QueryPlan::Node & root)
{
    checkStackSize();
    return dynamic_cast<const LogicalExchangeStep *>(root.step.get())
        || std::ranges::any_of(root.children, [](const auto * child) { return hasExchange(*child); });
}

bool dagGivesSameValuesOnEachServer(const ActionsDAG & dag)
{
    /// A folded constant is a COLUMN node, and the plan carries its value. The value of `__getScalar` goes with the plan too.
    /// A runtime filter can pass other rows on each server, but only rows that the join above drops.
    const auto has_same_values = [](const IFunctionBase & function)
    {
        const auto name = function.getName();
        return function.isDeterministic() || name == "__getScalar" || name == "__applyFilter";
    };
    return !dagContainsNonDeterministicFunction(dag)
        && std::ranges::all_of(dag.getNodes(), [&](const auto & node) { return allNodeFunctions(node, has_same_values); });
}

bool anyExpressionOfStep(const IQueryPlanStep & step, const std::function<bool(const ActionsDAG &)> & predicate)
{
    if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        return predicate(filter->getExpression());
    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        return predicate(expression->getExpression());
    /// The `ON` conditions, the residual filter and the actions after the join are nodes of this one DAG.
    if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
        return predicate(join->getActionsDAG());
    if (const auto * totals_having = typeid_cast<const TotalsHavingStep *>(&step))
        return totals_having->getActions() && predicate(*totals_having->getActions());
    if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
        return array_join->getElementFilter() && predicate(*array_join->getElementFilter());
    if (const auto * limit_range = typeid_cast<const LimitRangeStep *>(&step))
        return predicate(limit_range->getConditions());
    if (const auto * filling = typeid_cast<const FillingStep *>(&step))
        return filling->getInterpolateDescription() && predicate(filling->getInterpolateDescription()->actions);
    if (const auto * read = dynamic_cast<const SourceStepWithFilter *>(&step))
    {
        const auto row_level_filter = read->getRowLevelFilter();
        const auto prewhere = read->getPrewhereInfo();
        return (row_level_filter && predicate(row_level_filter->actions)) || (prewhere && predicate(prewhere->prewhere_actions));
    }
    return false;
}

bool dependsOnRowsOfTask(const IQueryPlanStep & step)
{
    if (anyExpressionOfStep(step, dagContainsNonDeterministicFunction))
        return true;
    /// A read computes a column from its `DEFAULT` in the parts that lack the column. This is not an expression of the step.
    const auto * read = typeid_cast<const ReadFromMergeTree *>(&step);
    return read && read->computesColumnsNonDeterministically(DeterminismScope::OneQuery);
}

bool givesSameRowsInEachRun(const SourceStepWithFilter & read)
{
    const auto * merge_tree_read = typeid_cast<const ReadFromMergeTree *>(&read);
    if (merge_tree_read && merge_tree_read->computesColumnsNonDeterministically())
        return false;

    const auto prewhere = read.getPrewhereInfo();
    if (prewhere && !dagGivesSameValuesOnEachServer(prewhere->prewhere_actions))
        return false;
    const auto row_level_filter = read.getRowLevelFilter();
    return !row_level_filter || dagGivesSameValuesOnEachServer(row_level_filter->actions);
}

bool givesSameRowsInEachRun(const JoinStepLogical & join)
{
    const auto & join_operator = join.getJoinOperator();
    switch (join_operator.strictness)
    {
        case JoinStrictness::Any:
        case JoinStrictness::RightAny:
        case JoinStrictness::Asof:
            return false;
        case JoinStrictness::Semi:
        {
            /// The columns of the other input have the values of any one of the rows that match.
            const auto & other_input = join.getInputHeaders().at(isLeft(join_operator.kind) ? 1 : 0);
            ActionsDAG::NodeRawConstPtrs outputs;
            for (const auto * output : join.getActionsDAG().getOutputs())
                if (join.getOutputHeader()->has(output->result_name))
                    outputs.push_back(output);
            const auto used_columns = ActionsDAG::cloneSubDAG(outputs, /*remove_aliases=*/ false).getRequiredColumnsNames();
            if (std::ranges::any_of(used_columns, [&](const auto & name) { return other_input->has(name); }))
                return false;
            break;
        }
        default:
            break;
    }
    return dagGivesSameValuesOnEachServer(join.getActionsDAG());
}

bool hashBringsMatchingRowsTogether(const JoinStepLogical & join, const DataTypePtr & left_key, const DataTypePtr & right_key)
{
    /// Values that the join does not compare exactly can match with different hashes, such as a `FixedString` and a
    /// `String` (`'a\0\0'` and `'a'`).
    if (!JoinCommon::isExactJoinKeyEquality(left_key, right_key))
        return false;

    /// A merge join compares the values, so it finds a match for two `NaN` with different bits, or for `-0.` and `0.`.
    /// A hash join compares the bits, as the hash of the exchange does.
    const auto is_merge = [](JoinAlgorithm algorithm)
    {
        return algorithm == JoinAlgorithm::FULL_SORTING_MERGE || algorithm == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE
            || algorithm == JoinAlgorithm::PARTIAL_MERGE || algorithm == JoinAlgorithm::PREFER_PARTIAL_MERGE
            || algorithm == JoinAlgorithm::AUTO;
    };
    const auto planned_algorithm = join.getPlannedAlgorithm();
    const bool can_be_merge = std::ranges::any_of(join.getJoinSettings().join_algorithms, is_merge)
        || (planned_algorithm && is_merge(*planned_algorithm));
    return !can_be_merge || (!keyTypeBreaksHashSharding(*left_key) && !keyTypeBreaksHashSharding(*right_key));
}

namespace
{

/// True when the function does not read the value stored under a null map.
bool valueUnderNullMapIsNotRead(const IFunctionBase & function)
{
    /// `allNodeFunctions` carries a predicate to a lambda's wrapper but not into its body.
    if (const auto * expression = typeid_cast<const FunctionExpression *>(&function))
        return !dagReadsUnspecifiedValueUnderNull(expression->getAcionsDAG());
    if (const auto * capture = typeid_cast<const FunctionCapture *>(&function))
        return !dagReadsUnspecifiedValueUnderNull(capture->getAcionsDAG());
#if USE_EMBEDDED_COMPILER
    /// A JIT-compiled expression is named after its dump, not after the functions compiled into it.
    if (const auto * compiled = ActionsDAG::getCompiledFunctions(function))
        return std::ranges::all_of(*compiled, [](const FunctionBasePtr & nested) { return valueUnderNullMapIsNotRead(*nested); });
#endif

    if (function.getName() != "assumeNotNull")
        return true;

    /// `LowCardinality(Nullable(T))` keeps every NULL at the dictionary entry holding the type default,
    /// so there the value is the same one a constant fold produces; only plain `Nullable(T)` can differ.
    const auto & argument_types = function.getArgumentTypes();
    return argument_types.empty() || !argument_types.front()->isNullable();
}

}

bool nodeReadsUnspecifiedValueUnderNull(const ActionsDAG::Node * root)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack{root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;
        if (!allNodeFunctions(*node, valueUnderNullMapIsNotRead))
            return true;
        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
    return false;
}

bool nodeFunctionReadsUnspecifiedValueUnderNull(const ActionsDAG::Node & node)
{
    return !allNodeFunctions(node, valueUnderNullMapIsNotRead);
}

bool dagReadsUnspecifiedValueUnderNull(const ActionsDAG & dag)
{
    /// `assumeNotNull` returns the value stored under the null map, and for a NULL that value is
    /// unspecified: a constant fold leaves the nested type default there, while a per-row evaluation
    /// leaves whatever the computation produced.
    for (const auto & node : dag.getNodes())
        if (!allNodeFunctions(node, valueUnderNullMapIsNotRead))
            return true;
    return false;
}

bool isSensitiveToEvaluationCount(const ActionsDAG & dag)
{
    auto is_insensitive = [](const IFunctionBase & function)
    {
        return function.isDeterministicInScopeOfQuery() && !function.isStateful() && !function.hasObservableSideEffects();
    };

    /// A lambda without captures is constant-folded into a `COLUMN` node holding a `ColumnFunction`, which
    /// hides the functions of its body from a plain scan over the function nodes; `allNodeFunctions`
    /// descends into it.
    for (const auto & node : dag.getNodes())
    {
        if (!allNodeFunctions(node, is_insensitive))
            return true;
    }

    return false;
}

namespace
{

/// Names of the outputs of `dag` computed from an input that `is_marked_input` accepts.
template <typename IsMarkedInput>
NameSet outputsReadingMarkedInputs(const ActionsDAG & dag, IsMarkedInput && is_marked_input)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, bool> marked;
    VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, bool>> stack;
    for (const auto * output : dag.getOutputs())
        stack.emplace_back(output, false);

    while (!stack.empty())
    {
        auto [node, expanded] = stack.back();
        stack.pop_back();

        if (marked.contains(node))
            continue;

        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            marked.emplace(node, is_marked_input(*node));
            continue;
        }

        if (!expanded)
        {
            stack.emplace_back(node, true);
            for (const auto * child : node->children)
                if (!marked.contains(child))
                    stack.emplace_back(child, false);
            continue;
        }

        marked.emplace(node, std::ranges::any_of(node->children, [&](const auto * child) { return marked.at(child); }));
    }

    NameSet result;
    for (const auto * output : dag.getOutputs())
        if (marked.at(output))
            result.insert(output->result_name);
    return result;
}

}

ConstantColumns collectConstantColumns(const QueryPlan::Node & root)
{
    ConstantColumns result;
    static const NameSet no_columns;
    auto constant_columns_of = [&](const QueryPlan::Node * node) -> const NameSet &
    {
        auto it = result.find(node);
        return it == result.end() ? no_columns : it->second;
    };

    UnorderedSetWithMemoryTracking<const QueryPlan::Node *> visited;
    VectorWithMemoryTracking<std::pair<const QueryPlan::Node *, bool>> stack{{&root, false}};
    while (!stack.empty())
    {
        auto [node, expanded] = stack.back();
        stack.pop_back();

        if (!expanded)
        {
            if (!visited.insert(node).second)
                continue;
            stack.emplace_back(node, true);
            for (const auto * child : node->children)
                stack.emplace_back(child, false);
            continue;
        }

        NameSet constants;
        const auto * step = node->step.get();
        if (step && step->hasOutputHeader())
            for (const auto & column : *step->getOutputHeader())
                if (column.column && isColumnConst(*column.column))
                    constants.insert(column.name);

        const ActionsDAG * dag = nullptr;
        if (const auto * filter = typeid_cast<const FilterStep *>(step))
            dag = &filter->getExpression();
        else if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
            dag = &expression->getExpression();

        const auto * join = typeid_cast<const JoinStepLogical *>(step);
        if (dag && node->children.size() == 1)
        {
            const auto & below = constant_columns_of(node->children.front());
            constants.merge(outputsReadingMarkedInputs(*dag, [&](const auto & input) { return below.contains(input.result_name); }));

            /// A name the DAG neither produces nor consumes is forwarded by `ActionsDAG::updateHeader`.
            NameSet known_columns;
            for (const auto * output : dag->getOutputs())
                known_columns.insert(output->result_name);
            for (const auto * input : dag->getInputs())
                known_columns.insert(input->result_name);
            for (const auto & name : below)
                if (!known_columns.contains(name))
                    constants.insert(name);
        }
        else if (join && node->children.size() == 2)
        {
            const auto & left = constant_columns_of(node->children[0]);
            const auto & right = constant_columns_of(node->children[1]);
            constants.merge(outputsReadingMarkedInputs(
                join->getActionsDAG(),
                [&](const auto & input)
                {
                    JoinActionRef ref(&input, join->getExpressionActions());
                    return (ref.fromLeft() && left.contains(input.result_name)) || (ref.fromRight() && right.contains(input.result_name));
                }));
        }
        else
        {
            for (const auto * child : node->children)
            {
                const auto & below = constant_columns_of(child);
                constants.insert(below.begin(), below.end());
            }
        }

        result[node] = std::move(constants);
    }
    return result;
}

FilterResult filterResultForNotMatchedRows(
    const ActionsDAG & filter_dag,
    const String & filter_column_name,
    const Block & input_stream_header,
    bool allow_unknown_function_arguments,
    const QueryPlan::Node * side_node
)
{
    /// `ActionsDAG::evaluatePartialResult` (called below) routes every function node through
    /// `IFunction::executeImplDryRun` with `input_rows_count=1`. For functions that are not
    /// deterministic within a single query (`rand`, `nowInBlock`, `rowNumberInAllBlocks`,
    /// `blockNumber`, ...) this single dry-run row is not representative of the runtime
    /// behaviour: at runtime each row may produce a different value. Functions like `now` /
    /// `today` / `currentUser` are not deterministic across queries but ARE deterministic
    /// within a single query (`isDeterministicInScopeOfQuery() == true`), so their plan-time
    /// value is faithful for all rows and they do NOT trip the guard below.
    ///
    /// Even with a fully-initialized dry-run output (e.g. `rowNumberInAllBlocks::executeImplDryRun`
    /// returning `[0]`), a filter such as `rowNumberInAllBlocks() = 1` evaluates to FALSE on the
    /// dry-run row but TRUE for the second runtime row. Without this guard the JOIN-conversion
    /// optimizer (`tryConvertAnyOuterJoinToInnerJoin` /
    /// `tryConvertAnyJoinToSemiOrAntiJoin`) concludes the filter is always FALSE for not-matched
    /// rows and silently converts `ANY OUTER JOIN` to `INNER`/`SEMI`/`ANTI`, dropping rows that
    /// would have survived. Bail out to `UNKNOWN` so the JOIN is left unchanged.
    if (dagContainsNonDeterministicFunction(filter_dag))
        return FilterResult::UNKNOWN;

    ActionsDAG::IntermediateExecutionResult filter_input;

    /// A set that is not built yet is an unknown argument: `in` must never be dry-run on it (that yields a fake 0).
    for (const auto & node : filter_dag.getNodes())
    {
        if (isNotReadySetColumn(node))
            filter_input.emplace(&node, ColumnWithTypeAndName{nullptr, node.result_type, node.result_name});
    }

    /// Create constant columns with default values for inputs of the filter DAG
    for (const auto * input : filter_dag.getInputs())
    {
        if (!input_stream_header.has(input->result_name))
            continue;

        if (input->column)
        {
            /// ActionsDAG::addColumn normalizes ColumnConst to size 0; expand to size 1
            /// because evaluatePartialResult is called below with input_rows_count == 1.
            ColumnPtr constant_column = ColumnConst::create(input->column->getDataColumnPtr(), 1);
            auto constant_column_with_type_and_name = ColumnWithTypeAndName{constant_column, input->result_type, input->result_name};
            filter_input.emplace(input, std::move(constant_column_with_type_and_name));
            continue;
        }

        /// A not-matched row holds the column's own default (`Date32`: 1970-01-01, not `getDefault`'s
        /// 1900-01-01), and where default insertion is not trivial no probe is guaranteed faithful.
        if (!input->result_type->isDefaultInsertTrivial())
            continue;

        auto constant_column = createColumnConstWithDefaultValue(input->result_type->createColumn());
        auto constant_column_with_type_and_name = ColumnWithTypeAndName{std::move(constant_column), input->result_type, input->result_name};
        filter_input.emplace(input, std::move(constant_column_with_type_and_name));
    }

    const auto * filter_node = filter_dag.tryFindInOutputs(filter_column_name);
    if (!filter_node)
        return FilterResult::UNKNOWN;

    /// Not-matched rows reach the filter as full columns, but a constant of this side may stay constant after the rewrite.
    ActionsDAG::NodeRawConstPtrs readers;
    auto full_input = filter_input;
    std::optional<NameSet> side_constants;
    for (const auto * input : ActionsDAG::getInputsReadByRepresentation(*filter_node, &readers))
    {
        const auto * column = input_stream_header.findByName(input->result_name);
        if (!column)
            continue;
        if (column->column && isColumnConst(*column->column))
            return FilterResult::UNKNOWN;
        if (side_node)
        {
            if (!side_constants)
            {
                auto constant_columns = collectConstantColumns(*side_node);
                auto it = constant_columns.find(side_node);
                side_constants = it == constant_columns.end() ? NameSet{} : std::move(it->second);
            }
            if (side_constants->contains(input->result_name))
                return FilterResult::UNKNOWN;
        }
        if (auto it = full_input.find(input); it != full_input.end())
            it->second.column = it->second.column->convertToFullColumnIfConst();
    }

    /// The readers see the full column; above them only values matter, so their one-row results are constants.
    if (!readers.empty())
    {
        ColumnsWithTypeAndName reader_results;
        try
        {
            reader_results = ActionsDAG::evaluatePartialResult(
                full_input,
                readers,
                /*input_rows_count=*/1,
                { .skip_materialize = true, .allow_unknown_function_arguments = allow_unknown_function_arguments });
        }
        catch (const Exception &)
        {
            return FilterResult::UNKNOWN;
        }

        for (size_t i = 0; i < readers.size(); ++i)
        {
            auto & result = reader_results[i];
            if (!result.column || result.column->size() != 1 || WhichDataType(result.type).isFunction())
                result.column = nullptr;
            else if (!isColumnConst(*result.column))
                result.column = ColumnConst::create(result.column, 1);
            filter_input[readers[i]] = std::move(result);
        }
    }

    ActionsDAG::NodeRawConstPtrs targets = {filter_node};
    auto conjunction_atoms = ActionsDAG::extractConjunctionAtoms(filter_node);
    if (conjunction_atoms.size() > 1)
        targets.insert(targets.end(), conjunction_atoms.begin(), conjunction_atoms.end());

    /// The dry run below models this side's inputs as constants, so a subexpression that is per-row at
    /// runtime becomes constant and takes `IFunction`'s constant-NULL short circuit, which never computes
    /// the value under the null map that `assumeNotNull` goes on to return.
    std::erase_if(targets, nodeReadsUnspecifiedValueUnderNull);
    if (targets.empty())
        return FilterResult::UNKNOWN;
    const bool whole_filter_evaluated = targets.front() == filter_node;

    ColumnsWithTypeAndName filter_output;
    try
    {
        filter_output = ActionsDAG::evaluatePartialResult(
            filter_input,
            targets,
            /*input_rows_count=*/1,
            { .skip_materialize = true, .allow_unknown_function_arguments = allow_unknown_function_arguments }
        );
    }
    catch (const Exception &)
    {
        /// If we cannot evaluate the filter expression, return UNKNOWN
        return FilterResult::UNKNOWN;
    }

    if (whole_filter_evaluated)
    {
        if (auto result = getFilterResult(filter_output[0]); result != FilterResult::UNKNOWN)
            return result;
    }

    /// In filter context NULL is equivalent to false, but `and` with a constant NULL argument
    /// does not fold to a constant: the result is 0 or NULL depending on the other arguments
    /// (e.g. `NULL = 42 AND <unknown>`).
    /// Both are falsy, so if any conjunction atom is a falsy constant, the filter cannot pass.
    for (size_t i = whole_filter_evaluated ? 1 : 0; i < filter_output.size(); ++i)
    {
        if (getFilterResult(filter_output[i]) == FilterResult::FALSE)
            return FilterResult::FALSE;
    }

    return FilterResult::UNKNOWN;
}

const ReadFromMergeTree * findMergeTreeRead(const QueryPlan::Node * node)
{
    while (node)
    {
        if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(node->step.get()))
            return reading;
        if (node->children.size() != 1)
            return nullptr;
        node = node->children.front();
    }
    return nullptr;
}

bool isPreparedJoinStorage(const QueryPlan::Node & side_node)
{
    /// Earlier passes, such as filter push-down, can put single-child steps above the lookup.
    for (const auto * node = &side_node;; node = node->children.front())
    {
        if (auto * lookup = typeid_cast<JoinStepLogicalLookup *>(node->step.get()))
            return static_cast<bool>(lookup->getPreparedJoinStorage());
        if (node->children.size() != 1)
            return false;
    }
}

/// Adds the inputs that the value of `node` determines: those it is an alias or an injective function of.
static void collectDeterminedInputs(const ActionsDAG::Node * node, NameSet & inputs)
{
    ActionsDAG::NodeRawConstPtrs stack{node};
    while (!stack.empty())
    {
        node = stack.back();
        stack.pop_back();

        if (node->type == ActionsDAG::ActionType::INPUT)
            inputs.insert(node->result_name);
        else if (node->type == ActionsDAG::ActionType::ALIAS
            || (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->isInjective(getFunctionArgumentColumns(*node))))
            stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
}

bool isUniqueByColumns(
    const QueryPlan::Node & root, NameSet columns,
    const UnorderedMapWithMemoryTracking<const QueryPlan::Node *, bool> * at_most_one_row)
{
    const auto has_all = [&](const Names & names)
    {
        return std::ranges::all_of(names, [&](const auto & name) { return columns.contains(name); });
    };

    for (const auto * node = &root;; node = node->children.front())
    {
        if (at_most_one_row && columns.empty())
            if (const auto it = at_most_one_row->find(node); it != at_most_one_row->end())
                return it->second;

        const auto * step = node->step.get();

        /// An aggregation outputs one row per value of its keys, unless it is to be finished by another step:
        /// by the initiator of a distributed query, or by `ROLLUP`, `CUBE` and `WITH TOTALS`.
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(step))
            return aggregating->isFinal() && !aggregating->isGroupingSets() && has_all(aggregating->getKeyNames());

        /// The other steps looked through only drop or reorder rows, some leaving them unique on the way.
        const ActionsDAG * expression = nullptr;
        if (const auto * distinct = typeid_cast<const DistinctStep *>(step))
        {
            if (!distinct->isPreliminary() && has_all(distinct->getColumnNames()))
                return true;
        }
        else if (const auto * limit_by = typeid_cast<const LimitByStep *>(step))
        {
            if (limit_by->getGroupLength() <= 1 && has_all(limit_by->getColumns()))
                return true;
        }
        else if (const auto * limit = typeid_cast<const LimitStep *>(step))
        {
            if (limit->getLimit() <= 1 && !limit->withTies())
                return true;
        }
        else if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
            expression = &expression_step->getExpression();
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
            expression = &filter_step->getExpression();
        else if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(step))
        {
            /// The rows that a read of a table with `UNIQUE KEY` outputs are unique by the key within each partition.
            const auto & metadata = reading->getStorageMetadata();
            return metadata->hasUniqueKey() && !metadata->hasPartitionKey() && has_all(metadata->getUniqueKeyColumns())
                && !reading->getMergeTreeData().hasEnabledMaskingPolicies(reading->getContext());
        }
        else if (!typeid_cast<const SortingStep *>(step) && !typeid_cast<const OffsetStep *>(step))
            return false;

        if (!expression)
            continue;

        if (expression->hasArrayJoin())
            return false;

        /// Rows that differ in the inputs determined by `columns` differ in `columns`. A column that is not
        /// an output of the expression passes through it.
        NameSet determined_inputs;
        for (const auto * output : expression->getOutputs())
            if (columns.erase(output->result_name))
                collectDeterminedInputs(output, determined_inputs);
        determined_inputs.merge(columns);
        columns = std::move(determined_inputs);
    }
}

bool matchesAtMostOneRow(const JoinStepLogical & join, const QueryPlan::Node & side_node, JoinTableSide side)
{
    const auto is_from = [](const JoinActionRef & operand, JoinTableSide operand_side)
    {
        return operand_side == JoinTableSide::Left ? operand.fromLeft() : operand.fromRight();
    };
    const auto other_side = side == JoinTableSide::Left ? JoinTableSide::Right : JoinTableSide::Left;

    /// Any other condition only rejects a match.
    NameSet key_columns;
    for (const auto & predicate : join.getJoinOperator().expression)
    {
        auto [op, lhs, rhs] = predicate.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
            continue;

        if (is_from(rhs, side))
            std::swap(lhs, rhs);
        if (!is_from(lhs, side) || !is_from(rhs, other_side))
            continue;

        /// A key that the join does not compare exactly, such as a `FixedString` with a `String`, matches
        /// several values that the side tells apart (`'a'` and `'a\0\0'`).
        if (JoinCommon::isExactJoinKeyEquality(lhs.getType(), rhs.getType()))
            collectDeterminedInputs(lhs.getNode(), key_columns);
    }

    return isUniqueByColumns(side_node, std::move(key_columns));
}

bool peelPassThroughExpressions(QueryPlan::Node *& node, SortDescription & description, size_t max_peel)
{
    for (size_t peeled = 0; peeled < max_peel; ++peeled)
    {
        const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get());
        if (!expression_step)
            return true;
        if (node->children.size() != 1)
            return false;

        /// a moved sort changes the rows this step sees, e.g. `rowNumberInAllBlocks` would give other values
        const ActionsDAG & dag = expression_step->getExpression();
        if (dag.hasArrayJoin() || isSensitiveToEvaluationCount(dag))
            return false;

        for (auto & sort_column : description)
        {
            const auto * out_node = dag.tryFindInOutputs(sort_column.column_name);
            if (!out_node)
                return false;

            while (out_node->type == ActionsDAG::ActionType::ALIAS)
                out_node = out_node->children.front();

            if (out_node->type != ActionsDAG::ActionType::INPUT)
                return false;

            sort_column.column_name = out_node->result_name;
        }

        node = node->children.front();
    }

    return true;
}

bool hasDuplicatedNames(const Block & header)
{
    UnorderedSetWithMemoryTracking<std::string_view> seen;
    for (const auto & column : header)
        if (!seen.insert(column.name).second)
            return true;

    return false;
}

bool canUseLazyMaterializationForReadingStep(ReadFromMergeTree * reading)
{
    /// Allow FINAL only for ReplacingMergeTree.
    if (reading->isQueryWithFinal()
        && reading->getMergeTreeData().merging_params.mode != MergeTreeData::MergingParams::Replacing)
        return false;

    if (reading->isQueryWithSampling())
        return false;

    if (reading->getMutationsSnapshot()->hasPatchParts())
        return false;

    /// A row is addressed by the virtual columns `_part_starting_offset` and `_part_offset`, which a column of the table
    /// with the same name takes the place of: the second read would fetch the rows that column's values point to.
    const auto & columns = reading->getStorageMetadata()->getColumns();
    if (columns.has("_part_offset") || columns.has("_part_starting_offset"))
        return false;

    return true;
}

}
}
