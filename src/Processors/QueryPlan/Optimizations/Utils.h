#pragma once

#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <functional>
#include <optional>
#include <type_traits>
#include <unordered_map>
#include <Common/LoggingFormatStringHelpers.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class ActionsDAG;
class JoinStepLogical;
class ReadFromMergeTree;
class SourceStepWithFilter;

struct IDescriptionHolder
{
    virtual void setStepDescription(IQueryPlanStep & step) const = 0;
    virtual ~IDescriptionHolder() = default;
};

using DescriptionHolderPtr = std::unique_ptr<const IDescriptionHolder>;

class DescriptionHolder : public IDescriptionHolder
{
public:
    template <size_t size>
    ALWAYS_INLINE explicit DescriptionHolder(const char (&description_)[size]) : description(description_, size - 1) {}

    void setStepDescription(IQueryPlanStep & step) const override
    {
        step.step_description = description;
    }

private:
    std::string_view description;
};

template <size_t size>
ALWAYS_INLINE DescriptionHolderPtr makeDescription(const char (&description)[size])
{
    return std::make_unique<DescriptionHolder>(description);
}

/** Creates a new ExpressionStep or FilterStep node on top of an existing query plan node.
  *  If actions_dag is trivial (only passes through columns), do not touch the node and return false.
  *  Otherwise creates new ExpressionStep/FilterStep node and adds it to nodes collection.
  *
  *  Typically used when you need to insert a new step before an existing step.
  *  For example, Step1 -> Step2, you want to insert Expression between them: Step1 -> Expression -> Step2.
  *
  *  auto & step2 = *step1->children.at(0)
  *  bool changed = makeExpressionNodeOnTopOf(step2, std::move(actions), nodes);
  */
bool makeExpressionNodeOnTopOf(
    QueryPlan::Node & node, ActionsDAG actions_dag, QueryPlan::Nodes & nodes,
    DescriptionHolderPtr step_description = {});

bool makeFilterNodeOnTopOf(
    QueryPlan::Node & node, ActionsDAG actions_dag, const String & filter_column_name, bool remove_filer, QueryPlan::Nodes & nodes,
    DescriptionHolderPtr step_description = {});

bool isPassthroughActions(const ActionsDAG & actions_dag);

namespace QueryPlanOptimizations
{

enum class FilterResult
{
    UNKNOWN,
    TRUE,
    FALSE,
};

[[nodiscard]] FilterResult getFilterResult(const ColumnWithTypeAndName & column);

/// True if the subtree can produce totals, also through a remote server, the query result cache or a nested plan.
[[nodiscard]] bool canProduceTotals(QueryPlan::Node & root);

/// True if the subtree reads an exchange. Its producers wait until it is read, so it must not be dropped.
[[nodiscard]] bool readsExchange(const QueryPlan::Node & root);

/// Whether the plan has a logical exchange step, so it is a distributed plan that is not cut into parts yet.
[[nodiscard]] bool hasExchange(const QueryPlan::Node & root);

/// True for a step that sends or receives the data of an exchange of a distributed plan.
[[nodiscard]] bool isExchangeEndpointStep(const IQueryPlanStep & step);

/// The reason `make_distributed_plan` cannot distribute the plan, or nullopt.
[[nodiscard]] std::optional<PreformattedMessage>
getReasonPlanCannotBeDistributed(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings);

[[nodiscard]] bool dagContainsNonReadySet(const ActionsDAG & dag);

[[nodiscard]] bool dagContainsNonDeterministicFunction(const ActionsDAG & dag);

/// Whether every server that runs the expression over the same rows gets the same values. Stricter than
/// `!dagContainsNonDeterministicFunction`: `queryID` or `randConstant` with a column has one value in a server, but another
/// server creates the function again from the plan and gets another value.
[[nodiscard]] bool dagGivesSameValuesOnEachServer(const ActionsDAG & dag);

/// True if `predicate` holds for any expression that the step computes: an expression, a filter, the `ON` conditions of a
/// join, a `HAVING` over totals, a filter inside `ARRAY JOIN`, the conditions of `LIMIT ... AFTER`, `INTERPOLATE`, or the
/// row-level filter and `PREWHERE` of a read. A new step with an expression must be added here, otherwise it escapes every
/// check that uses this function.
[[nodiscard]] bool anyExpressionOfStep(const IQueryPlanStep & step, const std::function<bool(const ActionsDAG &)> & predicate);

/// Whether the step computes a value that depends on which rows a task has, for example with `rowNumberInAllBlocks`. If
/// several tasks shared the rows of such a step, the result would differ from the result on one node.
[[nodiscard]] bool dependsOnRowsOfTask(const IQueryPlanStep & step);

/// Whether each run of the read over the same parts gives the same rows, so more than one task can run it, each for itself.
[[nodiscard]] bool givesSameRowsInEachRun(const SourceStepWithFilter & read);

/// Whether a run of the join over the same input rows always gives the same rows. Then each task of a distributed plan
/// can run the join for itself. An `ANY` join, for example, takes one of the rows that match, and which one depends on
/// the order of the rows.
[[nodiscard]] bool givesSameRowsInEachRun(const JoinStepLogical & join);

/// Whether an exchange that hashes the keys with these types brings all rows that match in the join into one task.
[[nodiscard]] bool hashBringsMatchingRowsTogether(const JoinStepLogical & join, const DataTypePtr & left_key, const DataTypePtr & right_key);

[[nodiscard]] bool dagReadsUnspecifiedValueUnderNull(const ActionsDAG & dag);

[[nodiscard]] bool nodeReadsUnspecifiedValueUnderNull(const ActionsDAG::Node * root);

/// Like `nodeReadsUnspecifiedValueUnderNull`, but only for the function of the node itself (or the lambda a COLUMN node holds), not its children.
[[nodiscard]] bool nodeFunctionReadsUnspecifiedValueUnderNull(const ActionsDAG::Node & node);

/// True when the expression holds a function that is non-deterministic within the query (`rand`), stateful
/// (`rowNumberInAllBlocks`, `aiEmbed`), or has observable side effects (`sleep`), so an observer can see how
/// many times and on which rows it was evaluated.
[[nodiscard]] bool isSensitiveToEvaluationCount(const ActionsDAG & dag);

/// True if optimizeExchanges will lift a plain gather above this step, so a scatter/gather pair separated
/// by it still collapses. Shared with findGatherOverRead, which has to predict that rewrite.
[[nodiscard]] bool canHoistGatherThroughStep(const IQueryPlanStep & step);

/// Columns of each node's output that are a constant there, or below it where a filter pushed down from above can read them.
using ConstantColumns = UnorderedMapWithMemoryTracking<const QueryPlan::Node *, NameSet>;

[[nodiscard]] ConstantColumns collectConstantColumns(const QueryPlan::Node & root);

[[nodiscard]] FilterResult filterResultForNotMatchedRows(
    const ActionsDAG & filter_dag,
    const String & filter_column_name,
    const Block & input_stream_header,
    bool allow_unknown_function_arguments = false,
    /// The plan node of the side, to also refuse a constant below it.
    const QueryPlan::Node * side_node = nullptr);

[[nodiscard]] FilterResult filterResultForMatchedRows(
    ActionsDAG pre_actions_dag,
    const ActionsDAG & filter_dag,
    const String & filter_column_name);

/// Whether the side of a join is a `Join` or key-value storage that the join looks rows up in. Such a storage
/// is validated against the kind and strictness of the join when the join is built.
[[nodiscard]] bool isPreparedJoinStorage(const QueryPlan::Node & side_node);

/// Whether no two rows that `node` outputs agree on all of `columns`; with no columns, whether it outputs at most one row.
/// Once no columns are left, the walk stops at a node of `at_most_one_row`, whose answer it holds.
[[nodiscard]] bool isUniqueByColumns(
    const QueryPlan::Node & node, NameSet columns,
    const UnorderedMapWithMemoryTracking<const QueryPlan::Node *, bool> * at_most_one_row = nullptr);

/// Whether a row of the other side matches at most one row of `side`, whose input is `side_node`: the key
/// equalities of the join determine columns that this input is unique by.
[[nodiscard]] bool matchesAtMostOneRow(const JoinStepLogical & join, const QueryPlan::Node & side_node, JoinTableSide side);

/// move `node` below the `ExpressionStep`s that only pass the sort keys through and rename the keys to the inputs,
/// false if a step computes a key, has `arrayJoin` or depends on the number of evaluated rows
[[nodiscard]] bool peelPassThroughExpressions(QueryPlan::Node *& node, SortDescription & description, size_t max_peel = 4);

/// the `ReadFromMergeTree` at the end of a chain of single-child steps, or nullptr
const ReadFromMergeTree * findMergeTreeRead(const QueryPlan::Node * node);

struct NoOp
{
};

/// Is this step a wrapper that can be skipped over? Only an `ExpressionStep` whose outputs are a
/// permutation of its inputs - renamed or reordered, nothing computed, nothing forwarded twice.
///
/// The renames are the point, so this cannot be `isPassthroughActions` above: that one wants
/// `getOutputs() == getInputs()`, and a rename makes the output an `ALIAS` node rather than the `INPUT`
/// it stands for. Every analyzer query is bracketed by such steps - `Change column names to column
/// identifiers` on the way in, `Project names` on the way out - so demanding identity here means never
/// recognising a wrapper at all.
///
/// Its two users have to agree on it, which is why it is shared: `calculateHashTableCacheKeys` lets such
/// a step adopt its child's key, and `considerEnablingParallelReplicas` looks through it when locating
/// the boundary the replicas would ship from. A step invisible to one and visible to the other would be
/// instrumented in one plan and matched in the other. It is narrower than "contributes nothing to the
/// key": a full `SortingStep` contributes nothing yet must remain a boundary of its own.
bool isPassthroughExpressionWithRenames(const IQueryPlanStep & step);

/// Whether a MergeTree read allows a second, row-addressed read of the rows it selected, which lazy materialization
/// needs. Shared by both lazy materialization paths, so that they agree on it.
bool canUseLazyMaterializationForReadingStep(ReadFromMergeTree * reading);

/// A rewrite that finds its columns by names cannot tell two columns of one name apart.
bool hasDuplicatedNames(const Block & header);

template <typename Func1, typename Func2 = NoOp>
void traverseQueryPlan(Stack & stack, QueryPlan::Node & root, Func1 && on_enter, Func2 && on_leave = {})
{
    stack.clear();
    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        auto & frame = stack.back();

        if constexpr (!std::is_same_v<Func1, NoOp>)
        {
            if (frame.next_child == 0)
            {
                on_enter(*frame.node);
            }
        }

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }

        if constexpr (!std::is_same_v<Func2, NoOp>)
        {
            on_leave(*frame.node);
        }

        stack.pop_back();
    }
}

}
}
