#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Common/VectorWithMemoryTracking.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Settings.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/AdaptiveAggregation/MultiPassTopK/MultiPassTopK.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/aggregationTopK.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsBool rows_before_aggregation;
}

namespace QueryPlanOptimizations
{

namespace
{

bool isRowBoundedCount(const PositionalAggregateDescription & aggregate)
{
    /// Any lone `count`: `count()`, and `count(x)` in both of its forms (the plain one for a non-nullable argument,
    /// `AggregateFunctionCountNotNullUnary` for a nullable one), or the exact distinct count `uniqExact`, also as
    /// `uniqExactIf` over the rows its condition admits (the analyzer makes it of `uniqExact(if(...))`). No parameters:
    /// a parametric `count` is another function. An approximate `uniq` estimate could exceed the rows, and so could a
    /// combinator that takes several values from a row, like `-Array`.
    const auto & function = *aggregate.function;
    const String name = function.getName();
    return (name == "count" || name == "uniqExact" || name == "uniqExactIf") && aggregate.parameters.empty()
        && WhichDataType(function.getResultType()).isUInt64();
}

/// The candidate pass finalizes all seeded groups before checking which ones have rows. Each aggregate
/// must accept an empty state and return a small scalar. A missing key can make `mannWhitneyUTest` throw,
/// and `groupArray` can fill memory with arrays for all candidates even when the aggregation spills.
bool isSafeCandidateAggregate(const PositionalAggregateDescription & aggregate)
{
    if (isRowBoundedCount(aggregate))
        return true;
    const auto & function = *aggregate.function;
    if (!aggregate.parameters.empty() || !function.getResultType()->isValueRepresentedByNumber())
        return false;
    const String name = function.getName();
    return name == "sum" || name == "avg" || name == "min" || name == "max" || name == "argMin" || name == "argMax"
        || name == "any" || name == "anyLast" || name == "deltaSum";
}

/// Whether every evaluation of the expressions gives the same values: a pass evaluates them again over other
/// granules and blocks. Of the sets of `IN`, also those in lambdas, only a set of literals is part of the expressions:
/// a set of a table changes with the inserts into it, and a set of a subquery is built by a pipeline of the query
/// outside the passes.
bool isRepeatable(const ActionsDAG & dag)
{
    if (isSensitiveToEvaluationCount(dag) || dag.hasArrayJoin() || dag.hasBlockDependentFunctions())
        return false;

    /// Query-scope determinism allows `dictGet` and `joinGet`. A reload between passes can move
    /// a row from a candidate to another group and count it twice. Check the functions inside
    /// lambdas too, including lambdas folded into constant columns.
    for (const auto & node : dag.getNodes())
        if (!allNodeFunctions(node, [](const IFunctionBase & function) { return function.isDeterministic(); }))
            return false;

    bool only_literal_sets = true;
    forEachFutureSet(dag, [&](const FutureSetPtr & set)
        { only_literal_sets &= typeid_cast<const FutureSetFromTuple *>(set.get()) != nullptr; });
    return only_literal_sets;
}

/// Whether reading the same ranges again yields the same rows: no filter of the read is random or stateful, no
/// mutation applies on the fly, and no column is computed from its default in a part that lacks it.
bool readIsRepeatable(const ReadFromMergeTree & read)
{
    /// Each pass reads the same patch parts from this snapshot.
    if (read.hasPendingMutations(read.getParts()))
        return false;

    if (const auto & prewhere = read.getPrewhereInfo(); prewhere && !isRepeatable(prewhere->prewhere_actions))
        return false;
    if (const auto & filter = read.getRowLevelFilter(); filter && !isRepeatable(filter->actions))
        return false;

    const auto metadata = read.getStorageMetadata();
    const auto & columns = metadata->getColumns();
    for (const auto & name : read.getAllColumnNames())
    {
        /// The reader evaluates the default of the storage column even for a read of a subcolumn.
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (column && columns.getDefault(column->getNameInStorage()) && read.fillsColumnFromDefaultInSomePart(column->getNameInStorage()))
            return false;
    }
    return true;
}

/// Whether the read is a plain one of the parts it selected, which a copy reads the same way. Under the aggregation of
/// a top-K (see `findAggregationTopK`), a read is never in order, serves no vector search or top-K filter, and does not
/// read for parallel replicas, whose aggregations are partial.
bool isPlainRead(const ReadFromMergeTree & read)
{
    if (read.isQueryWithFinal() || read.isQueryWithSampling() || !read.getIndexReadTasks().empty())
        return false;

    /// A `STREAM` read selects its parts while reading, a masking policy hides the values that the primary index
    /// holds, and the delete bitmap of a unique key lies outside the parts that the passes share.
    return !read.getQueryInfo().isStream() && !read.getMergeTreeData().hasEnabledMaskingPolicies(read.getContext())
        && !read.getStorageMetadata()->hasUniqueKey();
}

}

void tryEnableMultiPassTopKAggregation(QueryPlan::Node & node)
{
    /// The proof bounds the rank by the number of source rows. It accepts arbitrary ties at the cutoff,
    /// so it cannot decide a secondary sort key. A row of a merge may represent several source rows.
    const auto top_k = findAggregationTopK(node);
    if (!top_k || top_k->having)
        return;
    const auto & order = top_k->sorting.getSortDescription();
    if (order.size() != 1 || order.front().direction > 0 || order.front().collator)
        return;

    auto & aggregating = top_k->aggregating;
    const auto & description = aggregating.getDescription();
    if (description.only_merge || aggregating.isMergingSkipped() || !isRowBoundedCount(description.aggregates[top_k->rank_index]))
        return;

    if (!std::ranges::all_of(description.aggregates, isSafeCandidateAggregate))
        return;

    /// Every pass reads the input again, so the input must be a read of a `MergeTree` table under expressions and
    /// filters that give the same rows every time.
    VectorWithMemoryTracking<const IQueryPlanStep *> input_steps;
    QueryPlan::Node * child = top_k->aggregating_node.children.front();
    while (const auto * expression = expressionOfInputStep(*child->step))
    {
        if (!isRepeatable(*expression))
            return;
        input_steps.push_back(child->step.get());
        child = child->children.front();
    }
    std::ranges::reverse(input_steps);

    auto * read = typeid_cast<ReadFromMergeTree *>(child->step.get());
    if (!read || !isPlainRead(*read))
        return;

    /// The passes aggregate other rows than the original aggregation, which the count of the rows before the
    /// aggregation would include.
    if (read->getContext()->getSettingsRef()[Setting::rows_before_aggregation])
        return;

    /// The passes read the ranges of this analysis.
    const auto analysis = read->getOrCreateAnalyzedResult();
    if (!analysis->isUsable() || analysis->readFromProjection() || !readIsRepeatable(*read))
        return;

    if (auto input = makeMultiPassTopKInput(aggregating, *read, input_steps, top_k->sorting.getLimit(), top_k->rank_index))
        aggregating.enableMultiPassTopK(std::move(input));
}

}

}
