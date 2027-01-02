#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Settings.h>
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

/// Whether every evaluation of the expressions gives the same values: a pass evaluates them again over other
/// granules and blocks. Of the sets of `IN`, also those in lambdas, only a set of literals is part of the expressions:
/// a set of a table changes with the inserts into it, and a set of a subquery is built by a pipeline of the query
/// outside the passes.
bool isRepeatable(const ActionsDAG & dag)
{
    if (isSensitiveToEvaluationCount(dag) || dag.hasArrayJoin())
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
    if (const auto & mutations = read.getMutationsSnapshot();
        mutations && (mutations->hasDataMutations() || mutations->hasMetadataMutations()))
        return false;
    if (const auto & prewhere = read.getPrewhereInfo(); prewhere && !isRepeatable(prewhere->prewhere_actions))
        return false;
    if (const auto & filter = read.getRowLevelFilter(); filter && !isRepeatable(filter->actions))
        return false;

    const auto & columns = read.getStorageMetadata()->getColumns();
    for (const auto & name : read.getAllColumnNames())
    {
        /// A subcolumn takes the default of its column, which the reader evaluates for the parts that lack the column.
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (!column || !columns.getDefault(column->getNameInStorage()))
            continue;
        for (const auto & part : read.getAnalyzedResult()->parts_with_ranges)
            if (!part.data_part->tryGetColumn(column->getNameInStorage()))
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

    /// Every pass reads the input again, so the input must be a read of a `MergeTree` table under expressions and
    /// filters that give the same rows every time.
    std::vector<const IQueryPlanStep *> input_steps;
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
    if (!read->getAnalyzedResult())
        read->setAnalyzedResult(read->selectRangesToRead());
    const auto & analysis = read->getAnalyzedResult();
    if (!analysis->isUsable() || analysis->readFromProjection() || !readIsRepeatable(*read))
        return;

    if (auto input = makeMultiPassTopKInput(aggregating, *read, input_steps, top_k->sorting.getLimit(), top_k->rank_index))
        aggregating.enableMultiPassTopK(std::move(input));
}

}

}
