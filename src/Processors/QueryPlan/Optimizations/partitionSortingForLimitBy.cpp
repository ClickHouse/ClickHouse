#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/Transforms/LimitByGroupFilter.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <optional>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// Whether the expression between the sorting and the `LIMIT BY` can run after the `LIMIT BY` and the merge
/// of the sorted partitions instead. It must map every row to one row (no `arrayJoin`) with values that do
/// not depend on the other rows of the stream (no stateful functions), so that computing it on fewer rows
/// gives the same values.
bool canRunAfterLimitBy(const ActionsDAG & expression)
{
    return !expression.hasArrayJoin() && !expression.hasStatefulFunctions();
}

/// The `LIMIT BY` columns in the input of the expression between the sorting and the `LIMIT BY`, which the
/// sorting can partition by, and the outputs of the expression that compute some of them. The expression
/// may rename a column: the optimization that lifts functions above the sorting (`liftUpFunctions`) lifts the
/// renaming of the columns to their identifiers with them. Example: the expression
/// `RegionID -> __table1.RegionID` maps the `LIMIT BY` column `__table1.RegionID` to `RegionID`. A computed
/// column keeps its name, because its computation moves below the sorting (see `partitionSortingForLimitBy`).
struct KeysBeforeExpression
{
    Names names;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> computed;
};

/// The caller guarantees that `limit_by_columns` are outputs of `expression`.
KeysBeforeExpression keysBeforeExpression(const ActionsDAG & expression, const Names & limit_by_columns)
{
    KeysBeforeExpression keys;
    keys.names.reserve(limit_by_columns.size());
    for (const auto & column : limit_by_columns)
    {
        const auto & output = expression.findInOutputs(column);
        const auto * node = output.getWithoutAlias();
        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            keys.names.push_back(node->result_name);
        }
        else
        {
            keys.names.push_back(column);
            keys.computed.insert(&output);
        }
    }
    return keys;
}

/// Moves the computation of `computed_keys` below the sorting at `sorting_node`, so that the sorting can
/// partition by them. They are outputs of the expression at `expression_node`, which reads the sorted rows;
/// the rest of the expression stays there and takes them as inputs. The caller guarantees that the expression
/// keeps no state between rows, so computing them before the sorting gives the same values.
void computeKeysBelowSorting(
    QueryPlan::Node & expression_node,
    QueryPlan::Node & sorting_node,
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> computed_keys,
    QueryPlan::Nodes & nodes)
{
    auto & expression = typeid_cast<ExpressionStep &>(*expression_node.step);
    auto split = expression.getExpression().split(std::move(computed_keys));

    /// The computation of the keys keeps the sorted columns that it reads, which the sorting still needs, and
    /// the rest of the expression drops them as the whole expression did. Example:
    /// `ORDER BY v LIMIT 1 BY v % 10`, where nothing after the sorting needs `v`. A column that only the keys
    /// need is dropped before the sorting.
    NameSet sorted_columns;
    for (const auto & column : typeid_cast<const SortingStep &>(*sorting_node.step).getSortDescription())
        sorted_columns.insert(column.column_name);
    auto & key_outputs = split.first.getOutputs();
    for (const auto * input : split.first.getInputs())
        if (sorted_columns.contains(input->result_name) && std::ranges::find(key_outputs, input) == key_outputs.end())
            key_outputs.push_back(input);

    QueryPlan::Node * sorting_input = sorting_node.children.front();
    auto & keys_node = nodes.emplace_back(QueryPlan::Node{
        .step = std::make_unique<ExpressionStep>(sorting_input->step->getOutputHeader(), std::move(split.first)),
        .children = {sorting_input}});
    keys_node.step->setStepDescription("Compute LIMIT BY columns before the sorting");
    sorting_node.children = {&keys_node};
    sorting_node.step->updateInputHeader(keys_node.step->getOutputHeader());

    split.second.appendInputsForUnusedColumns(*sorting_node.step->getOutputHeader());
    auto rest = std::make_unique<ExpressionStep>(sorting_node.step->getOutputHeader(), std::move(split.second));
    rest->setStepDescription(expression);
    expression_node.step = std::move(rest);
}

}

void partitionSortingForLimitBy(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    /// A `LIMIT` above needs only the first rows of the merged order. The ordinary sorting merges its sorted
    /// streams lazily then, so most of the merge never runs, while the scatter would still move every row.
    auto * limit_by = typeid_cast<LimitByStep *>(node.step.get());
    if (!limit_by || node.children.size() != 1 || !limit_by->preservesInputOrder() || limit_by->getGroupLength() == 0
        || limit_by->getLimitHint())
        return;

    /// A constant column tells no groups apart, so the sorting partitions by the other `LIMIT BY` columns only,
    /// and the computation of a constant does not move below the sorting (see `computeKeysBelowSorting`). There
    /// it would reach the merge of the partitions, which copies the value of a constant into every row.
    /// Constant columns alone form a single group, which a partitioning cannot spread.
    const auto & limit_by_header = *limit_by->getInputHeaders().front();
    Names limit_by_columns;
    for (const auto position : calculateLimitByKeyColumnsPositions(limit_by_header, limit_by->getColumns()))
        limit_by_columns.push_back(limit_by_header.getByPosition(position).name);
    if (limit_by_columns.empty())
        return;

    /// An expression between the sorting and the `LIMIT BY` computes the input of the `LIMIT BY`, and drops
    /// the columns that only the sorting needs.
    QueryPlan::Node * expression_node = nullptr;
    QueryPlan::Node * sorting_node = node.children.front();
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> computed_keys;
    if (const auto * expression = typeid_cast<const ExpressionStep *>(sorting_node->step.get()))
    {
        if (sorting_node->children.size() != 1 || !canRunAfterLimitBy(expression->getExpression()))
            return;
        auto keys = keysBeforeExpression(expression->getExpression(), limit_by_columns);
        limit_by_columns = std::move(keys.names);
        computed_keys = std::move(keys.computed);
        expression_node = sorting_node;
        sorting_node = expression_node->children.front();
    }

    /// A full sort of the whole input, or a sort that finishes the order of the input read in order: a top-N
    /// sort keeps few rows anyway, and the other kinds already have their own partitioning.
    /// `max_rows_to_sort` and `max_bytes_to_sort` keep their meaning (see `SortingStep::fullSort`).
    auto * sorting = typeid_cast<SortingStep *>(sorting_node->step.get());
    if (!sorting || sorting_node->children.size() != 1
        || (sorting->getType() != SortingStep::Type::Full && sorting->getType() != SortingStep::Type::FinishSorting)
        || sorting->getLimit() || sorting->hasPartitions() || sorting->getScatterPartitions() || sorting->isSortingForMergeJoin()
        || sorting->isWindowSorting() || sorting->isPartialTopN())
        return;

    /// A sort that finishes the order merges the streams of a reading in order on one thread, and the
    /// `LIMIT BY` reads every row of the merge on one thread. The partitions take the streams instead.
    ReadFromMergeTree * reading_in_order = nullptr;
    if (sorting->getType() == SortingStep::Type::FinishSorting)
    {
        std::optional<ActionsDAG> reading_dag;
        reading_in_order = findReading(*sorting_node->children.front(), reading_dag);
        if (!reading_in_order || !reading_in_order->getInputOrder())
            return;

        /// When the order starts with the `LIMIT BY` columns, the plan without partitions merges the streams
        /// of the reading while it holds a block of each, and limits every stream exactly before the merge
        /// when the reading gives the whole order (see `SortingStep::addPerStreamLimitByIfNeeded`). Every
        /// partition would instead collect all the rows that the streams keep before it merges them.
        const auto keys_in_order
            = getCollationAwareSortPrefixInColumns(sorting->getSortDescription(), limit_by_columns, *sorting_node->step->getOutputHeader());
        if (keys_in_order.size() == limit_by_columns.size())
            return;
    }

    /// The virtual rows of the reading only serve the merge of all its streams, and every partition needs the
    /// several streams of the reading, which `PrefetchingConcatProcessor` would join into one.
    if (reading_in_order)
    {
        reading_in_order->resetVirtualRowConversions();
        preferMultipleStreamsForReadingBelow(sorting_node->children.front());
    }

    if (!computed_keys.empty())
        computeKeysBelowSorting(*expression_node, *sorting_node, std::move(computed_keys), nodes);

    const auto & sorted_header = sorting_node->step->getOutputHeader();

    /// The plan becomes: sorting, scattered by the `LIMIT BY` columns -> `LIMIT BY` of every sorted partition
    /// -> merge of the sorted partitions -> the expression, if any -> the parent of the `LIMIT BY`. Every
    /// partition holds whole groups in the order of the sorting, so its `LIMIT BY` keeps the same rows as a
    /// `LIMIT BY` of the merged stream, and the merge only sees the rows that `LIMIT BY` keeps.
    ///
    /// Example: `ORDER BY ts DESC LIMIT 1 BY user` over 100 rows of 10 users. Every input stream sorts its
    /// rows by `ts`, every partition merges the sorted rows of its users and keeps the newest row of each
    /// user, and the merge orders the 10 kept rows by `ts`.
    SortDescription partition_by_description;
    partition_by_description.reserve(limit_by_columns.size());
    for (const auto & column : limit_by_columns)
        partition_by_description.emplace_back(column);
    sorting->convertToPartitionedSortForLimitBy(
        std::move(partition_by_description), computeGroupLimitEnd(limit_by->getGroupLength(), limit_by->getGroupOffset()));

    limit_by->updateInput(sorted_header, std::move(limit_by_columns), sorting->getSortDescription());
    limit_by->skipStreamMerging();
    /// When the order starts with the `LIMIT BY` columns, the rows of a group follow each other in every
    /// sorted partition, so the `LIMIT BY` of a partition reads them in order. A collated column does not
    /// count: under a case-insensitive collation, `a` and `A` sort as equal, so the rows of the groups `a`
    /// and `A` can interleave.
    const auto keys_in_order = getCollationAwareSortPrefixInColumns(sorting->getSortDescription(), limit_by->getColumns(), *sorted_header);
    if (keys_in_order.size() == limit_by->getColumns().size())
        limit_by->applyOrder(keys_in_order);

    auto merging = std::make_unique<SortingStep>(sorted_header, sorting->getSortDescription(), sorting->getSettings());
    merging->setStepDescription("Merge sorted partitions of LIMIT BY");

    auto & limit_by_node = nodes.emplace_back(QueryPlan::Node{.step = std::move(node.step), .children = {sorting_node}});
    if (expression_node)
    {
        node.step = std::move(expression_node->step);
        expression_node->step = std::move(merging);
        expression_node->children = {&limit_by_node};
    }
    else
    {
        node.step = std::move(merging);
        node.children = {&limit_by_node};
    }
}

}
