#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/useDataParallelAggregation.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromSystemNumbersStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Storages/KeyDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageLog.h>
#include <base/defines.h>

namespace DB::QueryPlanOptimizations
{

struct StreamDisjointnessProperty
{
    /// Equal values of the partition key outputs belong to the same stream. These outputs can be
    /// the table partition key or the identity over hash scatter keys, such as window `PARTITION BY` columns.
    ActionsDAG partition_key_actions;

    /// The composition of expressions between the disjointness source and the current step tracks
    /// column lineage, allowing downstream keys to be related to the original partitioning expression.
    ActionsDAG column_actions;

    /// The per-partition reading that sourced this disjointness. Its partition count and skew affect
    /// the profitability of reusing the streams for a window. Hash partitioning has no associated reading
    /// and chooses its stream count independently of the table partitions.
    const ReadFromMergeTree * reading = nullptr;
};

static StreamDisjointnessProperty makeHashPartitionedProperty(const Block & header, const Names & keys)
{
    ActionsDAG column_actions(header.getColumnsWithTypeAndName());
    auto partition_key_actions = ActionsDAG::cloneSubDAG(column_actions.findInOutputs(keys), /*remove_aliases=*/false);
    return {std::move(partition_key_actions), std::move(column_actions)};
}

static bool partitionDeterminedByKeys(const StreamDisjointnessProperty & property, const Names & keys)
{
    /// Table partitions can separate `-0.` and `0.`, which are the same key. Hash partitioning replaces negative
    /// zeros before hashing (see `ScatterByPartitionTransform`), so it keeps them together.
    if (property.reading && partitionKeyCanDistinguishSignedZeros(property.partition_key_actions))
        return false;

    return isPartitionKeyFunctionOfKeys(
        property.partition_key_actions, property.partition_key_actions.getOutputs(), property.column_actions, keys);
}

/// The settings that decide whether an operation of `kind` reuses the table partitions of its input.
struct PartitionReuse
{
    bool allowed;
    bool forced;
    ReadFromMergeTree::ProcessorKind kind;
};

static PartitionReuse partitionReuseOf(const QueryPlanOptimizationSettings & settings, ReadFromMergeTree::ProcessorKind kind)
{
    switch (kind)
    {
        case ReadFromMergeTree::ProcessorKind::Distinct:
            return {settings.distinct_partitions_independently, settings.force_distinct_partitions_independently, kind};
        case ReadFromMergeTree::ProcessorKind::LimitBy:
            return {settings.limit_by_partitions_independently, settings.force_limit_by_partitions_independently, kind};
        case ReadFromMergeTree::ProcessorKind::Window:
            return {settings.window_partitions_independently, settings.force_window_partitions_independently, kind};
        case ReadFromMergeTree::ProcessorKind::Aggregation:
            /// The aggregation reuses table partitions by a rule of its own, see the `AggregatingStep` case.
            break;
    }
    UNREACHABLE();
}

/// Whether an operation that keeps whole groups of `keys` together processes the table partitions of
/// `property` one per stream. Reusing table partitions is always better than merging into a single stream.
/// Against the operation's own scatter by hash (`has_own_scatter`), it can cap processing at a smaller stream
/// count or retain the partition skew, so it must pass the cost heuristic of the operation, even when another
/// step requested per-partition reading.
static bool reusesTablePartitions(
    const std::optional<StreamDisjointnessProperty> & property, const Names & keys, bool has_own_scatter, const PartitionReuse & reuse)
{
    return property && reuse.allowed && partitionDeterminedByKeys(*property, keys)
        && (!has_own_scatter || !property->reading || reuse.forced
            || property->reading->isPartitionIndependentProcessingProfitable(reuse.kind));
}

/// A preliminary `DISTINCT` in input order emits only the first row of every run of equal keys. On sorted
/// input with many rows per key, its output is a stream of small chunks. Scattering would split each of
/// them across all partitions, so the per-chunk overhead of the scatter mesh would exceed the gain from
/// parallel deduplication of the few remaining rows.
static bool isPreliminaryDistinctInOrder(const QueryPlan::Node & node)
{
    if (node.children.size() != 1)
        return false;
    const auto * distinct = typeid_cast<const DistinctStep *>(node.children.front()->step.get());
    return distinct && distinct->isPreliminary() && !distinct->getSortDescription().empty();
}

static QueryPlan::Node * skipExpressions(QueryPlan::Node * node)
{
    while (node->children.size() == 1 && typeid_cast<const ExpressionStep *>(node->step.get()))
        node = node->children.front();
    return node;
}

/// Whether the rows that reach `node` come straight from a read that keeps flowing, possibly through
/// expressions.
static bool readsStraightFromFlowingSource(QueryPlan::Node * node)
{
    const auto * input_node = skipExpressions(node);
    const auto * input_step = input_node->step.get();
    return input_node->children.empty()
        && (typeid_cast<const ReadFromMergeTree *>(input_step) || typeid_cast<const ReadFromMemoryStorageStep *>(input_step)
            || typeid_cast<const ReadFromStorageLogStep *>(input_step) || typeid_cast<const ReadFromObjectStorageStep *>(input_step)
            || typeid_cast<const ReadFromSystemNumbersStep *>(input_step));
}

/// On highly duplicated input, a preliminary `DISTINCT` emits a stream of tiny chunks. Scattering splits each
/// of them across all partitions, and the scheduling of the resulting pieces exceeds the gain from parallel
/// deduplication, so the preliminary step coalesces its output when its input keeps flowing.
static void coalescePreliminaryDistinctOutput(QueryPlan::Node & node)
{
    if (node.children.size() != 1)
        return;

    auto * preliminary_node = skipExpressions(node.children.front());
    auto * preliminary = typeid_cast<DistinctStep *>(preliminary_node->step.get());
    if (!preliminary || !preliminary->isPreliminary() || preliminary_node->children.size() != 1)
        return;

    if (readsStraightFromFlowingSource(preliminary_node->children.front()))
        preliminary->coalesceOutput();
}

static std::optional<StreamDisjointnessProperty> applyStreamDisjointness(
    QueryPlan::Node & node, std::optional<StreamDisjointnessProperty> property, const QueryPlanOptimizationSettings & settings)
{
    IQueryPlanStep & step = *node.step;

    if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(&step))
    {
        if (!reading->willOutputEachPartitionThroughSeparatePort())
            return {};

        const auto & partition_key = reading->getStorageMetadata()->getPartitionKey();
        return StreamDisjointnessProperty
        {
            ActionsDAG::cloneSubDAG(
                partition_key.expression->getActionsDAG().findInOutputs(partition_key.column_names), /*remove_aliases=*/false),
            ActionsDAG(reading->getOutputHeader()->getColumnsWithTypeAndName()),
            reading,
        };
    }

    if (auto * distinct = typeid_cast<DistinctStep *>(&step))
    {
        /// Preliminary `DISTINCT` processes each stream independently and does not merge streams.
        if (distinct->isPreliminary())
            return property;

        /// An input-order requirement keeps the final `DISTINCT` on one merged stream: neither a skipped merge
        /// nor hash partitioning may reorder its rows.
        if (distinct->preservesInputOrder())
            return {};

        /// Without parallel hash deduplication, the final step merges its inputs into a single stream.
        const bool can_scatter
            = settings.parallel_distinct && distinct->getSortDescription().empty() && !isPreliminaryDistinctInOrder(node);

        /// An empty list of `DISTINCT` columns means all columns of the input.
        const auto & header = *distinct->getInputHeaders().front();
        const Names keys = distinct->getColumnNames().empty() ? header.getNames() : distinct->getColumnNames();

        /// Disjoint inputs can be deduplicated independently. `DistinctStep` enforces size limits on
        /// their combined set while keeping stream assignments intact for downstream consumers.
        if (reusesTablePartitions(property, keys, can_scatter, partitionReuseOf(settings, ReadFromMergeTree::ProcessorKind::Distinct)))
        {
            distinct->skipStreamMerging();
            return property;
        }

        if (!can_scatter)
            return {};

        distinct->enableParallelDistinct();
        coalescePreliminaryDistinctOutput(node);
        /// Hash partitioning keeps equal keys in one stream. A single-stream result without scattering
        /// satisfies the same property.
        return makeHashPartitionedProperty(header, keys);
    }

    if (auto * limit_by = typeid_cast<LimitByStep *>(&step))
    {
        const Names & keys = limit_by->getColumns();

        /// A `LIMIT BY` that must keep its input order cannot partition its input by hash, but it can
        /// partition its sorting instead (see `partitionSortingForLimitBy`), which arrives here as disjoint
        /// sorted streams.
        const bool can_scatter = settings.parallel_limit_by && limit_by->canRunInParallel();

        /// Disjoint inputs can be limited independently.
        if (reusesTablePartitions(property, keys, can_scatter, partitionReuseOf(settings, ReadFromMergeTree::ProcessorKind::LimitBy)))
        {
            limit_by->skipStreamMerging();
            return property;
        }

        if (!can_scatter)
            return {};

        limit_by->enableParallelLimitBy();
        if (node.children.size() == 1 && readsStraightFromFlowingSource(node.children.front()))
            limit_by->coalesceBeforeScatter();
        /// Hash partitioning keeps equal keys in one stream. A single-stream result without scattering
        /// satisfies the same property.
        return makeHashPartitionedProperty(*limit_by->getInputHeaders().front(), keys);
    }

    if (auto * sorting = typeid_cast<SortingStep *>(&step))
    {
        /// Window sorting scatters by the `PARTITION BY` columns so each window partition belongs to one
        /// stream, and the sorting below an ordered `LIMIT BY` scatters by the `LIMIT BY` columns in the same
        /// way. If these columns determine the input partition, each stream already contains whole partitions
        /// and can be sorted independently without scattering or merging. Sorting within streams preserves
        /// disjointness.
        /// A merge-join sorting also scatters by its sort key (`convertToScatteredFullSort`), but both join
        /// sides must use the same hash partitioning, so their scatters cannot be skipped independently.
        if (sorting->getType() != SortingStep::Type::Full || !sorting->hasPartitions() || sorting->isSortingForMergeJoin())
            return {};

        const auto partition_by_names = sorting->getPartitionByColumnNames();

        /// `max_rows_to_sort` and `max_bytes_to_sort` are enforced per stream by `fullSortStreams`.
        /// Reusing table partitions changes which rows share a stream and can make a query exceed a limit
        /// that it would satisfy after scattering, so size limits prevent this reuse.
        ///
        /// The scatter of a window, or of an ordered `LIMIT BY` (see `partitionSortingForLimitBy`), is the
        /// operation's own scatter by hash. Hash scatters choose their stream counts independently of the
        /// table partitions and do not need the reading-specific check.
        const auto processor_kind = sorting->isPartitionedForLimitBy() ? ReadFromMergeTree::ProcessorKind::LimitBy
                                                                       : ReadFromMergeTree::ProcessorKind::Window;
        if (!sorting->getSettings().size_limits.hasLimits()
            && reusesTablePartitions(property, partition_by_names, /*has_own_scatter=*/ true, partitionReuseOf(settings, processor_kind)))
        {
            sorting->skipScatterByPartition();
            return property;
        }

        /// Scattering puts every value of the `PARTITION BY` tuple in one output stream, making this
        /// sorting a new disjointness source with the identity over those columns as its partition key.
        return makeHashPartitionedProperty(*sorting->getInputHeaders().front(), partition_by_names);
    }

    if (!property)
        return {};

    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
    {
        property->column_actions.mergeInplace(expression->getExpression().clone());
        return property;
    }

    if (const auto * filter = typeid_cast<const FilterStep *>(&step))
    {
        property->column_actions.mergeInplace(filter->getExpression().clone());
        return property;
    }

    if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
    {
        /// `ARRAY JOIN` keeps every emitted row in its source row's stream, so disjointness survives.
        /// `buildArrayJoinDAG` records exploded columns as `ARRAY_JOIN` nodes so the key check can reject
        /// dependencies through them, rather than matching an element to its source array of the same name.
        /// Other key columns remain traceable to the partitioning expression.
        property->column_actions.mergeInplace(buildArrayJoinDAG(*array_join));
        return property;
    }

    if (const auto * window = typeid_cast<const WindowStep *>(&step))
    {
        /// Window computation keeps each row within its input stream. After the last window,
        /// `query_plan_enable_multithreading_after_window_functions` can resize to `max_threads`, mixing
        /// streams. A window without a full sort description (`OVER ()`) merges them into a single stream
        /// and prevents downstream steps from reusing their parallelism.
        if (window->hasStreamsFanOut() || window->getWindowDescription().full_sort_description.empty())
            return {};

        /// Window results are new inputs to subsequent expressions, independent of earlier column lineage.
        /// Recording them lets downstream consumers resolve keys that include window result columns.
        for (const auto & function : window->getWindowFunctions())
        {
            const auto & column = window->getOutputHeader()->getByName(function.column_name);
            property->column_actions.addOrReplaceInOutputs(property->column_actions.addInput(column));
        }
        return property;
    }

    if (auto * creating_set = typeid_cast<CreatingSetStep *>(&step))
    {
        /// The set is keyed on all columns of its input header. When these keys determine disjoint
        /// streams, independent per-stream deduplication can remove all duplicates before the single set
        /// fill, leaving it only unique rows to hash. This preliminary pass is best-effort: it can abandon
        /// deduplication on mostly-unique input because the set fill always deduplicates its input.
        if (settings.creating_set_partitions_independently && !creating_set->usesExternalTable()
            && partitionDeterminedByKeys(*property, creating_set->getInputHeaders().front()->getNames()))
        {
            creating_set->enablePreliminaryDistinct();
        }

        return {};
    }

    if (auto * aggregating = typeid_cast<AggregatingStep *>(&step))
    {
        /// `max_rows_to_group_by` is a global `GROUP BY` limit, enforced during the merge phase in normal
        /// aggregation. Skipping the merge would enforce it against each stream's own hash table instead
        /// of the combined groups, so the merge must remain when this limit is set.
        /// Aggregation without keys returns one row for every stream, even an empty one. A constant
        /// partition key, such as the scatter of a window `PARTITION BY 'c'`, is determined by no keys,
        /// so the empty key set must be rejected explicitly.
        const auto & keys = aggregating->getParams().keys;
        if (settings.aggregate_partitions_independently && !aggregating->isGroupingSets() && !keys.empty()
            && aggregating->getParams().max_rows_to_group_by == 0 && partitionDeterminedByKeys(*property, keys))
        {
            aggregating->skipMerging();
        }
    }

    return {};
}

void applyStreamDisjointness(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root)
{
    /// An absent property means that the streams are not known to be disjoint.
    std::optional<StreamDisjointnessProperty> property;
    auto propagate = [&](QueryPlan::Node & node)
    {
        /// Joins and unions do not propagate their inputs' disjointness. Only unary steps inherit it,
        /// so the last visited child's property is sufficient.
        if (node.children.size() != 1)
            property.reset();

        property = applyStreamDisjointness(node, std::move(property), optimization_settings);
    };

    Stack stack;
    /// Visit children first so a unary step receives the property computed for its input.
    traverseQueryPlan(stack, root, NoOp{}, propagate);
}

}
