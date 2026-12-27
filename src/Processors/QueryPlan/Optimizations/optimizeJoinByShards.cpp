#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/MultiwayMergeJoinStep.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/SpillingHashJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/Optimizations/useDataParallelAggregation.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Core/Block.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StackWithMemoryTracking.h>

#include <queue>

namespace DB
{
namespace QueryPlanOptimizations
{

static ReadFromMergeTree * findReadingStep(const QueryPlan::Node & node)
{
    IQueryPlanStep * step = node.step.get();
    if (auto * reading = typeid_cast<ReadFromMergeTree *>(step))
    {
        if (reading->isQueryWithFinal())
            return nullptr;

        if (reading->isParallelReadingEnabled())
            return nullptr;

        /// A bucketed read of a distributed plan reads only the marks pinned to its bucket. Splitting
        /// into layers takes the ranges of the whole table, so every bucket would read all rows.
        if (reading->getDistributedReadBucketCount() > 0)
            return nullptr;

        /// A reading already claimed by the independent-partitions optimization (for DISTINCT,
        /// LIMIT BY or aggregation) outputs one port per partition, while reading by layers outputs
        /// one port per primary-key range. Both are contracts about which rows go to which output
        /// port, consumed positionally by the steps above, so a single read can satisfy only one of
        /// them: partitions generally do not form primary-key ranges, and there is no repartitioning
        /// step between the two consumers that could convert one port layout into the other.
        if (reading->willOutputEachPartitionThroughSeparatePort())
            return nullptr;

        return reading;
    }

    return nullptr;
}

static ActionsDAG makeSourceDAG(ReadFromMergeTree & source)
{
    if (const auto & prewhere_info = source.getPrewhereInfo())
        return prewhere_info->prewhere_actions.clone();

    return ActionsDAG(source.getOutputHeader()->getColumnsWithTypeAndName());
}

/// This function builds a common DAG which is a merge of DAGs from Filter and Expression steps chain.
static bool updateDAG(const QueryPlan::Node & node, ActionsDAG & dag)
{
    if (node.children.size() != 1)
        return false;

    IQueryPlanStep * step = node.step.get();

    /// A preliminary `DISTINCT` deduplicates each stream independently, so it keeps the shards. A final one
    /// merges its input into a single stream, which leaves this side with one stream while the other side
    /// is still split into shards, and a `YShaped` join cannot fall back to a regular join in that case.
    if (auto * distinct = typeid_cast<DistinctStep *>(step))
        return distinct->isPreliminary();

    if (auto * expression = typeid_cast<ExpressionStep *>(step))
    {
        dag.mergeInplace(expression->getExpression().clone());
        return true;
    }

    if (auto * filter = typeid_cast<FilterStep *>(step))
    {
        dag.mergeInplace(filter->getExpression().clone());
        return true;
    }

    if (auto * array_join = typeid_cast<ArrayJoinStep *>(step))
    {
        const auto & array_joined_columns = array_join->getColumns();

        UnorderedSetWithMemoryTracking<std::string_view> keys_set(array_joined_columns.begin(), array_joined_columns.end());

        /// Remove array joined columns from outputs.
        /// Types are changed after ARRAY JOIN, and we can't use this columns anyway.
        ActionsDAG::NodeRawConstPtrs outputs;
        outputs.reserve(dag.getOutputs().size());

        for (const auto & output : dag.getOutputs())
        {
            if (!keys_set.contains(output->result_name))
                outputs.push_back(output);
        }

        dag.getOutputs() = std::move(outputs);
        return true;
    }

    return false;
}

/// This function finds the common prefix of PK for left and right tables,
/// which is also used in JOIN equality condition.
///
/// Only the prefix size is needed, but here we additionally return names for debugging.
static JoinStep::PrimaryKeySharding findCommonPrimaryKeyPrefixByJoinKey(
    ReadFromMergeTree * lhs_reading, const ActionsDAG & lhs_dag,
    ReadFromMergeTree * rhs_reading, const ActionsDAG & rhs_dag,
    const TableJoin::JoinOnClause & clause,
    VectorWithMemoryTracking<size_t> & matched_clause_keys)
{
    const auto & lhs_pk = lhs_reading->getStorageMetadata()->getPrimaryKey();
    if (lhs_pk.column_names.empty())
        return {};

    const auto & rhs_pk = rhs_reading->getStorageMetadata()->getPrimaryKey();
    if (rhs_pk.column_names.empty())
        return {};

    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> lhs_outputs;
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> rhs_outputs;

    for (const auto & output : lhs_dag.getOutputs())
        lhs_outputs.emplace(output->result_name, output);
    for (const auto & output : rhs_dag.getOutputs())
        rhs_outputs.emplace(output->result_name, output);

    /// Here we match the DAG of PK and the DAG which is used in the query.
    const auto & lhs_pk_dag = lhs_pk.expression->getActionsDAG();
    const auto & lhs_pk_colum_names = lhs_pk.column_names;
    auto lhs_matches = matchTrees(lhs_pk_dag.getOutputs(), lhs_dag, false);
    const auto & rhs_pk_dag = rhs_pk.expression->getActionsDAG();
    const auto & rhs_pk_colum_names = rhs_pk.column_names;
    auto rhs_matches = matchTrees(rhs_pk_dag.getOutputs(), rhs_dag, false);

    JoinStep::PrimaryKeySharding sharding;

    bool first = true;
    for (size_t pos = 0; pos < lhs_pk_colum_names.size() && pos < rhs_pk_colum_names.size(); ++pos)
    {
        /// The layer split compares key values as `greater(tuple(pk), tuple(border))`, and an IEEE
        /// comparison answers false for `NaN` against anything, so a row with a `NaN` key fails the
        /// filter of every layer - including the last one, which only has a lower bound - and is
        /// dropped at read time. `Null` and a `NaN` nested in a container compare inconsistently there
        /// for the same reason, which is why every other consumer of
        /// `splitIntersectingPartsRangesIntoLayers` gates on this predicate. Only the prefix the split
        /// actually reads has to be safe, so an unsafe column just ends the prefix here.
        if (!isSafePrimaryDataKeyType(*lhs_pk.data_types[pos]) || !isSafePrimaryDataKeyType(*rhs_pk.data_types[pos]))
            break;

        bool ldesc = (pos < lhs_pk.reverse_flags.size()) ? lhs_pk.reverse_flags[pos] : false;
        bool rdesc = (pos < rhs_pk.reverse_flags.size()) ? rhs_pk.reverse_flags[pos] : false;
        if (ldesc != rdesc)
            break;

        if (first)
        {
            first = false;
            sharding.is_reverse_order = ldesc;
        }
        else
        {
            if (sharding.is_reverse_order != ldesc)
                break;
        }

        const auto * lhs_pk_output = lhs_pk_dag.tryFindInOutputs(lhs_pk_colum_names[pos]);
        const auto * rhs_pk_output = rhs_pk_dag.tryFindInOutputs(rhs_pk_colum_names[pos]);

        /// This should never happen.
        if (!lhs_pk_output || !rhs_pk_output)
            break;

        size_t keys_size = clause.key_names_left.size();

        /// Check all the equality conditions
        for (size_t i = 0; i < keys_size && sharding.size() <= pos; ++i)
        {
            const auto & left_name = clause.key_names_left[i];
            const auto & right_name = clause.key_names_right[i];

            // std::cerr << left_name << ' ' << right_name << std::endl;

            auto it = lhs_outputs.find(left_name);
            auto jt = rhs_outputs.find(right_name);

            /// This ideally should not happen as well.
            if (it == lhs_outputs.end() || jt == rhs_outputs.end())
                continue;

            /// Check if both keys any match the PK expression.
            auto lhs_match = lhs_matches.find(it->second);
            auto rhs_match = rhs_matches.find(jt->second);
            if (lhs_match == lhs_matches.end() || rhs_match == rhs_matches.end())
                continue;

            /// Match wrapped into monotonic function is not supported,
            /// but strict monotonic functions should work.
            if (lhs_match->second.monotonicity || rhs_match->second.monotonicity)
                continue;

            /// Check if both keys matched exactly to expected PK nodes.
            if (lhs_match->second.node == lhs_pk_output && rhs_match->second.node == rhs_pk_output)
            {
                sharding.emplace_back(lhs_pk_colum_names[pos], rhs_pk_colum_names[pos]);
                matched_clause_keys.push_back(i);
            }
        }

        if (sharding.size() <= pos)
            break;
    }

    return sharding;
}

/// Every row of an inner join has equal keys on both sides, so a right-side column equal to the right
/// primary key is the same shard key as the left one for the joins above.
static void addRightShardKeysToLeftDAG(
    ActionsDAG & lhs_dag,
    const VectorWithMemoryTracking<const ActionsDAG::Node *> & lhs_key_nodes,
    const ActionsDAG & rhs_dag,
    const ReadFromMergeTree & rhs_reading,
    const Block & lhs_input_header,
    const Block & output_header)
{
    const auto & rhs_pk = rhs_reading.getStorageMetadata()->getPrimaryKey();
    const auto & rhs_pk_dag = rhs_pk.expression->getActionsDAG();
    auto rhs_matches = matchTrees(rhs_pk_dag.getOutputs(), rhs_dag, false);

    for (const auto * output : rhs_dag.getOutputs())
    {
        auto match = rhs_matches.find(output);
        if (match == rhs_matches.end() || !match->second.node || match->second.monotonicity)
            continue;

        for (size_t pos = 0; pos < lhs_key_nodes.size(); ++pos)
        {
            if (match->second.node != rhs_pk_dag.tryFindInOutputs(rhs_pk.column_names[pos]))
                continue;

            const auto & name = output->result_name;
            const auto * column = output_header.findByName(name);
            if (column && !lhs_input_header.has(name) && !lhs_dag.tryFindInOutputs(name)
                && column->type->equals(*lhs_key_nodes[pos]->result_type))
                lhs_dag.getOutputs().push_back(&lhs_dag.addAlias(*lhs_key_nodes[pos], name));
            break;
        }
    }
}

/// We can apply sharding for multiple join steps at the same time.
/// We only need to check that sharding is the same for all the sources.
struct JoinsAndSourcesWithCommonPrimaryKeyPrefix
{
    /// Join step and sharding prefix which can be applied.
    struct JoinAndSharding
    {
        JoinStep * join;
        JoinStep::PrimaryKeySharding sharding;
    };

    ListWithMemoryTracking<JoinAndSharding> joins;
    ListWithMemoryTracking<std::pair<MultiwayMergeJoinStep *, JoinStep::PrimaryKeySharding>> multiway_joins;
    /// Separately, store joins which use full sorting merge algorithm.
    /// We should mark this joins to keep the number of streams for the left table the same.
    ListWithMemoryTracking<JoinStep *> joins_to_keep_in_order;
    /// Source steps are kept according to in-order traverse.
    /// The important part that the first source is the left-most.
    ListWithMemoryTracking<ReadFromMergeTree *> sources;
    /// For sorting steps which are created for full sorting merge algorithm,
    /// We need to change the sorting mode to sort partitions independently.
    ListWithMemoryTracking<SortingStep *> sorting_steps;
    /// Merge-join sorting steps above this subtree whose join has not been reached yet. They move to
    /// `sorting_steps` once that join is sharded. If it is not, they are left alone: such a sort then feeds
    /// a single merge join, which needs one stream per side, so it must merge the shards of a sharded join
    /// below it instead of keeping them (a `FinishSorting` above a `full_sorting_merge` join is normal - the
    /// join emits its result in key order).
    ListWithMemoryTracking<SortingStep *> pending_sorting_steps;
    /// Apply the minimum prefix in case of multiple joins.
    size_t common_prefix = std::numeric_limits<size_t>::max();
    /// Whether the common primary key prefix used for sharding is in reverse order.
    bool is_reverse_order = false;
};

/// Apply the sharding optimization for the chosen joins.
static void apply(struct JoinsAndSourcesWithCommonPrimaryKeyPrefix & data)
{
    // std::cerr << "... apply for prefix " << data.common_prefix << " and joins " << data.joins.size() << std::endl;

    if (data.common_prefix == 0 || (data.joins.empty() && data.multiway_joins.empty()))
        return;

    /// The shards are ranges of the primary key, and the parts written with a previous sorting key of a table
    /// cannot be compared with the others by their primary index. Only the parts that the query reads count.
    for (const auto & source : data.sources)
        if (source->hasPartsToReadWithPreviousSortingKey())
            return;

    /// Here we take all the parts from all the sources.
    /// Update part index to restore back the set of parts.
    RangesInDataParts all_parts;
    /// The `part_index_in_query` a part had in its source, by its position in `all_parts`.
    VectorWithMemoryTracking<size_t> original_part_indexes;
    VectorWithMemoryTracking<ReadFromMergeTree::AnalysisResultPtr> analysis_results;
    for (auto & source : data.sources)
    {
        auto analysis_result = source->getAnalyzedResult();
        if (!analysis_result)
            analysis_result = source->selectRangesToRead();

        size_t added_parts = all_parts.size();
        /// Renumber part_index_in_query to be contiguous starting from added_parts.
        /// Index analysis and filterPartsByQueryConditionCache may drop parts from selectRangesToRead(),
        /// leaving non-contiguous part_index_in_query values. The distribution logic
        /// below assumes contiguous indices to assign parts back to their sources.
        /// The original index is remembered: the read step keys its per-part state
        /// (the ranges read by the skip indexes, the `_part_index` virtual column) by it.
        for (size_t local_idx = 0; local_idx < analysis_result->parts_with_ranges.size(); ++local_idx)
        {
            all_parts.push_back(analysis_result->parts_with_ranges[local_idx]);
            original_part_indexes.push_back(all_parts.back().part_index_in_query);
            all_parts.back().part_index_in_query = added_parts + local_idx;
        }

        analysis_results.push_back(std::move(analysis_result));
    }

    /// Split all the parts by layers.
    /// Generally, it should work because we don't use the part a lot. The only needed info is the PK prefix.
    /// The types of PK prefix expression always match because JOIN equality is applied to identical types (after conversions).
    auto logger = getLogger("optimizeJoinByLayers");
    auto all_split = splitIntersectingPartsRangesIntoLayers(
        all_parts, data.sources.front()->getNumStreams(), data.common_prefix, data.is_reverse_order, logger);

    /// Each layer is read by one stream, so with a single layer sharding gains no parallelism and loses the
    /// multi-stream read of each side. An `ASOF` join is then left unsharded.
    if (all_split.layers.size() < 2
        && std::ranges::any_of(data.joins, [](const auto & join_and_sharding)
            { return join_and_sharding.join->getJoin()->getTableJoin().strictness() == JoinStrictness::Asof; }))
        return;

    VectorWithMemoryTracking<SplitPartsByRanges> splits(analysis_results.size());
    splits[0].borders = std::move(all_split.borders);
    splits[0].in_reverse_order = data.is_reverse_order;
    for (size_t i = 1; i < splits.size(); ++i)
    {
        splits[i].borders = splits[0].borders;
        splits[i].in_reverse_order = splits[0].in_reverse_order;
    }

    /// After we got a layers, restore the part source back.
    for (auto & layer : all_split.layers)
    {
        std::sort(layer.begin(), layer.end(),
            [](const RangesInDataPart & lhs, const RangesInDataPart & rhs)
            { return lhs.part_index_in_query < rhs.part_index_in_query; });

        size_t next_part = 0;
        size_t sum_parts = 0;
        for (size_t i = 0; i < splits.size(); ++i)
        {
            auto & new_layer = splits[i].layers.emplace_back();
            size_t num_parts_in_source = analysis_results[i]->parts_with_ranges.size();
            while (next_part < layer.size() && layer[next_part].part_index_in_query < sum_parts + num_parts_in_source)
            {
                auto & new_part_range = new_layer.emplace_back(layer[next_part]);
                new_part_range.part_index_in_query = original_part_indexes[new_part_range.part_index_in_query];
                ++next_part;
            }
            sum_parts += num_parts_in_source;
        }
    }

    /// Attach split parts to analysis result. Hopefully no other optimization would be done.
    for (size_t i = 0; i < splits.size(); ++i)
        analysis_results[i]->split_parts = std::move(splits[i]);

    /// Apply sharding to joins with the minimum prefix.
    for (auto & join_and_sharding : data.joins)
    {
        join_and_sharding.sharding.resize(data.common_prefix);
        join_and_sharding.join->enableJoinByLayers(std::move(join_and_sharding.sharding));
    }

    for (auto & [multiway_join, sharding] : data.multiway_joins)
    {
        sharding.resize(data.common_prefix);
        multiway_join->enableJoinByLayers(std::move(sharding));
    }

    /// Apply sharding for JOIN sorting steps.
    for (const auto & sorting_step : data.sorting_steps)
        sorting_step->convertToPartitionedFinishSorting();

    /// Do not break shards after full_sorting_merge JOIN. For hash join it is automatically true.
    for (const auto & join_step : data.joins_to_keep_in_order)
        join_step->keepLeftPipelineLayout();
}

/// Join can be executed by independent shards if the same sharding can apply for the keft and right part,
/// and also the join condition can be applied within shard independently (only equality is supported).
///
/// In case if left and right tables are reading from MergeTree, we check for PK prefix
/// and enable the special reading mode where each output port correspond to the independent shard.
///
/// The case with multiple joins is supported.
/// Generally, we can apply sharding to JOIN if
/// * the leftmost source of the left subtree and the leftmost source of the right subtree is reading from MergerTree
/// * no steps from source to JOIN can break sharding
///
/// The last criteria
/// * true for Expression, Filter, HashJoin steps
/// * can be enforced for fill_sorting_merge JOIN and Sorting step added for it
///
/// The algorithm finds as many JOIN steps as it can and apply optimization for the minimum possible prefix.
void optimizeJoinByShards(QueryPlan::Node & root)
{
    /// The algorithm is basically DFS which build the Result structure for the every child step,
    /// And then update the Result for the current step or apply the optimization.
    struct Result
    {
        JoinsAndSourcesWithCommonPrimaryKeyPrefix joins;
        /// For the leftmost source, we are building the DAG which represent expression execution.
        ActionsDAG dag;
    };

    struct Frame
    {
        const QueryPlan::Node * node;
        size_t next_child_to_process = 0;
        VectorWithMemoryTracking<std::optional<Result>> results{};
    };

    std::optional<Result> result;
    StackWithMemoryTracking<Frame> stack;
    stack.push({&root});

    while (!stack.empty())
    {
        auto & frame = stack.top();
        if (frame.next_child_to_process > 0)
            frame.results.push_back(std::move(result));

        result = {};

        if (frame.next_child_to_process < frame.node->children.size())
        {
            stack.push({frame.node->children[frame.next_child_to_process]});
            ++frame.next_child_to_process;
            continue;
        }

        if (auto * join_step = typeid_cast<JoinStep *>(frame.node->step.get()))
        {
            const auto & join = join_step->getJoin();

            auto * hash_join = typeid_cast<HashJoin *>(join.get());
            auto * full_sorting_merge_join = typeid_cast<FullSortingMergeJoin *>(join.get());
            bool is_algo_supported = hash_join || full_sorting_merge_join;

            bool can_split_left_table = frame.results.front() != std::nullopt && is_algo_supported && !join->hasDelayedBlocks();
            // std::cerr << "can_split_left_table " << can_split_left_table << std::endl;

            const auto & table_join = join->getTableJoin();
            auto kind = table_join.kind();
            auto strictness = table_join.strictness();
            const auto & clauses = table_join.getClauses();
            const bool is_asof = strictness == JoinStrictness::Asof;

            bool can_split_join = frame.results.back() != std::nullopt && can_split_left_table
                && (isLeft(kind) || isRight(kind) || isInner(kind) || isFull(kind))
                && (!is_asof || full_sorting_merge_join)
                && clauses.size() == 1;

            // std::cerr << "can_split_join " << can_split_join << std::endl;

            JoinStep::PrimaryKeySharding sharding;
            VectorWithMemoryTracking<size_t> matched_clause_keys;
            if (can_split_join)
            {
                /// The closest match of an `ASOF` row is among the rows with the same equality keys,
                /// so the join is split by those keys only, without the trailing `ASOF` key.
                auto clause = clauses[0];
                if (is_asof)
                {
                    clause.key_names_left.pop_back();
                    clause.key_names_right.pop_back();
                }

                // std::cerr << frame.results.front()->dag.dumpDAG() << std::endl;
                // std::cerr << frame.results.back()->dag.dumpDAG() << std::endl;

                /// Note: join_use_nulls is not supported.
                /// This is because we append toNullable function.
                /// We can remove this function from the DAG or mark is as identity later.

                sharding = findCommonPrimaryKeyPrefixByJoinKey(
                    frame.results.front()->joins.sources.front(), frame.results.front()->dag,
                    frame.results.back()->joins.sources.front(), frame.results.back()->dag,
                    clause, matched_clause_keys);

                /// An `ASOF` join does not join a group below it that is split by more keys: it would cut that split
                /// to the `ASOF` equality keys, which often have few values.
                auto is_split_by_more_keys = [&](const std::optional<Result> & input)
                {
                    return !(input->joins.joins.empty() && input->joins.multiway_joins.empty()) && sharding.size() < input->joins.common_prefix;
                };
                if (is_asof && (is_split_by_more_keys(frame.results.front()) || is_split_by_more_keys(frame.results.back())))
                    sharding = {};
            }

            // std::cerr << "common_prefix " << common_prefix << std::endl;

            if (!sharding.empty())
            {
                result = std::move(frame.results.front());

                if (isInner(kind))
                {
                    VectorWithMemoryTracking<const ActionsDAG::Node *> lhs_key_nodes;
                    for (size_t key : matched_clause_keys)
                        lhs_key_nodes.push_back(result->dag.tryFindInOutputs(clauses[0].key_names_left[key]));
                    if (std::ranges::all_of(lhs_key_nodes, [](const auto * node) { return node != nullptr; }))
                        addRightShardKeysToLeftDAG(
                            result->dag, lhs_key_nodes, frame.results.back()->dag, *frame.results.back()->joins.sources.front(),
                            *join_step->getInputHeaders().front(), *join_step->getOutputHeader());
                }

                /// Here we choose the minimal common prefix.
                /// Applying optimization to more joins is potentially better.
                /// Hopefully, even the first PK column would be enough to shard the data.
                result->joins.common_prefix = std::min(result->joins.common_prefix, sharding.size());
                result->joins.common_prefix = std::min(result->joins.common_prefix, frame.results.back()->joins.common_prefix);

                result->joins.is_reverse_order = sharding.is_reverse_order;
                result->joins.joins.emplace_back(join_step, std::move(sharding));
                result->joins.joins.splice(result->joins.joins.end(), std::move(frame.results.back()->joins.joins));
                result->joins.multiway_joins.splice(result->joins.multiway_joins.end(), std::move(frame.results.back()->joins.multiway_joins));
                result->joins.sources.splice(result->joins.sources.end(), std::move(frame.results.back()->joins.sources));
                result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(frame.results.back()->joins.sorting_steps));
                /// The pre-sorts of both sides feed a sharded join now, so they sort each shard independently.
                result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(result->joins.pending_sorting_steps));
                result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(frame.results.back()->joins.pending_sorting_steps));
                result->joins.joins_to_keep_in_order.splice(result->joins.joins_to_keep_in_order.end(), std::move(frame.results.back()->joins.joins_to_keep_in_order));

                frame.results.back() = std::nullopt;

                /// The rows a RIGHT or FULL join adds for non-joined right rows have default values in the left
                /// columns, so they are not in the shard of the left key, and no join above can be sharded by it.
                if (isRightOrFull(kind))
                {
                    apply(result->joins);
                    result.reset();
                }
            }
            else if (can_split_left_table && join->pipelineType() != JoinPipelineType::YShaped && !isRightOrFull(kind))
            {
                /// A hash join probes each left stream independently, so the shards of the left table
                /// survive it and a join above can still be sharded. A `full_sorting_merge` join that is
                /// not sharded itself merges its left input into a single stream and spreads its result
                /// over `max_streams` arbitrary streams, which are not the shards anymore: the chain stops
                /// here, and the sharding found below is applied as it is (see the end of the loop).
                /// TODO : check if any type conversion is needed for join_use_nulls.
                result = std::move(frame.results.front());
                result->joins.joins_to_keep_in_order.emplace_back(join_step);
            }
        }
        else if (auto * multiway_join = typeid_cast<MultiwayMergeJoinStep *>(frame.node->step.get()))
        {
            /// Every input is matched against the first one, so the inputs can form any tree.
            bool can_split = frame.results.size() >= 2
                && std::ranges::all_of(frame.results, [](const auto & input) { return input.has_value(); });
            VectorWithMemoryTracking<JoinStep::PrimaryKeySharding> shardings;
            for (size_t i = 1; can_split && i < frame.results.size(); ++i)
            {
                TableJoin::JoinOnClause clause;
                clause.key_names_left = multiway_join->getKeyNames(0);
                clause.key_names_right = multiway_join->getKeyNames(i);
                VectorWithMemoryTracking<size_t> matched_clause_keys;
                auto sharding = findCommonPrimaryKeyPrefixByJoinKey(
                    frame.results.front()->joins.sources.front(), frame.results.front()->dag,
                    frame.results[i]->joins.sources.front(), frame.results[i]->dag,
                    clause, matched_clause_keys);

                can_split = !sharding.empty() && (shardings.empty() || sharding.is_reverse_order == shardings.front().is_reverse_order);
                shardings.push_back(std::move(sharding));
            }

            if (can_split)
            {
                result = std::move(frame.results.front());
                result->joins.is_reverse_order = shardings.front().is_reverse_order;
                result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(result->joins.pending_sorting_steps));
                for (size_t i = 1; i < frame.results.size(); ++i)
                {
                    auto & input = frame.results[i]->joins;
                    result->joins.common_prefix = std::min({result->joins.common_prefix, shardings[i - 1].size(), input.common_prefix});
                    result->joins.joins.splice(result->joins.joins.end(), std::move(input.joins));
                    result->joins.multiway_joins.splice(result->joins.multiway_joins.end(), std::move(input.multiway_joins));
                    result->joins.sources.splice(result->joins.sources.end(), std::move(input.sources));
                    result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(input.sorting_steps));
                    result->joins.sorting_steps.splice(result->joins.sorting_steps.end(), std::move(input.pending_sorting_steps));
                    result->joins.joins_to_keep_in_order.splice(result->joins.joins_to_keep_in_order.end(), std::move(input.joins_to_keep_in_order));
                    frame.results[i] = std::nullopt;
                }
                result->joins.multiway_joins.emplace_back(multiway_join, std::move(shardings.front()));
            }
        }
        else if (typeid_cast<DelayedCreatingSetsStep *>(frame.node->step.get()))
        {
            result = std::move(frame.results.front());
        }
        else if (auto * source = findReadingStep(*frame.node))
        {
            result.emplace();
            result->joins.sources.emplace_back(source);
            result->dag = makeSourceDAG(*source);
        }
        else if (auto * sorting = typeid_cast<SortingStep *>(frame.node->step.get());
            sorting && sorting->isSortingForMergeJoin() && sorting->getType() == SortingStep::Type::FinishSorting)
        {
            /// The input is already sorted: either a read in order, or a `full_sorting_merge` join below,
            /// which emits its result in key order. Whether the sort keeps the streams (one per shard) or
            /// merges them is decided at the join it feeds.

            if (frame.results.size() == 1 && frame.results[0])
            {
                result = std::move(frame.results[0]);
                result->joins.pending_sorting_steps.push_back(sorting);
            }
        }
        else if (frame.results.size() == 1 && frame.results[0])
        {
            if (updateDAG(*frame.node, frame.results[0]->dag))
                result = std::move(frame.results[0]);
        }

        for (auto & cur_result : frame.results)
            if (cur_result)
                apply(cur_result->joins);

        stack.pop();
    }

    if (result)
        apply(result->joins);
}

/// Shard a `parallel_full_sorting_merge` join into independent per-shard merge joins by the hash of the
/// join keys.
///
/// Unlike `optimizeJoinByShards` above (which shards by primary-key ranges and only works when both sides
/// read from MergeTree in order), this works on any unsorted input: each side's pre-join full
/// `SortingStep` is switched to scatter the rows by the hash of the join keys into independent partitions
/// and sort each partition (one sorted stream per shard), and the join is executed shard-by-shard
/// (`JoinStep::enableJoinByLayers` -> `joinPipelinesYShapedByShards`). Because the partitioning depends only
/// on the join-key values (and equal values hash equally through `LowCardinality`/`Nullable` wrappers, per
/// `IColumn::computeHashInto`), equal keys land in the same shard on both sides. The join output is unordered.
void optimizeParallelFullSortingMergeJoin(QueryPlan::Node & root, size_t num_shards)
{
    /// Need at least two shards to gain anything; with one shard this is a plain single merge join.
    if (num_shards <= 1)
        return;

    StackWithMemoryTracking<QueryPlan::Node *> stack;
    stack.push(&root);

    while (!stack.empty())
    {
        auto * node = stack.top();
        stack.pop();

        if (auto * join_step = typeid_cast<JoinStep *>(node->step.get());
            join_step && node->children.size() == 2)
        {
            const auto & join = join_step->getJoin();
            const auto & table_join = join->getTableJoin();

            /// Only shard when `parallel_full_sorting_merge` was the algorithm actually selected. Both
            /// algorithms build the same `FullSortingMergeJoin`, so `join_algorithm` membership is not
            /// enough: with `full_sorting_merge,parallel_full_sorting_merge` the priority list selects plain
            /// `full_sorting_merge` and the parallel variant is an unreached fallback, so the sharded
            /// (unordered) rewrite must not fire. `FullSortingMergeJoin::isParallel` carries the selected
            /// algorithm over from `chooseJoinAlgorithm`.
            ///
            /// `ASOF` joins also use `FullSortingMergeJoin` but cannot be sharded by the hash of the whole
            /// key list: its trailing key is the inequality key, so rows with equal equality keys but
            /// different `ASOF` values would land in different shards and the closest match could be missed.
            /// Hashing by the equality keys only would sort all rows of one key value in one shard, without the parallel sort.
            const auto * full_sorting_merge_join = typeid_cast<const FullSortingMergeJoin *>(join.get());
            if (full_sorting_merge_join
                && full_sorting_merge_join->isParallel()
                && table_join.strictness() != JoinStrictness::Asof
                && table_join.getClauses().size() == 1)
            {
                auto * left_sort = typeid_cast<SortingStep *>(node->children[0]->step.get());
                auto * right_sort = typeid_cast<SortingStep *>(node->children[1]->step.get());

                /// Only a plain full sort (`Type::Full`) is scattered: the input is unsorted, so each shard
                /// sorts from scratch (`convertToScatteredFullSort`). Losing the input order is safe - this
                /// sort exists only to feed the merge join, whose result is unordered anyway.
                ///
                /// An already-sorted side (`FinishSorting`: a MergeTree read in order, or any input
                /// recognized as pre-sorted) must NOT be scattered, tempting as an order-preserving scatter
                /// is. It can deadlock: a `ScatterByPartitionTransform` does not consume new input until all
                /// partition chunks of the previous one are pushed, while its consumers (per-partition
                /// `MergingSortedTransform`s, per-shard `MergeJoinTransform`s) wait for a chunk of one
                /// specific input each. Two such scatters then form a circular wait - A blocked pushing to
                /// shard `i` whose merge waits on B, B blocked pushing to shard `j` whose merge waits on A
                /// (seen as `Logical error: Pipeline stuck` in the AST fuzzer). The full-sort path is immune
                /// while every shard lane is demanded: a sleeping lane never starts draining its input.
                ///
                /// A pre-sorted side therefore runs as a single merge join, exactly like
                /// `full_sorting_merge`, keeping the in-order read and its virtual rows
                /// (`read_in_order_use_virtual_row`) intact. Such sides can still be joined shard-by-shard
                /// without a shuffle by the primary-key-range path (`optimizeJoinByShards`,
                /// `query_plan_join_shard_by_pk_ranges`), which splits both reads at the source.
                auto is_scatterable_merge_join_sort = [](const SortingStep & sort)
                {
                    return sort.isSortingForMergeJoin() && sort.getType() == SortingStep::Type::Full;
                };
                if (left_sort && right_sort
                    && is_scatterable_merge_join_sort(*left_sort)
                    && is_scatterable_merge_join_sort(*right_sort))
                {
                    const auto & clause = table_join.getClauses().front();
                    const auto & left_header = left_sort->getOutputHeader();
                    const auto & right_header = right_sort->getOutputHeader();

                    /// Do not shard when a join key is (or contains) a type whose hash-based shard selection
                    /// is not consistent with the merge-join `compareAt` - floating-point (`-0.0` == `+0.0`,
                    /// NaN == NaN), `JSON`/`Object`, or `Dynamic` - so equal keys could land in different
                    /// shards and the match would be lost (see `keyTypeBreaksHashSharding`). If a key
                    /// column cannot be found to check its type, be conservative and skip sharding as well.
                    /// The join then runs as a single merge join, exactly like `full_sorting_merge`.
                    bool can_shard = left_header && right_header;
                    for (size_t i = 0; can_shard && i < clause.key_names_left.size(); ++i)
                    {
                        const auto * left_key = left_header->findByName(clause.key_names_left[i]);
                        const auto * right_key = right_header->findByName(clause.key_names_right[i]);
                        if (!left_key || !right_key
                            || keyTypeBreaksHashSharding(*left_key->type)
                            || keyTypeBreaksHashSharding(*right_key->type))
                            can_shard = false;
                    }

                    if (can_shard)
                    {
                        left_sort->convertToScatteredFullSort(num_shards);
                        right_sort->convertToScatteredFullSort(num_shards);

                        JoinStep::PrimaryKeySharding sharding;
                        for (size_t i = 0; i < clause.key_names_left.size(); ++i)
                            sharding.emplace_back(clause.key_names_left[i], clause.key_names_right[i]);
                        join_step->enableJoinByLayers(std::move(sharding));
                    }
                }
            }
        }

        for (auto * child : node->children)
            stack.push(child);
    }
}


/// Follows a join input down to the MergeTree read it consumes, through the steps which keep every row in
/// its stream and keep the join key columns, so that the output ports of the read reach the join as they
/// are. On success `dag` maps the columns of the read to the columns of the join input.
static ReadFromMergeTree * findReadingForJoinByPartitions(const QueryPlan::Node & node, std::optional<ActionsDAG> & dag)
{
    if (auto * reading = findReadingStep(node))
    {
        /// Already split into layers of primary key ranges, by `optimizeJoinByShards` or for a window.
        if (const auto & analysis = reading->getAnalyzedResult(); analysis && !analysis->split_parts.layers.empty())
            return nullptr;

        /// A masking policy rewrites the values of a column inside the reader, so a join key which is a
        /// column of the read may differ from the value the partition of its row was computed from.
        if (reading->getMergeTreeData().hasEnabledMaskingPolicies(reading->getContext()))
            return nullptr;

        dag = makeSourceDAG(*reading);
        return reading;
    }

    if (node.children.size() != 1)
        return nullptr;

    const auto * step = node.step.get();
    bool is_expression = typeid_cast<const ExpressionStep *>(step) || typeid_cast<const FilterStep *>(step);
    /// Only collects the keys of every stream into the runtime filter, the rows pass through.
    bool is_passthrough = typeid_cast<const BuildRuntimeFilterStep *>(step);
    if (!is_expression && !is_passthrough)
        return nullptr;

    auto * reading = findReadingForJoinByPartitions(*node.children.front(), dag);
    if (reading && is_expression)
        updateDAG(node, *dag);
    return reading;
}

/// The column of the read which the join key passes through unchanged, or nullptr.
static const ActionsDAG::Node * findReadColumnOfKey(const ActionsDAG & dag, const String & key_name)
{
    const auto * node = dag.tryFindInOutputs(key_name);
    while (node && node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node && node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
}

static bool hasImplicitTimeZone(const IDataType & type)
{
    if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(&type))
        return !date_time->hasExplicitTimeZone();
    if (const auto * date_time_64 = typeid_cast<const DataTypeDateTime64 *>(&type))
        return !date_time_64->hasExplicitTimeZone();
    return false;
}

/// Whether the partition key computes a value in a `DateTime` without an explicit time zone. Such a type
/// takes the time zone in effect when the table was created or loaded, which is not visible in its name,
/// so two tables with the same expression can put the same value into different partitions.
static bool partitionKeyDependsOnImplicitTimeZone(const KeyDescription & partition_key)
{
    for (const auto & node : partition_key.expression->getActionsDAG().getNodes())
    {
        if (anyInTypeTree(*node.result_type, [](const IDataType & type) { return hasImplicitTimeZone(type); }))
            return true;
    }
    return false;
}

/// `ALTER TABLE ... MODIFY COLUMN` of a partition key column is allowed from `Enum8` to `Int8` and from
/// `Enum16` to `Int16` (see `isSafeForKeyConversion`), and it does not move the rows between partitions.
/// A function of such a column can give another result for the number than it gave for the enum, e.g.
/// `toString`, so the parts written before the change are in the partitions of the old results.
static bool couldHaveBeenEnum(const IDataType & type)
{
    WhichDataType which(removeLowCardinality(type));
    return which.isInt8() || which.isInt16();
}

/// Returns the partition key expression of one join side with every column replaced by a placeholder
/// naming the position and the type of the join key equal to that column, or nullptr if the partition
/// key uses a column which is not a join key. If both sides give the same expression, rows with equal
/// join keys have equal partition values, hence equal partition IDs, in both tables.
///
/// The types are part of the placeholder because the same expression can map equal values of different
/// types to different partitions, e.g. `toYYYYMM` of a `DateTime` in different time zones.
///
/// It is about the partition which the current partition key gives for a row, which is not always the
/// partition the row is in, see `partsFollowPartitionKey`. For that check every element of the partition
/// key must be computed from one column.
static ASTPtr canonicalizePartitionKey(
    const KeyDescription & partition_key, const ActionsDAG & dag, const Names & key_names, VectorWithMemoryTracking<size_t> & used_keys)
{
    /// A hash join matches `-0.` with `0.`, and a partition key can put them into different partitions.
    if (partition_key.column_names.empty() || !partition_key.expression_list_ast
        || partitionKeyDependsOnImplicitTimeZone(partition_key)
        || partitionKeyCanDistinguishSignedZeros(partition_key.expression->getActionsDAG()))
        return nullptr;

    const auto & storage_columns = partition_key.expression->getRequiredColumnsWithTypes();

    struct KeyOfColumn
    {
        size_t position = 0;
        String placeholder;
        bool could_have_been_enum = false;
    };

    UnorderedMapWithMemoryTracking<String, KeyOfColumn> key_of_column;
    for (size_t i = 0; i < key_names.size(); ++i)
    {
        const auto * column = findReadColumnOfKey(dag, key_names[i]);
        if (!column)
            continue;

        /// The read must return the column in the type the partition value was computed from on insert.
        auto storage_column = storage_columns.tryGetByName(column->result_name);
        if (!storage_column || storage_column->type->getName() != column->result_type->getName())
            continue;

        key_of_column.emplace(
            column->result_name,
            KeyOfColumn{i, fmt::format("__join_key_{}_{}", i, column->result_type->getName()), couldHaveBeenEnum(*column->result_type)});
    }

    auto ast = partition_key.expression_list_ast->clone();
    for (const auto & element : ast->children)
    {
        NameSet columns_of_element;
        bool is_canonical = true;
        std::function<void(IAST &, bool)> replace_columns = [&](IAST & node, bool is_element)
        {
            if (auto * identifier = node.as<ASTIdentifier>())
            {
                /// The partition of a number which was an enum is known only if it is the number itself.
                auto it = key_of_column.find(identifier->name());
                if (it == key_of_column.end() || (!is_element && it->second.could_have_been_enum))
                {
                    is_canonical = false;
                    return;
                }

                columns_of_element.insert(identifier->name());
                identifier->setShortName(it->second.placeholder);
                used_keys.push_back(it->second.position);
                return;
            }

            for (const auto & child : node.children)
                replace_columns(*child, false);
        };
        replace_columns(*element, true);

        if (!is_canonical || columns_of_element.size() > 1)
            return nullptr;
    }

    return ast;
}

/// Whether every part is in the partition which the current partition key gives for the values in the
/// part. The layers are groups of partitions, so it is what makes the rows with equal join keys meet in
/// one layer, and what allows not reading a partition which the other table does not have.
///
/// It does not hold for the parts whose partition was computed in another way, e.g. before an
/// `ALTER TABLE ... MODIFY COLUMN` which changed the results of the partition key: a part keeps its
/// partition when it is merged or mutated. So the partition key is evaluated for every part, on the
/// smallest and on the largest value of each of its columns in the part, which are in the minmax index of
/// the part. Every element of the partition key is computed from one column (see
/// `canonicalizePartitionKey`), so these are the values of the element in two rows of the part.
///
/// For an element which is monotonic in its column it proves that every row of the part is in the
/// partition of the part. For another element (`a % 4`, a hash) it proves it for these two rows only,
/// and no metadata of a part tells more. A part passes with other rows in a wrong partition only if a
/// function gives other results than when the part was written for some of the values and not for the
/// smallest and the largest ones. The pruning of partitions by a filter (`WHERE a % 4 = 1` drops the
/// parts of the other partitions) has to assume that it does not happen as well: a function whose results
/// change is kept under another name for the partition keys (`moduloLegacy`, see
/// `MergeTreePartition::adjustPartitionKey`, used here too). A change of the type of a column is
/// different, it is an allowed operation: a function of a column whose type could have been changed is
/// not accepted at all (see `couldHaveBeenEnum`).
static bool partsFollowPartitionKey(const ReadFromMergeTree & reading, const RangesInDataParts & parts)
{
    const auto metadata = reading.getStorageMetadata();
    const auto minmax_columns = MergeTreeData::getMinMaxColumns(
        *metadata, reading.getMergeTreeData().getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);

    MutableColumns columns;
    for (const auto & column : minmax_columns)
        columns.push_back(column.type->createColumn());

    for (const auto & part : parts)
    {
        const auto minmax_index = part.data_part->getMinMaxIndex();
        if (!minmax_index->initialized || minmax_index->hyperrectangle.size() < columns.size())
            return false;

        for (bool is_largest : {false, true})
        {
            for (size_t i = 0; i < columns.size(); ++i)
            {
                const auto & range = minmax_index->hyperrectangle[i];
                if (!columns[i]->tryInsert(is_largest ? range.right : range.left))
                    return false;
            }
        }
    }

    Block block;
    size_t column_index = 0;
    for (const auto & column : minmax_columns)
    {
        block.insert({std::move(columns[column_index]), column.type, column.name});
        ++column_index;
    }

    const auto partition_columns = MergeTreePartition::executePartitionByExpression(metadata, block, reading.getContext());

    Block partition_key_sample;
    for (const auto & column : partition_columns)
        partition_key_sample.insert({column.type->createColumn(), column.type, column.name});

    size_t row = 0;
    for (const auto & part : parts)
    {
        for (size_t i = 0; i < 2; ++i, ++row)
        {
            Row value(partition_columns.size());
            size_t position = 0;
            for (const auto & column : partition_columns)
            {
                block.getByName(column.name).column->get(row, value[position]);
                ++position;
            }

            if (MergeTreePartition(std::move(value)).getID(partition_key_sample) != part.data_part->info.getPartitionId())
                return false;
        }
    }

    return true;
}

static void tryJoinByPartitions(QueryPlan::Node & node, JoinStep & join_step)
{
    /// A hash join, or a hash join which can spill to disk: every group of partitions gets its own
    /// (see `IJoin::cloneForShard`).
    const auto & join = join_step.getJoin();
    if (!typeid_cast<const HashJoin *>(join.get()) && !typeid_cast<const SpillingHashJoin *>(join.get()))
        return;

    if (!join->isCloneForShardSupported())
        return;

    const auto & table_join = join->getTableJoin();
    auto kind = table_join.kind();
    if (!(isInner(kind) || isLeft(kind) || isRight(kind) || isFull(kind))
        || table_join.strictness() == JoinStrictness::Asof
        || table_join.getClauses().size() != 1)
        return;

    const auto & clause = table_join.getClauses().front();

    /// The inputs in the order of the sides of `table_join`.
    size_t left_input = join_step.areInputsSwapped() ? 1 : 0;
    std::optional<ActionsDAG> left_dag;
    std::optional<ActionsDAG> right_dag;
    auto * left_reading = findReadingForJoinByPartitions(*node.children[left_input], left_dag);
    auto * right_reading = findReadingForJoinByPartitions(*node.children[1 - left_input], right_dag);
    if (!left_reading || !right_reading)
        return;

    VectorWithMemoryTracking<size_t> used_keys;
    VectorWithMemoryTracking<size_t> right_used_keys;
    auto left_partition_key = canonicalizePartitionKey(
        left_reading->getStorageMetadata()->getPartitionKey(), *left_dag, clause.key_names_left, used_keys);
    auto right_partition_key = canonicalizePartitionKey(
        right_reading->getStorageMetadata()->getPartitionKey(), *right_dag, clause.key_names_right, right_used_keys);
    if (!left_partition_key || !right_partition_key || used_keys.empty()
        || left_partition_key->getTreeHash(/*ignore_aliases=*/ true) != right_partition_key->getTreeHash(/*ignore_aliases=*/ true))
        return;

    auto get_analysis = [](ReadFromMergeTree & reading)
    {
        auto analysis = reading.getAnalyzedResult();
        return analysis ? analysis : reading.selectRangesToRead();
    };
    auto left_analysis = get_analysis(*left_reading);
    auto right_analysis = get_analysis(*right_reading);

    auto marks_by_partition = [](const ReadFromMergeTree::AnalysisResult & analysis)
    {
        MapWithMemoryTracking<String, size_t> marks;
        for (const auto & part : analysis.parts_with_ranges)
            marks[part.data_part->info.getPartitionId()] += part.getMarksCount();
        return marks;
    };
    auto left_partitions = marks_by_partition(*left_analysis);
    auto right_partitions = marks_by_partition(*right_analysis);

    /// A partition read by one side only has no rows to match, it is needed only for the non-matched
    /// rows of that side.
    MapWithMemoryTracking<String, size_t> partitions;
    for (const auto & [partition_id, marks] : left_partitions)
        if (isLeftOrFull(kind) || right_partitions.contains(partition_id))
            partitions[partition_id] += marks;
    for (const auto & [partition_id, marks] : right_partitions)
        if (isRightOrFull(kind) || left_partitions.contains(partition_id))
            partitions[partition_id] += marks;

    /// The streams of the join are the output ports of the read, as they are without the sharding.
    const size_t num_streams = left_reading->getNumOutputStreams();

    /// A read in order merges the parts of a layer into one stream, so a layer has one stream then.
    const bool reads_in_order = left_reading->getReaderSettings().read_in_order || right_reading->getReaderSettings().read_in_order;

    /// The parts of a layer that is read in order are merged by the sorting key of the table, which the parts written
    /// with a previous sorting key are not sorted by (see `ReadFromMergeTree::readByLayers`).
    auto has_parts_with_another_sorting_key = [](const ReadFromMergeTree & reading, const ReadFromMergeTree::AnalysisResult & analysis)
    {
        const UInt32 sorting_key_version = reading.getStorageMetadata()->getSortingKeyVersion();
        return std::ranges::any_of(
            analysis.parts_with_ranges, [&](const auto & part) { return part.data_part->getSortingKeyVersion() != sorting_key_version; });
    };
    if (reads_in_order
        && (has_parts_with_another_sorting_key(*left_reading, *left_analysis)
            || has_parts_with_another_sorting_key(*right_reading, *right_analysis)))
        return;

    /// With at least as many partitions as streams, the partitions are grouped into as many layers as
    /// there are streams, and a layer is read and joined by one stream. With fewer partitions every
    /// partition is a layer, and the streams are divided between the layers.
    const bool one_stream_per_layer = reads_in_order || partitions.size() >= num_streams;
    const size_t num_layers = one_stream_per_layer ? std::min(partitions.size(), num_streams) : partitions.size();

    /// One layer of one stream would be a join in one thread. One layer of all the streams is the join
    /// as it is without the sharding, except that it does not read the partitions which only one of the
    /// tables has: it makes sense only if there are such partitions.
    auto has_partitions_to_skip = [&](const auto & partitions_of_table)
    {
        return std::ranges::any_of(partitions_of_table, [&](const auto & partition) { return !partitions.contains(partition.first); });
    };
    const bool skips_partitions = has_partitions_to_skip(left_partitions) || has_partitions_to_skip(right_partitions);
    if (num_layers == 0 || (num_layers == 1 && (one_stream_per_layer || !skips_partitions)))
        return;

    /// Of all the parts to read: a part which is not read because the other table does not have its
    /// partition must be in the partition of its rows as well.
    if (!partsFollowPartitionKey(*left_reading, left_analysis->parts_with_ranges)
        || !partsFollowPartitionKey(*right_reading, right_analysis->parts_with_ranges))
        return;

    UnorderedMapWithMemoryTracking<String, size_t> layer_of_partition;

    /// The number of streams of every layer. Empty: one stream for every layer.
    VectorWithMemoryTracking<size_t> layer_streams;

    if (one_stream_per_layer)
    {
        /// Balance the layers: the heaviest partition goes to the least loaded layer first.
        VectorWithMemoryTracking<std::pair<size_t, String>> partitions_by_marks;
        for (const auto & [partition_id, marks] : partitions)
            partitions_by_marks.emplace_back(marks, partition_id);
        std::ranges::sort(partitions_by_marks, std::greater{});

        using LayerLoad = std::pair<size_t, size_t>;
        std::priority_queue<LayerLoad, VectorWithMemoryTracking<LayerLoad>, std::greater<>> layer_loads;
        for (size_t layer = 0; layer < num_layers; ++layer)
            layer_loads.emplace(0, layer);

        for (const auto & [marks, partition_id] : partitions_by_marks)
        {
            auto [load, layer] = layer_loads.top();
            layer_loads.pop();
            layer_of_partition.emplace(partition_id, layer);
            layer_loads.emplace(load + marks, layer);
        }
    }
    else
    {
        /// The streams are divided between the layers as the streams of a `Merge` table are divided
        /// between its tables: every layer gets its share and at least one stream. Unlike there, the
        /// sizes are known here, so the share is by the number of marks to read: the streams which
        /// are left after one for every layer are given in proportion to the marks, the remainders of
        /// the division to the layers with the largest ones.
        size_t total_marks = 0;
        for (const auto & [partition_id, marks] : partitions)
        {
            layer_of_partition.emplace(partition_id, layer_of_partition.size());
            total_marks += marks;
        }

        layer_streams.assign(num_layers, 1);
        const size_t free_streams = num_streams - num_layers;

        VectorWithMemoryTracking<std::pair<size_t, size_t>> remainders;
        size_t given_streams = 0;
        size_t layer = 0;
        for (const auto & [partition_id, marks] : partitions)
        {
            /// Without marks to go by, equal shares.
            const size_t weight = total_marks ? marks : 1;
            const size_t total_weight = total_marks ? total_marks : num_layers;

            const size_t share = free_streams * weight / total_weight;
            layer_streams[layer] += share;
            given_streams += share;
            remainders.emplace_back(free_streams * weight % total_weight, layer);
            ++layer;
        }

        std::ranges::sort(remainders, [](const auto & lhs, const auto & rhs)
        {
            return lhs.first != rhs.first ? lhs.first > rhs.first : lhs.second < rhs.second;
        });

        for (size_t i = 0; i < free_streams - given_streams; ++i)
            ++layer_streams[remainders[i].second];
    }

    /// Both reads output the ports of the layers one after another, the same number of them for a layer
    /// in both, and they carry the same partitions. A layer without parts on one side still occupies its
    /// ports (see `getNumStreamsWhenNothingToRead`).
    auto split_by_layers = [&](ReadFromMergeTree & reading, const ReadFromMergeTree::AnalysisResult & analysis)
    {
        /// A copy, the analysis result may be shared with another read of the same table.
        auto result = std::make_shared<ReadFromMergeTree::AnalysisResult>(analysis);
        result->split_parts = {};
        result->split_parts.layers.resize(num_layers);
        result->split_parts.streams = layer_streams;
        for (const auto & part : result->parts_with_ranges)
            if (auto it = layer_of_partition.find(part.data_part->info.getPartitionId()); it != layer_of_partition.end())
                result->split_parts.layers[it->second].push_back(part);
        reading.setAnalyzedResult(std::move(result));
    };
    split_by_layers(*left_reading, *left_analysis);
    split_by_layers(*right_reading, *right_analysis);

    std::ranges::sort(used_keys);
    used_keys.erase(std::ranges::unique(used_keys).begin(), used_keys.end());
    JoinStep::PrimaryKeySharding sharding;
    for (size_t key : used_keys)
        sharding.emplace_back(clause.key_names_left[key], clause.key_names_right[key]);
    sharding.shard_streams = std::move(layer_streams);
    join_step.enableJoinByLayers(std::move(sharding));
}

/// Execute a hash join of two MergeTree reads partition by partition.
///
/// If both tables are partitioned by the same function of the join keys (e.g. both are
/// `PARTITION BY toYYYYMM(date)` and joined `ON l.date = r.date`), a row of a partition of one table can
/// match only the rows of the partition with the same ID in the other table. The partitions both sides
/// read are split into groups, each read creates one output port per group, and the join is executed
/// port by port with a small independent hash table per group (`JoinStep::enableJoinByLayers` ->
/// `joinPipelinesByShards`). The rows are not scattered by the hash of the keys, and the partitions which
/// cannot produce output rows are not read.
///
/// With at least as many partitions as streams, each group is read and joined by one stream. With fewer
/// partitions, every partition is a group, and the streams are divided between the groups by their sizes.
///
/// Unlike `optimizeJoinByShards`, it applies to a single join whose inputs read MergeTree tables directly.
void optimizeJoinByPartitions(QueryPlan::Node & root)
{
    StackWithMemoryTracking<QueryPlan::Node *> stack;
    stack.push(&root);

    while (!stack.empty())
    {
        auto * node = stack.top();
        stack.pop();

        for (auto * child : node->children)
            stack.push(child);

        auto * join_step = typeid_cast<JoinStep *>(node->step.get());
        if (join_step && node->children.size() == 2 && !join_step->isJoinByLayersEnabled())
            tryJoinByPartitions(*node, *join_step);
    }
}

}
}
