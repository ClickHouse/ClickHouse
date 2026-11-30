#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Interpreters/PasteJoin.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/Transforms/JoiningTransform.h>
#include <Processors/Transforms/MergeJoinTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>
#include <Common/typeid_cast.h>
#include <Core/BlockNameMap.h>
#include <Processors/Transforms/ColumnPermuteTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/Profiling/Analysis/JoinStatsAnalyzer.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <fmt/format.h>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The algorithm to report in `system.query_log.used_join_algorithms`.
std::string getExecutedJoinAlgorithm(const IJoin & join, bool use_sharding)
{
    if (!use_sharding)
        return join.getAlgorithm();

    if (const auto * full_sorting_merge_join = typeid_cast<const FullSortingMergeJoin *>(&join))
        return full_sorting_merge_join->getShardedAlgorithm();

    return join.getAlgorithm();
}

VectorWithMemoryTracking<std::pair<String, String>> describeJoinActions(const JoinPtr & join, const ExplainFormatSettings & settings)
{
    VectorWithMemoryTracking<std::pair<String, String>> description;
    const auto & table_join = join->getTableJoin();

    auto to_lower = [](String & s)
    {
        std::transform(s.begin(), s.end(), s.begin(),
            [](unsigned char c) { return std::tolower(c); });
    };

    String kind = toString(table_join.kind());
    String strictness = toString(table_join.strictness());

    if (settings.pretty)
    {
        to_lower(kind);
        to_lower(strictness);
    }

    description.emplace_back("Type", kind);
    description.emplace_back("Strictness", strictness);
    description.emplace_back("Algorithm", join->getName());

    if (const auto join_expression_value = table_join.getJoinExpressionValue())
        description.emplace_back("Constant expression value", *join_expression_value ? "true" : "false");

    if (table_join.strictness() == JoinStrictness::Asof)
        description.emplace_back("ASOF inequality", toString(table_join.getAsofInequality()));

    if (!table_join.getClauses().empty())
    {
        if (settings.pretty)
            description.emplace_back("Join conditions", TableJoin::formatClausesPretty(table_join.getClauses(), settings));
        else
            description.emplace_back("Clauses", TableJoin::formatClauses(table_join.getClauses(), true /*short_format*/));
    }

    if (const auto & mixed_expression = table_join.getMixedJoinExpression())
        description.emplace_back("Residual filter", mixed_expression->getSampleBlock().dumpNames());

    return description;
}

VectorWithMemoryTracking<size_t> getPermutationForBlock(
    const Block & block,
    const Block & lhs_block,
    const Block & rhs_block,
    const NameSet & name_filter)
{
    VectorWithMemoryTracking<size_t> permutation;
    permutation.reserve(block.columns());
    BlockNameMap name_map = getNamesToIndexesMap(block);

    bool is_trivial = true;
    for (const auto & other_block : {lhs_block, rhs_block})
    {
        for (const auto & col : other_block)
        {
            if (!name_filter.contains(col.name))
                continue;
            if (auto it = name_map.find(col.name); it != name_map.end())
            {
                is_trivial = is_trivial && it->second == permutation.size();
                permutation.push_back(it->second);
            }
        }
    }

    if (is_trivial && permutation.size() == block.columns())
        return {};

    return permutation;
}

}

JoinStep::JoinStep(
    const SharedHeader & left_header_,
    const SharedHeader & right_header_,
    JoinPtr join_,
    size_t max_block_size_,
    size_t min_block_size_rows_,
    size_t min_block_size_bytes_,
    size_t max_streams_,
    NameSet required_output_,
    bool use_new_analyzer_,
    bool use_join_disjunctions_push_down_)
    : join(std::move(join_))
    , max_block_size(max_block_size_)
    , min_block_size_rows(min_block_size_rows_)
    , min_block_size_bytes(min_block_size_bytes_)
    , max_streams(max_streams_)
    , required_output(std::move(required_output_))
    , use_new_analyzer(use_new_analyzer_)
    , use_join_disjunctions_push_down(use_join_disjunctions_push_down_)
    , disjunctions_optimization_applied(false)
{
    updateInputHeaders({left_header_, right_header_});
}

QueryPipelineBuilderPtr JoinStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &)
{
    if (pipelines.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinStep expect two input steps");

    Block lhs_header = pipelines[0]->getHeader();
    Block rhs_header = pipelines[1]->getHeader();

    if (swap_streams)
        std::swap(pipelines[0], pipelines[1]);

    std::unique_ptr<QueryPipelineBuilder> joined_pipeline;
    /// Sharding requires both pipelines to have the same number of streams, because the shards of the two
    /// sides are paired positionally. Every step that can feed a sharded join keeps one output port per
    /// shard, so the counts diverge only if the plan is inconsistent: for a `YShaped` join the regular
    /// pipeline below is not a usable fallback, it accepts a single port per side and throws otherwise.
    bool use_sharding = !primary_key_sharding.empty() && pipelines[0]->getNumStreams() == pipelines[1]->getNumStreams();
    sharding_fell_back = !primary_key_sharding.empty() && !use_sharding;

    QueryExecutionCounters::addExecutedJoin(*join, getExecutedJoinAlgorithm(*join, use_sharding));

    if (!use_sharding)
    {
        if (join->pipelineType() == JoinPipelineType::YShaped)
        {
            /// A merge join consumes one sorted stream per side, but an input can arrive as several
            /// streams that are each sorted by the join keys (its pre-join sort is always a sort by them, so
            /// there is no other kind of multi-stream input here):
            ///  - the plan sharded this join by primary-key ranges, but the stream counts diverged at
            ///    pipeline-building time, so the per-shard pipeline cannot be built (a safety net: a side
            ///    pruned to zero parts keeps one port per shard, see `getNumStreamsWhenNothingToRead`);
            ///  - the input is a join below that was sharded, while this one was not, and the sharding pass
            ///    left the pre-join sort partitioned per shard (`PartitionedFinishSorting`).
            /// Degrade to the single-stream merge join instead of failing: merging the streams preserves
            /// the order the merge join requires.
            if (join->getTableJoin().kind() != JoinKind::Paste)
            {
                auto merge_to_single_sorted_stream = [&](QueryPipelineBuilder & pipeline, const Names & key_names)
                {
                    if (pipeline.getNumStreams() <= 1)
                        return;

                    SortDescription sort_description;
                    sort_description.reserve(key_names.size());
                    for (const auto & key_name : key_names)
                        sort_description.emplace_back(key_name);

                    auto transform = std::make_shared<MergingSortedTransform>(
                        pipeline.getSharedHeader(),
                        pipeline.getNumStreams(),
                        sort_description,
                        max_block_size,
                        /*max_block_size_bytes=*/ 0,
                        /*max_dynamic_subcolumns_=*/ std::nullopt,
                        SortingQueueStrategy::Default);

                    /// Report the merge under this step so that `EXPLAIN PIPELINE` lists it.
                    transform->setQueryPlanStep(this, static_cast<size_t>(JoinStage::Default));
                    processors.emplace_back(transform);
                    pipeline.addTransform(std::move(transform));
                };

                const auto & on_clause = join->getTableJoin().getOnlyClause();
                merge_to_single_sorted_stream(*pipelines[0], on_clause.key_names_left);
                merge_to_single_sorted_stream(*pipelines[1], on_clause.key_names_right);
            }

            joined_pipeline = QueryPipelineBuilder::joinPipelinesYShaped(
                std::move(pipelines[0]), std::move(pipelines[1]), join, join_algorithm_header, max_block_size, this, &processors);

            /// Spread the single output stream over `max_streams` for the steps above - unless a step above
            /// consumes the stream as it is (`keepLeftPipelineLayout`): a merge join above that inherits this
            /// join's output order (it would only merge the streams back into one), or, when this join
            /// was sharded but had to degrade, a step above that pairs the streams positionally with the
            /// shards of another input. A resize hands out chunks arbitrarily, so `max_streams` streams of it
            /// must never be mistaken for `max_streams` shards.
            if (primary_key_sharding.empty() && left_pipeline_order == LeftPipelineOrder::None)
                joined_pipeline->resize(max_streams);
        }
        else
        {
            joined_pipeline = QueryPipelineBuilder::joinPipelinesRightLeft(
                std::move(pipelines[0]),
                std::move(pipelines[1]),
                join,
                join_algorithm_header,
                max_block_size,
                min_block_size_rows,
                min_block_size_bytes,
                max_streams,
                this,
                left_pipeline_order != LeftPipelineOrder::None,
                seal_gate,
                &processors);
        }
    }
    else
    {
        if (join->pipelineType() == JoinPipelineType::YShaped)
        {
            joined_pipeline = QueryPipelineBuilder::joinPipelinesYShapedByShards(
                std::move(pipelines[0]), std::move(pipelines[1]), join, join_algorithm_header, max_block_size, this, &processors);
        }
        else
        {
            joined_pipeline = QueryPipelineBuilder::joinPipelinesByShards(
                std::move(pipelines[0]),
                std::move(pipelines[1]),
                join,
                join_algorithm_header,
                max_block_size,
                this,
                &processors);
        }
    }

    if (!use_new_analyzer)
        return joined_pipeline;

    const auto tail_stage = join->pipelineType() == JoinPipelineType::YShaped ? JoinStage::Default : JoinStage::Probe;
    auto tag_tail = [this, tail_stage](ProcessorPtr processor)
    {
        processor->setQueryPlanStep(this, static_cast<size_t>(tail_stage));
        return processor;
    };

    auto column_permutation = getPermutationForBlock(joined_pipeline->getHeader(), lhs_header, rhs_header, required_output);
    if (!column_permutation.empty())
    {
        joined_pipeline->addSimpleTransform([&](const SharedHeader & header)
        {
            return tag_tail(std::make_shared<ColumnPermuteTransform>(header, column_permutation));
        });
    }

    if (join->supportParallelJoin() && (min_block_size_rows > 0 || min_block_size_bytes > 0))
    {
        const auto & table_join = join->getTableJoin();
        const size_t max_rows = table_join.maxJoinedBlockRows();
        const size_t max_bytes = table_join.maxJoinedBlockBytes();
        joined_pipeline->addSimpleTransform(
            [&](const SharedHeader & header)
            {
                return tag_tail(std::make_shared<SimpleSquashingChunksTransform>(
                    header, min_block_size_rows, min_block_size_bytes, max_rows, max_bytes));
            });
    }
    else if (use_sharding && join->pipelineType() == JoinPipelineType::YShaped && (min_block_size_rows > 0 || min_block_size_bytes > 0))
    {
        /// A merge join emits a chunk each time one of its input chunks ends, and nothing re-chunks the shard
        /// streams before the next join, so in a chain the chunks would get smaller with every join.
        joined_pipeline->addSimpleTransform(
            [&](const SharedHeader & header)
            {
                return tag_tail(std::make_shared<ProgressiveSquashingChunksTransform>(header, min_block_size_rows, min_block_size_bytes));
            });
    }

    const auto & pipeline_output_header = joined_pipeline->getHeader();
    const auto & expected_output_header = getOutputHeader();
    if (!isCompatibleHeader(pipeline_output_header, *expected_output_header))
    {
        assertBlocksHaveEqualStructure(pipeline_output_header, *expected_output_header,
            fmt::format("JoinStep: [{}] and [{}]", pipeline_output_header.dumpNames(), expected_output_header->dumpNames()));
    }

    if (dataflow_cache_updater)
    {
        joined_pipeline->addSimpleTransform([&](const SharedHeader & header)
        { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });
    }

    return joined_pipeline;
}

namespace
{

UnorderedSetWithMemoryTracking<const IJoin *> collectExecutedJoins(StepProcessors step_processors)
{
    UnorderedSetWithMemoryTracking<const IJoin *> joins;
    for (const auto * processor : step_processors)
        if (const auto * joining = typeid_cast<const JoiningTransform *>(processor))
            joins.insert(joining->getJoin().get());
    return joins;
}

StepAnalysisReport buildShardedHashJoinReport(const UnorderedSetWithMemoryTracking<const IJoin *> & shard_joins)
{
    JoinAnalysisCounters counters;
    MatchedRowsAccumulator matched_left;
    MatchedRowsAccumulator matched_right;
    UInt64 unique_keys = 0;
    UInt64 memory = 0;

    for (const auto * shard_join : shard_joins)
    {
        const auto * hash_join = typeid_cast<const HashJoin *>(shard_join);
        if (!hash_join)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected join type {} in a pipeline sharded by primary key ranges", shard_join->getName());

        const auto * stats = hash_join->getMatchStats();
        const UInt64 right_rows = hash_join->getRightTableRowCount();
        counters.left_rows += stats->getInputLeft();
        counters.right_rows += right_rows;
        matched_left.add(stats->getMatchedLeft());
        matched_right.add(stats->getMatchedRight(right_rows));

        unique_keys += hash_join->getTotalRowCount();
        memory += hash_join->getPeakBuildBytes();
    }

    counters.matched_left = matched_left.get();
    counters.matched_right = matched_right.get();

    StepAnalysisReport report = buildMatchedRowsReport(counters);

    MetricList hash_table_metrics;
    hash_table_metrics.emplace_back(MetricKey::UniqueKeys, unique_keys);
    hash_table_metrics.emplace_back(MetricKey::Memory, memory);
    report.push_back({MetricGroupKey::HashTable, std::move(hash_table_metrics)});

    return report;
}

}

/// Reads only the processors, so the reporter can call it without holding the step.
static JoinAnalysisCounters collectMergeJoinCounters(StepProcessors step_processors)
{
    JoinAnalysisCounters counters;
    MatchedRowsAccumulator matched_left;
    MatchedRowsAccumulator matched_right;
    for (const auto * proc : step_processors)
    {
        const auto * merge_join = typeid_cast<const MergeJoinTransform *>(proc);
        if (!merge_join)
            continue;

        const auto join_counters = merge_join->getJoinAnalysisCounters();
        counters.left_rows += join_counters.left_rows;
        counters.right_rows += join_counters.right_rows;
        matched_left.add(join_counters.matched_left);
        matched_right.add(join_counters.matched_right);
    }
    counters.matched_left = matched_left.get();
    counters.matched_right = matched_right.get();

    return counters;
}

StepAnalyzer JoinStep::makeAnalyzer() const
{
    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();

    analyzer.cluster_id = getClusterId();

    JoinAnalysisInputs join_inputs;
    join_inputs.join = join;
    join_inputs.swapped = swap_streams;
    join_inputs.has_estimation = true;
    join_inputs.estimation = getEstimation();
    join_inputs.input_columns = QueryPlanFormat::collectJoinInputColumns(*this);

    analyzer.finish = [inputs = std::move(join_inputs)](const StepStatsContext & context, StepAnalysisReport report)
    {
        return analyzeJoinStep(context, std::move(report), inputs);
    };

    analyzer.join_cardinality = [join_ptr = join](const StepAnalysisReport & report, UInt64 output_rows)
    {
        const auto & table_join = join_ptr->getTableJoin();
        return joinMatchedOutputRows(report, output_rows, table_join.kind(), table_join.strictness());
    };

    /// A join counts nothing unless the query runs with the analyze mode on, so with it off there
    /// is no report to build -- zeros here would be indistinguishable from measured ones. The
    /// estimation and input columns that `finish` adds do not depend on the mode.
    if (!join->getTableJoin().collectAnalyzeStats())
        return analyzer;

    /// The `IJoin` is shared with the processors that run it, so holding it keeps the report
    /// available after the step is gone. Nothing else of the step is captured.
    analyzer.reporter = [join_ptr = join](StepProcessors step_processors) -> StepAnalysisReport
    {
        /// Case of Y-shaped join
        if (typeid_cast<const FullSortingMergeJoin *>(join_ptr.get()))
            return buildMatchedRowsReport(collectMergeJoinCounters(step_processors));

        if (typeid_cast<const PasteJoin *>(join_ptr.get()))
            return join_ptr->getAnalysisReport();

        /// Case for sharded join
        auto executed_joins = collectExecutedJoins(step_processors);
        const bool executed_by_shard_clones = !executed_joins.empty() && !executed_joins.contains(join_ptr.get());
        if (executed_by_shard_clones)
            return buildShardedHashJoinReport(executed_joins);

        chassert(executed_joins.size() == 1);

        /// Case for one join, stored in the JoinStep directly
        return join_ptr->getAnalysisReport();
    };

    return analyzer;
}

bool JoinStep::allowPushDownToRight() const
{
    return join->pipelineType() == JoinPipelineType::YShaped || join->pipelineType() == JoinPipelineType::FillRightFirst;
}

void JoinStep::keepLeftPipelineInOrder(bool disable_squashing)
{
    /// The order requirement must not be ignored silently: a join that cannot honor it would
    /// produce a misordered stream the plan believes is sorted. The read-in-order-through-join
    /// optimization checks `canPreserveLeftBlockOrder` before it commits, so reaching this throw
    /// means a bug in the caller.
    if (!join->canPreserveLeftBlockOrder())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The query plan requires the left block order from a join that cannot preserve it ({})",
            join->getName());

    join->keepLeftPipelineInOrder();

    if (disable_squashing)
    {
        min_block_size_rows = 0;
        min_block_size_bytes = 0;
    }
    left_pipeline_order = LeftPipelineOrder::KeepOrder;
}

void JoinStep::keepLeftPipelineLayout()
{
    if (left_pipeline_order == LeftPipelineOrder::None)
        left_pipeline_order = LeftPipelineOrder::KeepLayout;
}

VectorWithMemoryTracking<size_t> JoinStep::getStepGroups() const
{
    return {
        static_cast<size_t>(JoinStage::Default),
        static_cast<size_t>(JoinStage::Build),
        static_cast<size_t>(JoinStage::Probe)
    };
}

String JoinStep::getStepGroupName(size_t group) const
{
    switch (static_cast<JoinStage>(group))
    {
        case JoinStage::Default: return {};
        case JoinStage::Build: return "build";
        case JoinStage::Probe: return "probe";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown JoinStage group {}", group);
}

void JoinStep::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

void JoinStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    auto description = describeJoinActions(join, settings);
    const size_t inline_count = settings.pretty ? 3 : 0;

    if (settings.pretty)
    {
        if (!join_readable_relation_name.empty())
            settings.out << prefix << join_readable_relation_name << '\n';

        settings.out << prefix;
        for (size_t i = 0; i < inline_count; ++i)
        {
            if (i > 0)
                settings.out << " | ";
            auto [name, value] = description[i];
            settings.out << name << ": " << value;
        }
        settings.out << '\n';

        if (!settings.inside_explain_analyze)
            describeJoinEstimation(estimation, settings.out, prefix);

        if (locality != JoinLocality::Unspecified)
            settings.out << prefix << "Locality: " << toString(locality) << '\n';
    }

    for (size_t i = inline_count; i < description.size(); ++i)
    {
        const auto & [name, value] = description[i];
        settings.out << prefix << name << ": " << value << '\n';
    }
    if (swap_streams)
        settings.out << prefix << "Swapped: true\n";
    if (!primary_key_sharding.empty() && !sharding_fell_back)
    {
        settings.out << prefix << "Sharding: [";
        bool first = true;
        for (const auto & [lhs, rhs] : primary_key_sharding)
        {
            if (!first)
                settings.out << ", ";
            first = false;

            settings.out << "(" << lhs << " = " << rhs << ")";
        }

        settings.out << "]\n";
    }

    if (settings.pretty && !settings.inside_explain_analyze)
        QueryPlanFormat::formatJoinInputColumns(settings.out, *this, prefix);
}

void JoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    WriteBufferFromOwnString dummy;
    ExplainFormatSettings dummy_settings{.out = dummy, .header_prefix = "", .detail_prefix = "", .pretty_names = {}, .runtime_filter_names = {}};

    for (const auto & [name, value] : describeJoinActions(join, dummy_settings))
        map.add(name, value);
    if (swap_streams)
        map.add("Swapped", true);
    if (!primary_key_sharding.empty() && !sharding_fell_back)
    {
        auto array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & [lhs, rhs] : primary_key_sharding)
        {
            auto item = std::make_unique<JSONBuilder::JSONArray>();
            item->add(lhs);
            item->add(rhs);
            array->add(std::move(item));
        }
        map.add("Sharding", std::move(array));
    }
}

void JoinStep::setJoin(JoinPtr join_, bool swap_streams_)
{
    if (left_pipeline_order == LeftPipelineOrder::KeepOrder)
    {
        if (!join_->canPreserveLeftBlockOrder())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "The query plan requires the left block order from a join that cannot preserve it ({})",
                join_->getName());

        join_->keepLeftPipelineInOrder();
    }

    join_algorithm_header.reset();
    swap_streams = swap_streams_;
    join = std::move(join_);
    updateOutputHeader();
}

QueryPlanStepPtr JoinStep::clone() const
{
    /// Deep-clone the underlying `IJoin`. A shallow copy of `JoinPtr` would let the
    /// cloned plan and the original share one `IJoin` instance, so executing both
    /// (e.g. an in-place build followed by a deferred build on silent failure)
    /// would accumulate join state across runs. For join algorithms that do not
    /// support clone, throw `NOT_IMPLEMENTED` so callers like
    /// `FutureSetFromSubquery::buildOrderedSetInplace` take their non-clonable
    /// fallback (consume `source` directly) instead of running on shared state.
    ///
    /// The contract is deliberately limited to the algorithms that already implement
    /// `IJoin::clone`: `HashJoin`, `ConcurrentHashJoin`, `ConstantJoin` and `FullSortingMergeJoin`.
    /// `JoinSwitcher` (`join_algorithm = 'auto'`), `SpillingHashJoin`, `MergeJoin` /
    /// `PartialMergeJoin` and `GraceHashJoin` inherit `IJoin::isCloneSupported() == false`, so a
    /// subquery source that uses them keeps the pre-existing destructive behavior — which is exactly
    /// the behavior of every join shape before this change, not a regression introduced here.
    /// Widening `isCloneSupported` for those algorithms is out of scope on purpose: the same flag
    /// also gates plan optimizations (`optimizeJoin`, `convertOuterJoinToInnerJoin`) and
    /// `QueryPipelineBuilder`, so flipping it would silently enable join swapping and outer-to-inner
    /// conversion for algorithms that were never validated for them. Those algorithms are also the
    /// stateful, spilling ones, for which a "fresh instance from the same `TableJoin`" clone is not
    /// obviously equivalent (`GraceHashJoin` owns temporary buckets, `SpillingHashJoin` owns spilled
    /// files, `JoinSwitcher` owns whichever algorithm it already switched to).
    if (!join->isCloneSupported())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone is not supported for {}", join->getName());

    /// A physical plan is already optimized, so its runtime filters already have their identities: the
    /// `BuildRuntimeFilterStep` under this join, the `__applyFilter` conditions on the probe side, the
    /// shared fixed hash table descriptors and the seal gate all name the same random lookup key, and
    /// cloning copies that key into the clone. Two executions of the original and the clone would then
    /// register the same filter twice in the query-wide lookup, and the second run would insert into a
    /// filter the first one already finished. Such a plan stays non-clonable until the identities can be
    /// isolated per execution. A logical plan is not affected: it gets fresh keys when it is optimized.
    if (has_runtime_filters)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone is not supported for a JOIN with runtime filters");

    auto cloned = std::make_unique<JoinStep>(*this);

    /// When `swap_streams` is set (e.g. after `optimizeJoinLegacy`), the underlying `IJoin` was
    /// built with reversed sample blocks: the optimizer calls `join->clone(table_join, right_header,
    /// left_header)` and `updatePipeline` swaps the child pipelines before execution. Reproduce the
    /// same post-swap header order here, otherwise the cloned join would be rebuilt with the original
    /// (unswapped) header order and execute against metadata for the wrong build side.
    const auto & left_sample_header = swap_streams ? input_headers[1] : input_headers[0];
    const auto & right_sample_header = swap_streams ? input_headers[0] : input_headers[1];
    cloned->join = join->clone(
        std::make_shared<TableJoin>(join->getTableJoin()),
        left_sample_header,
        right_sample_header);
    if (left_pipeline_order == LeftPipelineOrder::KeepOrder)
        cloned->join->keepLeftPipelineInOrder();
    cloned->join_algorithm_header.reset();
    cloned->updateOutputHeader();
    return cloned;
}

void JoinStep::setLogicalJoinInfo(LogicalJoinInfo && logical_join_info)
{
    join_readable_relation_name = std::move(logical_join_info.readable_relation_name);
    estimation = logical_join_info.estimation;
    locality = logical_join_info.locality;
    cluster_id = logical_join_info.cluster_id;
    has_runtime_filters = logical_join_info.has_runtime_filters;
}

void JoinStep::updateOutputHeader()
{
    if (join_algorithm_header && !join_algorithm_header->empty())
        return;

    const auto & header = swap_streams ? input_headers[1] : input_headers[0];

    join_algorithm_header = std::make_shared<const Block>(JoiningTransform::transformHeader(*header, join));

    if (!use_new_analyzer)
    {
        if (swap_streams)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot swap streams without the analyzer");
        output_header = join_algorithm_header;
        return;
    }

    auto column_permutation = getPermutationForBlock(*join_algorithm_header, *input_headers[0], *input_headers[1], required_output);
    if (!column_permutation.empty())
        output_header = std::make_shared<const Block>(ColumnPermuteTransform::permute(*join_algorithm_header, column_permutation));
    else
        output_header = join_algorithm_header;
}

static ITransformingStep::Traits getStorageJoinTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

FilledJoinStep::FilledJoinStep(const SharedHeader & input_header_, JoinPtr join_, size_t max_block_size_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(JoiningTransform::transformHeader(*input_header_, join_)),
        getStorageJoinTraits())
    , join(std::move(join_))
    , max_block_size(max_block_size_)
{
    if (!join->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FilledJoinStep expects Join to be filled");
}

void FilledJoinStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    QueryExecutionCounters::addExecutedJoin(*join);

    bool default_totals = false;
    if (!pipeline.hasTotals() && !join->getTotals().empty())
    {
        pipeline.addDefaultTotals();
        default_totals = true;
    }

    auto finish_counter = std::make_shared<FinishCounter>(pipeline.getNumStreams());
    auto match_counter = std::make_shared<RightRowsMatchCounter>();

    pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type)
    {
        bool on_totals = stream_type == QueryPipelineBuilder::StreamType::Totals;
        auto counter = on_totals ? nullptr : finish_counter;
        return std::make_shared<JoiningTransform>(header, output_header, join, max_block_size, on_totals, default_totals, counter, match_counter);
    });
}

void FilledJoinStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(JoiningTransform::transformHeader(*input_headers.front(), join));
}

StepAnalyzer FilledJoinStep::makeAnalyzer() const
{
    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();

    /// A filled join always keeps the storage on the right and never carries an estimation.
    JoinAnalysisInputs join_inputs;
    join_inputs.join = join;

    analyzer.finish = [inputs = std::move(join_inputs)](const StepStatsContext & context, StepAnalysisReport report)
    {
        return analyzeJoinStep(context, std::move(report), inputs);
    };

    if (!join->getTableJoin().collectAnalyzeStats())
        return analyzer;

    analyzer.reporter = [join_ptr = join](StepProcessors) { return join_ptr->getAnalysisReport(); };

    return analyzer;
}

void FilledJoinStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    for (const auto & [name, value] : describeJoinActions(join, settings))
        settings.out << prefix << name << ": " << value << '\n';
}

void FilledJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    WriteBufferFromOwnString dummy;
    ExplainFormatSettings dummy_settings{.out = dummy, .header_prefix = "", .detail_prefix = "", .pretty_names = {}, .runtime_filter_names = {}};

    for (const auto & [name, value] : describeJoinActions(join, dummy_settings))
        map.add(name, value);
}

}
