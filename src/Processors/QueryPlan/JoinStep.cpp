#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Interpreters/PasteJoin.h>
#include <Processors/QueryPlan/BoundActions.h>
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

    const auto * full_sorting_merge_join = typeid_cast<const FullSortingMergeJoin *>(&join);
    if (full_sorting_merge_join && full_sorting_merge_join->isParallel())
        return toString(JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE);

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

    /// A cartesian join has no `ON`, so only a folded `ON` has a value to show.
    if (const auto * constant_join = typeid_cast<const ConstantJoin *>(join.get()); constant_join && !isCrossOrComma(table_join.kind()))
        description.emplace_back("Constant expression value", constant_join->getPredicateValue() ? "true" : "false");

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

/// The position in `block` of each column that the join returns. The names of the two input headers are unique
/// together, so the name of a column in its header finds it in `block`.
VectorWithMemoryTracking<size_t> getPermutationForOutputs(const Block & block, const JoinSpec & spec)
{
    VectorWithMemoryTracking<size_t> permutation;
    permutation.reserve(spec.outputs.size());
    for (const auto & output : spec.outputs)
    {
        const auto & header = output.side == JoinTableSide::Left ? *spec.left_header : *spec.right_header;
        permutation.push_back(block.getPositionByName(header.getByPosition(output.position).name));
    }

    bool is_trivial = permutation.size() == block.columns();
    for (size_t position = 0; is_trivial && position < permutation.size(); ++position)
        is_trivial = permutation[position] == position;
    if (is_trivial)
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
    bool use_join_disjunctions_push_down_,
    JoinSpecPtr join_spec_)
    : join(std::move(join_))
    , join_spec(std::move(join_spec_))
    , max_block_size(max_block_size_)
    , min_block_size_rows(min_block_size_rows_)
    , min_block_size_bytes(min_block_size_bytes_)
    , max_streams(max_streams_)
    , required_output(std::move(required_output_))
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

    std::unique_ptr<QueryPipelineBuilder> joined_pipeline;
    /// Sharding requires both pipelines to have the same number of streams, because the shards of the two
    /// sides are paired positionally. Every step that can feed a sharded join keeps one output port per
    /// shard, so the counts diverge only if the plan is inconsistent: for a `YShaped` join the regular
    /// pipeline below is not a usable fallback, it accepts a single port per side and throws otherwise.
    bool use_sharding = !primary_key_sharding.empty() && pipelines[0]->getNumStreams() == pipelines[1]->getNumStreams();

    /// The shards of several streams are groups of consecutive ports, the same in both pipelines.
    if (use_sharding && !primary_key_sharding.shard_streams.empty())
    {
        size_t num_streams = 0;
        for (size_t shard_streams : primary_key_sharding.shard_streams)
            num_streams += shard_streams;
        use_sharding = num_streams == pipelines[0]->getNumStreams();
    }

    if (left_pipeline_order != LeftPipelineOrder::KeepOrder)
        join->allowLeftRowsReordering();

    QueryExecutionCounters::addExecutedJoin(*join, getExecutedJoinAlgorithm(*join, use_sharding));

    if (!use_sharding)
    {
        if (join->pipelineType() == JoinPipelineType::YShaped)
        {
            joined_pipeline = QueryPipelineBuilder::joinPipelinesYShaped(
                std::move(pipelines[0]), std::move(pipelines[1]), join, join_algorithm_header, max_block_size, this, &processors);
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
            join->takeOverJoinBloomFilters();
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
                min_block_size_rows,
                min_block_size_bytes,
                primary_key_sharding.shard_streams,
                /*wait_for_all_shards=*/ has_runtime_filters,
                this,
                &processors);
        }
    }

    const auto tail_stage = join->pipelineType() == JoinPipelineType::YShaped ? JoinStage::Default : JoinStage::Probe;
    auto tag_tail = [this, tail_stage](ProcessorPtr processor)
    {
        processor->setQueryPlanStep(this, static_cast<size_t>(tail_stage));
        return processor;
    };

    auto column_permutation = getOutputPermutation(joined_pipeline->getHeader(), lhs_header, rhs_header);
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

/// The report of a join executed by shards, from the reports of the joins of its shards.
///
/// A quantity is the sum over the shards which report it: what only some shards report, such as the
/// buckets of the shards which spilled to disk, is none for the others. A quantity which a shard could
/// not measure is not known for the join either: a sum without it would understate it. A name is kept
/// if the shards which report it agree on it.
StepAnalysisReport buildShardedJoinReport(const UnorderedSetWithMemoryTracking<const IJoin *> & shard_joins)
{
    StepAnalysisReport report;

    for (const auto * shard_join : shard_joins)
    {
        for (auto & shard_group : shard_join->getAnalysisReport())
        {
            auto * group = findGroup(report, shard_group.key);
            if (!group)
            {
                report.push_back(std::move(shard_group));
                continue;
            }

            for (auto & shard_metric : shard_group.metrics)
            {
                auto metric = std::ranges::find(group->metrics, shard_metric.key, &StepMetric::key);
                if (metric == group->metrics.end())
                {
                    group->metrics.push_back(std::move(shard_metric));
                    continue;
                }

                const auto * sum = std::get_if<UInt64>(&metric->value);
                const auto * quantity = std::get_if<UInt64>(&shard_metric.value);
                const auto * name = std::get_if<std::string>(&metric->value);
                const auto * shard_name = std::get_if<std::string>(&shard_metric.value);

                if (sum && quantity)
                    metric->value = *sum + *quantity;
                else if (!(name && shard_name && *name == *shard_name))
                    metric->value = std::monostate{};
            }
        }
    }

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
            return buildShardedJoinReport(executed_joins);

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
    if (!primary_key_sharding.empty())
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

        if (!primary_key_sharding.shard_streams.empty())
        {
            settings.out << prefix << "Streams of shards: [";
            first = true;
            for (size_t shard_streams : primary_key_sharding.shard_streams)
            {
                if (!first)
                    settings.out << ", ";
                first = false;

                settings.out << shard_streams;
            }

            settings.out << "]\n";
        }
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
    if (!primary_key_sharding.empty())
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

        if (!primary_key_sharding.shard_streams.empty())
        {
            auto streams = std::make_unique<JSONBuilder::JSONArray>();
            for (size_t shard_streams : primary_key_sharding.shard_streams)
                streams->add(shard_streams);
            map.add("Streams of shards", std::move(streams));
        }
    }
}

void JoinStep::setJoin(JoinPtr join_, JoinSpecPtr join_spec_)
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
    join = std::move(join_);
    join_spec = std::move(join_spec_);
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
    /// `IJoin::clone`: `HashJoin`, `ConstantJoin` and `FullSortingMergeJoin`.
    /// `JoinSwitcher` (`join_algorithm = 'auto'`), `SpillingHashJoin`, `MergeJoin` /
    /// `PartialMergeJoin` and `GraceHashJoin` inherit `IJoin::isCloneSupported() == false`, so a
    /// subquery source that uses them keeps the pre-existing destructive behavior — which is exactly
    /// the behavior of every join shape before this change, not a regression introduced here.
    /// Widening `isCloneSupported` for those algorithms is out of scope on purpose: the same flag
    /// also gates `convertOuterJoinToInnerJoin`, so flipping it would silently enable the outer-to-inner
    /// conversion for algorithms that were never validated for it. Those algorithms are also the
    /// stateful, spilling ones, for which a "fresh instance from the same `TableJoin`" clone is not
    /// obviously equivalent (`GraceHashJoin` owns temporary buckets, `SpillingHashJoin` owns spilled
    /// files, `JoinSwitcher` owns whichever algorithm it already switched to).
    if (!join->isCloneSupported())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone is not supported for {}", join->getName());

    /// A physical plan is already optimized, so its runtime filters already have their identities: the
    /// `BuildRuntimeFilterStep` under this join, the `__applyFilter` conditions on the probe side, the
    /// shared runtime filter descriptors and the seal gate all name the same random lookup key, and
    /// cloning copies that key into the clone. Two executions of the original and the clone would then
    /// register the same filter twice in the query-wide lookup, and the second run would insert into a
    /// filter the first one already finished. Such a plan stays non-clonable until the identities can be
    /// isolated per execution. A logical plan is not affected: it gets fresh keys when it is optimized.
    if (has_runtime_filters)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone is not supported for a JOIN with runtime filters");

    auto cloned = std::make_unique<JoinStep>(*this);

    cloned->join = join->clone(
        std::make_shared<TableJoin>(join->getTableJoin()),
        input_headers[0],
        input_headers[1]);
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
    /// The positions of the specification are positions in the input headers of the step.
    if (join_spec)
    {
        checkHeaderLayout(*input_headers[0], *join_spec->left_header, "the left input of JoinStep");
        checkHeaderLayout(*input_headers[1], *join_spec->right_header, "the right input of JoinStep");
    }

    if (join_algorithm_header && !join_algorithm_header->empty())
        return;

    join_algorithm_header = std::make_shared<const Block>(JoiningTransform::transformHeader(*input_headers[0], join));

    auto column_permutation = getOutputPermutation(*join_algorithm_header, *input_headers[0], *input_headers[1]);
    if (!column_permutation.empty())
        output_header = std::make_shared<const Block>(ColumnPermuteTransform::permute(*join_algorithm_header, column_permutation));
    else
        output_header = join_algorithm_header;

#if defined(DEBUG_OR_SANITIZER_BUILD)
    if (join_spec)
        checkHeaderLayout(*output_header, *join_spec->result_header, "JoinStep");
#endif
}

VectorWithMemoryTracking<size_t> JoinStep::getOutputPermutation(
    const Block & algorithm_header, const Block & left_header, const Block & right_header) const
{
    if (join_spec)
        return getPermutationForOutputs(algorithm_header, *join_spec);
    return getPermutationForBlock(algorithm_header, left_header, right_header, required_output);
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

FilledJoinStep::FilledJoinStep(const SharedHeader & input_header_, JoinPtr join_, size_t max_block_size_, JoinSpecPtr join_spec_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(JoiningTransform::transformHeader(*input_header_, join_)),
        getStorageJoinTraits())
    , join(std::move(join_))
    , join_spec(std::move(join_spec_))
    , max_block_size(max_block_size_)
{
    if (!join->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FilledJoinStep expects Join to be filled");
    checkOutputHeader();
}

void FilledJoinStep::checkOutputHeader() const
{
    if (!join_spec)
        return;

    checkHeaderLayout(*input_headers.front(), *join_spec->left_header, "the input of FilledJoinStep");

#if defined(DEBUG_OR_SANITIZER_BUILD)
    /// Each column of `outputs` is in the result once, with the type of the specification.
    for (const auto & expected : *join_spec->result_header)
    {
        const ColumnWithTypeAndName * found = nullptr;
        for (const auto & column : *output_header)
        {
            if (column.name != expected.name)
                continue;
            if (found)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The result [{}] of a filled join has several columns {}", output_header->dumpNames(), expected.name);
            found = &column;
        }
        if (!found || !found->type->equals(*expected.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The result [{}] of a filled join does not have column {} of type {}",
                output_header->dumpStructure(), expected.name, expected.type->getName());
    }
#endif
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
    checkOutputHeader();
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
