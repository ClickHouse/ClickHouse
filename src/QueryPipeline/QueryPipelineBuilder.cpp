#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Columns/ColumnConst.h>
#include <Core/SortDescription.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/MaterializedCTE.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinParameters.h>
#include <Processors/ConcatProcessor.h>
#include <Processors/DelayedPortsProcessor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/LimitTransform.h>
#include <Processors/OrderedResize.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/BuildRuntimeFilterTransform.h>
#include <Processors/Transforms/CreatingSetsTransform.h>
#include <Processors/Transforms/DroppingTransform.h>
#include <Processors/Transforms/InputSelectorTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/ExtremesTransform.h>
#include <Processors/Transforms/JoiningTransform.h>
#include <Processors/Transforms/MaterializingCTETransform.h>
#include <Processors/Transforms/MergeJoinTransform.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Transforms/PasteJoinTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/Transforms/CopyTransform.h>
#include <QueryPipeline/narrowPipe.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <numeric>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

void QueryPipelineBuilder::checkInitialized()
{
    if (!initialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryPipeline is uninitialized");
}

void QueryPipelineBuilder::checkInitializedAndNotCompleted()
{
    checkInitialized();

    if (pipe.isCompleted())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryPipeline is already completed");
}

void QueryPipelineBuilder::init(Pipe pipe_)
{
    if (initialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline has already been initialized");

    if (pipe_.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't initialize pipeline with empty pipe");

    /// A new pipeline holds the processors of the sources that start its stream, which decide whether it may
    /// never end. A caller that unites several streams sets `unbounded` from theirs instead.
    unbounded = std::ranges::any_of(pipe_.getProcessors(), [](const ProcessorPtr & processor) { return processor->isUnboundedSource(); });
    pipe = std::move(pipe_);
}

void QueryPipelineBuilder::reset()
{
    Pipe pipe_to_destroy(std::move(pipe));
    *this = QueryPipelineBuilder();
}

void QueryPipelineBuilder::addSimpleTransform(const Pipe::ProcessorGetterSharedHeader & getter)
{
    checkInitializedAndNotCompleted();
    pipe.addSimpleTransform(getter);
}

void QueryPipelineBuilder::addSimpleTransform(const Pipe::ProcessorGetterSharedHeaderWithStreamKind & getter)
{
    checkInitializedAndNotCompleted();
    pipe.addSimpleTransform(getter);
}

void QueryPipelineBuilder::addTransform(ProcessorPtr transform)
{
    checkInitializedAndNotCompleted();
    pipe.addTransform(std::move(transform));
}

void QueryPipelineBuilder::addTransform(ProcessorPtr transform, InputPort * totals, InputPort * extremes)
{
    checkInitializedAndNotCompleted();
    pipe.addTransform(std::move(transform), totals, extremes);
}

void QueryPipelineBuilder::addChains(VectorWithMemoryTracking<Chain> chains)
{
    checkInitializedAndNotCompleted();
    pipe.addChains(std::move(chains));
}

void QueryPipelineBuilder::addChain(Chain chain)
{
    checkInitializedAndNotCompleted();
    VectorWithMemoryTracking<Chain> chains;
    chains.emplace_back(std::move(chain));
    pipe.resize(1);
    pipe.addChains(std::move(chains));
}

void QueryPipelineBuilder::transform(const Transformer & transformer, bool check_ports)
{
    checkInitializedAndNotCompleted();
    pipe.transform(transformer, check_ports);
}

void QueryPipelineBuilder::setSinks(const Pipe::ProcessorGetterSharedHeaderWithStreamKind & getter)
{
    checkInitializedAndNotCompleted();
    pipe.setSinks(getter);
}

void QueryPipelineBuilder::addMergingAggregatedMemoryEfficientTransform(
    AggregatingTransformParamsPtr params, size_t num_merging_processors, bool should_produce_results_in_order_of_bucket_number)
{
    DB::addMergingAggregatedMemoryEfficientTransform(
        pipe, std::move(params), num_merging_processors, should_produce_results_in_order_of_bucket_number);
}

void QueryPipelineBuilder::resize(size_t num_streams, bool strict, UInt64 min_outstreams_per_resize_after_split)
{
    checkInitializedAndNotCompleted();
    pipe.resize(num_streams, strict, min_outstreams_per_resize_after_split);
}

void QueryPipelineBuilder::scatterPreservingOrder(size_t num_streams)
{
    checkInitializedAndNotCompleted();

    if (pipe.numOutputPorts() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline with {} streams cannot be scattered", pipe.numOutputPorts());

    if (num_streams > 1)
        pipe.addTransform(std::make_shared<OrderedScatterProcessor>(pipe.getSharedHeader(), num_streams));
}

void QueryPipelineBuilder::gatherPreservingOrder()
{
    checkInitializedAndNotCompleted();

    if (pipe.numOutputPorts() > 1)
        pipe.addTransform(std::make_shared<OrderedGatherProcessor>(pipe.getSharedHeader(), pipe.numOutputPorts()));
}

void QueryPipelineBuilder::narrow(size_t size)
{
    checkInitializedAndNotCompleted();
    narrowPipe(pipe, size);
}

void QueryPipelineBuilder::addTotalsHavingTransform(ProcessorPtr transform)
{
    checkInitializedAndNotCompleted();

    if (!typeid_cast<const TotalsHavingTransform *>(transform.get()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TotalsHavingTransform is expected for QueryPipeline::addTotalsHavingTransform");

    if (pipe.getTotalsPort())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Totals having transform was already added to pipeline");

    resize(1);

    auto * totals_port = &transform->getOutputs().back();
    pipe.addTransform(std::move(transform), totals_port, nullptr);
}

void QueryPipelineBuilder::addDefaultTotals()
{
    checkInitializedAndNotCompleted();

    if (pipe.getTotalsPort())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Totals having transform was already added to pipeline");

    const auto & current_header = getSharedHeader();
    Columns columns;
    columns.reserve(current_header->columns());

    for (size_t i = 0; i < current_header->columns(); ++i)
    {
        const auto & elem = current_header->getByPosition(i);
        /// Keep the value of a constant column in the synthesized totals row.
        /// Every row of a constant column carries the same value, so the totals
        /// row must carry it too; otherwise it collapses to a type default. This
        /// matters for JOINs with `WITH TOTALS`: the default totals are produced
        /// for the side that has no totals of its own (e.g. a constant subquery),
        /// and which side that is can change depending on build/probe ordering
        /// (`query_plan_join_swap_table`).
        if (elem.column && isColumnConst(*elem.column))
        {
            columns.emplace_back(elem.column->cloneResized(1));
            continue;
        }

        auto column = elem.type->createColumn();
        if (elem.type->isDefaultInsertTrivial())
            column->insertDefault();
        else
            elem.type->insertDefaultInto(*column);
        columns.emplace_back(std::move(column));
    }

    auto source = std::make_shared<SourceFromSingleChunk>(current_header, Chunk(std::move(columns), 1));
    pipe.addTotalsSource(std::move(source));
}

void QueryPipelineBuilder::dropTotalsAndExtremes()
{
    pipe.dropTotalsAndExtremes();
}

void QueryPipelineBuilder::dropExtremes()
{
    pipe.dropExtremes();
}

void QueryPipelineBuilder::detachExtremes()
{
    checkInitializedAndNotCompleted();
    pipe.detachExtremes();
}

void QueryPipelineBuilder::attachExtremes()
{
    checkInitializedAndNotCompleted();

    ProcessorPtr converting;
    if (const auto * port = pipe.getDetachedExtremesPort(); port && !blocksHaveEqualStructure(port->getHeader(), getHeader()))
    {
        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
            port->getHeader().getColumnsWithTypeAndName(),
            getHeader().getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            nullptr);
        auto convert_actions = std::make_shared<ExpressionActions>(std::move(convert_actions_dag));
        converting = std::make_shared<ExpressionTransform>(port->getSharedHeader(), convert_actions);
    }

    pipe.attachExtremes(std::move(converting));
}

void QueryPipelineBuilder::addExtremesTransform()
{
    checkInitializedAndNotCompleted();

    /// It is possible that pipeline already have extremes.
    /// For example, it may be added from VIEW subquery.
    /// In this case, recalculate extremes again - they should be calculated for different rows.
    if (pipe.getExtremesPort())
        pipe.dropExtremes();

    resize(1);
    auto transform = std::make_shared<ExtremesTransform>(getSharedHeader());
    auto * port = &transform->getExtremesPort();
    pipe.addTransform(std::move(transform), nullptr, port);
}

QueryPipelineBuilder QueryPipelineBuilder::unitePipelines(
    VectorWithMemoryTracking<std::unique_ptr<QueryPipelineBuilder>> pipelines,
    size_t max_threads_limit,
    Processors * collected_processors)
{
    if (pipelines.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot unite an empty set of pipelines");

    /// Should we limit the number of threads for united pipeline. True if all pipelines have max_threads != 0.
    /// If true, result max_threads will be sum(max_threads).
    /// Note: it may be > than settings.max_threads, so we should apply this limit again.
    bool will_limit_max_threads = true;
    size_t max_threads = 0;
    bool concurrency_control = false;
    bool unbounded = false;
    Pipes pipes;
    QueryPlanResourceHolder resources;

    for (auto & pipeline_ptr : pipelines)
    {
        auto & pipeline = *pipeline_ptr;
        pipeline.checkInitialized();
        resources = std::move(pipeline.resources);
        pipeline.pipe.collected_processors = collected_processors;

        pipes.emplace_back(std::move(pipeline.pipe));

        max_threads += pipeline.max_threads;
        will_limit_max_threads = will_limit_max_threads && pipeline.max_threads != 0;

        /// If one of pipelines uses more threads then current limit, will keep it.
        /// It may happen if max_distributed_connections > max_threads
        max_threads_limit = std::max(pipeline.max_threads, max_threads_limit);

        // Use concurrency control if at least one of pipelines is using it
        concurrency_control = concurrency_control || pipeline.getConcurrencyControl();

        unbounded = unbounded || pipeline.unbounded;
    }

    QueryPipelineBuilder pipeline;
    pipeline.init(Pipe::unitePipes(std::move(pipes), collected_processors, false));
    pipeline.addResources(resources);
    /// The scan of `init` would also count the sources that only feed dependencies, such as the build side of
    /// a hash join. The united stream may never end exactly when one of the united streams may never end.
    pipeline.unbounded = unbounded;

    if (will_limit_max_threads)
    {
        pipeline.setMaxThreads(max_threads);
        pipeline.limitMaxThreads(max_threads_limit);
    }
    pipeline.setConcurrencyControl(concurrency_control);

    pipeline.setCollectedProcessors(nullptr);
    return pipeline;
}

QueryPipelineBuilderPtr QueryPipelineBuilder::mergePipelines(
    QueryPipelineBuilderPtr left,
    QueryPipelineBuilderPtr right,
    ProcessorPtr transform,
    Processors * collected_processors)
{
    if (transform->getOutputs().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Merge transform must have exactly 1 output, got {}", transform->getOutputs().size());

    /// Both sides of a merging transform are consumed concurrently: gating one on the other
    /// could deadlock, so gated reads (if any) fall back to ungated reading.
    terminatePendingSealInputs(*left, collected_processors);
    terminatePendingSealInputs(*right, collected_processors);

    connect(*left->pipe.output_ports.front(), transform->getInputs().front());
    connect(*right->pipe.output_ports.front(), transform->getInputs().back());

    if (collected_processors)
        collected_processors->emplace_back(transform);

    left->pipe.output_ports.front() = &transform->getOutputs().front();
    left->pipe.processors->emplace_back(transform);

    left->pipe.processors->insert(left->pipe.processors->end(), right->pipe.processors->begin(), right->pipe.processors->end());
    left->pipe.header = left->pipe.output_ports.front()->getSharedHeader();
    left->pipe.max_parallel_streams = std::max(left->pipe.max_parallel_streams, right->pipe.max_parallel_streams);
    left->resources = std::move(right->resources);
    /// Both inputs feed the output, so it may never end when one of them may never end.
    left->unbounded = left->unbounded || right->unbounded;
    return left;
}

QueryPipelineBuilderPtr QueryPipelineBuilder::selectPipeline(
    QueryPipelineBuilderPtr signal,
    QueryPipelineBuilderPtr true_pipeline,
    QueryPipelineBuilderPtr false_pipeline,
    Processors * collected_processors)
{
    if (!signal->getHeader().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Signal pipeline header must be empty in selectPipeline");

    assertBlocksHaveEqualStructure(true_pipeline->getHeader(), false_pipeline->getHeader(), "selectPipeline");

    size_t num_streams = std::max(true_pipeline->getNumStreams(), false_pipeline->getNumStreams());

    signal->pipe.resize(1);
    true_pipeline->pipe.resize(1);
    false_pipeline->pipe.resize(1);

    auto transform = std::make_shared<InputSelectorTransform>(true_pipeline->getHeader());

    auto & transform_inputs = transform->getInputs();
    auto it = transform_inputs.begin();
    connect(*signal->pipe.output_ports.front(), *it);
    ++it;
    connect(*true_pipeline->pipe.output_ports.front(), *it);
    ++it;
    connect(*false_pipeline->pipe.output_ports.front(), *it);

    if (collected_processors)
        collected_processors->emplace_back(transform);

    signal->pipe.output_ports.front() = &transform->getOutputs().front();
    signal->pipe.processors->emplace_back(transform);

    signal->pipe.processors->insert(signal->pipe.processors->end(), true_pipeline->pipe.processors->begin(), true_pipeline->pipe.processors->end());
    signal->pipe.processors->insert(signal->pipe.processors->end(), false_pipeline->pipe.processors->begin(), false_pipeline->pipe.processors->end());
    signal->pipe.header = signal->pipe.output_ports.front()->getSharedHeader();
    signal->pipe.max_parallel_streams = std::max({signal->pipe.max_parallel_streams, true_pipeline->pipe.max_parallel_streams, false_pipeline->pipe.max_parallel_streams});

    /// Transfer resources so they stay alive while processors execute.
    signal->resources.append(true_pipeline->resources);
    signal->resources.append(false_pipeline->resources);

    /// The output comes from one of the two pipelines, and the signal only chooses which.
    signal->unbounded = true_pipeline->unbounded || false_pipeline->unbounded;

    signal->pipe.resize(num_streams);
    return signal;
}

static void assignToJoinStage(const Processors * processors, IQueryPlanStep * join_step, JoinStep::JoinStage stage)
{
    if (!processors)
        return;
    for (const auto & processor : *processors)
        processor->setQueryPlanStep(join_step, static_cast<size_t>(stage));
}

/// The streams are already sorted by the join keys, so a sorted merge on those keys preserves the order a merge join requires.
void QueryPipelineBuilder::mergeToSingleSortedStream(
    QueryPipelineBuilder & pipeline, const Names & key_names, size_t max_block_size, Processors * collected_processors)
{
    if (pipeline.getNumStreams() <= 1)
        return;

    PositionalSortDescription sort_description;
    sort_description.reserve(key_names.size());
    for (const auto & key_name : key_names)
        sort_description.emplace_back(SortColumnOrder{}, pipeline.getHeader().getPositionByName(key_name));

    auto transform = std::make_shared<MergingSortedTransform>(
        pipeline.getSharedHeader(),
        pipeline.getNumStreams(),
        sort_description,
        max_block_size,
        /*max_block_size_bytes=*/ 0,
        /*max_dynamic_subcolumns=*/ std::nullopt,
        SortingQueueStrategy::Default);

    /// Report the merge to the caller's collector so that `EXPLAIN PIPELINE` lists it.
    pipeline.pipe.collected_processors = collected_processors;
    pipeline.addTransform(std::move(transform));
    pipeline.pipe.collected_processors = nullptr;
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesYShaped(
    std::unique_ptr<QueryPipelineBuilder> left,
    std::unique_ptr<QueryPipelineBuilder> right,
    JoinPtr join,
    SharedHeader & out_header,
    size_t max_block_size,
    IQueryPlanStep * join_step,
    Processors * collected_processors)
{
    left->checkInitializedAndNotCompleted();
    right->checkInitializedAndNotCompleted();

    left->pipe.dropExtremes();
    right->pipe.dropExtremes();

    /// Gated reads are not supported by this join pipeline shape; fall back to ungated reading.
    terminatePendingSealInputs(*left, collected_processors);
    terminatePendingSealInputs(*right, collected_processors);
    if ((left->getNumStreams() != 1 || right->getNumStreams() != 1) && join->getJoinSpec().kind == JoinKind::Paste)
    {
        left->pipe.resize(1);
        right->pipe.resize(1);
    }
    else if (left->getNumStreams() != 1 || right->getNumStreams() != 1)
    {
        /// `MergeJoinTransform` below takes exactly one input per side.
        const auto & join_spec = join->getJoinSpec();
        const auto & clause = join_spec.getOnlyClause();
        mergeToSingleSortedStream(*left, join_spec.getKeyNames(clause, JoinTableSide::Left), max_block_size, collected_processors);
        mergeToSingleSortedStream(*right, join_spec.getKeyNames(clause, JoinTableSide::Right), max_block_size, collected_processors);
    }

    if (left->hasTotals() || right->hasTotals())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Current join algorithm is supported only for pipelines without totals");

    SharedHeaders inputs = {left->getSharedHeader(), right->getSharedHeader()};

    if (join->getJoinSpec().kind == JoinKind::Paste)
    {
        auto joining = std::make_shared<PasteJoinTransform>(join, inputs, out_header);
        auto result = mergePipelines(std::move(left), std::move(right), std::move(joining), collected_processors);
        assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Default);
        return result;
    }

    auto joining = std::make_shared<MergeJoinTransform>(join, inputs, out_header, max_block_size);
    auto result = mergePipelines(std::move(left), std::move(right), std::move(joining), collected_processors);

    assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Default);
    return result;
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesPaired(
    std::unique_ptr<QueryPipelineBuilder> left,
    std::unique_ptr<QueryPipelineBuilder> right,
    ProcessorPtr joining,
    Processors * collected_processors)
{
    left->checkInitializedAndNotCompleted();
    right->checkInitializedAndNotCompleted();

    left->pipe.dropExtremes();
    right->pipe.dropExtremes();

    if (left->hasTotals() || right->hasTotals())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Current join algorithm is supported only for pipelines without totals");

    /// The joining transform may rely on the order of each input stream (e.g. InequalityJoin expects
    /// pre-sorted inputs), so a multi-stream input cannot be silently squashed here.
    if (left->getNumStreams() != 1 || right->getNumStreams() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Join is supported only for pipelines with one output port, got {} and {}", left->getNumStreams(), right->getNumStreams());

    return mergePipelines(std::move(left), std::move(right), std::move(joining), collected_processors);
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesYShapedByShards(
    std::unique_ptr<QueryPipelineBuilder> left,
    std::unique_ptr<QueryPipelineBuilder> right,
    JoinPtr join,
    SharedHeader & out_header,
    size_t max_block_size,
    IQueryPlanStep * join_step,
    Processors * collected_processors)
{
    left->checkInitializedAndNotCompleted();
    right->checkInitializedAndNotCompleted();

    left->pipe.dropExtremes();
    right->pipe.dropExtremes();

    /// Gated reads are not supported by this join pipeline shape; fall back to ungated reading.
    terminatePendingSealInputs(*left, collected_processors);
    terminatePendingSealInputs(*right, collected_processors);

    if (left->getNumStreams() != right->getNumStreams())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join by layers is supported only for pipelines equal number of output ports, got {} and {}", left->getNumStreams(), right->getNumStreams());

    if (left->hasTotals() || right->hasTotals())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Current join algorithm is supported only for pipelines without totals");

    SharedHeaders inputs = {left->getSharedHeader(), right->getSharedHeader()};
    size_t num_streams = left->getNumStreams();

    for (size_t i = 0; i < num_streams; ++i)
    {
        auto joining = std::make_shared<MergeJoinTransform>(join->clone(std::make_shared<JoinParameters>(join->getParameters()), left->getSharedHeader(), right->getSharedHeader()), inputs, out_header, max_block_size);
        connect(*left->pipe.output_ports[i], joining->getInputs().front());
        connect(*right->pipe.output_ports[i], joining->getInputs().back());
        left->pipe.output_ports[i] = &joining->getOutputPort();

        if (collected_processors)
            collected_processors->emplace_back(joining);

        left->pipe.processors->emplace_back(std::move(joining));
    }

    left->pipe.processors->insert(left->pipe.processors->end(), right->pipe.processors->begin(), right->pipe.processors->end());
    left->pipe.header = left->pipe.output_ports.front()->getSharedHeader();
    left->pipe.max_parallel_streams = std::max(left->pipe.max_parallel_streams, right->pipe.max_parallel_streams);
    left->resources = std::move(right->resources);
    /// A merge join reads both sides together, so the output may never end when one side may never end.
    left->unbounded = left->unbounded || right->unbounded;

    assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Default);
    return left;
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesMultiwayMerge(
    VectorWithMemoryTracking<std::unique_ptr<QueryPipelineBuilder>> pipelines,
    const VectorWithMemoryTracking<Names> & key_names,
    bool by_shards,
    std::function<ProcessorPtr(const SharedHeaders &)> create_transform,
    size_t max_block_size,
    IQueryPlanStep * join_step,
    Processors * collected_processors)
{
    if (pipelines.size() < 2 || pipelines.size() != key_names.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Multiway join got {} pipelines and {} keys", pipelines.size(), key_names.size());

    for (auto & pipeline : pipelines)
    {
        pipeline->checkInitializedAndNotCompleted();
        pipeline->pipe.dropExtremes();
        /// Gated reads are not supported by this join pipeline shape; fall back to ungated reading.
        terminatePendingSealInputs(*pipeline, collected_processors);
        if (pipeline->hasTotals())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Current join algorithm is supported only for pipelines without totals");
    }

    if (by_shards)
    {
        for (const auto & pipeline : pipelines)
            if (pipeline->getNumStreams() != pipelines.front()->getNumStreams())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Join by layers is supported only for pipelines equal number of output ports, got {} and {}",
                    pipelines.front()->getNumStreams(), pipeline->getNumStreams());
    }
    else
    {
        for (size_t i = 0; i < pipelines.size(); ++i)
            mergeToSingleSortedStream(*pipelines[i], key_names[i], max_block_size, collected_processors);
    }

    SharedHeaders headers;
    headers.reserve(pipelines.size());
    for (const auto & pipeline : pipelines)
        headers.push_back(pipeline->getSharedHeader());

    auto & result = pipelines.front();
    const size_t num_streams = result->getNumStreams();
    for (size_t stream = 0; stream < num_streams; ++stream)
    {
        auto joining = create_transform(headers);
        auto input = joining->getInputs().begin();
        for (auto & pipeline : pipelines)
        {
            connect(*pipeline->pipe.output_ports[stream], *input);
            ++input;
        }
        result->pipe.output_ports[stream] = &joining->getOutputs().front();

        if (collected_processors)
            collected_processors->emplace_back(joining);

        result->pipe.processors->emplace_back(std::move(joining));
    }

    for (size_t i = 1; i < pipelines.size(); ++i)
    {
        auto & pipeline = pipelines[i];
        result->pipe.processors->insert(result->pipe.processors->end(), pipeline->pipe.processors->begin(), pipeline->pipe.processors->end());
        result->pipe.max_parallel_streams = std::max(result->pipe.max_parallel_streams, pipeline->pipe.max_parallel_streams);
        result->resources = std::move(pipeline->resources);
    }
    result->pipe.header = result->pipe.output_ports.front()->getSharedHeader();

    assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Default);
    return std::move(result);
}

void QueryPipelineBuilder::terminatePendingSealInputs(QueryPipelineBuilder & builder, Processors * collected_processors)
{
    /// The gates never get a seal: the null sources finish immediately and the gated reads
    /// proceed without the runtime filter, which is always correct.
    for (InputPort * seal_input : builder.pipe.pending_seal_inputs)
    {
        auto null_source = std::make_shared<NullSource>(seal_input->getSharedHeader());
        connect(null_source->getPort(), *seal_input);
        if (collected_processors)
            collected_processors->emplace_back(null_source);
        builder.pipe.processors->emplace_back(std::move(null_source));
    }

    builder.pipe.pending_seal_inputs.clear();
}

void QueryPipelineBuilder::wireSealGatedReading(
    QueryPipelineBuilder & probe,
    QueryPipelineBuilder & build,
    const FillingRightJoinSideTransformRawPtrs & filling_transforms,
    const String & runtime_filter_key,
    Processors * collected_processors)
{
    auto & pending_inputs = probe.pipe.pending_seal_inputs;
    if (pending_inputs.empty() || filling_transforms.empty())
        return;

    auto add_processor = [&](ProcessorPtr processor)
    {
        if (collected_processors)
            collected_processors->emplace_back(processor);
        build.pipe.processors->emplace_back(std::move(processor));
    };

    /// The optional seal payload: the runtime filter built from this join's build side. It is
    /// complete by the time the seal is emitted: each build stream publishes its part before
    /// closing (see `BuildRuntimeFilterTransform::prepare`), and the seal follows the last close.
    FillingRightJoinSideTransform::SealPayloadGetter payload_getter;
    if (!runtime_filter_key.empty())
    {
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            payload_getter = [query_context, runtime_filter_key] { return query_context->getRuntimeFilterLookup()->find(runtime_filter_key); };
    }

    /// Exactly one of the concurrent filling transforms emits the seal (the one which
    /// completes the build, or the one of stream 0 when `JoinBuildCoordinatorTransform` runs
    /// the build steps), the others just finish their seal ports.
    OutputPortRawPtrs seal_ports;
    seal_ports.reserve(filling_transforms.size());
    for (auto * filling : filling_transforms)
        seal_ports.push_back(filling->addSealPort(payload_getter));

    OutputPort * seal_output = seal_ports.front();
    if (seal_ports.size() > 1)
    {
        auto resize = std::make_shared<ResizeProcessor>(seal_output->getSharedHeader(), seal_ports.size(), 1);
        auto input_it = resize->getInputs().begin();
        for (auto * seal_port : seal_ports)
        {
            connect(*seal_port, *(input_it));
            ++input_it;
        }
        seal_output = &resize->getOutputs().front();
        add_processor(std::move(resize));
    }

    /// One seal for all gated reads of the probe subtree.
    if (pending_inputs.size() == 1)
    {
        connect(*seal_output, *pending_inputs.front());
    }
    else
    {
        auto copy = std::make_shared<CopyTransform>(seal_output->getSharedHeader(), pending_inputs.size());
        connect(*seal_output, copy->getInputs().front());
        auto output_it = copy->getOutputs().begin();
        for (auto * seal_input : pending_inputs)
        {
            connect(*(output_it), *seal_input);
            ++output_it;
        }
        add_processor(std::move(copy));
    }

    pending_inputs.clear();
}

/// Connects the streams of the left side of a join with its `Joining` transforms.
///
/// `build_ports` are the ports which finish when the right side is built, one for every stream. They
/// are the second inputs of the transforms. `left_ports` are replaced with the ports of the joined
/// streams.
///
/// Returns whether there are two ports for every stream now: with the non-joined rows emitted in
/// parallel, a stream of them goes next to every joined stream, and the caller merges them back.
static bool addJoiningTransforms(
    OutputPortRawPtrs & left_ports,
    const OutputPortRawPtrs & build_ports,
    const SharedHeader & left_header,
    const SharedHeader & output_header,
    const JoinPtr & join,
    size_t max_block_size,
    size_t min_block_size_rows,
    size_t min_block_size_bytes,
    bool default_totals,
    const std::function<void(ProcessorPtr)> & add_processor)
{
    const size_t num_streams = left_ports.size();
    if (build_ports.size() != num_streams)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A join expects a port of its right side for every stream of its left side. Actual: {} and {}.",
            build_ports.size(), num_streams);

    OutputPortRawPtrs joined_output_ports;
    OutputPortRawPtrs delayed_root_output_ports;

    std::shared_ptr<DelayedJoinedBlocksTransform> delayed_root = nullptr;
    if (join->hasDelayedBlocks())
    {
        delayed_root = std::make_shared<DelayedJoinedBlocksTransform>(num_streams, join);
        if (!delayed_root->getInputs().empty() || delayed_root->getOutputs().size() != num_streams)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "DelayedJoinedBlocksTransform should have no inputs and {} outputs, "
                            "but has {} inputs and {} outputs",
                            num_streams, delayed_root->getInputs().size(), delayed_root->getOutputs().size());

        add_processor(delayed_root);

        for (auto & outport : delayed_root->getOutputs())
            delayed_root_output_ports.emplace_back(&outport);
    }

    /// When true, non-joined rows are emitted by separate NonJoinedBlocksTransform sources in parallel,
    /// which a DelayedPortsProcessor starts after all JoiningTransforms (and so all delayed blocks) finish.
    bool use_parallel_non_joined = join->supportParallelNonJoinedBlocksProcessing();

    /// When delayed blocks exist, JoiningTransform still needs non-joined rows emission for the main bucket (GraceHashJoin spilled case).
    /// When only parallel non-joined (no delayed blocks), non-joined emission inside JoiningTransform
    /// is entirely disabled (the parallel NonJoinedBlocksTransform handles it).
    const bool emit_non_joined = !use_parallel_non_joined || delayed_root != nullptr;
    /// finish_counter is needed for non-joined rows emission and for publishing probe runtime statistics.
    auto joining_finish_counter = std::make_shared<FinishCounter>(num_streams);
    auto joining_right_rows_match_counter = std::make_shared<RightRowsMatchCounter>();

    const bool pass_first_rows = JoiningTransform::readsProbeRowFirst(*join);
    for (size_t i = 0; i < num_streams; ++i)
    {
        OutputPort * left_port = left_ports[i];
        if (min_block_size_rows > 0 || min_block_size_bytes > 0)
        {
            auto squashing = std::make_shared<SimpleSquashingChunksTransform>(
                left_header, min_block_size_rows, min_block_size_bytes,
                /*max_block_size_rows_=*/ 0, /*max_block_size_bytes_=*/ 0, pass_first_rows);
            connect(*left_port, squashing->getInputs().front());
            left_port = &squashing->getOutputPort();
            add_processor(std::move(squashing));
        }

        auto joining = std::make_shared<JoiningTransform>(
            left_header, output_header, join, max_block_size, false, default_totals, joining_finish_counter, joining_right_rows_match_counter, emit_non_joined);

        connect(*left_port, joining->getInputs().front());
        connect(*build_ports[i], joining->getInputs().back());
        if (delayed_root)
        {
            // The JoiningTransform forwards the delayed joined blocks of its worker after its own rows.
            auto delayed = std::make_shared<DelayedJoinedBlocksWorkerTransform>(
                output_header,
                [max_block_size, join]()
                { return join->getNonJoinedChunks(max_block_size); },
                i);
            if (delayed->getInputs().size() != 1 || delayed->getOutputs().size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "DelayedJoinedBlocksWorkerTransform should have one input and one output");

            connect(*delayed_root_output_ports[i], delayed->getInputs().front());
            connect(delayed->getOutputs().front(), joining->addDelayedBlocksInput());

            add_processor(std::move(delayed));
        }

        if (use_parallel_non_joined)
        {
            /// Parallel non-joined source, activated by DelayedPortsProcessor after all probing finishes
            auto non_joined = std::make_shared<NonJoinedBlocksTransform>(
                output_header, join, max_block_size, i, num_streams);

            joined_output_ports.push_back(&joining->getOutputs().front());
            joined_output_ports.push_back(&non_joined->getPort());

            add_processor(std::move(non_joined));
        }
        else
        {
            left_ports[i] = &joining->getOutputs().front();
        }

        add_processor(std::move(joining));
    }

    if (!use_parallel_non_joined)
        return false;

    // Process NonJoinedBlocksTransforms after all JoiningTransforms.
    VectorWithMemoryTracking<UInt64> delayed_ports_numbers;
    delayed_ports_numbers.reserve(joined_output_ports.size() / 2);
    for (size_t i = 1; i < joined_output_ports.size(); i += 2)
        delayed_ports_numbers.push_back(i);

    auto delayed_processor = std::make_shared<DelayedPortsProcessor>(output_header, 2 * num_streams, delayed_ports_numbers);
    add_processor(delayed_processor);

    // Connect @delayed_processor ports with inputs (JoiningTransforms & NonJoinedBlocksTransforms) / pipe outputs
    auto next_delayed_input = delayed_processor->getInputs().begin();
    for (OutputPort * port : joined_output_ports)
    {
        connect(*port, *next_delayed_input);
        ++next_delayed_input;
    }
    left_ports.clear();
    for (OutputPort & port : delayed_processor->getOutputs())
        left_ports.push_back(&port);
    return true;
}

/// Merges the ports into `num_outputs` ports, as `Pipe::resize` does.
static OutputPortRawPtrs resizePorts(
    const OutputPortRawPtrs & ports, size_t num_outputs, const std::function<void(ProcessorPtr)> & add_processor)
{
    if (ports.size() == 1 && num_outputs == 1)
        return ports;

    auto resize = std::make_shared<ResizeProcessor>(ports.front()->getSharedHeader(), ports.size(), num_outputs);
    auto input = resize->getInputs().begin();
    for (auto * port : ports)
    {
        connect(*port, *(input));
        ++input;
    }

    OutputPortRawPtrs res;
    res.reserve(num_outputs);
    for (auto & output : resize->getOutputs())
        res.push_back(&output);

    add_processor(std::move(resize));
    return res;
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesRightLeft(
    std::unique_ptr<QueryPipelineBuilder> left,
    std::unique_ptr<QueryPipelineBuilder> right,
    JoinPtr join,
    SharedHeader & output_header,
    size_t max_block_size,
    size_t min_block_size_rows,
    size_t min_block_size_bytes,
    size_t max_streams,
    IQueryPlanStep * join_step,
    bool keep_left_pipeline_layout,
    const std::optional<String> & seal_gate,
    Processors * collected_processors)
{
    left->checkInitializedAndNotCompleted();
    right->checkInitializedAndNotCompleted();

    /// Extremes before join are useless. They will be calculated after if needed.
    left->pipe.dropExtremes();
    right->pipe.dropExtremes();

    left->pipe.collected_processors = collected_processors;

    auto add_to_left_pipe = [&](ProcessorPtr processor)
    {
        if (collected_processors)
            collected_processors->emplace_back(processor);
        left->pipe.processors->emplace_back(std::move(processor));
    };

    /// A gated read on the build (right) side of the join cannot be wired: gating it on the
    /// left side would deadlock, because the left side is consumed only after the right one
    /// completes; it falls back to an ungated read instead. The probe (left) side gates are
    /// wired below, after the filling transforms are created.
    terminatePendingSealInputs(*right, collected_processors);

    /// A join not marked as gating carries the probe-side pending seal inputs upward.
    FillingRightJoinSideTransformRawPtrs filling_transforms_for_seal;
    const bool wire_seal_gates = seal_gate.has_value() && !left->pipe.pending_seal_inputs.empty();

    /// Collect the NEW processors for the right pipeline.
    QueryPipelineProcessorsCollector collector(*right, join_step);

    /// In case joined subquery has totals, and we don't, add default chunk to totals.
    bool default_totals = false;

    if (!left->hasTotals() && right->hasTotals())
    {
        left->addDefaultTotals();
        default_totals = true;
    }

    ///                                     (left) ──────┐
    ///                                                  ╞> Joining ─> (joined)
    ///                                     (left) ─┐┌───┘
    ///                                             └┼───┐
    /// (right) ┐                         (totals) ──┼─┐ ╞> Joining ─> (joined)
    ///         ╞> Resize ┐                        ╓─┘┌┼─┘
    /// (right) ┘         │                        ╟──┘└─┐
    ///                   ╞> FillingJoin ─> Resize ╣     ╞> Joining ─> (totals)
    /// (totals) ─────────┘                        ╙─────┘

    size_t num_streams = left->getNumStreams();

    if (join->supportParallelJoin() && !right->hasTotals())
    {
        if (!keep_left_pipeline_layout)
        {
            left->resize(max_streams);
            num_streams = max_streams;
        }

        size_t fill_streams = max_streams;
        if (const size_t cap = join->getMaxBuildThreads())
            fill_streams = std::min(cap, max_streams);

        auto filling_finish_counter = std::make_shared<FinishCounter>(fill_streams);

        right->resize(fill_streams);
        auto concurrent_right_filling_transform = [&](const OutputPortRawPtrs & outports)
        {
            Processors processors;
            auto coordinator = join->hasBuildSteps() && outports.size() > 1
                ? std::make_shared<JoinBuildCoordinatorTransform>(join, outports.size())
                : nullptr;
            auto coordinator_output = coordinator ? coordinator->getOutputs().begin() : OutputPorts::iterator{};
            size_t next_stream = 0;
            for (OutputPort * port : outports)
            {
                auto adding_joined = std::make_shared<FillingRightJoinSideTransform>(
                    right->getSharedHeader(), join, filling_finish_counter, JoinBuildContext::forStream(next_stream, outports.size()));
                ++next_stream;
                if (wire_seal_gates)
                    filling_transforms_for_seal.push_back(adding_joined.get());
                if (coordinator)
                {
                    connect(*coordinator_output, *adding_joined->addBuildStepPort());
                    ++coordinator_output;
                }
                if (min_block_size_rows > 0 || min_block_size_bytes > 0)
                {
                    auto squashing = std::make_shared<SimpleSquashingChunksTransform>(right->getSharedHeader(), min_block_size_rows, min_block_size_bytes);
                    connect(*port, squashing->getInputs().front());
                    port = &squashing->getOutputPort();
                    processors.emplace_back(std::move(squashing));
                }
                connect(*port, adding_joined->getInputs().front());
                processors.emplace_back(std::move(adding_joined));
            }
            if (coordinator)
                processors.emplace_back(std::move(coordinator));
            return processors;
        };
        right->transform(concurrent_right_filling_transform);
        right->resize(1);
    }
    else
    {
        if (num_streams < std::min(join->getProbeStreamsCutoff(), max_streams) && !right->hasTotals() && !keep_left_pipeline_layout)
        {
            left->resize(max_streams);
            num_streams = max_streams;
        }

        right->resize(1);

        /// Squash like the parallel build, but into small blocks: the last block is added only after the read ends.
        /// Not for `ConstantJoin`: its cartesian product emits each stored right block whole for every left row,
        /// so a squashed block would make the output blocks larger than `max_joined_block_size_rows`.
        if ((min_block_size_rows > 0 || min_block_size_bytes > 0) && !typeid_cast<const ConstantJoin *>(join.get()))
        {
            static constexpr size_t serial_build_squash_rows = 8192;
            static constexpr size_t serial_build_squash_bytes = 64 * 1024;
            /// A rows setting of 0 still gets the row cap: a constant column has the same byte size at any row count.
            const size_t squash_rows
                = min_block_size_rows ? std::min(min_block_size_rows, serial_build_squash_rows) : serial_build_squash_rows;
            const size_t squash_bytes = std::min(min_block_size_bytes, serial_build_squash_bytes);
            right->addSimpleTransform(
                [&](const SharedHeader & header, Pipe::StreamType stream_type) -> ProcessorPtr
                {
                    if (stream_type != Pipe::StreamType::Main)
                        return nullptr;
                    /// The maximum counts a constant column at its materialized size; a chunk with a replicated or sparse column passes as it is.
                    return std::make_shared<SimpleSquashingChunksTransform>(
                        header, squash_rows, squash_bytes, /*max_block_size_rows_=*/0, /*max_block_size_bytes_=*/2 * serial_build_squash_bytes,
                        /*pass_first_rows_=*/false, /*pass_replicated_and_sparse_=*/true);
                });
        }

        auto filling_finish_counter = std::make_shared<FinishCounter>(1);
        auto adding_joined = std::make_shared<FillingRightJoinSideTransform>(
            right->getSharedHeader(), join, filling_finish_counter, JoinBuildContext::serial());
        if (wire_seal_gates)
            filling_transforms_for_seal.push_back(adding_joined.get());
        InputPort * totals_port = nullptr;
        if (right->hasTotals())
            totals_port = adding_joined->addTotalsPort();

        right->addTransform(std::move(adding_joined), totals_port, nullptr);
    }

    size_t num_streams_including_totals = num_streams + (left->hasTotals() ? 1 : 0);
    right->resize(num_streams_including_totals);

    /// Gate the probe-side reading by the build completion. The seal ports are added after all
    /// pipe transformations of the right pipeline, so they do not interfere with the resizes.
    if (wire_seal_gates)
        wireSealGatedReading(*left, *right, filling_transforms_for_seal, *seal_gate, collected_processors);

    /// The ports of the right side carry no data, they only finish when the build is finished.
    const OutputPortRawPtrs build_ports(right->pipe.output_ports.begin(), right->pipe.output_ports.begin() + num_streams);

    SharedHeader left_header = left->getSharedHeader();
    if (addJoiningTransforms(
            left->pipe.output_ports, build_ports, left_header, output_header, join,
            max_block_size, min_block_size_rows, min_block_size_bytes, default_totals, add_to_left_pipe))
    {
        left->pipe.header = output_header;
        left->resize(num_streams);
    }

    if (left->hasTotals())
    {
        auto joining = std::make_shared<JoiningTransform>(left_header, output_header, join, max_block_size, true, default_totals);
        connect(*left->pipe.totals_port, joining->getInputs().front());
        connect(*right->pipe.output_ports[num_streams], joining->getInputs().back());
        left->pipe.totals_port = &joining->getOutputs().front();

        add_to_left_pipe(std::move(joining));
    }

    assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Probe);

    /// Move the collected processors to the last step in the right pipeline.
    Processors processors = collector.detachProcessors(static_cast<size_t>(JoinStep::JoinStage::Build));
    if (join_step)
        join_step->appendExtraProcessors(processors);


    left->pipe.processors->insert(left->pipe.processors->end(), right->pipe.processors->begin(), right->pipe.processors->end());
    left->resources = std::move(right->resources);
    left->pipe.header = left->pipe.output_ports.front()->getSharedHeader();
    left->pipe.max_parallel_streams = std::max(left->pipe.max_parallel_streams, right->pipe.max_parallel_streams);
    /// The join reads the whole right side before it outputs rows, so the output ends when the left side
    /// ends, and `unbounded` stays that of the left side.
    return left;
}

std::unique_ptr<QueryPipelineBuilder> QueryPipelineBuilder::joinPipelinesByShards(
    std::unique_ptr<QueryPipelineBuilder> left,
    std::unique_ptr<QueryPipelineBuilder> right,
    JoinPtr join,
    SharedHeader & output_header,
    size_t max_block_size,
    size_t min_block_size_rows,
    size_t min_block_size_bytes,
    const VectorWithMemoryTracking<size_t> & shard_streams,
    bool wait_for_all_shards,
    IQueryPlanStep * join_step,
    Processors * collected_processors)
{
    left->checkInitializedAndNotCompleted();
    right->checkInitializedAndNotCompleted();

    /// Extremes before join are useless. They will be calculated after if needed.
    left->pipe.dropExtremes();
    right->pipe.dropExtremes();

    left->pipe.collected_processors = collected_processors;

    /// Gated reads are not supported by this join pipeline shape; fall back to ungated reading.
    terminatePendingSealInputs(*left, collected_processors);
    terminatePendingSealInputs(*right, collected_processors);

    /// Collect the NEW processors for the right pipeline.
    QueryPipelineProcessorsCollector collector(*right, join_step);

    if (left->hasTotals() || right->hasTotals())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Join by layers is supported only for pipelines without totals");

    if (!join->isCloneForShardSupported())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} cannot be executed by shards", join->getName());

    /// Every shard is joined as a join which is not sharded is (see `joinPipelinesRightLeft`), by its
    /// own join, here for two shards of two streams:
    ///
    ///                              (left) ──────────────┐
    ///                                                   ╞> Joining ─> (joined)
    ///                              (left) ─────────┐ ┌──┘
    ///                                              ╞>│ Joining ─> (joined)
    /// (right) ─> FillingJoin ┐                  ┌──┼─┘
    ///                        ╞> Resize ─> Resize┤  │
    /// (right) ─> FillingJoin ┘                  └──┘
    ///
    ///                              (left) ──────────────┐
    ///                                                   ╞> Joining ─> (joined)
    ///                              (left) ─────────┐ ┌──┘
    ///                                              ╞>│ Joining ─> (joined)
    /// (right) ─> FillingJoin ┐                  ┌──┼─┘
    ///                        ╞> Resize ─> Resize┤  │
    /// (right) ─> FillingJoin ┘                  └──┘
    ///
    /// The two `Resize` of a shard make its `Joining` transforms wait for the whole right side of the
    /// shard. With `wait_for_all_shards` there is one such pair for all the shards.

    const size_t num_streams = left->getNumStreams();
    if (right->getNumStreams() != num_streams)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Join by layers expects the same number of ports for the left and the right pipeline. Actual: {} and {}.",
            num_streams, right->getNumStreams());

    const size_t num_shards = shard_streams.empty() ? num_streams : shard_streams.size();
    auto streams_of_shard = [&](size_t shard) { return shard_streams.empty() ? 1 : shard_streams[shard]; };

    if (!shard_streams.empty() && std::accumulate(shard_streams.begin(), shard_streams.end(), 0uz) != num_streams)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Join by layers expects {} ports for its {} shards. Actual: {}.",
            std::accumulate(shard_streams.begin(), shard_streams.end(), 0uz), num_shards, num_streams);

    auto add_to_left_pipe = [&](ProcessorPtr processor)
    {
        if (collected_processors)
            collected_processors->emplace_back(processor);
        left->pipe.processors->emplace_back(std::move(processor));
    };

    auto add_to_right_pipe = [&](ProcessorPtr processor)
    {
        if (right->pipe.collected_processors)
            right->pipe.collected_processors->emplace_back(processor);
        right->pipe.processors->emplace_back(std::move(processor));
    };

    SharedHeader left_header = left->getSharedHeader();
    SharedHeader right_header = right->getSharedHeader();

    /// The right side: the streams of a shard fill the join of the shard.
    VectorWithMemoryTracking<JoinPtr> joins;
    VectorWithMemoryTracking<OutputPortRawPtrs> build_ports;
    joins.reserve(num_shards);
    build_ports.reserve(num_shards);

    size_t first_port = 0;
    for (size_t shard = 0; shard < num_shards; ++shard)
    {
        const size_t shard_num_streams = streams_of_shard(shard);

        /// Each shard's hash table holds only the rows of its shard, it must not be published as the
        /// runtime filter of the whole right side: the probe side of the other shards would lose rows.
        auto shard_parameters = std::make_shared<JoinParameters>(join->getParameters());
        shard_parameters->runtime_filters.clear();
        auto shard_join = join->cloneForShard(shard_parameters, left_header, right_header, shard_num_streams, num_streams);

        OutputPortRawPtrs ports(
            right->pipe.output_ports.begin() + first_port, right->pipe.output_ports.begin() + first_port + shard_num_streams);
        first_port += shard_num_streams;

        /// A join which can be built in parallel is filled by the streams of the shard, another one by one stream.
        const bool parallel_build = shard_join->supportParallelJoin();
        size_t fill_streams = 1;
        if (parallel_build)
        {
            fill_streams = shard_num_streams;
            if (const size_t cap = shard_join->getMaxBuildThreads())
                fill_streams = std::min(cap, fill_streams);
        }

        ports = resizePorts(ports, fill_streams, add_to_right_pipe);

        auto filling_finish_counter = std::make_shared<FinishCounter>(fill_streams);
        auto coordinator = shard_join->hasBuildSteps() && fill_streams > 1
            ? std::make_shared<JoinBuildCoordinatorTransform>(shard_join, fill_streams)
            : nullptr;
        auto coordinator_output = coordinator ? coordinator->getOutputs().begin() : OutputPorts::iterator{};
        for (size_t stream = 0; stream < fill_streams; ++stream)
        {
            OutputPort * port = ports[stream];
            if (parallel_build && (min_block_size_rows > 0 || min_block_size_bytes > 0))
            {
                auto squashing = std::make_shared<SimpleSquashingChunksTransform>(right_header, min_block_size_rows, min_block_size_bytes);
                connect(*port, squashing->getInputs().front());
                port = &squashing->getOutputPort();
                add_to_right_pipe(std::move(squashing));
            }

            auto filling = std::make_shared<FillingRightJoinSideTransform>(
                right_header, shard_join, filling_finish_counter,
                parallel_build ? JoinBuildContext::forStream(stream, fill_streams) : JoinBuildContext::serial());
            if (coordinator)
            {
                connect(*coordinator_output, *filling->addBuildStepPort());
                ++coordinator_output;
            }
            connect(*port, filling->getInputs().front());
            ports[stream] = &filling->getOutputs().front();
            add_to_right_pipe(std::move(filling));
        }
        if (coordinator)
            add_to_right_pipe(std::move(coordinator));

        joins.push_back(std::move(shard_join));
        build_ports.push_back(std::move(ports));
    }

    /// The ports of the right side carry no data now, they only finish when the build is finished:
    /// merged into one and split again, every one of them finishes when all the builds before it are.
    if (wait_for_all_shards)
    {
        /// A runtime filter of the join is built from the right side of all the shards, so it is
        /// complete only when all of them are built. A shard which starts to read its left side earlier
        /// reads it without the filter: the rows pass unfiltered, and the ranges of the primary key
        /// which the filter excludes are read.
        OutputPortRawPtrs all_ports;
        for (const auto & ports : build_ports)
            all_ports.insert(all_ports.end(), ports.begin(), ports.end());

        all_ports = resizePorts(resizePorts(all_ports, 1, add_to_right_pipe), num_streams, add_to_right_pipe);

        first_port = 0;
        for (size_t shard = 0; shard < num_shards; ++shard)
        {
            const size_t shard_num_streams = streams_of_shard(shard);
            build_ports[shard].assign(all_ports.begin() + first_port, all_ports.begin() + first_port + shard_num_streams);
            first_port += shard_num_streams;
        }
    }
    else
    {
        for (size_t shard = 0; shard < num_shards; ++shard)
            build_ports[shard] = resizePorts(
                resizePorts(build_ports[shard], 1, add_to_right_pipe), streams_of_shard(shard), add_to_right_pipe);
    }

    /// The left side: the streams of a shard are joined by the join of the shard.
    OutputPortRawPtrs joined_ports;
    joined_ports.reserve(num_streams);

    first_port = 0;
    for (size_t shard = 0; shard < num_shards; ++shard)
    {
        const size_t shard_num_streams = streams_of_shard(shard);

        OutputPortRawPtrs ports(
            left->pipe.output_ports.begin() + first_port, left->pipe.output_ports.begin() + first_port + shard_num_streams);
        first_port += shard_num_streams;

        if (addJoiningTransforms(
                ports, build_ports[shard], left_header, output_header, joins[shard],
                max_block_size, min_block_size_rows, min_block_size_bytes, /*default_totals=*/ false, add_to_left_pipe))
            ports = resizePorts(ports, shard_num_streams, add_to_left_pipe);

        joined_ports.insert(joined_ports.end(), ports.begin(), ports.end());
    }

    left->pipe.output_ports = std::move(joined_ports);

    assignToJoinStage(collected_processors, join_step, JoinStep::JoinStage::Probe);

    /// Move the collected processors to the last step in the right pipeline.
    Processors processors = collector.detachProcessors(static_cast<size_t>(JoinStep::JoinStage::Build));
    if (join_step)
        join_step->appendExtraProcessors(processors);

    left->pipe.processors->insert(left->pipe.processors->end(), right->pipe.processors->begin(), right->pipe.processors->end());
    left->resources = std::move(right->resources);
    left->pipe.header = left->pipe.output_ports.front()->getSharedHeader();
    left->pipe.max_parallel_streams = std::max(left->pipe.max_parallel_streams, right->pipe.max_parallel_streams);
    /// As in `joinPipelinesRightLeft`, `unbounded` stays that of the left side.
    return left;
}


void QueryPipelineBuilder::addCreatingSetsTransform(
    SharedHeader res_header,
    SetAndKeyPtr set_and_key,
    const SizeLimits & limits,
    PreparedSetsCachePtr prepared_sets_cache,
    SetSpillSettings spill_settings,
    bool recoverable_build)
{
    dropTotalsAndExtremes();
    resize(1);

    auto transform = std::make_shared<CreatingSetsTransform>(
            getSharedHeader(),
            res_header,
            std::move(set_and_key),
            limits,
            std::move(prepared_sets_cache),
            std::move(spill_settings),
            recoverable_build);

    pipe.addTransform(std::move(transform));
}

void QueryPipelineBuilder::addMaterializingCTETransform(
    SharedHeader res_header,
    MaterializedCTEPtr materialized_cte
)
{
    checkInitializedAndNotCompleted();
    dropTotalsAndExtremes();
    resize(1);

    auto transform = std::make_shared<MaterializingCTETransform>(
            getSharedHeader(),
            res_header,
            std::move(materialized_cte));

    pipe.addTransform(std::move(transform));
}

void QueryPipelineBuilder::addPipelineBefore(QueryPipelineBuilder pipeline)
{
    checkInitializedAndNotCompleted();
    if (!pipeline.getHeader().empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline for CreatingSets should have empty header. Got: {}",
                        pipeline.getHeader().dumpStructure());

    pipeline.dropTotalsAndExtremes();

    bool has_totals = pipe.getTotalsPort();
    bool has_extremes = pipe.getExtremesPort();
    size_t num_extra_ports = (has_totals ? 1 : 0) + (has_extremes ? 1 : 0);
    VectorWithMemoryTracking<UInt64> delayed_streams(pipe.numOutputPorts() + num_extra_ports);
    iota(delayed_streams.data(), delayed_streams.size(), UInt64{0});

    auto * collected_processors = pipe.collected_processors;

    Pipes pipes;
    pipes.emplace_back(std::move(pipe));
    pipes.emplace_back(QueryPipelineBuilder::getPipe(std::move(pipeline), resources));
    pipe = Pipe::unitePipes(std::move(pipes), collected_processors, true);

    auto processor = std::make_shared<DelayedPortsProcessor>(getSharedHeader(), pipe.numOutputPorts() + num_extra_ports, delayed_streams, true);
    auto in = processor->getInputs().begin();
    auto out = processor->getOutputs().begin();
    InputPort * totals_in = nullptr;
    OutputPort * totals_out = nullptr;
    if (has_totals)
    {
        totals_in = &*in;
        ++in;
        totals_out = &*out;
        ++out;
    }
    InputPort * extremes_in = has_extremes ? &*in : nullptr;
    OutputPort * extremes_out = has_extremes ? &*out : nullptr;
    pipe.addTransform(std::move(processor), totals_in, extremes_in, totals_out, extremes_out);
}

void QueryPipelineBuilder::setProcessListElement(QueryStatusPtr elem)
{
    process_list_element = elem;
}

void QueryPipelineBuilder::setProgressCallback(ProgressCallback callback)
{
    progress_callback = callback;
}

Pipe QueryPipelineBuilder::getPipe(QueryPipelineBuilder pipeline, QueryPlanResourceHolder & resources)
{
    resources = std::move(pipeline.resources);
    return std::move(pipeline.pipe);
}

QueryPipeline QueryPipelineBuilder::getPipeline(QueryPipelineBuilder builder)
{
    /// Gated reads whose seals were never wired (e.g. no join marked as gating above them):
    /// terminate the pending inputs so the reads proceed without a filter.
    terminatePendingSealInputs(builder, builder.pipe.collected_processors);

    QueryPipeline res(std::move(builder.pipe));
    res.addResources(std::move(builder.resources));
    res.setNumThreads(builder.getNumThreads());
    res.setConcurrencyControl(builder.getConcurrencyControl());
    res.setProcessListElement(builder.process_list_element);
    res.setProgressCallback(builder.progress_callback);
    res.setStepProfiler(std::move(builder.step_profiler));
    return res;
}

void QueryPipelineBuilder::setCollectedProcessors(Processors * processors)
{
    pipe.collected_processors = processors;
}


QueryPipelineProcessorsCollector::QueryPipelineProcessorsCollector(QueryPipelineBuilder & pipeline_, IQueryPlanStep * step_)
    : pipeline(pipeline_), step(step_)
{
    pipeline.setCollectedProcessors(&processors);
}

QueryPipelineProcessorsCollector::~QueryPipelineProcessorsCollector()
{
    pipeline.setCollectedProcessors(nullptr);
}

Processors QueryPipelineProcessorsCollector::detachProcessors(size_t group)
{
    for (auto & processor : processors)
        processor->setQueryPlanStep(step, group);

    Processors res;
    res.swap(processors);
    return res;
}

}
