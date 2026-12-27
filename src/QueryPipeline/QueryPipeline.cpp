#include <QueryPipeline/QueryPipeline.h>

#include <algorithm>
#include <iterator>
#include <tuple>
#include <Common/MapWithMemoryTracking.h>
#include <Common/QueueWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/Context.h>
#include <Processors/DelayedPortsProcessor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/IProcessor.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/ISource.h>
#include <Processors/QueryResultPreview.h>
#include <Processors/LimitTransform.h>
#include <Processors/LimitRangeTransform.h>
#include <Processors/NegativeLimitTransform.h>
#include <Processors/FractionalLimitTransform.h>
#include <Processors/OffsetTransform.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Sources/SourceFromChunks.h>
#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/ArrayJoinTransform.h>
#include <Processors/Transforms/BlockNestedLoopJoinTransform.h>
#include <Processors/Transforms/CountingTransform.h>
#include <Processors/Transforms/CreatingSetsTransform.h>
#include <Processors/Transforms/DistinctSortedStreamTransform.h>
#include <Processors/Transforms/DistinctTransform.h>
#include <Processors/Transforms/DroppingTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/ExternalDistinctTransform.h>
#include <Processors/Transforms/ExternalLimitByTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/InequalityJoinTransform.h>
#include <Processors/Transforms/IntersectOrExceptTransform.h>
#include <Processors/Transforms/JoiningTransform.h>
#include <Processors/Transforms/LimitByTransform.h>
#include <Processors/Transforms/LimitsCheckingTransform.h>
#include <Processors/Transforms/MaterializingCTETransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Transforms/MemoryBoundMerging.h>
#include <Processors/Transforms/MergeJoinTransform.h>
#include <Processors/Transforms/MergingAggregatedTransform.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/NegativeLimitByTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Transforms/PasteJoinTransform.h>
#include <Processors/Transforms/RadixUniqExactTransform.h>
#include <Processors/Transforms/ShuffleTransform.h>
#include <Processors/Transforms/StreamInQueryResultCacheTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <QueryPipeline/Chain.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <QueryPipeline/printPipeline.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool rows_before_aggregation;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

QueryPipeline::QueryPipeline()
    : processors(std::make_shared<Processors>())
{
}

QueryPipeline::QueryPipeline(QueryPipeline &&) noexcept = default;
QueryPipeline & QueryPipeline::operator=(QueryPipeline &&) = default; /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
QueryPipeline::~QueryPipeline() = default;

static void checkInput(const InputPort & input, const ProcessorPtr & processor)
{
    if (!input.isConnected())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create QueryPipeline because {} has disconnected input",
            processor->getName());
}

static void checkOutput(const OutputPort & output, const ProcessorPtr & processor, const Processors & processors = {})
{
    if (!output.isConnected())
    {
        WriteBufferFromOwnString out;
        if (!processors.empty())
            printPipeline(processors, out);

        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create QueryPipeline because {} {} has disconnected output: {}",
            processor->getName(), processor->getDescription(), out.str());
    }
}

static void checkPulling(
    Processors & processors,
    OutputPort * output,
    OutputPort * totals,
    OutputPort * extremes)
{
    if (!output || output->isConnected())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its output port is connected or null");

    if (totals && totals->isConnected())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its totals port is connected");

    if (extremes && extremes->isConnected())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its extremes port is connected");

    bool found_output = false;
    bool found_totals = false;
    bool found_extremes = false;
    for (const auto & processor : processors)
    {
        for (const auto & in : processor->getInputs())
            checkInput(in, processor);

        for (const auto & out : processor->getOutputs())
        {
            if (&out == output)
                found_output = true;
            else if (totals && &out == totals)
                found_totals = true;
            else if (extremes && &out == extremes)
                found_extremes = true;
            else
                checkOutput(out, processor, processors);
        }
    }

    if (!found_output)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its output port does not belong to any processor");
    if (totals && !found_totals)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its totals port does not belong to any processor");
    if (extremes && !found_extremes)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pulling QueryPipeline because its extremes port does not belong to any processor");
}

/// Processors that can change the number of rows. A counter below one of them does not count the rows that reach the limit.
static bool canDropRows(IProcessor * processor)
{
    return typeid_cast<ArrayJoinTransform *>(processor) || typeid_cast<FilterTransform *>(processor)
        || typeid_cast<AggregatingTransform *>(processor) || typeid_cast<AggregatingInOrderTransform *>(processor)
        || typeid_cast<RadixUniqExactRouteTransform *>(processor)
        || typeid_cast<JoiningTransform *>(processor) || typeid_cast<MergeJoinTransform *>(processor)
        || typeid_cast<MultiwayMergeJoinTransform *>(processor) || typeid_cast<PasteJoinTransform *>(processor)
        || typeid_cast<InequalityJoinTransform *>(processor) || typeid_cast<BlockNestedLoopProbeTransform *>(processor)
        || typeid_cast<DistinctTransform *>(processor) || typeid_cast<ExternalDistinctTransform *>(processor)
        || typeid_cast<DistinctSortedStreamTransform *>(processor) || typeid_cast<IntersectOrExceptTransform *>(processor)
        || typeid_cast<NegativeLimitByTransform *>(processor) || typeid_cast<NegativeLimitBySortedStreamTransform *>(processor);
}

static void checkCompleted(Processors & processors)
{
    for (const auto & processor : processors)
    {
        for (const auto & in : processor->getInputs())
            checkInput(in, processor);

        for (const auto & out : processor->getOutputs())
            checkOutput(out, processor);
    }
}

static void initRowsBeforeLimit(const Processors & pipeline_processors, IOutputFormat * output_format)
{
    RowsBeforeStepCounterPtr rows_before_limit_at_least;
    UnorderedSetWithMemoryTracking<IProcessor *> processors;

    /// Start at the output and follow inputs toward the sources. For each path, remember which
    /// limit is being counted and which of its input ports the path came through. A shared processor
    /// may need to be visited more than once when it feeds different limits or limit inputs.
    ///
    /// `counted_inputs_by_limit` records limit inputs whose rows are counted closer to the source.
    /// The limit itself counts rows only for the other inputs.
    MapWithMemoryTracking<IProcessor *, UnorderedSetWithMemoryTracking<size_t>> counted_inputs_by_limit;
    /// Limit inputs with a path that ends without a counter, so only the limit can count its rows.
    MapWithMemoryTracking<IProcessor *, UnorderedSetWithMemoryTracking<size_t>> uncounted_inputs_by_limit;
    /// Counters of a `LIMIT BY` or of a sort without a limit count the same rows that reach the limit input through them.
    MapWithMemoryTracking<std::pair<IProcessor *, size_t>, UnorderedSetWithMemoryTracking<IProcessor *>> exact_counters;
    MapWithMemoryTracking<std::tuple<IProcessor *, IProcessor *, ssize_t>, bool> visited;
    bool has_limit = false;

    struct QueuedEntry
    {
        IProcessor * processor;
        IProcessor * limit_being_counted;
        ssize_t limit_input_port;
    };

    QueueWithMemoryTracking<QueuedEntry> queue;

    auto mark_limit_input_as_counted = [&](IProcessor * limit, ssize_t input_port)
    {
        if (input_port < 0 || static_cast<size_t>(input_port) >= limit->getInputs().size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Invalid input port {} while placing the rows_before_limit_at_least counter",
                input_port);

        counted_inputs_by_limit[limit].emplace(static_cast<size_t>(input_port));
    };

    auto mark_limit_input_as_uncounted = [&](IProcessor * limit, ssize_t input_port)
    {
        if (limit)
            uncounted_inputs_by_limit[limit].emplace(static_cast<size_t>(input_port));
    };

    /// Output -> the output whose rows it carries, through `DelayedPorts` and an `Offset` that skips nothing: they move the
    /// rows of each input only to its paired output. An `Offset` that skips rows takes them from whichever input comes first.
    UnorderedMapWithMemoryTracking<const OutputPort *, OutputPort *> paired_sources;
    /// Producers of the `DelayedPorts` inputs without an output (the pipelines it waits for: sets, materialized CTEs,
    /// block nested loop join build sides), followed from every output.
    UnorderedMapWithMemoryTracking<const IProcessor *, VectorWithMemoryTracking<OutputPort *>> unpaired_sources;
    /// Owners of `paired_sources`, a few per pipeline.
    VectorWithMemoryTracking<const IProcessor *> paired_processors;
    for (const auto & processor : pipeline_processors)
    {
        if (auto * offset = typeid_cast<OffsetTransform *>(processor.get()); offset && offset->getOffset() == 0)
        {
            paired_processors.push_back(offset);
            for (auto & output : offset->getOutputs())
                paired_sources.emplace(&output, &offset->getPairedInputPort(output).getOutputPort());
        }
        else if (auto * delayed = typeid_cast<DelayedPortsProcessor *>(processor.get()))
        {
            paired_processors.push_back(delayed);
            for (auto & output : delayed->getOutputs())
                paired_sources.emplace(&output, &delayed->getPairedInputPort(output).getOutputPort());
            for (auto & input : delayed->getInputs())
                if (!delayed->getPairedOutputPort(input))
                    unpaired_sources[delayed].push_back(&input.getOutputPort());
        }
    }

    auto push_child = [&](OutputPort & output, IProcessor * limit, ssize_t limit_port) ALWAYS_INLINE
    {
        OutputPort * port = &output;
        while (std::ranges::contains(paired_processors, &port->getProcessor()))
        {
            if (auto unpaired = unpaired_sources.find(&port->getProcessor()); unpaired != unpaired_sources.end())
                for (auto * source : unpaired->second)
                    queue.push({ &source->getProcessor(), limit, limit_port });
            port = paired_sources.at(port);
        }
        queue.push({ &port->getProcessor(), limit, limit_port });
    };

    queue.push({ output_format, nullptr, -1 });

    while (!queue.empty())
    {
        auto * processor = queue.front().processor;
        auto * limit_being_counted = queue.front().limit_being_counted;
        auto limit_input_port = queue.front().limit_input_port;
        queue.pop();

        /// The same processor can be reached under different limits or parent input ports.
        if (!visited.emplace(std::tuple(processor, limit_being_counted, limit_input_port), true).second)
            continue;

        /// Set counter based on the following cases:
        ///   1. Remote: Set counter on Remote
        ///   2. `LimitTransform` ... `PartialSortingTransform`/`ReservoirSampleTransform`: Count before sorting/sampling
        ///   3. Limit ... TotalsHaving(with filter) ... Remote: Set counter on the input port of Limit
        ///   4. Limit ... MergingAggregated ... Remote: Set counter on the input port of Limit
        ///   5. Limit ... Remote: Set counter on Remote
        ///   6. Limit ... LimitBy: Set counter on LimitBy, as it may not be executed on initiator
        ///   7. Limit ... : Set counter on the input port of Limit

        /// Case 1.
        if ((typeid_cast<RemoteSource *>(processor) || typeid_cast<DelayedSource *>(processor)) && !limit_being_counted)
        {
            processors.emplace(processor);
            continue;
        }

        if (typeid_cast<LimitRangeTransform *>(processor))
        {
            has_limit = true;
            /// LimitRangeTransform is a single-input simple transform that keeps its own counter
            /// over all rows it reads (i.e. rows before the AFTER/UNTIL range is applied). Like any
            /// other limiting operation, it does not take the counter over from a limit downstream.
            if (!limit_being_counted)
                processors.emplace(processor);
            mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);
            continue;
        }

        auto * limit = typeid_cast<LimitTransform *>(processor);
        auto * negative_limit = typeid_cast<NegativeLimitTransform *>(processor);
        if (((limit && limit->isShardLimit()) || (negative_limit && negative_limit->isShardLimit()))
            && limit_being_counted)
        {
            /// Rows discarded by a shard limit still belong to the parent limit's total. Mark the
            /// parent input as counted, then continue toward the source past the shard limit.
            mark_limit_input_as_counted(limit_being_counted, limit_input_port);
            limit_being_counted = processor;
            counted_inputs_by_limit.try_emplace(limit_being_counted);
        }
        else if (limit || negative_limit || typeid_cast<FractionalLimitTransform *>(processor))
        {
            has_limit = true;

            /// A limit from the query changes the rows seen by an outer limit. Do not count through it.
            if (limit_being_counted)
            {
                mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);
                continue;
            }

            limit_being_counted = processor;
            counted_inputs_by_limit.try_emplace(limit_being_counted);
        }
        else if (limit_being_counted)
        {
            /// Count at the limit (Case 7).
            if (canDropRows(processor))
            {
                mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);
                continue;
            }

            /// Case 2.
            auto * sorting = typeid_cast<PartialSortingTransform *>(processor);
            if (sorting && sorting->getLimit() == 0)
            {
                exact_counters[{limit_being_counted, static_cast<size_t>(limit_input_port)}].emplace(processor);
                continue;
            }

            if (sorting || typeid_cast<ReservoirSampleTransform *>(processor))
            {
                processors.emplace(processor);
                mark_limit_input_as_counted(limit_being_counted, limit_input_port);
                continue;
            }

            /// Case 3.
            if (auto * having = typeid_cast<TotalsHavingTransform *>(processor))
            {
                if (having->hasFilter())
                {
                    mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);
                    continue;
                }
            }

            /// Case 4.
            if (typeid_cast<MergingAggregatedTransform *>(processor) || typeid_cast<MergingAggregatedBucketTransform *>(processor)
                || typeid_cast<SortingAggregatedTransform *>(processor)
                || typeid_cast<SortingAggregatedForMemoryBoundMergingTransform *>(processor))
            {
                mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);
                continue;
            }

            /// Case 5.
            if (typeid_cast<RemoteSource *>(processor) || typeid_cast<DelayedSource *>(processor))
            {
                processors.emplace(processor);
                mark_limit_input_as_counted(limit_being_counted, limit_input_port);
                continue;
            }

            /// Case 6.
            if (typeid_cast<LimitByTransform *>(processor) || typeid_cast<LimitBySortedStreamTransform *>(processor)
                || typeid_cast<ExternalLimitByTransform *>(processor))
            {
                exact_counters[{limit_being_counted, static_cast<size_t>(limit_input_port)}].emplace(processor);
                continue;
            }
        }

        /// Skip totals and extremes port for output format.
        if (auto * format = dynamic_cast<IOutputFormat *>(processor))
        {
            push_child(format->getPort(IOutputFormat::PortKind::Main).getOutputPort(), limit_being_counted, limit_input_port);

            continue;
        }

        /// The pipelines that build a set, a join's build side or a materialized CTE do not feed the result.
        if (typeid_cast<CreatingSetsTransform *>(processor) || typeid_cast<FillingRightJoinSideTransform *>(processor)
            || typeid_cast<BlockNestedLoopBuildTransform *>(processor) || typeid_cast<MaterializingCTETransform *>(processor))
            continue;

        if (processor->getInputs().empty())
            mark_limit_input_as_uncounted(limit_being_counted, limit_input_port);

        if (limit_being_counted == processor)
        {
            ssize_t i = 0;
            for (auto & child_port : processor->getInputs())
            {
                push_child(child_port.getOutputPort(), limit_being_counted, i);
                ++i;
            }
        }
        else
        {
            for (auto & child_port : processor->getInputs())
            {
                push_child(child_port.getOutputPort(), limit_being_counted, limit_input_port);
            }
        }
    }

    /// When the limit has to count an input itself, these counters would count the same rows again.
    for (const auto & [limit_input, counters] : exact_counters)
    {
        const auto & [limit, port] = limit_input;
        if (uncounted_inputs_by_limit[limit].contains(port) && !counted_inputs_by_limit[limit].contains(port))
            continue;

        processors.insert(counters.begin(), counters.end());
        mark_limit_input_as_counted(limit, static_cast<ssize_t>(port));
    }

    /// Case 7.
    for (auto && [limit, ports] : counted_inputs_by_limit)
    {
        /// If there are some input ports which don't have the counter, add it to the limit processor.
        if (ports.size() < limit->getInputs().size())
        {
            processors.emplace(limit);
            for (auto port : ports)
            {
                if (auto * lim = typeid_cast<LimitTransform *>(limit))
                    lim->setInputPortHasCounter(port);
                else if (auto * neg_lim = typeid_cast<NegativeLimitTransform *>(limit))
                    neg_lim->setInputPortHasCounter(port);
                else if (auto * frac_lim = typeid_cast<FractionalLimitTransform *>(limit))
                    frac_lim->setInputPortHasCounter(port);
            }
        }
    }

    if (!processors.empty())
    {
        rows_before_limit_at_least = std::make_shared<RowsBeforeStepCounter>();
        for (const auto & processor : processors)
            processor->setRowsBeforeLimitCounter(rows_before_limit_at_least);

        /// If there is a limit, then enable rows_before_limit_at_least
        /// It is needed when zero rows is read, but we still want rows_before_limit_at_least in result.
        if (has_limit)
            rows_before_limit_at_least->add(0);

        output_format->setRowsBeforeLimitCounter(rows_before_limit_at_least);
    }
}
static void initRowsBeforeAggregation(std::shared_ptr<Processors> processors, IOutputFormat * output_format)
{
    bool has_aggregation = false;

    if (!processors->empty())
    {
        RowsBeforeStepCounterPtr rows_before_aggregation = std::make_shared<RowsBeforeStepCounter>();
        for (const auto & processor : *processors)
        {
            if (typeid_cast<AggregatingTransform *>(processor.get()) || typeid_cast<AggregatingInOrderTransform *>(processor.get())
                || typeid_cast<RadixUniqExactRouteTransform *>(processor.get()))
            {
                processor->setRowsBeforeAggregationCounter(rows_before_aggregation);
                has_aggregation = true;
            }
            if (typeid_cast<RemoteSource *>(processor.get()) || typeid_cast<DelayedSource *>(processor.get()))
                processor->setRowsBeforeAggregationCounter(rows_before_aggregation);
        }
        if (has_aggregation)
            rows_before_aggregation->add(0);
        output_format->setRowsBeforeAggregationCounter(rows_before_aggregation);
    }
}

QueryPipeline::QueryPipeline(
    QueryPlanResourceHolder resources_,
    std::shared_ptr<Processors> processors_)
    : resources(std::move(resources_))
    , processors(std::move(processors_))
{
    checkCompleted(*processors);
}

QueryPipeline::QueryPipeline(
    QueryPlanResourceHolder resources_,
    std::shared_ptr<Processors> processors_,
    InputPort * input_)
    : resources(std::move(resources_))
    , processors(std::move(processors_))
    , input(input_)
{
    if (!input || input->isConnected())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pushing QueryPipeline because its input port is connected or null");

    bool found_input = false;
    for (const auto & processor : *processors)
    {
        for (const auto & in : processor->getInputs())
        {
            if (&in == input)
                found_input = true;
            else
                checkInput(in, processor);
        }

        for (const auto & out : processor->getOutputs())
            checkOutput(out, processor);
    }

    if (!found_input)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot create pushing QueryPipeline because its input port does not belong to any processor");
}

QueryPipeline::QueryPipeline(std::shared_ptr<ISource> source) : QueryPipeline(Pipe(std::move(source))) {}

QueryPipeline::QueryPipeline(
    QueryPlanResourceHolder resources_,
    std::shared_ptr<Processors> processors_,
    OutputPort * output_,
    OutputPort * totals_,
    OutputPort * extremes_)
    : resources(std::move(resources_))
    , processors(std::move(processors_))
    , output(output_)
    , totals(totals_)
    , extremes(extremes_)
{
    checkPulling(*processors, output, totals, extremes);
}

QueryPipeline::QueryPipeline(Pipe pipe)
{
    if (pipe.numOutputPorts() > 0)
    {
        pipe.resize(1);
        output = pipe.getOutputPort(0);
        totals = pipe.getTotalsPort();
        extremes = pipe.getExtremesPort();
        processors = std::move(pipe.processors);
        checkPulling(*processors, output, totals, extremes);
    }
    else
    {
        processors = std::move(pipe.processors);
        checkCompleted(*processors);
    }
}

QueryPipeline::QueryPipeline(Chain chain)
    : resources(chain.detachResources())
    , processors(std::make_shared<Processors>())
    , input(&chain.getInputPort())
    , num_threads(chain.getNumThreads())
{
    for (auto processor : chain.getProcessors())
        processors->emplace_back(std::move(processor));

    auto sink = std::make_shared<EmptySink>(chain.getOutputPort().getSharedHeader());
    auto * sink_ptr = sink.get();
    processors->emplace_back(std::move(sink));

    connect(chain.getOutputPort(), sink_ptr->getPort());

    input = &chain.getInputPort();
}

QueryPipeline::QueryPipeline(std::shared_ptr<IOutputFormat> format)
    : processors(std::make_shared<Processors>())
{
    auto & format_main = format->getPort(IOutputFormat::PortKind::Main);
    auto & format_totals = format->getPort(IOutputFormat::PortKind::Totals);
    auto & format_extremes = format->getPort(IOutputFormat::PortKind::Extremes);

    if (!totals)
    {
        auto source = std::make_shared<NullSource>(format_totals.getSharedHeader());
        auto * source_ptr = source.get();
        processors->emplace_back(std::move(source));
        totals = &source_ptr->getPort();
    }

    if (!extremes)
    {
        auto source = std::make_shared<NullSource>(format_extremes.getSharedHeader());
        auto * source_ptr = source.get();
        processors->emplace_back(std::move(source));
        extremes = &source_ptr->getPort();
    }

    output_format = format.get();
    processors->emplace_back(std::move(format));

    connect(*totals, format_totals);
    connect(*extremes, format_extremes);

    input = &format_main;
    totals = nullptr;
    extremes = nullptr;
}

/// Discards `totals`/`extremes` without adding a childless node; see `DroppingTransform`.
/// Requires `output != nullptr`.
static void dropTotalsAndExtremesViaTransform(
    OutputPort *& output, OutputPort *& totals, OutputPort *& extremes, Processors & processors)
{
    if (!totals && !extremes)
        return;

    chassert(output);

    auto dropping = std::make_shared<DroppingTransform>(
        output->getSharedHeader(),
        /*num_streams_=*/1,
        totals ? totals->getSharedHeader() : nullptr,
        extremes ? extremes->getSharedHeader() : nullptr);

    auto * dropping_ptr = dropping.get();
    processors.emplace_back(std::move(dropping));

    connect(*output, dropping_ptr->getInputs().front());

    if (totals)
    {
        connect(*totals, *dropping_ptr->getTotalsPort());
        totals = nullptr;
    }

    if (extremes)
    {
        connect(*extremes, *dropping_ptr->getExtremesPort());
        extremes = nullptr;
    }

    output = &dropping_ptr->getOutputs().front();
}

QueryPipeline::QueryPipeline(std::shared_ptr<SinkToStorage> sink) : QueryPipeline(Chain(std::move(sink))) {}

void QueryPipeline::complete(std::shared_ptr<ISink> sink)
{
    if (!pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be pulling to be completed with sink");

    dropTotalsAndExtremesViaTransform(output, totals, extremes, *processors);

    auto * sink_ptr = sink.get();
    processors->emplace_back(std::move(sink));

    connect(*output, sink_ptr->getPort());
    output = nullptr;
}

void QueryPipeline::complete(Chain chain)
{
    if (!pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be pulling to be completed with chain");

    resources = chain.detachResources();

    dropTotalsAndExtremesViaTransform(output, totals, extremes, *processors);

    for (auto processor : chain.getProcessors())
        processors->emplace_back(std::move(processor));

    auto sink = std::make_shared<EmptySink>(chain.getOutputPort().getSharedHeader());
    auto * sink_ptr = sink.get();
    processors->emplace_back(std::move(sink));

    connect(*output, chain.getInputPort());
    connect(chain.getOutputPort(), sink_ptr->getPort());
    output = nullptr;
}

void QueryPipeline::complete(std::shared_ptr<SinkToStorage> sink)
{
    complete(Chain(std::move(sink)));
}

void QueryPipeline::complete(Pipe pipe)
{
    if (!pushing())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be pushing to be completed with pipe");

    pipe.resize(1);
    pipe.dropTotalsAndExtremes();
    auto * pipe_output = pipe.getOutputPort(0);

    auto pipe_processors = Pipe::detachProcessors(std::move(pipe));
    processors->insert(processors->end(), pipe_processors.begin(), pipe_processors.end());

    connect(*pipe_output, *input);
    input = nullptr;
}

static void addMaterializing(OutputPort *& output, Processors & processors, bool remove_special_column_representations)
{
    if (!output)
        return;

    auto materializing = std::make_shared<MaterializingTransform>(output->getSharedHeader(), remove_special_column_representations);
    auto * materializing_ptr = materializing.get();
    processors.emplace_back(std::move(materializing));

    connect(*output, materializing_ptr->getInputPort());
    output = &materializing_ptr->getOutputPort();
}

/// The streams of a pulling pipeline end in a resize to its single output: convert in the transform ending each of them, where they run in parallel.
static void removeSpecialRepresentationsBeforeResize(OutputPort & output)
{
    IProcessor * processor = &output.getProcessor();
    while (typeid_cast<LimitsCheckingTransform *>(processor))
    {
        auto & input = processor->getInputs().front();
        if (!input.isConnected())
            return;
        processor = &input.getOutputPort().getProcessor();
    }

    if (!typeid_cast<ResizeProcessor *>(processor) || processor->getInputs().size() < 2 || processor->getOutputs().size() != 1)
        return;

    for (auto & input : processor->getInputs())
    {
        if (!input.isConnected())
            continue;

        if (auto * transform = dynamic_cast<ISimpleTransform *>(&input.getOutputPort().getProcessor()))
            transform->setRemoveSpecialRepresentations();
    }
}

void QueryPipeline::complete(std::shared_ptr<IOutputFormat> format)
{
    if (!pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be pulling to be completed with output format");

    if (format->expectMaterializedColumns())
    {
        bool remove_special_column_representations = !format->supportsSpecialSerializationKinds();
        if (remove_special_column_representations)
            removeSpecialRepresentationsBeforeResize(*output);
        addMaterializing(output, *processors, remove_special_column_representations);
        addMaterializing(totals, *processors, remove_special_column_representations);
        addMaterializing(extremes, *processors, remove_special_column_representations);
    }

    auto & format_main = format->getPort(IOutputFormat::PortKind::Main);
    auto & format_totals = format->getPort(IOutputFormat::PortKind::Totals);
    auto & format_extremes = format->getPort(IOutputFormat::PortKind::Extremes);

    if (!totals)
    {
        auto source = std::make_shared<NullSource>(format_totals.getSharedHeader());
        auto * source_ptr = source.get();
        processors->emplace_back(std::move(source));
        totals = &source_ptr->getPort();
    }

    if (!extremes)
    {
        auto source = std::make_shared<NullSource>(format_extremes.getSharedHeader());
        auto * source_ptr = source.get();
        processors->emplace_back(std::move(source));
        extremes = &source_ptr->getPort();
    }

    auto * format_ptr = format.get();
    processors->emplace_back(std::move(format));

    connect(*output, format_main);
    connect(*totals, format_totals);
    connect(*extremes, format_extremes);

    output = nullptr;
    totals = nullptr;
    extremes = nullptr;

    initRowsBeforeLimit(*processors, format_ptr);
    for (const auto & context : resources.interpreter_context)
    {
        if (context->getSettingsRef()[Setting::rows_before_aggregation])
        {
            initRowsBeforeAggregation(processors, format_ptr);
            break;
        }
    }
    output_format = format_ptr;

    activateQueryResultPreviews();
}

/// Preview emitters (see `QueryResultPreview.h`) are constructed dormant. A preview-emitting stage
/// (all participants sharing one `QueryResultPreviewsControl`) is activated only for pipelines
/// completed with an output format that can deliver previews to the client, and only when:
/// - every processor between its participants and the format supports preview chunks (fail-close:
///   any unknown stateful processor on the way keeps the stage dormant, so preview chunks can never
///   be mixed into an accumulated state or a result);
/// - every input of every processor on the way is fed by the same stage. A preview is a snapshot of
///   the whole stage, so it fully replaces the previous one only if nothing else flows into the
///   result: for example, two independent aggregations joined by `UNION ALL` would otherwise
///   overwrite each other's previews, and a branch without previews would be missing from them.
void QueryPipeline::activateQueryResultPreviews()
{
    if (!output_format || !output_format->canWriteQueryResultPreviews())
        return;

    MapWithMemoryTracking<QueryResultPreviewsControl *, VectorWithMemoryTracking<const IProcessor *>> stages;
    for (const auto & processor : *processors)
    {
        auto * emitter = dynamic_cast<IQueryResultPreviewEmitter *>(processor.get());
        if (!emitter)
            continue;

        if (auto * control = emitter->getQueryResultPreviewsControl())
            stages[control].push_back(processor.get());
    }

    for (auto & [control, participants] : stages)
    {
        /// All processors downstream of the participants (inclusive), except the format.
        UnorderedSetWithMemoryTracking<const IProcessor *> reachable(participants.begin(), participants.end());
        VectorWithMemoryTracking<const IProcessor *> to_visit = participants;
        bool downstream_path_is_safe = true;

        while (downstream_path_is_safe && !to_visit.empty())
        {
            const auto * current = to_visit.back();
            to_visit.pop_back();

            for (const auto & port : current->getOutputs())
            {
                if (!port.isConnected())
                {
                    downstream_path_is_safe = false;
                    break;
                }

                const auto * next = &port.getInputPort().getProcessor();

                /// The format is the endpoint: its base class treats preview chunks out-of-band.
                if (dynamic_cast<const IOutputFormat *>(next))
                    continue;

                if (!next->supportsQueryResultPreviews())
                {
                    downstream_path_is_safe = false;
                    break;
                }

                if (reachable.insert(next).second)
                    to_visit.push_back(next);
            }
        }

        if (!downstream_path_is_safe)
            continue;

        /// Every input of a processor on the way must come from the same stage.
        for (const auto * current : reachable)
        {
            if (std::find(participants.begin(), participants.end(), current) != participants.end())
                continue;

            for (const auto & port : current->getInputs())
            {
                if (!port.isConnected() || !reachable.contains(&port.getOutputPort().getProcessor()))
                {
                    downstream_path_is_safe = false;
                    break;
                }
            }

            if (!downstream_path_is_safe)
                break;
        }

        if (downstream_path_is_safe)
            control->activate();
    }
}

Block QueryPipeline::getHeader() const
{
    if (input)
        return input->getHeader();
    if (output)
        return output->getHeader();
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Header is available only for pushing or pulling QueryPipeline");
}

SharedHeader QueryPipeline::getSharedHeader() const
{
    if (input)
        return input->getSharedHeader();
    if (output)
        return output->getSharedHeader();
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Header is available only for pushing or pulling QueryPipeline");
}

void QueryPipeline::setProgressCallback(const ProgressCallback & callback)
{
    progress_callback = callback;
}

void QueryPipeline::setStepProfiler(StepProfilerPtr step_profiler_)
{
    step_profiler = std::move(step_profiler_);
}

void QueryPipeline::setProcessListElement(QueryStatusPtr elem)
{
    process_list_element = elem;

    if (pushing())
    {
        if (auto * counting = dynamic_cast<CountingTransform *>(&input->getProcessor()))
        {
            counting->setProcessListElement(elem);
        }
    }
}

void QueryPipeline::setQuota(std::shared_ptr<const EnabledQuota> quota_)
{
    quota = std::move(quota_);
}

void QueryPipeline::setLimitsAndQuota(const StreamLocalLimits & limits, std::shared_ptr<const EnabledQuota> quota_)
{
    if (!pulling())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "It is possible to set limits and quota only to pulling QueryPipeline");

    auto transform = std::make_shared<LimitsCheckingTransform>(output->getSharedHeader(), limits);
    transform->setQuota(quota_);
    transform->setNormalizedQueryHash(normalized_query_hash);

    auto * transform_ptr = transform.get();
    processors->emplace_back(std::move(transform));

    connect(*output, transform_ptr->getInputPort());
    output = &transform_ptr->getOutputPort();
}

bool QueryPipeline::tryGetResultRowsAndBytes(UInt64 & result_rows, UInt64 & result_bytes) const
{
    if (!output_format)
        return false;

    result_rows = output_format->getResultRows();
    result_bytes = output_format->getResultBytes();
    return true;
}

std::optional<UInt64> QueryPipeline::tryGetRowsBeforeLimitAtLeast() const
{
    if (!output_format)
        return {};

    return output_format->getRowsBeforeLimitAtLeast();
}

void QueryPipeline::writeResultIntoQueryResultCache(std::shared_ptr<QueryResultCacheWriter> query_result_cache_writer)
{
    chassert(pulling());

    /// Attach a special transform to all output ports (result + possibly totals/extremes). The only purpose of the transform is to write
    /// each chunk into the query result cache. All transforms hold a refcounted reference to the same query result cache writer object.
    /// This ensures that all transforms write to the single same cache entry. The writer object synchronizes internally, the expensive
    /// stuff like cloning chunks happens outside lock scopes).

    auto add_stream_in_query_result_cache_transform = [&](OutputPort *& out_port, QueryResultCacheWriter::ChunkType chunk_type)
    {
        if (!out_port)
            return;

        auto transform = std::make_shared<StreamInQueryResultCacheTransform>(out_port->getHeader(), query_result_cache_writer, chunk_type);
        auto * transform_ptr = transform.get();
        processors->emplace_back(std::move(transform));

        connect(*out_port, transform_ptr->getInputPort());
        out_port = &transform_ptr->getOutputPort();
    };

    using enum QueryResultCacheWriter::ChunkType;

    add_stream_in_query_result_cache_transform(output, Result);
    add_stream_in_query_result_cache_transform(totals, Totals);
    add_stream_in_query_result_cache_transform(extremes, Extremes);
}

void QueryPipeline::finalizeWriteInQueryResultCache()
{
    /// QueryPipeline can contain multiple StreamInQueryResultCacheTransforms,
    /// and all StreamInQueryResultCacheTransforms can point to different QueryResultCacheWriter objects if subqueries are cached.
    /// We should call finalize() on all of them.
    for (auto & processor : *processors)
        if (auto * stream_processor = dynamic_cast<StreamInQueryResultCacheTransform *>(&*processor); stream_processor)
            stream_processor->finalizeWriteInQueryResultCache();
}

void QueryPipeline::readFromQueryResultCache(
        std::unique_ptr<SourceFromChunks> source,
        std::unique_ptr<SourceFromChunks> source_totals,
        std::unique_ptr<SourceFromChunks> source_extremes)
{
    /// Construct the pipeline from the input source processors. The processors are provided by the query result cache to produce chunks of
    /// a previous query result.

    auto add_stream_from_query_result_cache_source = [&](OutputPort *& out_port, std::unique_ptr<SourceFromChunks> source_)
    {
        if (!source_)
            return;
        auto * source_ptr = source_.get();
        processors->emplace_back(std::shared_ptr<SourceFromChunks>(std::move(source_)));
        out_port = &source_ptr->getPort();
    };

    add_stream_from_query_result_cache_source(output, std::move(source));
    add_stream_from_query_result_cache_source(totals, std::move(source_totals));
    add_stream_from_query_result_cache_source(extremes, std::move(source_extremes));
}

void QueryPipeline::addStorageHolder(StoragePtr storage)
{
    resources.storage_holders.emplace_back(std::move(storage));
}

Pipe QueryPipeline::toPipeWithOutputProcessor(QueryPipeline pipeline, ProcessorPtr output_processor, QueryPlanResourceHolder & resources_)
{
    if (!pipeline.completed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be completed to be converted to a pipe with an output processor");

    resources_ = std::move(pipeline.resources);
    auto processors = std::move(pipeline.processors);
    processors->emplace_back(std::move(output_processor));
    return Pipe(std::move(processors));
}

void QueryPipeline::addCompletedPipeline(QueryPipeline && other)
{
    if (!other.completed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add not completed pipeline");

    resources.append(other.resources);
    processors->insert(processors->end(), std::make_move_iterator(other.processors->begin()), std::make_move_iterator(other.processors->end()));
}

void QueryPipeline::addCompletedPipeline(const QueryPipeline & other)
{
    if (!other.completed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add not completed pipeline");

    resources.append(other.resources);
    processors->insert(processors->end(), other.processors->begin(), other.processors->end());
}

void QueryPipeline::reset()
{
    QueryPipeline to_remove = std::move(*this);
    *this = QueryPipeline();
}

void QueryPipeline::cancel() noexcept
{
    if (processors)
    {
        for (auto & processor : *processors)
            processor->cancel();
    }
}


static void addExpression(OutputPort *& port, ExpressionActionsPtr actions, Processors & processors)
{
    if (port)
    {
        auto transform = std::make_shared<ExpressionTransform>(port->getSharedHeader(), actions);
        auto * transform_ptr = transform.get();
        processors.emplace_back(std::move(transform));

        connect(*port, transform_ptr->getInputPort());
        port = &transform_ptr->getOutputPort();
    }
}

void QueryPipeline::convertStructureTo(const ColumnsWithTypeAndName & columns, const ContextPtr & context)
{
    if (!pulling())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pipeline must be pulling to convert header");

    const auto & source_header = output->getHeader();

    /// Prefer matching the source columns to the target structure by name, not by position.
    /// This is used to read external dictionaries from a local ClickHouse source: the dictionary expects its
    /// columns in keys-first order, but the source query may return them in a different order. Matching by name
    /// reorders the columns correctly and keeps the local source consistent with the remote one, which already
    /// matches by name (see `adaptBlockStructure` in `RemoteQueryExecutor`).
    ///
    /// Matching by name is only possible when every target column is present in the source by name. When the
    /// source query does not name its columns to match the target (e.g. `SELECT 1, 1`), keep the historical
    /// positional matching of a local dictionary source, so that such dictionaries continue to load.
    auto match_columns_mode = ActionsDAG::MatchColumnsMode::Name;
    for (const auto & column : columns)
    {
        if (!source_header.has(column.name))
        {
            match_columns_mode = ActionsDAG::MatchColumnsMode::Position;
            break;
        }
    }

    auto converting = ActionsDAG::makeConvertingActions(
        source_header.getColumnsWithTypeAndName(),
        columns,
        match_columns_mode,
        context);

    auto actions = std::make_shared<ExpressionActions>(std::move(converting));
    addExpression(output, actions, *processors);
    addExpression(totals, actions, *processors);
    addExpression(extremes, actions, *processors);
}

std::unique_ptr<ReadProgressCallback> QueryPipeline::getReadProgressCallback() const
{
    if (!report_read_progress)
        return nullptr;

    auto callback = std::make_unique<ReadProgressCallback>();

    callback->setProgressCallback(progress_callback);
    callback->setQuota(quota);
    callback->setNormalizedQueryHash(normalized_query_hash);
    callback->setProcessListElement(process_list_element);

    if (!update_profile_events)
        callback->disableProfileEventUpdate();

    return callback;
}

}
