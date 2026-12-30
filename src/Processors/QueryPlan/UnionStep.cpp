#include <Columns/IColumn.h>
#include <Formats/FormatSettings.h>
#include <Columns/getLeastSuperColumn.h>
#include <Common/NaNUtils.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Core/Block.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/PrefetchingConcatProcessor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <base/defines.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int PARAMETER_OUT_OF_BOUND;
    extern const int INCORRECT_DATA;
}

static SharedHeader checkHeaders(const SharedHeaders & input_headers, int error_code)
{
    if (input_headers.empty())
        throw Exception(error_code, "Cannot unite an empty set of query plan steps");

    /// Branches are optimized independently, so filter push-down may constant-fold a
    /// column in one branch but not its sibling. Tolerate exactly that: compare with the
    /// top-level Const stripped, which keeps the check otherwise strict (different types
    /// and divergent Sparse/Replicated wrappers are still rejected). The strip is guarded
    /// by isColumnConst because convertToFullColumnIfConst is broader for some columns
    /// (e.g. ColumnArray materializes const nested data too), and the conversion path at
    /// execution time only reconciles a top-level Const. Header columns may legitimately
    /// have a null column pointer (e.g. __grouping_set from WithMergeableState); leave
    /// those untouched, names and types are still validated below.
    auto without_top_level_const = [](const Block & header)
    {
        ColumnsWithTypeAndName columns = header.getColumnsWithTypeAndName();
        for (auto & column : columns)
            if (column.column && isColumnConst(*column.column))
                column.column = column.column->convertToFullColumnIfConst();
        return Block(std::move(columns));
    };

    Block reference = without_top_level_const(*input_headers.front());
    for (const auto & header : input_headers)
        assertBlocksHaveEqualStructure(without_top_level_const(*header), reference, "UnionStep", error_code);

    /// Build the common header following the same rule as getLeastSuperColumn. The columns were
    /// just asserted to match one by one, so branches are looked up by position.
    bool materialized = false;
    ColumnsWithTypeAndName common = reconcileConstness(
        input_headers.front()->getColumnsWithTypeAndName(),
        input_headers.size(),
        [&](size_t branch, size_t position, const String &) { return &input_headers[branch]->getByPosition(position); },
        &materialized);

    if (!materialized)
        return input_headers.front();
    return std::make_shared<const Block>(std::move(common));
}

UnionStep::UnionStep(SharedHeaders input_headers_, size_t max_threads_, bool allow_narrowing_)
    : max_threads(max_threads_)
    , allow_narrowing(allow_narrowing_)
{
    updateInputHeaders(std::move(input_headers_));
}

void UnionStep::updateOutputHeader()
{
    output_header = checkHeaders(input_headers, ErrorCodes::LOGICAL_ERROR);
}

QueryPipelineBuilderPtr UnionStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings)
{
    auto pipeline = std::make_unique<QueryPipelineBuilder>();

    if (pipelines.empty())
    {
        QueryPipelineProcessorsCollector collector(*pipeline, this);
        pipeline->init(Pipe(std::make_shared<NullSource>(output_header)));
        processors = collector.detachProcessors();
        return pipeline;
    }

    size_t new_max_threads = max_threads ? max_threads : settings.max_threads;

    for (size_t input = 0; input < pipelines.size(); ++input)
    {
        auto & cur_pipeline = pipelines[input];

        /// Headers for union must be equal.
        /// But, just in case, convert it to the same header if not.
        /// This can happen when PREWHERE optimization adds extra pass-through columns
        /// to ReadFromMergeTree output that are not consumed by the expression DAG above,
        /// causing plan headers and pipeline headers to diverge.
        if (!blocksHaveEqualStructure(cur_pipeline->getHeader(), *getOutputHeader()))
        {
            QueryPipelineProcessorsCollector collector(*cur_pipeline, this);
            auto converting_dag = ActionsDAG::makeConvertingActions(
                cur_pipeline->getHeader().getColumnsWithTypeAndName(),
                getOutputHeader()->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                nullptr);

            auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
            cur_pipeline->addSimpleTransform([&](const SharedHeader & cur_header)
            {
                return std::make_shared<ExpressionTransform>(cur_header, converting_actions);
            });

            auto added_processors = collector.detachProcessors();
            processors.insert(processors.end(), added_processors.begin(), added_processors.end());
        }

#if defined(DEBUG_OR_SANITIZER_BUILD)
        assertCompatibleHeader(cur_pipeline->getHeader(), *getOutputHeader(), "UnionStep");
#endif

        const size_t num_streams = cur_pipeline->getNumStreams();
        if (input < inputs_to_concat.size() && inputs_to_concat[input] && num_streams > 1)
        {
            /// The merge above lets every stream buffer `concat_max_bytes_per_stream`. A smaller shared budget would read ahead less.
            const size_t max_buffered_bytes = std::max(concat_max_bytes_to_prefetch, num_streams * concat_max_bytes_per_stream);

            QueryPipelineProcessorsCollector collector(*cur_pipeline, this);
            cur_pipeline->addTransform(
                std::make_shared<PrefetchingConcatProcessor>(cur_pipeline->getSharedHeader(), num_streams, max_buffered_bytes));
            auto added_processors = collector.detachProcessors();
            processors.insert(processors.end(), added_processors.begin(), added_processors.end());
        }
    }

    *pipeline = QueryPipelineBuilder::unitePipelines(std::move(pipelines), new_max_threads, &processors);
    if (read_stream_count_was_reduced)
        pipeline->setReadStreamCountWasReduced(true);

    /// A resize, unlike the narrowing below, does not tie an input stream to an output stream,
    /// so the streams of a branch that finishes early do not leave an output stream idle.
    if (output_streams_limit && pipeline->getNumStreams() > output_streams_limit)
    {
        QueryPipelineProcessorsCollector collector(*pipeline, this);
        pipeline->resize(output_streams_limit);
        auto added_processors = collector.detachProcessors();
        processors.insert(processors.end(), added_processors.begin(), added_processors.end());
    }

    /// The `max_streams_for_union_step*` cap only applies to steps built for SQL
    /// `UNION ALL` / `UNION DISTINCT`, and only while no downstream step relies on
    /// per-stream sortedness of the union output. For all other cases the narrowing
    /// must be skipped: shuffling streams through `ConcatProcessor` would break the
    /// ordering invariants of `GroupingAggregatedTransform` (memory-efficient
    /// distributed aggregation), `MergingSortedTransform`, and similar order-sensitive
    /// consumers. We still validate the ratio so misconfiguration is reported on every
    /// query rather than only when a narrowable `UNION` happens to be present.
    const double max_streams_ratio = settings.max_streams_for_union_step_to_max_threads_ratio;
    if (!isFinite(max_streams_ratio) || max_streams_ratio < 0)
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
            "Invalid value for `max_streams_for_union_step_to_max_threads_ratio`: {}. Must be a finite non-negative number.",
            max_streams_ratio);

    if (!allow_narrowing)
        return pipeline;

    size_t effective_max_streams = settings.max_streams_for_union_step;
    if (max_streams_ratio > 0 && new_max_threads > 0)
    {
        double streams_with_ratio = static_cast<double>(new_max_threads) * max_streams_ratio;
        if (!canConvertTo<size_t>(streams_with_ratio))
            throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                "`max_streams_for_union_step_to_max_threads_ratio` produces an out-of-range stream limit "
                "(max_threads={}, ratio={}, product={}). Make sure the product fits in size_t.",
                new_max_threads, max_streams_ratio, streams_with_ratio);
        size_t max_streams_from_ratio = static_cast<size_t>(streams_with_ratio);
        if (max_streams_from_ratio == 0)
            max_streams_from_ratio = 1;
        if (effective_max_streams)
            effective_max_streams = std::min(effective_max_streams, max_streams_from_ratio);
        else
            effective_max_streams = max_streams_from_ratio;
    }

    if (effective_max_streams && pipeline->getNumStreams() > effective_max_streams)
    {
        QueryPipelineProcessorsCollector collector(*pipeline, this);
        pipeline->narrow(effective_max_streams);
        auto added_processors = collector.detachProcessors();
        processors.insert(processors.end(), added_processors.begin(), added_processors.end());
    }

    return pipeline;
}

void UnionStep::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

void UnionStep::serialize(Serialization & ctx) const
{
    /// Only the planner knows whether this union may be narrowed (SQL UNION) or feeds an
    /// order-sensitive consumer that forbids it, so the flag must survive the round trip.
    /// `max_threads` is intentionally not serialized: zero makes `updatePipeline` derive it from the
    /// executing server's own settings, which is the right source for a per-machine thread cap.
    UInt8 flags = 0;
    if (allow_narrowing)
        flags |= 1;
    if (read_stream_count_was_reduced)
        flags |= 2;
    if (output_streams_limit)
        flags |= 4;
    writeIntBinary(flags, ctx.out);
    if (output_streams_limit)
        writeVarUInt(output_streams_limit, ctx.out);
}

QueryPlanStepPtr UnionStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "UnionStep must have at least one input");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    /// The constructor checks the same, but with `LOGICAL_ERROR`.
    checkHeaders(ctx.input_headers, ctx.header_mismatch_error_code);

    auto step = std::make_unique<UnionStep>(ctx.input_headers, /*max_threads_=*/0, /*allow_narrowing_=*/flags & 1);
    if (flags & 2)
        step->markReadStreamCountReduced();
    if (flags & 4)
    {
        size_t output_streams_limit = 0;
        readVarUInt(output_streams_limit, ctx.in);
        step->limitNumOutputStreams(output_streams_limit);
    }
    return step;
}

QueryPlanStepPtr UnionStep::clone() const
{
    auto step = std::make_unique<UnionStep>(input_headers, max_threads, allow_narrowing);
    step->read_stream_count_was_reduced = read_stream_count_was_reduced;
    step->output_streams_limit = output_streams_limit;
    return step;
}

void registerUnionStep(QueryPlanStepRegistry & registry);
void registerUnionStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("Union", &UnionStep::deserialize);
}

}
