#include <Columns/ColumnSparse.h>
#include <Core/Block.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <IO/Operators.h>
#include <Processors/DelayedPortsProcessor.h>
#include <Processors/IInflatingTransform.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Profiling/Analysis/JoinStatsAnalyzer.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Transforms/BlockNestedLoopJoinData.h>
#include <Processors/Transforms/BlockNestedLoopJoinTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Cuts large chunks of the probe side, so that the streams share the work on them. The work on a probe row with a spatial
/// index depends on the size of its geometry, and few chunks can hold all large geometries of the input. Small rows stay in
/// large chunks, which make larger groups of pairs with the same build row.
/// The pieces share the columns, because usually few of the rows have a match, and copying the others would take longer than
/// the search.
class SplitLargeProbeChunksTransform final : public IInflatingTransform
{
public:
    explicit SplitLargeProbeChunksTransform(const SharedHeader & header) : IInflatingTransform(header, header) {}

    String getName() const override { return "SplitLargeProbeChunks"; }

private:
    static constexpr size_t MAX_CHUNK_BYTES = 4 * 1024 * 1024;

    void consume(Chunk chunk) override
    {
        /// Once here instead of in every piece.
        const size_t num_source_rows = chunk.getNumRows();
        auto columns = chunk.detachColumns();
        for (auto & column : columns)
            column = recursiveRemoveSparse(column->convertToFullColumnIfConst());
        source.setColumns(std::move(columns), num_source_rows);
        offset = 0;
        rows_per_chunk = std::max<size_t>(1, source.getNumRows() * MAX_CHUNK_BYTES / std::max<size_t>(source.bytes(), MAX_CHUNK_BYTES));
    }

    bool canGenerate() override { return offset < source.getNumRows(); }

    Chunk generate() override
    {
        const size_t num_rows = std::min(rows_per_chunk, source.getNumRows() - offset);
        if (num_rows == source.getNumRows())
        {
            offset = 0;
            return std::exchange(source, {});
        }

        Chunk piece(source.getColumns(), source.getNumRows());
        piece.getChunkInfos().add(std::make_shared<ProbeRowsRange>(offset, num_rows));
        offset += num_rows;
        /// Do not hold the whole chunk until the next one arrives.
        if (offset == source.getNumRows())
            source.clear();
        return piece;
    }

    Chunk source;
    size_t offset = 0;
    size_t rows_per_chunk = 1;
};

}

bool BlockNestedLoopJoinStep::isSupportedJoinType(JoinKind kind, JoinStrictness strictness)
{
    return BlockNestedLoopJoinRules::forJoin(kind, strictness).has_value();
}

/// Where every required column of the condition comes from, by name: the side and its position in
/// that side's header. Resolved against the headers the columns are actually read from rather than
/// once and for all, because a position taken from the plan's header says nothing about the header
/// the pipeline is eventually built on.
static VectorWithMemoryTracking<BlockNestedLoopPredicate::Source> resolvePredicateInputs(
    const ExpressionActions & actions, const Block & left_header, const Block & right_header)
{
    VectorWithMemoryTracking<BlockNestedLoopPredicate::Source> inputs;
    for (const auto & required_column : actions.getRequiredColumnsWithTypes())
    {
        const bool in_left = left_header.has(required_column.name);
        const bool in_right = right_header.has(required_column.name);
        if (in_left == in_right)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join condition input {} must come from exactly one input, found in {}",
                required_column.name, in_left ? "both" : "neither");

        const Block & header = in_left ? left_header : right_header;
        /// A header may carry several columns of the same name, e.g. the right side of
        /// `JOIN (SELECT 1 AS c, number AS b, c ...)`. The name binds to the first of them, as an
        /// `ExpressionActions` input and the hash join's condition do.
        const size_t position = header.getPositionByName(required_column.name);
        /// The column is handed to the condition under the type the condition declares for it, so a
        /// column of another type would be read as one it is not.
        const auto & input_type = header.getByPosition(position).type;
        if (!input_type->equals(*required_column.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join condition input {} has type {}, expected {}",
                required_column.name, input_type->getName(), required_column.type->getName());

        inputs.push_back({.side = in_left ? 0UL : 1UL, .position = position});
    }
    return inputs;
}

/// The positions of the columns to output. At least one, because an empty block has no place for the number of rows.
static BlockNestedLoopOutputColumns resolveOutputColumns(const NameSet & names, const Block & left_header, const Block & right_header)
{
    auto resolve = [](const Block & header, auto && is_output)
    {
        VectorWithMemoryTracking<size_t> positions;
        for (size_t i = 0; i < header.columns(); ++i)
            if (is_output(header.getByPosition(i)))
                positions.push_back(i);
        return positions;
    };

    auto is_required = [&](const ColumnWithTypeAndName & column) { return names.contains(column.name); };
    BlockNestedLoopOutputColumns result{resolve(left_header, is_required), resolve(right_header, is_required)};
    if (!result.probe.empty() || !result.build.empty())
        return result;

    /// Nothing is required, as in `SELECT count()`. Any column will do, so take one that is cheap to copy if there is one.
    for (const bool only_fixed_size : {true, false})
    {
        auto is_suitable = [&](const ColumnWithTypeAndName & column) { return !only_fixed_size || column.type->haveMaximumSizeOfValue(); };
        for (const bool from_left : {true, false})
        {
            auto positions = resolve(from_left ? left_header : right_header, is_suitable);
            if (positions.empty())
                continue;
            positions.resize(1);
            (from_left ? result.probe : result.build) = std::move(positions);
            return result;
        }
    }
    return result;
}

BlockNestedLoopJoinStep::BlockNestedLoopJoinStep(
    const SharedHeader & left_header_,
    const SharedHeader & right_header_,
    ExpressionActionsPtr predicate_,
    std::optional<BlockNestedLoopSpatialKeys> spatial_keys_,
    NameSet output_columns_,
    JoinKind kind_,
    JoinStrictness strictness_,
    const SizeLimits & size_limits_,
    BlockNestedLoopStoreSettings store_settings_,
    size_t max_block_size_,
    size_t max_block_bytes_,
    size_t min_input_block_size_,
    size_t min_input_block_bytes_,
    JoinAnalyzeMode analyze_mode_)
    : spatial_keys(std::move(spatial_keys_))
    , output_columns(std::move(output_columns_))
    , kind(kind_)
    , strictness(strictness_)
    , size_limits(size_limits_)
    , store_settings(std::move(store_settings_))
    , max_block_size(max_block_size_)
    , max_block_bytes(max_block_bytes_)
    , min_input_block_size(min_input_block_size_)
    , min_input_block_bytes(min_input_block_bytes_)
    , analyze_mode(analyze_mode_)
{
    if (!isSupportedJoinType(kind, strictness))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join does not support {} {} JOIN",
            toString(strictness), toString(kind));

    if (!predicate_)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join requires a join condition");

    const auto & sample = predicate_->getSampleBlock();
    if (sample.columns() != 1 || !sample.getByPosition(0).type->canBeUsedInBooleanContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block nested loop join condition must have a single boolean output, got {}",
            sample.dumpStructure());

    /// The condition is evaluated on a batch of candidate pairs and its result is used as a filter
    /// over that batch, so a condition that changes the row count says nothing about any pair.
    if (predicate_->hasArrayJoin())
        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "arrayJoin is not supported in a JOIN ON expression that determines no join key");

    predicate.actions = std::move(predicate_);
    /// Only to reject a condition the operator cannot evaluate while the plan is still being built;
    /// what the probe transform reads is resolved again in `updatePipeline`.
    predicate.inputs = resolvePredicateInputs(*predicate.actions, *left_header_, *right_header_);

    updateInputHeaders({left_header_, right_header_});
}

/// The output columns of the left input, then those of the right one.
static SharedHeader makeOutputHeader(const BlockNestedLoopOutputColumns & columns, const Block & left_header, const Block & right_header)
{
    Block result;
    auto add = [&](const Block & header, const VectorWithMemoryTracking<size_t> & positions)
    {
        for (const size_t position : positions)
        {
            const auto & column = header.getByPosition(position);
            result.insert(ColumnWithTypeAndName(column.type->createColumn(), column.type, column.name));
        }
    };
    add(left_header, columns.probe);
    add(right_header, columns.build);
    return std::make_shared<const Block>(std::move(result));
}

/// The build rows that matched nothing may be emitted only once every probe stream is done, which
/// is what `DelayedPorts` enforces here: the probe streams are its main ports and the scans over the
/// stored blocks its delayed ones.
void BlockNestedLoopJoinStep::addUnmatchedBuildRowsStage(
    QueryPipelineBuilder & pipeline,
    const BlockNestedLoopJoinDataPtr & data,
    const VectorWithMemoryTracking<size_t> & output_build_columns,
    size_t max_streams) const
{
    pipeline.transform([&](const OutputPortRawPtrs & probe_ports)
    {
        const size_t num_streams = probe_ports.size();

        VectorWithMemoryTracking<UInt64> delayed_ports;
        delayed_ports.reserve(num_streams);
        for (size_t i = 0; i < num_streams; ++i)
            delayed_ports.push_back(2 * i + 1);

        auto delayed = std::make_shared<DelayedPortsProcessor>(output_header, 2 * num_streams, delayed_ports);
        auto next_input = delayed->getInputs().begin();

        Processors new_processors;
        for (size_t i = 0; i < num_streams; ++i)
        {
            connect(*probe_ports[i], *next_input++);

            auto unmatched = std::make_shared<BlockNestedLoopUnmatchedBuildRowsTransform>(
                output_header, data, max_block_size, max_block_bytes, i, num_streams, output_build_columns);
            connect(unmatched->getPort(), *next_input++);
            new_processors.push_back(std::move(unmatched));
        }
        new_processors.push_back(std::move(delayed));
        return new_processors;
    });

    pipeline.resize(max_streams);
}

QueryPipelineBuilderPtr BlockNestedLoopJoinStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings)
{
    if (pipelines.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BlockNestedLoopJoinStep expects two input pipelines, got {}", pipelines.size());

    /// The step never swaps its inputs, so the kind it executes is the one it was built with.
    QueryExecutionCounters::addExecutedJoin(kind, strictness, "BLOCK_NESTED_LOOP");

    ///  (build) ┐                                     (probe) ─> Probe ────────╖
    ///          ╞> Resize ─> BlockNestedLoopBuild ─> Resize(1) ─╖   Unmatched ─╢
    ///  (build) ┘                                               ╠> Delayed     ╠> Delayed ─> (joined)
    ///                                                (probe) ──╢     ports    ║    ports
    ///                                               (totals) ──╜              ║
    ///                                                       ─> Probe ─────────╢
    ///                                                          Unmatched ─────╜
    ///                                                       ─> Totals ─────────> (totals)
    ///
    /// The `Unmatched` sources and the second `Delayed ports` exist only for the kinds that emit the
    /// build rows that matched nothing.

    auto probe_pipeline = std::move(pipelines[0]);
    auto build_pipeline = std::move(pipelines[1]);

    /// Extremes of an input say nothing about the join result; they are recomputed above the join.
    probe_pipeline->dropExtremes();
    build_pipeline->dropExtremes();

    /// The build side's totals row only lends its columns to the joined totals row, so the probe
    /// side needs a totals row to attach them to even when it has none of its own. The row is added
    /// under the probe collector below, so that the source that carries it belongs to this step.
    const bool build_has_totals = build_pipeline->hasTotals();
    const bool probe_totals_are_default = build_has_totals && !probe_pipeline->hasTotals();

    const size_t max_streams = std::max<size_t>(1, settings.max_threads);
    /// One store, one totals row: a single build stream owns the totals port.
    const size_t num_build_streams = build_has_totals ? 1 : max_streams;

    std::optional<SpatialKeyColumn> probe_spatial_key;
    std::optional<SpatialKeyColumn> build_spatial_key;
    if (spatial_keys)
    {
        probe_spatial_key.emplace(probe_pipeline->getHeader().getPositionByName(spatial_keys->left), spatial_keys->can_match_without_box);
        build_spatial_key.emplace(build_pipeline->getHeader().getPositionByName(spatial_keys->right), spatial_keys->can_match_without_box);
    }

    auto data = std::make_shared<BlockNestedLoopJoinData>(
        build_pipeline->getSharedHeader(), kind, strictness, size_limits, store_settings, num_build_streams, build_spatial_key);

    /// The condition is evaluated on the columns of these two headers, so this is what its input
    /// positions have to name - not the plan's input headers, which an equivalent header may have
    /// replaced since the step was constructed.
    BlockNestedLoopPredicate probe_predicate = predicate;
    probe_predicate.inputs = resolvePredicateInputs(
        *predicate.actions, *probe_pipeline->getSharedHeader(), *data->getHeader());
    const auto output_positions = resolveOutputColumns(output_columns, probe_pipeline->getHeader(), *data->getHeader());

    {
        QueryPipelineProcessorsCollector collector(*build_pipeline, this);

        build_pipeline->resize(num_build_streams);

        /// Without a spatial index, a tile of candidate pairs never spans two stored blocks, so a right input made of small
        /// blocks costs one evaluation of the condition per block per probe chunk, and a stage that
        /// walks the store emits one chunk per block. Squashing the build side makes both a matter
        /// of the settings rather than of how the right input happened to be written.
        if (min_input_block_size > 0 || min_input_block_bytes > 0)
        {
            build_pipeline->addSimpleTransform(
                [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
                {
                    if (stream_type != QueryPipelineBuilder::StreamType::Main)
                        return nullptr;
                    return std::make_shared<SimpleSquashingChunksTransform>(header, min_input_block_size, min_input_block_bytes);
                });
        }

        if (build_has_totals)
        {
            auto build_transform = std::make_shared<BlockNestedLoopBuildTransform>(
                build_pipeline->getSharedHeader(), data, std::make_shared<FinishCounter>(1), /*stream_index=*/ 0);
            auto * totals_port = build_transform->addTotalsPort();
            build_pipeline->addTransform(std::move(build_transform), totals_port, nullptr);
        }
        else
        {
            auto finish_counter = std::make_shared<FinishCounter>(build_pipeline->getNumStreams());
            /// The streams are handed out in order, and each spills to a temporary file of its own, so
            /// the index a stream is given here is what keeps two of them off one file.
            size_t stream_index = 0;
            build_pipeline->addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<BlockNestedLoopBuildTransform>(header, data, finish_counter, stream_index++);
            });
        }

        /// The build transforms carry no data downstream, only the signal that the store is closed.
        build_pipeline->resize(1);

        auto build_processors = collector.detachProcessors(static_cast<size_t>(Stage::Build));
        processors.insert(processors.end(), build_processors.begin(), build_processors.end());
    }

    {
        QueryPipelineProcessorsCollector collector(*probe_pipeline, this);

        if (probe_totals_are_default)
            probe_pipeline->addDefaultTotals();

        probe_pipeline->resize(max_streams);
        /// No probe stream, the totals stream included, may pull a row before the store is closed.
        probe_pipeline->addPipelineBefore(std::move(*build_pipeline));

        if (min_input_block_size > 0 || min_input_block_bytes > 0)
        {
            probe_pipeline->addSimpleTransform(
                [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
                {
                    if (stream_type != QueryPipelineBuilder::StreamType::Main)
                        return nullptr;
                    return std::make_shared<SimpleSquashingChunksTransform>(header, min_input_block_size, min_input_block_bytes);
                });
        }

        if (spatial_keys && max_streams > 1)
        {
            probe_pipeline->addSimpleTransform(
                [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
                {
                    if (stream_type != QueryPipelineBuilder::StreamType::Main)
                        return nullptr;
                    return std::make_shared<SplitLargeProbeChunksTransform>(header);
                });
            probe_pipeline->resize(max_streams);
        }

        probe_pipeline->addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            if (stream_type == QueryPipelineBuilder::StreamType::Totals)
                return std::make_shared<BlockNestedLoopTotalsTransform>(header, output_header, data, probe_totals_are_default, output_positions);
            return std::make_shared<BlockNestedLoopProbeTransform>(
                header, output_header, data, probe_predicate, max_block_size, max_block_bytes, analyze_mode,
                max_streams, output_positions, probe_spatial_key);
        });

        if (data->getRules().keep_unmatched_build_rows)
            addUnmatchedBuildRowsStage(*probe_pipeline, data, output_positions.build, max_streams);

        auto probe_processors = collector.detachProcessors(static_cast<size_t>(Stage::Probe));
        processors.insert(processors.end(), probe_processors.begin(), probe_processors.end());
    }

    return probe_pipeline;
}

void BlockNestedLoopJoinStep::updateOutputHeader()
{
    const Block & left_header = *input_headers.at(0);
    const Block & right_header = *input_headers.at(1);
    output_header = makeOutputHeader(resolveOutputColumns(output_columns, left_header, right_header), left_header, right_header);
}

/// The name of the condition column, which for an analyzer plan is the expression that computes it
/// (`less(__table1.x, __table2.y)`).
const String & BlockNestedLoopJoinStep::getConditionName() const
{
    return predicate.actions->getSampleBlock().getByPosition(0).name;
}

void BlockNestedLoopJoinStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    settings.out << prefix << "Type: " << toString(kind) << '\n';
    settings.out << prefix << "Strictness: " << toString(strictness) << '\n';

    settings.out << prefix << "Condition: ";
    if (settings.pretty)
    {
        /// The condition is computed inside the operator, so its column name is not in the plan's
        /// pretty-name map; render the sub-DAG the way an `Expression` step's outputs are rendered.
        PrettySetNameMap subquery_set_names;
        PrettyNodeCache cache;
        auto check = makeCancellationCheck("EXPLAIN");
        CancellationBudget budget(check);
        settings.out << QueryPlanFormat::formatNodePretty(
            predicate.actions->getActionsDAG().getOutputs().front(),
            settings.pretty_names,
            settings.runtime_filter_names,
            subquery_set_names,
            cache,
            budget,
            QueryPlanFormat::MAX_PRETTY_EXPRESSION_LENGTH);
    }
    else
    {
        settings.out << getConditionName();
    }
    settings.out << '\n';

    if (spatial_keys)
    {
        auto format_name = [&](const String & name) { return settings.pretty ? QueryPlanFormat::trimColumnIdentifier(name) : name; };
        settings.out << prefix << "Spatial index: " << format_name(spatial_keys->right)
            << ", searched by: " << format_name(spatial_keys->left) << '\n';
    }

    if (!settings.pretty && !settings.compact)
        predicate.actions->describeActions(settings.out, prefix);
}

void BlockNestedLoopJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Type", toString(kind));
    map.add("Strictness", toString(strictness));
    map.add("Condition", getConditionName());
    if (spatial_keys)
    {
        map.add("Spatial Index", spatial_keys->right);
        map.add("Spatial Index Searched By", spatial_keys->left);
    }
    map.add("Expression", predicate.actions->toTree());
}

void BlockNestedLoopJoinStep::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

VectorWithMemoryTracking<size_t> BlockNestedLoopJoinStep::getStepGroups() const
{
    return {static_cast<size_t>(Stage::Build), static_cast<size_t>(Stage::Probe)};
}

String BlockNestedLoopJoinStep::getStepGroupName(size_t group) const
{
    switch (static_cast<Stage>(group))
    {
        case Stage::Build: return "build";
        case Stage::Probe: return "probe";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown block nested loop join stage {}", group);
}

StepAnalyzer BlockNestedLoopJoinStep::makeAnalyzer() const
{
    /// A plan is analysed only under `EXPLAIN ANALYZE` or `log_query_plans`, and both turn the
    /// analyze mode on for the whole query before the interpreter is built.
    chassert(analyze_mode != JoinAnalyzeMode::None, "BlockNestedLoopJoinStep analyzed without the analyze mode");

    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();

    JoinAnalysisInputs join_inputs;
    join_inputs.is_block_nested_loop = true;
    join_inputs.block_nested_loop_kind = getKind();
    join_inputs.block_nested_loop_strictness = getStrictness();

    analyzer.finish = [inputs = std::move(join_inputs)](const StepStatsContext & context, StepAnalysisReport report)
    {
        return analyzeJoinStep(context, std::move(report), inputs);
    };

    /// Everything the report needs comes from the probe transforms; nothing of the step is captured.
    analyzer.reporter = [](StepProcessors step_processors) -> StepAnalysisReport
    {
        const BlockNestedLoopJoinData * data = nullptr;
        UInt64 probe_rows = 0;
        MatchedRowsAccumulator matched_probe_rows;
        for (const auto * processor : step_processors)
        {
            const auto * probe = typeid_cast<const BlockNestedLoopProbeTransform *>(processor);
            if (!probe)
                continue;

            /// Every probe stream shares the one store, so any of them leads to the build side's numbers.
            data = &probe->getJoinData();
            probe_rows += probe->getProbeRows();
            matched_probe_rows.add(probe->getMatchedProbeRows());
        }

        /// A step whose pipeline was never built - a query answered without running the join - has
        /// nothing to report.
        if (!data)
            return {};

        StepAnalysisReport report = buildMatchedRowsReport({
            .left_rows = probe_rows,
            .matched_left = matched_probe_rows.get(),
            .right_rows = data->getTotalRows(),
            .matched_right = data->countMatchedBuildRows()});

        MetricList buffer_metrics;
        buffer_metrics.emplace_back(MetricKey::Memory, data->getPeakInMemoryBytes());
        buffer_metrics.emplace_back(MetricKey::Compressed, std::string(data->hasCompressedBlocks() ? "yes" : "no"));
        report.push_back({MetricGroupKey::Buffer, std::move(buffer_metrics)});

        MetricList spill_metrics;
        spill_metrics.emplace_back(MetricKey::RightSpilled, data->getSpilledCompressedBytes());
        report.push_back({MetricGroupKey::Spill, std::move(spill_metrics)});

        return report;
    };

    return analyzer;
}

}
