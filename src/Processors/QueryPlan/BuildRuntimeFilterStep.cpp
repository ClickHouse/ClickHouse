#include <string_view>
#include <Formats/FormatSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/BuildRuntimeFilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <mutex>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/ISink.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/MergeRuntimeFiltersStep.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/MergeRuntimeFiltersTransform.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_join_runtime_filters_index_analysis;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = true,
        }
    };
}

namespace
{

/// The partial filter shared by all streams of one task. It holds an `AdaptiveSetRuntimeFilter`, not a
/// `RuntimeFilter`: `streams_left` counts the streams still to merge in, and nothing evaluates the
/// partial before it is serialized. The last stream wraps it in a `RuntimeFilter` for the same-task lookup.
struct TaskPartialFilter
{
    std::mutex mutex;
    std::unique_ptr<AdaptiveSetRuntimeFilter> filter;
    size_t streams_left;

    explicit TaskPartialFilter(size_t num_streams)
        : streams_left(num_streams)
    {
    }
};

/// Passes the build-side stream through while collecting the filter column into its own partial
/// filter. At end of stream the partial is merged into the shared per-task one; the last stream
/// serializes the merged result and emits it as a single row on the second output.
class BuildRuntimeFilterPartialTransform final : public IProcessor
{
public:
    BuildRuntimeFilterPartialTransform(
        SharedHeader header,
        SharedHeader partials_header,
        std::shared_ptr<TaskPartialFilter> task_filter_,
        String filter_column_name_,
        const DataTypePtr & filter_column_type_,
        const RuntimeFilterGeometry & geometry_,
        String filter_key_,
        String filter_name_,
        ContextPtr query_context_)
        : IProcessor({header}, {header, std::move(partials_header)})
        , task_filter(std::move(task_filter_))
        , filter_column_position(header->getPositionByName(filter_column_name_))
        , filter_column_original_type(header->getByPosition(filter_column_position).type)
        , filter_column_target_type(filter_column_type_)
        , filter_key(std::move(filter_key_))
        , filter_name(std::move(filter_name_))
        , geometry(geometry_)
        , query_context(std::move(query_context_))
        , partial(
              std::make_unique<AdaptiveSetRuntimeFilter>(
                  filter_column_target_type,
                  geometry,
                  /// No stats-sized bloom growth for a transported partial: its serialized state must
                  /// match the plan's geometry on every receiving task.
                  /*distinct_keys_hint_=*/std::nullopt,
                  /*distinct_keys_hint_matches_filter_key_=*/false))
    {
        if (!filter_column_target_type->equals(*filter_column_original_type))
            cast_to_target_type = createInternalCast(
                header->getByPosition(filter_column_position), filter_column_target_type, CastType::nonAccurate, {}, nullptr);
        partial->boundExactSetByKeyBytes();
        /// Index analysis needs the key range, which a bloom filter cannot give back.
        if (query_context && query_context->getSettingsRef()[Setting::enable_join_runtime_filters_index_analysis])
            partial->enableKeyRangeTracking();
    }

    String getName() const override { return "BuildRuntimeFilterPartialTransform"; }

    Status prepare() override
    {
        auto & input = inputs.front();
        auto & data_output = outputs.front();
        auto & partial_output = outputs.back();

        if (data_output.isFinished())
        {
            input.close();
            partial_output.finish();
            return Status::Finished;
        }

        if (has_data_chunk)
        {
            if (!data_output.canPush())
                return Status::PortFull;
            data_output.push(std::move(data_chunk));
            has_data_chunk = false;
        }

        if (has_partial_chunk)
        {
            if (!partial_output.isFinished())
            {
                if (!partial_output.canPush())
                    return Status::PortFull;
                partial_output.push(std::move(partial_chunk));
            }
            has_partial_chunk = false;
            data_output.finish();
            partial_output.finish();
            return Status::Finished;
        }

        if (input.isFinished())
        {
            if (!finished_building)
                return Status::Ready;
            data_output.finish();
            partial_output.finish();
            return Status::Finished;
        }

        input.setNeeded();
        if (!input.hasData())
            return Status::NeedData;

        data_chunk = input.pull(/*set_not_needed=*/true);
        has_data_chunk = true;
        return Status::Ready;
    }

    void work() override
    {
        if (has_data_chunk)
        {
            ColumnPtr column = data_chunk.getColumns()[filter_column_position];
            if (cast_to_target_type)
                column = cast_to_target_type->execute(
                    {ColumnWithTypeAndName(column, filter_column_original_type, "")},
                    filter_column_target_type,
                    column->size(),
                    /*dry_run=*/false);
            partial->insert(column);
            return;
        }

        finished_building = true;

        std::lock_guard lock(task_filter->mutex);
        if (task_filter->filter)
        {
            task_filter->filter->mergeFrom(*partial);
            /// The processor lives until the task ends, so keep no copy of a merged state.
            partial.reset();
        }
        else
            task_filter->filter = std::move(partial);

        if (--task_filter->streams_left > 0)
            return;

        /// Serialize first: the filter is moved into the lookup below, where `add` calls `finishInsert`.
        WriteBufferFromOwnString out;
        task_filter->filter->serialize(out);
        /// Register the finished filter in this task's lookup for the `__applyFilter` sites of the
        /// same stage. All streams have merged in, so it expects no more merges.
        if (!query_context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Query context is not available for BuildRuntimeFilterPartialTransform");
        registerCompleteRuntimeFilter(
            *query_context->getRuntimeFilterLookup(),
            filter_key,
            filter_name,
            geometry,
            std::move(*task_filter->filter),
            query_context->getSettingsRef()[Setting::enable_join_runtime_filters_index_analysis]);
        task_filter->filter.reset();
        partial_chunk = makeRuntimeFilterPartialsChunk(out.str(), /*num_destinations=*/1);
        has_partial_chunk = true;
    }

private:
    std::shared_ptr<TaskPartialFilter> task_filter;
    const size_t filter_column_position;
    const DataTypePtr filter_column_original_type;
    const DataTypePtr filter_column_target_type;
    FunctionBasePtr cast_to_target_type;

    const String filter_key;
    const String filter_name;
    const RuntimeFilterGeometry geometry;
    ContextPtr query_context;
    std::unique_ptr<AdaptiveSetRuntimeFilter> partial;
    Chunk data_chunk;
    Chunk partial_chunk;
    bool has_data_chunk = false;
    bool has_partial_chunk = false;
    bool finished_building = false;
};

}

BuildRuntimeFilterStep::BuildRuntimeFilterStep(
    const SharedHeader & input_header_,
    String filter_column_name_,
    const DataTypePtr & filter_column_type_,
    String filter_name_,
    String filter_key_,
    RuntimeFilterBuildOptions build_options_)
    : ITransformingStep(input_header_, input_header_, getTraits())
    , filter_column_name(std::move(filter_column_name_))
    , filter_column_type(filter_column_type_)
    , filter_name(filter_name_)
    , filter_key(std::move(filter_key_))
    , build_options(std::move(build_options_))
{
    auto & geometry = build_options.geometry;
    const auto bloom_filter_parameters = resolveRuntimeBloomFilterDefaults(
        RuntimeBloomFilterParameters{geometry.bloom_filter_bytes, geometry.bloom_filter_hash_functions});
    geometry.bloom_filter_bytes = bloom_filter_parameters.bytes;
    geometry.bloom_filter_hash_functions = bloom_filter_parameters.hash_functions;
    validateRuntimeBloomFilterParameters(bloom_filter_parameters);

    /// The exact phase is byte-bounded by the bloom size unless the plan raised it explicitly
    /// (runtime-filter transport does, from build-side row estimates).
    if (!geometry.exact_bytes_limit)
        geometry.exact_bytes_limit = geometry.bloom_filter_bytes;
}

void BuildRuntimeFilterStep::setTreeExchange(String exchange_id_, Strings source_buckets_, size_t fan_in_)
{
    chassert(!tree_exchange);
    tree_exchange = TreeExchange{std::move(exchange_id_), std::move(source_buckets_), fan_in_};
}

void BuildRuntimeFilterStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    if (hasFilterExchanges())
    {
        transformPipelineForTransport(pipeline, settings);
        return;
    }

    /// Only a transported build serializes its key, so a deserialized local build has none. No lookup
    /// could find its filter. The join task derives its own local filter when it optimizes its fragment.
    if (filter_key.empty())
        return;

    auto streams = pipeline.getNumStreams();
    auto query_context = CurrentThread::get().tryGetQueryContext();
    pipeline.addSimpleTransform([&, query_context](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type)-> ProcessorPtr
    {
        /// Build the filter only from the main stream
        if (stream_type != QueryPipelineBuilder::StreamType::Main)
            return nullptr;

        return std::make_shared<BuildRuntimeFilterTransform>(
            header,
            filter_column_name,
            filter_column_type,
            filter_name,
            filter_key,
            /*filters_to_merge_=*/streams - 1,
            build_options,
            query_context);
    });
}

void BuildRuntimeFilterStep::transformPipelineForTransport(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    const String bucket_id = settings.parameter_lookup->getParameter("bucket_id").safeGet<String>();
    auto partials_header = runtimeFilterPartialsHeader();

    /// The task sends its partial once, to its parent merge task.
    const auto it = std::find(tree_exchange->source_buckets.begin(), tree_exchange->source_buckets.end(), bucket_id);
    if (it == tree_exchange->source_buckets.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BuildRuntimeFilterStep: bucket {} is not among the build stage buckets", bucket_id);
    const size_t bucket_index = it - tree_exchange->source_buckets.begin();
    const ExchangeStreamId destination_stream(
        tree_exchange->exchange_id, bucket_id, toString(MergeRuntimeFiltersStep::parentIndex(bucket_index, tree_exchange->fan_in)));

    pipeline.transform(
        [&](OutputPortRawPtrs ports)
        {
            Processors result;
            auto task_filter = std::make_shared<TaskPartialFilter>(ports.size());

            auto resize = std::make_shared<ResizeProcessor>(partials_header, ports.size(), 1);
            auto resize_input = resize->getInputs().begin();
            for (auto * port : ports)
            {
                auto builder = std::make_shared<BuildRuntimeFilterPartialTransform>(
                    port->getSharedHeader(),
                    partials_header,
                    task_filter,
                    filter_column_name,
                    filter_column_type,
                    build_options.geometry,
                    filter_key,
                    filter_name,
                    CurrentThread::get().tryGetQueryContext());
                connect(*port, builder->getInputs().front());
                connect(builder->getOutputs().back(), *resize_input++);
                result.emplace_back(std::move(builder));
            }

            OutputPort * partial_output = &resize->getOutputs().front();
            result.emplace_back(std::move(resize));

            /// A persisted exchange has no serializer.
            SharedHeader stream_header = partials_header;
            if (auto serializer = settings.exchange_lookup->createSerializer(partials_header, destination_stream.exchange_id))
            {
                connect(*partial_output, serializer->getInputs().front());
                partial_output = &serializer->getOutputs().front();
                stream_header = partial_output->getSharedHeader();
                result.emplace_back(std::move(serializer));
            }

            auto sink = settings.exchange_lookup->createSink(stream_header, destination_stream, /*advisory*/ true);
            connect(*partial_output, sink->getPort());
            result.emplace_back(std::move(sink));

            return result;
        },
        /*check_ports=*/false);
}

bool BuildRuntimeFilterStep::canSealPrunePrimaryKey() const
{
    /// A NOT-contains filter (ANTI join) can never be used as a positive predicate.
    if (build_options.polarity != RuntimeFilterPolarity::Contains)
        return false;

    /// For these key types the [min, max] envelope survives an exact-set overflow, so the
    /// completed filter always yields at least a range predicate. Other key types can prune
    /// only through the exact value set, which is lost when EITHER of its limits overflows
    /// (value count or byte size); a distinct-count statistics hint alone cannot promise the
    /// byte cap for wide keys such as String, so such filters stay ungated.
    return runtimeFilterKeySupportsMinMaxRange(filter_column_type);
}

void BuildRuntimeFilterStep::updateOutputHeader()
{
    output_header = input_headers.front();
}

bool BuildRuntimeFilterStep::canRemoveUnusedColumns() const
{
    const auto & header = *input_headers.front();
    return std::ranges::count_if(header, [&](const auto & column) { return column.name == filter_column_name; }) == 1;
}

IQueryPlanStep::UnneededInputPositions BuildRuntimeFilterStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    auto unneeded = unneeded_output_positions;
    std::erase(unneeded, input_headers.front()->getPositionByName(filter_column_name));
    return {std::move(unneeded)};
}

IQueryPlanStep::RemoveUnusedColumnsResult
BuildRuntimeFilterStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & /*unneeded_output_positions*/, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto & pruned = inputs.at(0);

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = pruned.dropped_positions;
    result.step_changed = !blocksHaveEqualStructure(*input_headers.front(), *pruned.header);

    if (result.step_changed)
        updateInputHeader(pruned.header, 0);

    return result;
}

void BuildRuntimeFilterStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    build_options.geometry.serializeSettings(settings, version);
}

void BuildRuntimeFilterStep::serialize(Serialization & ctx) const
{
    ctx.writeColumnName(filter_column_name);
    encodeDataType(filter_column_type, ctx.out);
    /// `filter_name` is `_runtime_filter_<fingerprint>` and `calculateJoinFingerprint` folds the join
    /// keys' composed names, so the id reads differently in the two plan builds exactly when the keys do
    /// (`__table1.k` here, `__table2.k` there). It is a per-build rendezvous id between the build and the
    /// probe side, not something comparable across builds, and the join it belongs to is already
    /// identified by the subtree around this step. The runtime-filter id carrier inside the probe's
    /// `ActionsDAG` is dropped for the same reason, see `ActionsDAG::Node::updateHash`.
    ///
    /// Today this cannot drift, because the step preserves both the rows and the header and so
    /// contributes nothing to a cache key at all (`calculateHashFromStep` returns 0 before reaching this
    /// serializer). The guard is here for the day that stops being true.
    writeStringBinary(ctx.for_cache_key ? String{} : filter_name, ctx.out);
    writeBinary(build_options.polarity == RuntimeFilterPolarity::Contains, ctx.out);

    /// Step version 1 carries the filter exchange topology and the key. The registry picks version 0
    /// for a peer whose release predates the transport. Such a peer would run the step as a local
    /// build, and the filter would silently never arrive. So the topology is refused, not dropped.
    if (ctx.step_version < 1)
    {
        if (hasFilterExchanges())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "make_distributed_plan: cannot serialize a BuildRuntimeFilterStep with filter exchanges "
                "at step version {}; all nodes must run the same version",
                ctx.step_version);
        return;
    }

    writeBinary(UInt8(tree_exchange ? 1 : 0), ctx.out);
    if (tree_exchange)
    {
        writeStringBinary(tree_exchange->exchange_id, ctx.out);
        writeVectorBinary(tree_exchange->source_buckets, ctx.out);
        writeVarUInt(tree_exchange->fan_in, ctx.out);
    }
    /// Step version 2 carries the key of a build made in every task of the join, and whether it tracks its key range. A
    /// peer before it gets no key: the build is inert there, which is correct, the filter just does not prune.
    const bool send_built_in_every_join_task = built_in_every_join_task && ctx.step_version >= 2;

    /// The rendezvous key is random per plan build, so a cache key must not contain it. Any other local build
    /// sends no key and stays inert on the worker. The worker plans its own local filters.
    const bool send_key = (hasFilterExchanges() || send_built_in_every_join_task) && !ctx.for_cache_key;
    writeStringBinary(send_key ? filter_key : String{}, ctx.out);

    if (ctx.step_version >= 2)
    {
        UInt8 flags = 0;
        if (send_built_in_every_join_task)
            flags |= 1;
        if (build_options.track_key_range)
            flags |= 2;
        writeBinary(flags, ctx.out);
    }
}

QueryPlanStepPtr BuildRuntimeFilterStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "BuildRuntimeFilterStep must have one input stream");

    String filter_column_name;
    readStringBinary(filter_column_name, ctx.in);

    DataTypePtr filter_column_type = decodeDataType(ctx.in, ctx.max_type_complexity);

    String filter_name;
    readStringBinary(filter_name, ctx.in);

    bool allow_to_use_not_exact_filter = false;
    readBinary(allow_to_use_not_exact_filter, ctx.in);

    UInt8 has_tree_exchange = 0;
    String tree_exchange_id;
    Strings tree_source_buckets;
    size_t tree_fan_in = 0;
    String filter_key;
    if (ctx.step_version >= 1)
    {
        readBinary(has_tree_exchange, ctx.in);
        if (has_tree_exchange > 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "BuildRuntimeFilterStep has a malformed tree exchange flag");
        if (has_tree_exchange)
        {
            readStringBinary(tree_exchange_id, ctx.in);
            readVectorBinary(tree_source_buckets, ctx.in);
            readVarUInt(tree_fan_in, ctx.in);
            if (tree_exchange_id.empty() || tree_source_buckets.empty() || tree_fan_in == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "BuildRuntimeFilterStep has a malformed tree exchange");
        }

        readStringBinary(filter_key, ctx.in);
    }

    bool built_in_every_join_task = false;
    bool track_key_range = false;
    if (ctx.step_version >= 2)
    {
        UInt8 flags = 0;
        readBinary(flags, ctx.in);
        if (flags > 3)
            throw Exception(ErrorCodes::INCORRECT_DATA, "BuildRuntimeFilterStep has malformed flags {}", static_cast<UInt32>(flags));
        built_in_every_join_task = flags & 1;
        track_key_range = flags & 2;
    }

    /// Only a build with filter exchanges or made in every task of the join carries its key. Any other local build must
    /// stay inert.
    /// A cache key carries no key at all.
    if (ctx.step_version >= 1 && !filter_key.empty() != (has_tree_exchange || built_in_every_join_task))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "BuildRuntimeFilterStep must carry a rendezvous key exactly when it has filter exchanges or is built in every join task");

    auto geometry = RuntimeFilterGeometry::fromSettings(ctx.settings);
    if (has_tree_exchange)
        geometry.validateTransported();

    auto step = std::make_unique<BuildRuntimeFilterStep>(
        ctx.input_headers.front(),
        std::move(filter_column_name),
        filter_column_type,
        std::move(filter_name),
        std::move(filter_key),
        RuntimeFilterBuildOptions{
            .geometry = geometry,
            .polarity = allow_to_use_not_exact_filter ? RuntimeFilterPolarity::Contains : RuntimeFilterPolarity::NotContains,
            /// Serialized since step version 2. The statistics hint that sizes the bloom filter is not.
            .track_key_range = track_key_range,
            .distinct_keys_hint = std::nullopt,
            .distinct_keys_hint_matches_filter_key = false});
    if (has_tree_exchange)
        step->setTreeExchange(std::move(tree_exchange_id), std::move(tree_source_buckets), tree_fan_in);
    if (built_in_every_join_task)
        step->setBuiltInEveryJoinTask();
    return step;
}

QueryPlanStepPtr BuildRuntimeFilterStep::clone() const
{
    return std::make_unique<BuildRuntimeFilterStep>(*this);
}

void BuildRuntimeFilterStep::describeActions(FormatSettings & format_settings) const
{
    const std::string & prefix = format_settings.detail_prefix;

    std::string_view filter_id_view = filter_name;
    if (format_settings.pretty)
    {
        if (auto it = format_settings.runtime_filter_names.find(filter_name); it != format_settings.runtime_filter_names.end())
            filter_id_view = it->second.pretty_name;
    }

    format_settings.out << prefix << "Filter id: " << filter_id_view << '\n';

    if (format_settings.pretty)
    {
        if (auto it = format_settings.runtime_filter_names.find(filter_name); it != format_settings.runtime_filter_names.end())
        {
            if (!it->second.build_table_name.empty())
                format_settings.out << prefix << "Source table: " << it->second.build_table_name << '\n';
        }
    }
    else
    {
        format_settings.out << prefix << "Allow not exact filter: " << (build_options.polarity == RuntimeFilterPolarity::Contains) << '\n';
    }
}

namespace
{

StepAnalysisReport runtimeFilterAnalysisReport(const RuntimeFilter & filter)
{
    const auto description = filter.describe();

    /// `printRuntimeFilterGroup` expects the type first and the reason right after it.
    MetricList filter_metrics;
    filter_metrics.emplace_back(MetricKey::FilterType, std::string(toString(description.kind)));
    if (description.disabled_reason != RuntimeFilterDisabledReason::None)
        filter_metrics.emplace_back(MetricKey::Reason, std::string(toString(description.disabled_reason)));
    if (description.replaced_kind)
        filter_metrics.emplace_back(MetricKey::ReplacedFilterType, std::string(toString(*description.replaced_kind)));
    if (description.keys)
        filter_metrics.emplace_back(MetricKey::UniqueKeys, *description.keys);
    if (description.bytes)
        filter_metrics.emplace_back(MetricKey::Size, *description.bytes);
    if (description.set_bits_ratio)
        filter_metrics.emplace_back(MetricKey::SetBits, 100.0 * *description.set_bits_ratio);

    /// Summed over every `__applyFilter` of the filter.
    const auto & stats = filter.getStats();
    const auto rows_checked = static_cast<UInt64>(stats.rows_checked.load());
    const auto rows_passed = static_cast<UInt64>(stats.rows_passed.load());

    MetricList probe_metrics;
    probe_metrics.emplace_back(MetricKey::RowsChecked, rows_checked);
    probe_metrics.emplace_back(MetricKey::RowsPassed, rows_passed);
    if (rows_checked != 0)
        probe_metrics.emplace_back(MetricKey::PassRate, 100.0 * static_cast<double>(rows_passed) / static_cast<double>(rows_checked));
    /// Let through unchecked: every row of a disabled filter, and the blocks skipped after it passed too many rows.
    probe_metrics.emplace_back(MetricKey::RowsSkipped, static_cast<UInt64>(stats.rows_skipped.load()));
    probe_metrics.emplace_back(MetricKey::RowsBeforeReady, static_cast<UInt64>(stats.rows_before_ready.load()));

    StepAnalysisReport report;
    report.push_back({MetricGroupKey::RuntimeFilter, std::move(filter_metrics)});
    report.push_back({MetricGroupKey::Probe, std::move(probe_metrics)});
    return report;
}

}

StepAnalyzer BuildRuntimeFilterStep::makeAnalyzer() const
{
    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();

    /// The build streams merge into one filter under one key, so the first transform reports for the whole step.
    analyzer.reporter = [](StepProcessors step_processors) -> StepAnalysisReport
    {
        for (const auto * processor : step_processors)
        {
            const auto * transform = typeid_cast<const BuildRuntimeFilterTransform *>(processor);
            if (!transform)
                continue;
            if (const auto filter = transform->getRegisteredFilter())
                return runtimeFilterAnalysisReport(*filter);
            return {};
        }
        return {};
    };

    return analyzer;
}

void registerBuildRuntimeFilterStep(QueryPlanStepRegistry & registry);
void registerBuildRuntimeFilterStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 adds the filter exchange topology. Version 2 adds the key of a build made in every task of the join.
    registry.registerStep(
        "BuildRuntimeFilter",
        BuildRuntimeFilterStep::deserialize,
        {{0, 0},
         {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_RUNTIME_FILTER_EXCHANGES},
         {2, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_RUNTIME_FILTER_BUILT_IN_EVERY_JOIN_TASK}});
}

}
