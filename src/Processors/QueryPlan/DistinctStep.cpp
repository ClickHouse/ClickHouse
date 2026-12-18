#include <Processors/QueryPlan/DistinctStep.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Core/SettingsQuirks.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/DistinctLimitsCheckingTransform.h>
#include <Processors/Transforms/DistinctSortedStreamTransform.h>
#include <Processors/Transforms/DistinctTransform.h>
#include <Processors/Transforms/ExternalDistinctTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/scatterByPartition.h>
#include <IO/Operators.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/CurrentMetrics.h>
#include <Common/JSONBuilder.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Core/SortDescription.h>

namespace ProfileEvents
{
    extern const Event ExternalDistinctWritePart;
    extern const Event ExternalDistinctCompressedBytes;
    extern const Event ExternalDistinctUncompressedBytes;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForDistinct;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool query_plan_convert_distinct_to_aggregation;
    extern const SettingsBool force_distinct_to_aggregation;
    extern const SettingsUInt64 max_rows_in_distinct;
    extern const SettingsUInt64 max_bytes_in_distinct;
    extern const SettingsOverflowMode distinct_overflow_mode;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 prefer_external_sort_block_bytes;
    extern const SettingsUInt64 max_bytes_before_external_distinct;
    extern const SettingsDouble max_bytes_ratio_before_external_distinct;
    extern const SettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const SettingsString temporary_files_codec;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsOverflowMode distinct_overflow_mode;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_in_distinct;
    extern const QueryPlanSerializationSettingsUInt64 max_rows_in_distinct;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 prefer_external_sort_block_bytes;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_external_distinct;
    extern const QueryPlanSerializationSettingsDouble max_bytes_ratio_before_external_distinct;
    extern const QueryPlanSerializationSettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const QueryPlanSerializationSettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const QueryPlanSerializationSettingsString temporary_files_codec;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

bool preliminaryDistinctIsUseful(size_t max_threads)
{
    return max_threads > 1;
}

DistinctStep::Settings::Settings(const DB::Settings & settings_)
{
    set_size_limits = SizeLimits(
        settings_[Setting::max_rows_in_distinct], settings_[Setting::max_bytes_in_distinct], settings_[Setting::distinct_overflow_mode]);
    max_block_size = settings_[Setting::max_block_size];
    prefer_external_sort_block_bytes = settings_[Setting::prefer_external_sort_block_bytes];

    max_bytes_before_external_distinct = settings_[Setting::max_bytes_before_external_distinct];
    const auto & spill_ratio = settings_[Setting::max_bytes_ratio_before_external_distinct];
    max_bytes_ratio_before_external_distinct = spill_ratio;

    /// Each subquery can request its own spill threshold. Aggregation stays in memory, so only the
    /// default ratio or an explicit zero permits the rewrite.
    if (!settings_[Setting::query_plan_convert_distinct_to_aggregation] || max_bytes_before_external_distinct
        || (spill_ratio.changed && spill_ratio.value != 0))
        aggregation_mode = AggregationMode::Disabled;
    else if (settings_[Setting::force_distinct_to_aggregation])
        aggregation_mode = AggregationMode::Forced;

    max_external_merge_fan_in = settings_[Setting::max_external_merge_fan_in];
    min_free_disk_space = settings_[Setting::min_free_disk_space_for_temporary_data];
    temporary_files_codec = settings_[Setting::temporary_files_codec];
    temporary_files_buffer_size = settings_[Setting::temporary_files_buffer_size];
}

DistinctStep::Settings::Settings(const QueryPlanSerializationSettings & settings_)
{
    set_size_limits = SizeLimits(
        settings_[QueryPlanSerializationSetting::max_rows_in_distinct],
        settings_[QueryPlanSerializationSetting::max_bytes_in_distinct],
        settings_[QueryPlanSerializationSetting::distinct_overflow_mode]);
    max_block_size = settings_[QueryPlanSerializationSetting::max_block_size];
    prefer_external_sort_block_bytes = settings_[QueryPlanSerializationSetting::prefer_external_sort_block_bytes];

    max_bytes_before_external_distinct = settings_[QueryPlanSerializationSetting::max_bytes_before_external_distinct];
    max_bytes_ratio_before_external_distinct = settings_[QueryPlanSerializationSetting::max_bytes_ratio_before_external_distinct];

    max_external_merge_fan_in = settings_[QueryPlanSerializationSetting::max_external_merge_fan_in];
    min_free_disk_space = settings_[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data];
    temporary_files_codec = settings_[QueryPlanSerializationSetting::temporary_files_codec];
    temporary_files_buffer_size = clampTemporaryFilesBufferSize(settings_[QueryPlanSerializationSetting::temporary_files_buffer_size]);
}

void DistinctStep::Settings::updatePlanSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const
{
    plan_settings[QueryPlanSerializationSetting::max_rows_in_distinct] = set_size_limits.max_rows;
    plan_settings[QueryPlanSerializationSetting::max_bytes_in_distinct] = set_size_limits.max_bytes;
    plan_settings[QueryPlanSerializationSetting::distinct_overflow_mode] = set_size_limits.overflow_mode;
    plan_settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
    plan_settings[QueryPlanSerializationSetting::prefer_external_sort_block_bytes] = prefer_external_sort_block_bytes;

    plan_settings[QueryPlanSerializationSetting::max_bytes_before_external_distinct] = max_bytes_before_external_distinct;
    plan_settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_distinct] = max_bytes_ratio_before_external_distinct;

    /// Unlimited merging uses the reader's default without introducing a new setting name.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN && max_external_merge_fan_in != 0)
        plan_settings[QueryPlanSerializationSetting::max_external_merge_fan_in] = max_external_merge_fan_in;

    plan_settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data] = min_free_disk_space;
    plan_settings[QueryPlanSerializationSetting::temporary_files_codec] = temporary_files_codec;
    plan_settings[QueryPlanSerializationSetting::temporary_files_buffer_size] = temporary_files_buffer_size;
}

static ITransformingStep::Traits getTraits(bool pre_distinct)
{
    const bool preserves_number_of_streams = pre_distinct;
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = !pre_distinct,
            .preserves_number_of_streams = preserves_number_of_streams,
            .preserves_sorting = preserves_number_of_streams,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

DistinctStep::DistinctStep(
    const SharedHeader & input_header_,
    Settings settings_,
    UInt64 limit_hint_,
    const Names & columns_,
    bool pre_distinct_)
    : ITransformingStep(
            input_header_,
            input_header_,
            getTraits(pre_distinct_))
    , settings(std::move(settings_))
    , limit_hint(limit_hint_)
    , columns(columns_)
    , pre_distinct(pre_distinct_)
{
}

void DistinctStep::updateLimitHint(UInt64 hint)
{
    if (hint && limit_hint)
        /// Both limits are set - take the min
        limit_hint = std::min(hint, limit_hint);
    else
        /// Some limit is not set - take the other one
        limit_hint = std::max(hint, limit_hint);
}

bool DistinctStep::tryScatterStreams(QueryPipelineBuilder & pipeline) const
{
    /// Each input chunk is split across all partitions. Bound both dimensions of the scatter mesh
    /// to limit hashing, copying, and scheduling overhead at high thread counts.
    static constexpr size_t max_partitions = 16;
    static constexpr size_t max_scatter_streams = 16;

    /// A single stream is not scattered: its `DISTINCT` keeps the input row order, which unordered queries
    /// rely on in practice, and small single-stream inputs, the common case, would pay for the extra transforms.
    const size_t num_partitions = std::min(pipeline.getNumThreads(), max_partitions);
    if (pipeline.getNumStreams() <= 1 || num_partitions <= 1)
        return false;

    const auto key_column_positions = calculateDistinctKeyColumnsPositions(*pipeline.getSharedHeader(), columns);
    if (key_column_positions.empty())
        return false;

    if (pipeline.getNumStreams() > max_scatter_streams)
        pipeline.resize(max_scatter_streams);
    scatterByPartition(pipeline, num_partitions, key_column_positions);
    return true;
}

void DistinctStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    if (skip_deduplication)
    {
        if (settings.set_size_limits.max_rows)
            pipeline.addTransform(std::make_shared<DistinctLimitsCheckingTransform>(
                pipeline.getSharedHeader(), settings.set_size_limits, pipeline.getNumStreams(), /*input_is_distinct_=*/ true));
        return;
    }

    const size_t external_threshold = getMaxBytesBeforeExternalProcessing(
        settings.max_bytes_before_external_distinct,
        settings.max_bytes_ratio_before_external_distinct,
        "max_bytes_ratio_before_external_distinct");
    /// Constant keys produce at most one row and need no external storage. A step from a release that
    /// predates the input-order flag may need its input order, which that release keeps by in-memory
    /// execution. Such a step stays in memory, since a spill could lose the order. A spilled `DISTINCT`
    /// returns its remaining rows only at the end of its input, so it stays in memory over an input that may
    /// never end (see `QueryPipelineBuilder::isUnbounded`), where an outer `LIMIT` or a streaming consumer
    /// needs the rows as they come.
    const bool external = !pre_distinct && !pipeline.isUnbounded()
        && (external_threshold || build_settings.isSchedulerSpillingEnabled())
        && !calculateDistinctKeyColumnsPositions(*pipeline.getSharedHeader(), columns).empty();

    if (!pre_distinct && !skip_stream_merging)
    {
        /// Hash partitioning makes the streams disjoint, but changes their order: an input-order requirement
        /// forbids it, and so does sorted deduplication, which needs equal prefix values to remain contiguous.
        /// The requirement can outlive its `ORDER BY` when the optimizer removes a sort no consumer needs,
        /// so the step may still receive several streams; they are merged like any other input.
        const bool scattered = parallel_distinct && !preserve_input_order
            && distinct_sort_desc.empty() && tryScatterStreams(pipeline);
        if (!scattered)
            pipeline.resize(1);
    }

    /// Size limits apply to the combined set across all disjoint streams, whether inherited from the
    /// input or created by scattering. Each stream reports its new keys and retained set bytes to one
    /// limit processor, so local size checks are disabled in this case. Preliminary sets are independent.
    const bool global_limits = !pre_distinct && pipeline.getNumStreams() > 1 && settings.set_size_limits.hasLimits();
    /// The planner selects sorted final deduplication only for globally ordered, single-stream input.
    chassert(!global_limits || distinct_sort_desc.empty());
    const SizeLimits local_limits = global_limits ? SizeLimits{} : settings.set_size_limits;
    /// After a spill, the row limit is held against estimated distinct keys; a 'throw' limit >= the `LIMIT` is never exceeded.
    const auto & limits = settings.set_size_limits;
    const bool estimate_rows = external && limits.max_rows
        && (limits.overflow_mode == OverflowMode::BREAK ? !global_limits : (!limit_hint || limit_hint > limits.max_rows));

    /// When the stream is sorted by a prefix of the distinct columns, deduplicate by ranges of equal prefix
    /// values, hashing only the remaining columns within a range (and with no remaining columns, keeping
    /// one row per range without hashing at all). This holds at most one range in memory, so none of the
    /// external `DISTINCT` machinery below applies to it.
    if (!distinct_sort_desc.empty())
    {
        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<DistinctSortedStreamTransform>(
                    header, settings.set_size_limits, limit_hint, distinct_sort_desc, columns);
            });
        return;
    }

    const auto shared_set_bytes = global_limits ? std::make_shared<std::atomic<UInt64>>(0) : nullptr;
    if (external)
    {
        if (!build_settings.temp_data_on_disk)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary data storage for external DISTINCT is not provided");

        auto tmp_data_on_disk = build_settings.temp_data_on_disk->childScope(
            {.current_metric = CurrentMetrics::TemporaryFilesForDistinct,
             .bytes_compressed = ProfileEvents::ExternalDistinctCompressedBytes,
             .bytes_uncompressed = ProfileEvents::ExternalDistinctUncompressedBytes,
             .num_files = ProfileEvents::ExternalDistinctWritePart,
             .spilled_to_disk_operator = "distinct"},
            settings.temporary_files_buffer_size,
            settings.temporary_files_codec);

        const auto estimated_keys = estimate_rows ? std::make_shared<std::atomic<UInt64>>(0) : nullptr;
        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<ExternalDistinctTransform>(
                    header,
                    GroupLimitParams{
                        .key_columns = columns,
                        .limit_hint = limit_hint,
                        .size_limits = local_limits,
                        .num_streams = pipeline.getNumStreams()},
                    external_threshold,
                    tmp_data_on_disk,
                    settings.min_free_disk_space,
                    settings.max_external_merge_fan_in,
                    settings.max_block_size,
                    settings.prefer_external_sort_block_bytes,
                    preserve_input_order,
                    shared_set_bytes,
                    settings.set_size_limits,
                    estimated_keys);
            });
    }
    else
    {
        /// Preliminary hashing is optional: a downstream step deduplicates its output exactly. Releasing
        /// its set under memory pressure can send more duplicates through intervening steps such as sorting.
        const UInt64 pass_through_threshold = pre_distinct ? external_threshold : 0;

        /// The preliminary deduplication is best-effort (a deduplicating consumer follows), so on
        /// mostly-unique input the transform may abandon it and free its hash table - unless a limit
        /// hint is set: an abandoned transform cannot count the distinct rows to stop the input early.
        const bool allow_abandoning = pre_distinct && build_settings.allow_preliminary_distinct_abandoning && limit_hint == 0;

        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<DistinctTransform>(
                    header, local_limits, limit_hint, columns,
                    allow_abandoning, /*skip_null_keys_=*/ false, pass_through_threshold, shared_set_bytes,
                    /*coalesce_rows_=*/ coalesce_output ? settings.max_block_size : 0,
                    /*allow_spilling_=*/ pre_distinct && limit_hint == 0);
            });
    }

    /// The parallel final outputs are already disjoint, so a later merge needs no further deduplication.
    /// Global limit accounting keeps their stream assignments intact for downstream steps to reuse.
    if (global_limits)
        pipeline.addTransform(std::make_shared<DistinctLimitsCheckingTransform>(pipeline.getSharedHeader(), settings.set_size_limits, pipeline.getNumStreams()));
}

void DistinctStep::describeActions(FormatSettings & format_settings) const
{
    const String & prefix = format_settings.detail_prefix;
    format_settings.out << prefix << "Columns: ";

    if (columns.empty())
        format_settings.out << "none";
    else
    {
        bool first = true;
        for (const auto & column : columns)
        {
            if (!first)
                format_settings.out << ", ";
            first = false;

            format_settings.out
                << (format_settings.pretty ? QueryPlanFormat::formatColumnPretty(column, format_settings.pretty_names) : column);
        }
    }

    format_settings.out << '\n';

    if (skip_stream_merging)
        format_settings.out << prefix << "Skip stream merging: 1\n";
    if (preserve_input_order)
        format_settings.out << prefix << "Preserve input order: 1\n";
    if (isAggregationCandidate())
        format_settings.out << prefix << "Aggregation candidate: 1\n";
    if (skip_deduplication)
        format_settings.out << prefix << "Skip deduplication: 1\n";
}

void DistinctStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : columns)
        columns_array->add(column);

    map.add("Columns", std::move(columns_array));
    if (skip_stream_merging)
        map.add("Skip stream merging", true);
    if (preserve_input_order)
        map.add("Preserve input order", true);
    if (isAggregationCandidate())
        map.add("Aggregation candidate", true);
    if (skip_deduplication)
        map.add("Skip deduplication", true);
}

void DistinctStep::updateOutputHeader()
{
    output_header = input_headers.front();
}

void DistinctStep::serializeSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const
{
    settings.updatePlanSettings(plan_settings, version);
}

void DistinctStep::serialize(Serialization & ctx) const
{
    writeVarUInt(columns.size(), ctx.out);
    for (const auto & column : columns)
        ctx.writeColumnName(column);

    if (!ctx.for_cache_key)
    {
        writeBinary(preserve_input_order, ctx.out);
        /// A shipped plan fragment may not contain the LIMIT the hint comes from, so it cannot be derived there again.
        writeVarUInt(limit_hint, ctx.out);
    }

    if (ctx.step_version >= 3 && !ctx.for_cache_key)
    {
        writeBinary(skip_deduplication, ctx.out);
        writeBinary(deduplicates_except_join, ctx.out);
    }

    /// An older worker executes the original `DISTINCT` with the same size limits.
    if (ctx.step_version >= 4 && !ctx.for_cache_key)
        writeBinary(isAggregationCandidate(), ctx.out);
}

QueryPlanStepPtr DistinctStep::deserialize(Deserialization & ctx, bool pre_distinct_)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "DistinctStep must have one input stream");

    size_t columns_size = 0;
    readVarUInt(columns_size, ctx.in);
    Names column_names(columns_size);
    for (size_t i = 0; i < columns_size; ++i)
        readStringBinary(column_names[i], ctx.in);

    bool preserve_input_order = false;
    readBinary(preserve_input_order, ctx.in);

    UInt64 limit_hint = 0;
    readVarUInt(limit_hint, ctx.in);

    bool skip_deduplication = false;
    bool deduplicates_except_join = false;
    if (ctx.step_version >= 3)
    {
        readBinary(skip_deduplication, ctx.in);
        readBinary(deduplicates_except_join, ctx.in);
    }

    auto step = std::make_unique<DistinctStep>(
        ctx.input_headers.front(), Settings(ctx.settings), limit_hint, column_names, pre_distinct_);
    if (preserve_input_order)
        step->preserveInputOrder();
    if (skip_deduplication)
        step->skipDeduplication();
    if (deduplicates_except_join)
        step->markDeduplicatesExceptJoin();
    if (ctx.step_version >= 4)
        readBinary(step->aggregation_candidate, ctx.in);
    return step;
}

QueryPlanStepPtr DistinctStep::deserializeNormal(Deserialization & ctx)
{
    return DistinctStep::deserialize(ctx, false);
}
QueryPlanStepPtr DistinctStep::deserializePre(Deserialization & ctx)
{
    return DistinctStep::deserialize(ctx, true);
}

QueryPlanStepPtr DistinctStep::clone() const
{
    return std::make_unique<DistinctStep>(*this);
}

void registerDistinctStep(QueryPlanStepRegistry & registry);
void registerDistinctStep(QueryPlanStepRegistry & registry)
{
    /// Preliminary distinct probably can be a query plan optimization.
    /// It's easier to serialize it using different names, so that pre-distinct can be potentially removed later.
    /// Every supported plan version writes version 2 or above.
    QueryPlanStepRegistry::StepVersions versions{
        {2, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_LIMIT_HINT},
        {3, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SET_OPERATION_AS_JOIN}};
    registry.registerStep("PreDistinct", DistinctStep::deserializePre, versions);
    versions.emplace_back(4, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DISTINCT_AGGREGATION);
    registry.registerStep("Distinct", DistinctStep::deserializeNormal, std::move(versions));
}

}
