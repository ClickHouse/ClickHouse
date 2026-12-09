#include <Processors/QueryPlan/LimitByStep.h>
#include <Formats/FormatSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/ExternalLimitByTransform.h>
#include <Processors/Transforms/LimitByTransform.h>
#include <Processors/Transforms/RecentKeysFilter.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/scatterByPartition.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Core/SettingsQuirks.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <IO/Operators.h>
#include <Common/JSONBuilder.h>

namespace ProfileEvents
{
    extern const Event ExternalLimitByWritePart;
    extern const Event ExternalLimitByCompressedBytes;
    extern const Event ExternalLimitByUncompressedBytes;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForLimitBy;
}

namespace DB
{

namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 prefer_external_sort_block_bytes;
    extern const SettingsUInt64 max_bytes_before_external_limit_by;
    extern const SettingsDouble max_bytes_ratio_before_external_limit_by;
    extern const SettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const SettingsString temporary_files_codec;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 prefer_external_sort_block_bytes;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_external_limit_by;
    extern const QueryPlanSerializationSettingsDouble max_bytes_ratio_before_external_limit_by;
    extern const QueryPlanSerializationSettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const QueryPlanSerializationSettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const QueryPlanSerializationSettingsString temporary_files_codec;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

LimitByStep::Settings::Settings(const DB::Settings & settings_)
{
    max_block_size = settings_[Setting::max_block_size];
    prefer_external_sort_block_bytes = settings_[Setting::prefer_external_sort_block_bytes];

    max_bytes_before_external_limit_by = settings_[Setting::max_bytes_before_external_limit_by];
    max_bytes_ratio_before_external_limit_by = settings_[Setting::max_bytes_ratio_before_external_limit_by];

    max_external_merge_fan_in = settings_[Setting::max_external_merge_fan_in];
    min_free_disk_space = settings_[Setting::min_free_disk_space_for_temporary_data];
    temporary_files_codec = settings_[Setting::temporary_files_codec];
    temporary_files_buffer_size = settings_[Setting::temporary_files_buffer_size];
}

LimitByStep::Settings LimitByStep::Settings::forInternalStep(const DB::Settings & settings_)
{
    Settings result(settings_);
    result.max_bytes_before_external_limit_by = 0;
    result.max_bytes_ratio_before_external_limit_by = 0.;
    return result;
}

LimitByStep::Settings::Settings(const QueryPlanSerializationSettings & settings_)
{
    max_block_size = settings_[QueryPlanSerializationSetting::max_block_size];
    prefer_external_sort_block_bytes = settings_[QueryPlanSerializationSetting::prefer_external_sort_block_bytes];

    max_bytes_before_external_limit_by = settings_[QueryPlanSerializationSetting::max_bytes_before_external_limit_by];
    max_bytes_ratio_before_external_limit_by = settings_[QueryPlanSerializationSetting::max_bytes_ratio_before_external_limit_by];

    max_external_merge_fan_in = settings_[QueryPlanSerializationSetting::max_external_merge_fan_in];
    min_free_disk_space = settings_[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data];
    temporary_files_codec = settings_[QueryPlanSerializationSetting::temporary_files_codec];
    temporary_files_buffer_size = clampTemporaryFilesBufferSize(settings_[QueryPlanSerializationSetting::temporary_files_buffer_size]);
}

void LimitByStep::Settings::updatePlanSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const
{
    plan_settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
    plan_settings[QueryPlanSerializationSetting::prefer_external_sort_block_bytes] = prefer_external_sort_block_bytes;

    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_LIMIT_BY)
    {
        plan_settings[QueryPlanSerializationSetting::max_bytes_before_external_limit_by] = max_bytes_before_external_limit_by;
        plan_settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_limit_by] = max_bytes_ratio_before_external_limit_by;
    }

    /// Unlimited merging uses the reader's default without introducing a new setting name.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN && max_external_merge_fan_in != 0)
        plan_settings[QueryPlanSerializationSetting::max_external_merge_fan_in] = max_external_merge_fan_in;

    plan_settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data] = min_free_disk_space;
    plan_settings[QueryPlanSerializationSetting::temporary_files_codec] = temporary_files_codec;
    plan_settings[QueryPlanSerializationSetting::temporary_files_buffer_size] = temporary_files_buffer_size;
}

LimitByStep::LimitByStep(
    const SharedHeader & input_header_,
    Settings settings_,
    size_t group_length_, size_t group_offset_, Names columns_, bool always_read_till_end_)
    : ITransformingStep(input_header_, input_header_, getTraits())
    , settings(std::move(settings_))
    , group_length(group_length_)
    , group_offset(group_offset_)
    , columns(std::move(columns_))
    , always_read_till_end(always_read_till_end_)
{
}

void LimitByStep::updateInput(SharedHeader input_header_, Names columns_, SortDescription input_order_)
{
    columns = std::move(columns_);
    input_order = std::move(input_order_);
    updateInputHeader(std::move(input_header_));
}

void LimitByStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    /// One transform must see all rows of a group. The streams are disjoint when rows with equal keys share a
    /// stream: an optimization proved it (see `skipStreamMerging`), or there is a single stream. Disjoint
    /// streams are limited on their own. Other streams are first scattered by the hash of the keys (see
    /// `enableParallelLimitBy`) or combined into one. An `ORDER BY` below the step leaves one stream, unless
    /// its sorting was partitioned for the step, which makes the streams disjoint. So a transform only has to
    /// keep the order within its stream.
    chassert(!parallel_limit_by || canRunInParallel());
    /// Every stream is sorted by the keys (see `applyOrder`).
    const bool sorted_streams = !sorted_columns_descr.empty();
    const bool disjoint_streams = skip_stream_merging || pipeline.getNumStreams() == 1;

    /// In streams sorted by the keys, the rows of a group follow each other, so no hash table is needed.
    /// Under a `LIMIT`, every stream stops reading once it has returned the `limit_hint` rows: a single
    /// stream returns its first rows, and disjoint streams under a `LIMIT` follow no `ORDER BY` (see
    /// `partitionSortingForLimitBy`), so any such rows are a correct result.
    if (sorted_streams && disjoint_streams)
    {
        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<LimitBySortedStreamTransform>(
                    header, group_length, group_offset, sorted_columns_descr, always_read_till_end,
                    limit_hint, group_offset, /*coalesce_=*/ ChunkCoalescer::Target{});
            });
        return;
    }

    const UInt64 group_limit_end = computeGroupLimitEnd(group_length, group_offset);
    /// The positions of the keys that are not constant.
    const auto key_column_positions = calculateLimitByKeyColumnsPositions(*pipeline.getSharedHeader(), columns);
    if (!disjoint_streams)
    {
        const bool scatter = parallel_limit_by && canScatterForGroupLimit(pipeline, key_column_positions);
        /// Over a flowing input (see `coalesceBeforeScatter`), the rows that reach the scatter are held back
        /// and released in chunks of the size of a read block. A `LIMIT` above needs the first rows as early
        /// as possible, and an input that may never end, such as a `STREAM` read, can stop flowing while rows
        /// wait, so they are not held back then.
        ChunkCoalescer::Target coalesce;
        if (scatter && coalesce_before_scatter && limit_hint == 0 && !pipeline.isUnbounded())
            coalesce = {.rows = settings.max_block_size, .bytes = build_settings.preferred_block_size_bytes};

        /// Every stream sorted by the keys first keeps the first `group_limit_end` rows of each group and
        /// holds them back itself: it counts the rows that it reads, which keep flowing and bound the delay,
        /// while the scatter would count only the kept rows, which can stop (see `ChunkCoalescer`). Under a
        /// `LIMIT`, a stream stops reading once its own rows give the final `LIMIT BY` the `limit_hint` rows:
        /// these streams follow no `ORDER BY`, so any such rows are a correct result.
        if (sorted_streams)
        {
            pipeline.addSimpleTransform(
                [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
                {
                    if (stream_type != QueryPipelineBuilder::StreamType::Main)
                        return nullptr;

                    return std::make_shared<LimitBySortedStreamTransform>(
                        header, group_limit_end, 0, sorted_columns_descr, always_read_till_end,
                        limit_hint, group_offset, coalesce);
                });
        }

        /// The scatter of unsorted streams drops the rows of groups that already passed `group_limit_end`
        /// rows on the same stream. Sorted streams pass at most that many rows of a group each, so a filter
        /// would find almost nothing to drop.
        if (!scatter)
            pipeline.resize(1);
        else if (recentKeysFilterInScatter())
            scatterForGroupLimit(pipeline, key_column_positions, RecentKeysFilterWindow{.rows = group_limit_end}, coalesce);
        else
            scatterForGroupLimit(pipeline, key_column_positions, /*window=*/ {}, sorted_streams ? ChunkCoalescer::Target{} : coalesce);
    }

    /// The hash transform keeps a count per group, which can spill to disk once query memory reaches the
    /// threshold or when a memory scheduler asks. The sorted transform keeps one group at a time and never
    /// needs to. A step from a release that predates the input-order flag may need its input order, which
    /// that release keeps by in-memory execution. Such a step stays in memory, since a spill could lose the
    /// order. A spilled `LIMIT BY` returns its remaining rows only at the end of its input, so it stays in
    /// memory over an input that may never end (see `QueryPipelineBuilder::isUnbounded`), where an outer
    /// `LIMIT` or a streaming consumer needs the rows as they come. Constant keys form one group, and
    /// `LIMIT 0 BY` returns no rows, so neither needs spill storage.
    const size_t external_threshold = getMaxBytesBeforeExternalProcessing(
        settings.max_bytes_before_external_limit_by, settings.max_bytes_ratio_before_external_limit_by,
        "max_bytes_ratio_before_external_limit_by");
    const bool external = !input_order_unknown && !pipeline.isUnbounded()
        && (external_threshold || build_settings.isSchedulerSpillingEnabled()) && group_length != 0
        && !key_column_positions.empty();

    if (!external)
    {
        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<LimitByTransform>(header, group_length, group_offset, columns, always_read_till_end);
            });
        return;
    }

    if (!build_settings.temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary data storage for external LIMIT BY is not provided");

    /// The transforms of all streams share one scope.
    auto tmp_data_on_disk = build_settings.temp_data_on_disk->childScope(
        {.current_metric = CurrentMetrics::TemporaryFilesForLimitBy,
         .bytes_compressed = ProfileEvents::ExternalLimitByCompressedBytes,
         .bytes_uncompressed = ProfileEvents::ExternalLimitByUncompressedBytes,
         .num_files = ProfileEvents::ExternalLimitByWritePart,
         .spilled_to_disk_operator = "limit_by"},
        settings.temporary_files_buffer_size,
        settings.temporary_files_codec);

    pipeline.addSimpleTransform(
        [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;

            return std::make_shared<ExternalLimitByTransform>(
                header,
                GroupLimitParams{
                    .key_columns = columns,
                    .group_offset = group_offset,
                    .group_limit_end = group_limit_end,
                    .limit_hint = limit_hint,
                    .num_streams = pipeline.getNumStreams()},
                external_threshold,
                tmp_data_on_disk,
                settings.min_free_disk_space,
                settings.max_external_merge_fan_in,
                settings.max_block_size,
                settings.prefer_external_sort_block_bytes,
                preservesInputOrder(),
                /*shared_filter_bytes_=*/ nullptr,
                /*key_limits_=*/ SizeLimits{},
                /*estimated_keys_=*/ nullptr,
                input_order);
        });
}

bool LimitByStep::recentKeysFilterInScatter() const
{
    if (!parallel_limit_by || skip_stream_merging || !sorted_columns_descr.empty())
        return false;

    const Block & header = *input_headers.front();
    return RecentKeysFilter::supports(
        header,
        calculateLimitByKeyColumnsPositions(header, columns),
        RecentKeysFilterWindow{.rows = computeGroupLimitEnd(group_length, group_offset)});
}

void LimitByStep::describeActions(FormatSettings & format_settings) const
{
    const String & prefix = format_settings.detail_prefix;

    format_settings.out << prefix << "Columns: ";

    if (columns.empty())
        format_settings.out << "none\n";
    else
    {
        bool first = true;
        for (const auto & column : columns)
        {
            if (!first)
                format_settings.out << ", ";
            first = false;

            format_settings.out << (format_settings.pretty ? QueryPlanFormat::formatColumnPretty(column, format_settings.pretty_names) : column);
        }
        format_settings.out << '\n';
    }

    format_settings.out << prefix << "Length " << group_length << '\n';
    format_settings.out << prefix << "Offset " << group_offset << '\n';
    if (always_read_till_end)
        format_settings.out << prefix << "Reads all data\n";
    if (skip_stream_merging)
        format_settings.out << prefix << "Skip stream merging: 1\n";
    if (preservesInputOrder())
        format_settings.out << prefix << "Preserve input order: 1\n";
    if (parallel_limit_by)
        format_settings.out << prefix << "Parallel: 1\n";
    if (coalesce_before_scatter)
        format_settings.out << prefix << "Coalesce before scatter: 1\n";
    if (recentKeysFilterInScatter())
        format_settings.out << prefix << "Recent keys filter in scatter: 1\n";
}

void LimitByStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : columns)
        columns_array->add(column);

    map.add("Columns", std::move(columns_array));
    map.add("Length", group_length);
    map.add("Offset", group_offset);
    map.add("Reads All Data", always_read_till_end);
    if (skip_stream_merging)
        map.add("Skip stream merging", true);
    if (preservesInputOrder())
        map.add("Preserve input order", true);
    if (parallel_limit_by)
        map.add("Parallel", true);
    if (coalesce_before_scatter)
        map.add("Coalesce before scatter", true);
    if (recentKeysFilterInScatter())
        map.add("Recent keys filter in scatter", true);
}

void LimitByStep::serializeSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const
{
    settings.updatePlanSettings(plan_settings, version);
}

void LimitByStep::serialize(Serialization & ctx) const
{
    /// The input order is part of the plan's meaning but not of the hash-table cache key. The limit hint is
    /// not serialized: `limitPushDown` sets it again when the follower optimizes a plan that contains the
    /// `LIMIT`. Without the hint, a spilling `LIMIT BY` reads its whole input, which changes no result.
    const bool write_input_order = ctx.step_version >= 1 && !ctx.for_cache_key && preservesInputOrder();
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_LIMIT_BY_ALWAYS_READ_TILL_END)
    {
        UInt8 flags = always_read_till_end ? 1 : 0;
        if (write_input_order)
            flags |= 2;
        writeIntBinary(flags, ctx.out);
    }

    writeVarUInt(group_length, ctx.out);
    writeVarUInt(group_offset, ctx.out);


    writeVarUInt(columns.size(), ctx.out);
    for (const auto & column : columns)
        ctx.writeColumnName(column);

    if (write_input_order)
        serializeSortDescription(input_order, ctx.out, ctx.version);
}

QueryPlanStepPtr LimitByStep::deserialize(Deserialization & ctx)
{
    bool always_read_till_end = true;
    bool preserve_input_order = false;
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_LIMIT_BY_ALWAYS_READ_TILL_END)
    {
        UInt8 flags = 0;
        readIntBinary(flags, ctx.in);
        const UInt8 known_flags = ctx.step_version >= 1 ? 3 : 1;
        if (flags & ~known_flags)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "LimitByStep: unsupported flags={} in this version", static_cast<size_t>(flags));

        always_read_till_end = flags & 1;
        preserve_input_order = flags & 2;
    }

    UInt64 group_length = 0;
    UInt64 group_offset = 0;

    readVarUInt(group_length, ctx.in);
    readVarUInt(group_offset, ctx.in);

    UInt64 num_columns = 0;
    readVarUInt(num_columns, ctx.in);
    Names columns(num_columns);
    for (auto & column : columns)
        readStringBinary(column, ctx.in);

    auto step = std::make_unique<LimitByStep>(
        ctx.input_headers.front(), Settings(ctx.settings), group_length, group_offset, std::move(columns), always_read_till_end);
    step->input_order_unknown = ctx.step_version < 1;
    if (preserve_input_order)
    {
        SortDescription input_order;
        deserializeSortDescription(input_order, ctx.in, ctx.version, ctx.max_type_complexity);
        step->preserveInputOrder(std::move(input_order));
    }
    return step;
}

void LimitByStep::updateLimitHint(UInt64 hint)
{
    if (hint && limit_hint)
        limit_hint = std::min(hint, limit_hint);
    else
        limit_hint = std::max(hint, limit_hint);
}

void LimitByStep::applyOrder(const SortDescription & sort_description)
{
    sorted_columns_descr = sort_description;
}

QueryPlanStepPtr LimitByStep::clone() const
{
    return std::make_unique<LimitByStep>(*this);
}

void registerLimitByStep(QueryPlanStepRegistry & registry);
void registerLimitByStep(QueryPlanStepRegistry & registry)
{
    const QueryPlanStepRegistry::StepVersions versions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_LIMIT_BY}};
    registry.registerStep("LimitBy", LimitByStep::deserialize, versions);
}

}
