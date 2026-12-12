#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SettingsQuirks.h>
#include <DataTypes/TypeTree.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Processors/QueryPlan/BufferChunksTransform.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/Transforms/FinishSortingTransform.h>
#include <Processors/Transforms/LimitByGroupFilter.h>
#include <Processors/Transforms/LimitByTransform.h>
#include <Processors/Transforms/LimitsCheckingTransform.h>
#include <Processors/Transforms/MergeSortingTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Transforms/RecentKeysFilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/scatterByPartition.h>
#include <Common/JSONBuilder.h>
#include <Common/MemoryTrackerUtils.h>


#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Common/scope_guard_safe.h>

#include <algorithm>
#include <ranges>
#include <memory>
#include <optional>

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForSort;
}

namespace ProfileEvents
{
    extern const Event ExternalSortCompressedBytes;
    extern const Event ExternalSortUncompressedBytes;
    extern const Event ExternalSortWritePart;
}

namespace DB
{

/// `MergingSortedTransform` is supposed to consume virtual rows.
/// When there is no merging (only one stream) and virtual row conversions are enabled, we need to remove virtual rows before output,
/// otherwise they can reach downstream steps and cause issues, both because the attached conversions are valid only for the current step
/// and because the virtual rows are empty chunks that some downstream transforms (e.g. `LimitTransform` with `WITH TIES`) do not expect.
class RemoveVirtualRowTransform : public ISimpleTransform
{
public:
    explicit RemoveVirtualRowTransform(SharedHeader header)
        : ISimpleTransform(header, header, /*skip_empty_chunks=*/ true)
    {
    }

    String getName() const override { return "RemoveVirtualRowTransform"; }

    void transform(Chunk & chunk) override
    {
        if (isVirtualRow(chunk))
        {
            /// Drop the virtual row entirely: it was a marker for the merging algorithm,
            /// and there is no merging in this branch (single stream), so it has no downstream purpose.
            chunk.clear();
            return;
        }
        chunk.getChunkInfos().extract<MergeTreeReadInfo>();
    }

    static auto create(SharedHeader header)
    {
        return std::make_shared<RemoveVirtualRowTransform>(std::move(header));
    }
};

namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 max_bytes_before_external_sort;
    extern const SettingsDouble max_bytes_ratio_before_external_sort;
    extern const SettingsUInt64 max_bytes_before_remerge_sort;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const SettingsUInt64 prefer_external_sort_block_bytes;
    extern const SettingsBool read_in_order_use_virtual_row;
    extern const SettingsBool read_in_order_use_virtual_row_per_block;
    extern const SettingsBool read_in_order_use_buffering;
    extern const SettingsFloat remerge_sort_lowered_memory_bytes_ratio;
    extern const SettingsOverflowMode sort_overflow_mode;
    extern const SettingsString temporary_files_codec;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_external_sort;
    extern const QueryPlanSerializationSettingsDouble max_bytes_ratio_before_external_sort;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_remerge_sort;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_to_sort;
    extern const QueryPlanSerializationSettingsUInt64 max_rows_to_sort;
    extern const QueryPlanSerializationSettingsUInt64ZeroOrAtLeastTwo max_external_merge_fan_in;
    extern const QueryPlanSerializationSettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const QueryPlanSerializationSettingsUInt64 prefer_external_sort_block_bytes;
    extern const QueryPlanSerializationSettingsFloat remerge_sort_lowered_memory_bytes_ratio;
    extern const QueryPlanSerializationSettingsOverflowMode sort_overflow_mode;
    extern const QueryPlanSerializationSettingsString temporary_files_codec;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int SUPPORT_IS_DISABLED;
}

static size_t getMaxBytesInQueryBeforeExternalSort(double max_bytes_ratio_before_external_sort)
{
    return getMaxBytesBeforeExternalProcessing(0, max_bytes_ratio_before_external_sort, "max_bytes_ratio_before_external_sort");
}

SortingStep::Settings::Settings(const DB::Settings & settings)
{
    max_block_size = settings[Setting::max_block_size];
    size_limits = SizeLimits(settings[Setting::max_rows_to_sort], settings[Setting::max_bytes_to_sort], settings[Setting::sort_overflow_mode]);
    max_bytes_before_remerge = settings[Setting::max_bytes_before_remerge_sort];
    remerge_lowered_memory_bytes_ratio = settings[Setting::remerge_sort_lowered_memory_bytes_ratio];

    max_bytes_ratio_before_external_sort = settings[Setting::max_bytes_ratio_before_external_sort];
    max_bytes_in_block_before_external_sort = settings[Setting::max_bytes_before_external_sort];
    max_bytes_in_query_before_external_sort = getMaxBytesInQueryBeforeExternalSort(settings[Setting::max_bytes_ratio_before_external_sort]);

    max_external_merge_fan_in = settings[Setting::max_external_merge_fan_in];
    min_free_disk_space = settings[Setting::min_free_disk_space_for_temporary_data];
    max_block_bytes = settings[Setting::prefer_external_sort_block_bytes];
    read_in_order_use_virtual_row_per_block = settings[Setting::read_in_order_use_virtual_row] && settings[Setting::read_in_order_use_virtual_row_per_block];
    read_in_order_use_buffering = settings[Setting::read_in_order_use_buffering];
    temporary_files_codec = settings[Setting::temporary_files_codec];
    temporary_files_buffer_size = settings[Setting::temporary_files_buffer_size];
}

SortingStep::Settings::Settings(size_t max_block_size_)
{
    max_block_size = max_block_size_;
}

SortingStep::Settings::Settings(const QueryPlanSerializationSettings & settings)
{
    max_block_size = settings[QueryPlanSerializationSetting::max_block_size];
    size_limits = SizeLimits(settings[QueryPlanSerializationSetting::max_rows_to_sort], settings[QueryPlanSerializationSetting::max_bytes_to_sort], settings[QueryPlanSerializationSetting::sort_overflow_mode]);
    max_bytes_before_remerge = settings[QueryPlanSerializationSetting::max_bytes_before_remerge_sort];
    remerge_lowered_memory_bytes_ratio = settings[QueryPlanSerializationSetting::remerge_sort_lowered_memory_bytes_ratio];

    max_bytes_ratio_before_external_sort = settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_sort];
    max_bytes_in_block_before_external_sort = settings[QueryPlanSerializationSetting::max_bytes_before_external_sort];
    max_bytes_in_query_before_external_sort = getMaxBytesInQueryBeforeExternalSort(settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_sort]);

    max_external_merge_fan_in = settings[QueryPlanSerializationSetting::max_external_merge_fan_in];
    min_free_disk_space = settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data];
    max_block_bytes = settings[QueryPlanSerializationSetting::prefer_external_sort_block_bytes];
    read_in_order_use_buffering = false; //settings.read_in_order_use_buffering;

    temporary_files_codec = settings[QueryPlanSerializationSetting::temporary_files_codec];
    temporary_files_buffer_size = clampTemporaryFilesBufferSize(settings[QueryPlanSerializationSetting::temporary_files_buffer_size]);
}

void SortingStep::Settings::updatePlanSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
    settings[QueryPlanSerializationSetting::max_rows_to_sort] = size_limits.max_rows;
    settings[QueryPlanSerializationSetting::max_bytes_to_sort] = size_limits.max_bytes;
    settings[QueryPlanSerializationSetting::sort_overflow_mode] = size_limits.overflow_mode;

    settings[QueryPlanSerializationSetting::max_bytes_before_remerge_sort] = max_bytes_before_remerge;
    settings[QueryPlanSerializationSetting::remerge_sort_lowered_memory_bytes_ratio] = remerge_lowered_memory_bytes_ratio;
    settings[QueryPlanSerializationSetting::max_bytes_before_external_sort] = max_bytes_in_block_before_external_sort;
    settings[QueryPlanSerializationSetting::max_bytes_ratio_before_external_sort] = max_bytes_ratio_before_external_sort;

    /// Unlimited merging uses the reader's default without introducing a new setting name.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_EXTERNAL_MERGE_FAN_IN && max_external_merge_fan_in != 0)
        settings[QueryPlanSerializationSetting::max_external_merge_fan_in] = max_external_merge_fan_in;

    settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data] = min_free_disk_space;
    settings[QueryPlanSerializationSetting::prefer_external_sort_block_bytes] = max_block_bytes;
    settings[QueryPlanSerializationSetting::temporary_files_codec] = temporary_files_codec;
    settings[QueryPlanSerializationSetting::temporary_files_buffer_size] = temporary_files_buffer_size;
}

static ITransformingStep::Traits getTraits(size_t limit)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = limit == 0,
        }
    };
}

SortingStep::SortingStep(
    const SharedHeader & input_header, SortDescription description_, UInt64 limit_, const Settings & settings_, bool is_sorting_for_merge_join_)
    : ITransformingStep(input_header, input_header, getTraits(limit_))
    , type(Type::Full)
    , result_description(std::move(description_))
    , is_sorting_for_merge_join(is_sorting_for_merge_join_)
    , limit(limit_)
    , sort_settings(settings_)
{
}

SortingStep::SortingStep(
        const SharedHeader & input_header,
        const SortDescription & description_,
        const SortDescription & partition_by_description_,
        UInt64 limit_,
        const Settings & settings_)
    : SortingStep(input_header, description_, limit_, settings_)
{
    partition_by_description = partition_by_description_;
}

SortingStep::SortingStep(
    const SharedHeader & input_header,
    SortDescription prefix_description_,
    SortDescription result_description_,
    const Settings & settings_,
    UInt64 limit_)
    : ITransformingStep(input_header, input_header, getTraits(limit_))
    , type(Type::FinishSorting)
    , prefix_description(std::move(prefix_description_))
    , result_description(std::move(result_description_))
    , limit(limit_)
    , sort_settings(settings_)
{
}

SortingStep::SortingStep(
    const SharedHeader & input_header,
    SortDescription sort_description_,
    const Settings & settings_,
    UInt64 limit_,
    bool always_read_till_end_)
    : ITransformingStep(input_header, input_header, getTraits(limit_), /*collect_processors*/ false)
    , type(Type::MergingSorted)
    , result_description(std::move(sort_description_))
    , limit(limit_)
    , always_read_till_end(always_read_till_end_)
    , sort_settings(settings_)
{
}

void SortingStep::updateOutputHeader()
{
    output_header = input_headers.front();
}

VectorWithMemoryTracking<IQueryPlanStep::ColumnsToSubcolumns> SortingStep::getNeededSubcolumns(const ColumnsToSubcolumns & needed) const
{
    NameSet read(std::from_range, limit_by_columns);
    for (const auto * description : {&prefix_description, &result_description, &partition_by_description})
        read.insert_range(*description | std::views::transform(&SortColumnDescription::column_name));

    auto needed_of_input = needed;
    std::erase_if(needed_of_input, [&](const auto & column) { return read.contains(output_header->getByPosition(column.first).name); });
    return {needed_of_input};
}

void SortingStep::updateLimitByHint(
    Names limit_by_columns_,
    UInt64 limit_by_length_,
    UInt64 limit_by_offset_,
    UInt64 limit_by_outer_limit_,
    bool limit_by_always_read_till_end_)
{
    limit_by_columns = std::move(limit_by_columns_);
    limit_by_group_length = limit_by_length_ + limit_by_offset_;
    limit_by_group_offset = limit_by_offset_;
    limit_by_outer_limit = limit_by_outer_limit_;
    limit_by_always_read_till_end = limit_by_always_read_till_end_;
}

void SortingStep::addPerStreamLimitByIfNeeded(QueryPipelineBuilder & pipeline, const SortDescription & stream_sort_desc)
{
    if (limit_by_columns.empty() || pipeline.getNumStreams() <= 1)
        return;

    auto sort_prefix = getCollationAwareSortPrefixInColumns(stream_sort_desc, limit_by_columns, *input_headers.front());
    if (sort_prefix.size() != limit_by_columns.size())
        return;

    addPerStreamLimitBy(pipeline, sort_prefix);
}

void SortingStep::addPerStreamLimitBy(QueryPipelineBuilder & pipeline, const SortDescription & sort_prefix)
{
    pipeline.addSimpleTransform(
        [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;
            return std::make_shared<LimitBySortedStreamTransform>(
                header,
                limit_by_group_length,
                0,
                sort_prefix,
                limit_by_always_read_till_end,
                limit_by_outer_limit,
                limit_by_group_offset,
                /*coalesce_=*/ ChunkCoalescer::Target{});
        });
}

void SortingStep::updateLimit(size_t limit_)
{
    if (limit_ && (limit == 0 || limit_ < limit))
    {
        limit = limit_;
        transform_traits.preserves_number_of_rows = false;
    }
    if (limit)
        use_buffering = false;
}

void SortingStep::convertToPartitionedSortForLimitBy(SortDescription partition_by_description_, UInt64 group_limit_end)
{
    chassert(group_limit_end > 0);
    chassert(type == Type::Full || type == Type::FinishSorting);
    limit_by_input_order = type == Type::FinishSorting ? prefix_description : SortDescription{};
    type = Type::Full;
    prefix_description.clear();
    apply_virtual_row_conversions = false;
    partition_by_description = std::move(partition_by_description_);
    limit_by_group_limit_end = group_limit_end;
}

/// The order of the rows inside a group of the `LIMIT BY` above: the sort description without its leading
/// `LIMIT BY` columns, which are equal in all rows of a group. Example:
/// `ORDER BY user, ts DESC LIMIT 1 BY user` orders every group by `ts DESC`. Without other columns, the rows
/// of a group tie, and any of them is first.
static SortDescription orderInsideGroups(const SortDescription & sort_description, const SortDescription & group_by_description)
{
    NameSet group_columns;
    for (const auto & column : group_by_description)
        group_columns.insert(column.column_name);

    size_t prefix_size = 0;
    while (prefix_size < sort_description.size() && group_columns.contains(sort_description[prefix_size].column_name))
        ++prefix_size;
    SortDescription order;
    order.assign(sort_description.begin() + prefix_size, sort_description.end());
    return order;
}

/// The window of the filter before the sort of every stream, for a `LIMIT BY` that reads the first
/// `group_limit_end` rows of every group. The rows of a key come in any order, so the filter compares them
/// by the order inside the groups.
static RecentKeysFilter::Window windowBeforeSort(
    UInt64 group_limit_end, const SortDescription & sort_description, const SortDescription & group_by_description)
{
    return {.rows = group_limit_end, .order = orderInsideGroups(sort_description, group_by_description)};
}

SortingStep::RecentKeysFilters SortingStep::recentKeysFilters() const
{
    /// Streams that hold disjoint keys are not scattered (see `numScatterPartitions`).
    if (!isPartitionedForLimitBy() || skip_scatter_by_partition)
        return {};

    /// Streams in the whole sort order are scattered as they come, without a sort and without the
    /// per-stream hint (see `fullSort`).
    const bool sorts_streams = sortsStreamsBeforeScatter();
    const Block & header = *input_headers.front();
    const ColumnNumbers key_columns = calculateLimitByKeyColumnsPositions(header, getPartitionByColumnNames());
    const auto window = windowBeforeSort(limit_by_group_limit_end, result_description, partition_by_description);
    return {
        .before_sort = sorts_streams && RecentKeysFilter::supports(header, key_columns, window),
        .in_scatter = !sorts_streams || !willAddPerStreamLimitBy(),
    };
}

void SortingStep::addRecentKeysFilterBeforeSort(QueryPipelineBuilder & pipeline, ChunkCoalescer::Target coalesce) const
{
    const auto window = windowBeforeSort(limit_by_group_limit_end, result_description, partition_by_description);
    /// A constant key tells no groups apart, so the filter leaves it out, as the `LIMIT BY` does.
    const ColumnNumbers key_columns = calculateLimitByKeyColumnsPositions(*pipeline.getSharedHeader(), getPartitionByColumnNames());
    pipeline.addSimpleTransform(
        [&](const SharedHeader & stream_header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;
            return std::make_shared<RecentKeysFilterTransform>(stream_header, key_columns, window, coalesce);
        });
}

void SortingStep::convertToFinishSorting(SortDescription prefix_description_, bool use_buffering_, bool apply_virtual_row_conversions_)
{
    type = Type::FinishSorting;
    prefix_description = std::move(prefix_description_);
    use_buffering = use_buffering_;
    apply_virtual_row_conversions = apply_virtual_row_conversions_;
}

/// A hash scatter into `threads` shards followed by per-shard merges of the `streams` inputs wires up
/// (threads * streams) connections in the pipeline. Bound this by a sane value so that a large
/// `max_threads` cannot explode the port/processor count.
static void checkScatterConnectionLimit(size_t threads, size_t streams)
{
    const size_t connection_count_limit = 1000000;
    if (threads * streams > connection_count_limit)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Parallelism limit exceeded in SortingStep: {} threads X {} streams, limit {}, try to reduce `max_threads` value",
            threads, streams, connection_count_limit);
}

Names SortingStep::getPartitionByColumnNames() const
{
    Names names;
    names.reserve(partition_by_description.size());
    for (const auto & column : partition_by_description)
        names.push_back(column.column_name);
    return names;
}

size_t SortingStep::numScatterPartitions(const QueryPipelineBuilder & pipeline) const
{
    /// The input streams already carry disjoint sets of the partition key values (each stream holds whole
    /// partitions), so reshuffling rows across streams is redundant: sorting every stream independently
    /// already keeps each partition contiguous and sorted.
    if (skip_scatter_by_partition || partition_by_description.empty())
        return 0;

    /// For a hash-sharded merge join the partition count is fixed (see `convertToScatteredFullSort`), so
    /// both sides of the join scatter into the same number of shards even if they read a different number
    /// of streams; otherwise fall back to the pipeline's thread count (window-frame partitioned sort).
    size_t partitions = scatter_partitions > 0 ? scatter_partitions : pipeline.getNumThreads();

    /// Every stream sends a piece of its sorted rows to every partition, and every partition merges a piece
    /// from every stream. So the pieces grow with the streams times the partitions, and each costs a block, a
    /// merge cursor and the scheduling of its ports. A `LIMIT BY` keeps only the first rows of every key, so
    /// with few keys the pieces are small, and their fixed cost outweighs the merge work that more partitions
    /// spread. Measurements showed that this cap removes most of that cost on many threads and keeps the gain
    /// of the partitions for many keys.
    static constexpr size_t max_limit_by_partitions = 64;
    if (isPartitionedForLimitBy())
        partitions = std::min(partitions, max_limit_by_partitions);
    return partitions > 1 ? partitions : 0;
}

void SortingStep::scatterByPartitionIfNeeded(QueryPipelineBuilder& pipeline, ChunkCoalescer::Target limit_by_coalesce)
{
    size_t threads = numScatterPartitions(pipeline);
    size_t streams = pipeline.getNumStreams();

    if (threads)
    {
        /// We are going to shuffle the data from streams to threads. This will create (threads * streams) connections in the pipeline.
        /// Let's limit this by some sane value to avoid explosion.
        checkScatterConnectionLimit(threads, streams);

        auto stream_header = pipeline.getSharedHeader();

        /// Under a `LIMIT BY`, every stream reaches the scatter in the sort order (see `fullSort`), so the
        /// first rows of a key on a stream are its best rows on that stream, and a recent-keys filter counts
        /// them and drops the rest, whatever the order of arrival, ties, types and window. Streams that keep
        /// only these rows already need no filter. The kept rows are coalesced into larger blocks, which stay
        /// sorted, so every partition merges fewer and longer sorted runs. Every partition merges its rows,
        /// which costs more than the scatter, so there is a partition per thread, as for a window, and not
        /// the cap of the scatter of an unordered `LIMIT BY`. A constant key tells no groups apart, so the
        /// scatter leaves it out, as the `LIMIT BY` does.
        if (isPartitionedForLimitBy())
        {
            const ColumnNumbers key_columns = calculateLimitByKeyColumnsPositions(*stream_header, getPartitionByColumnNames());
            std::optional<RecentKeysFilter::Window> window;
            if (recentKeysFilters().in_scatter)
            {
                window = RecentKeysFilter::Window{.rows = limit_by_group_limit_end};
                chassert(RecentKeysFilter::supports(*stream_header, key_columns, *window));
            }
            scatterByPartitionForGroupLimit(pipeline, threads, key_columns, window, limit_by_coalesce);
        }
        else
        {
            ColumnNumbers key_columns;
            key_columns.reserve(partition_by_description.size());
            for (const auto & column : partition_by_description)
                key_columns.push_back(stream_header->getPositionByName(column.column_name));
            scatterByPartition(pipeline, threads, key_columns);
        }
    }
}

static TopKThresholdCollectorPtr createThresholdCollector(
    const TopKThresholdTrackerPtr & threshold_tracker, const Block & header, const SortDescription & sort_description, UInt64 limit)
{
    if (!threshold_tracker || !limit || limit > TopKThresholdCollector::max_limit)
        return nullptr;

    const auto & sort_column_description = sort_description.front();
    const auto * sort_column = header.findByName(sort_column_description.column_name);
    if (!sort_column || !TopKThresholdCollector::isSupportedType(*sort_column->type))
        return nullptr;

    /// Buffered chunks keep the source block's LowCardinality dictionaries, and a tighter threshold makes the sort buffer more of them.
    for (const auto & column : header)
        if (anyInTypeTree(*column.type, [](const IDataType & type) { return type.lowCardinality() || isDynamic(type) || isObject(type); }))
            return nullptr;

    return std::make_shared<TopKThresholdCollector>(threshold_tracker, sort_column_description, limit);
}

void SortingStep::finishSorting(
    QueryPipelineBuilder & pipeline, const SortDescription & input_sort_desc, const SortDescription & result_sort_desc, const UInt64 limit_)
{
    auto threshold_collector = createThresholdCollector(threshold_tracker, pipeline.getHeader(), result_sort_desc, limit_);

    pipeline.addSimpleTransform(
        [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;

            return std::make_shared<PartialSortingTransform>(header, result_sort_desc, limit_, threshold_tracker, threshold_collector);
        });

    bool increase_sort_description_compile_attempts = true;

    /// NOTE limits are not applied to the size of temporary sets in FinishSortingTransform
    pipeline.addSimpleTransform(
        [&, increase_sort_description_compile_attempts](const SharedHeader & header) mutable -> ProcessorPtr
        {
            /** For multiple FinishSortingTransform we need to count identical comparators only once per QueryPlan
                  * To property support min_count_to_compile_sort_description.
                  */
            bool increase_sort_description_compile_attempts_current = increase_sort_description_compile_attempts;

            if (increase_sort_description_compile_attempts)
                increase_sort_description_compile_attempts = false;

            return std::make_shared<FinishSortingTransform>(
                header, input_sort_desc, result_sort_desc, sort_settings.max_block_size, limit_, increase_sort_description_compile_attempts_current);
        });
}

void SortingStep::mergingSorted(
    QueryPipelineBuilder & pipeline, const SortDescription & result_sort_desc, const UInt64 limit_, const UInt64 read_ahead_limit)
{
    /// If there are several streams, then we merge them into one
    if (pipeline.getNumStreams() > 1)
    {
        /// Disable buffering when `read_in_order_use_virtual_row_per_block` is enabled, these optimizations are incompatible.
        /// Buffering would need to flush virtual rows, otherwise virtual rows lose their purpose while reading from the stream.
        /// But flushing a virtual row between every block effectively turns buffering into a no-op.
        ///
        /// Buffering combined with the initial virtual rows is fine: after `BufferChunksTransform`
        /// delivers a virtual row it does not read ahead until the merge actually demands data
        /// from that source, so buffering does not defeat the deferral of the sources behind
        /// virtual rows (and the prefetch window below keeps its meaning). Once the merge
        /// releases a source, buffering works for it as usual.
        bool use_virtual_row_per_block = apply_virtual_row_conversions && sort_settings.read_in_order_use_virtual_row_per_block;
        if (use_buffering && sort_settings.read_in_order_use_buffering && !use_virtual_row_per_block)
        {
            const size_t num_streams = pipeline.getNumStreams();
            std::shared_ptr<ReadInOrderReadAheadTracker> read_ahead_tracker;
            bool has_collation = std::ranges::any_of(result_sort_desc, [](const auto & column) { return column.collator != nullptr; });
            if (read_ahead_limit && !always_read_till_end && !has_collation && num_streams <= ReadInOrderReadAheadTracker::max_inputs)
                read_ahead_tracker = std::make_shared<ReadInOrderReadAheadTracker>(
                    num_streams, pipeline.getHeader(), result_sort_desc, read_ahead_limit, limit_ != 0);

            size_t next_input_index = 0;
            pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (!read_ahead_tracker || stream_type != QueryPipelineBuilder::StreamType::Main)
                    return std::make_shared<BufferChunksTransform>(header, sort_settings.max_block_size, sort_settings.max_block_bytes, limit_);

                chassert(next_input_index < num_streams);
                return std::make_shared<BufferChunksTransform>(
                    header, sort_settings.max_block_size, sort_settings.max_block_bytes, limit_, read_ahead_tracker, next_input_index++);
            });
        }

        auto transform = std::make_shared<MergingSortedTransform>(
            pipeline.getSharedHeader(),
            pipeline.getNumStreams(),
            result_sort_desc,
            sort_settings.max_block_size,
            /*max_block_size_bytes=*/0,
            /*max_dynamic_subcolumns*/std::nullopt,
            SortingQueueStrategy::Batch,
            limit_,
            always_read_till_end,
            /*out_row_sources_buf=*/ nullptr,
            /*use_average_block_sizes=*/ false,
            apply_virtual_row_conversions,
            /// Allow this many sources deferred behind virtual rows to read ahead in
            /// parallel, so that the merge does not serialize reads that previously
            /// ran concurrently. Bounds the number of concurrently open readers.
            /*virtual_row_prefetch_window=*/ pipeline.getNumThreads());

        pipeline.addTransform(std::move(transform));
    }
    else if (apply_virtual_row_conversions)
    {
        pipeline.addSimpleTransform(RemoveVirtualRowTransform::create);
    }
}

void SortingStep::mergeSorting(
    QueryPipelineBuilder & pipeline, const Settings & sort_settings, const SortDescription & result_sort_desc, UInt64 limit_, TopKThresholdTrackerPtr threshold_tracker, bool sort_totals)
{
    bool increase_sort_description_compile_attempts = !sort_totals;
    const size_t num_streams = sort_totals ? 1 : pipeline.getNumStreams();

    TemporaryDataOnDiskScopePtr tmp_data_on_disk = nullptr;
    if (auto data = Context::getGlobalContextInstance()->getSharedTempDataOnDisk())
        tmp_data_on_disk = data->childScope({
            .current_metric = CurrentMetrics::TemporaryFilesForSort,
            .bytes_compressed = ProfileEvents::ExternalSortCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalSortUncompressedBytes,
            .num_files = ProfileEvents::ExternalSortWritePart,
            .spilled_to_disk_operator = "sort"},
            sort_settings.temporary_files_buffer_size, sort_settings.temporary_files_codec);

    if (sort_settings.max_bytes_in_block_before_external_sort && tmp_data_on_disk == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary data storage for external sorting is not provided");

    pipeline.addSimpleTransform(
        [&, increase_sort_description_compile_attempts](
            const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) mutable -> ProcessorPtr
        {
            if ((stream_type == QueryPipelineBuilder::StreamType::Totals) != sort_totals)
                return nullptr;

            // For multiple FinishSortingTransform we need to count identical comparators only once per QueryPlan.
            // To property support min_count_to_compile_sort_description.
            bool increase_sort_description_compile_attempts_current = increase_sort_description_compile_attempts;

            if (increase_sort_description_compile_attempts)
                increase_sort_description_compile_attempts = false;

            return std::make_shared<MergeSortingTransform>(
                header,
                result_sort_desc,
                sort_settings.max_block_size,
                sort_settings.max_block_bytes,
                limit_,
                increase_sort_description_compile_attempts_current,
                sort_settings.max_bytes_before_remerge / num_streams,
                sort_settings.remerge_lowered_memory_bytes_ratio,
                sort_settings.max_bytes_in_block_before_external_sort / num_streams,
                sort_settings.max_bytes_in_query_before_external_sort,
                tmp_data_on_disk,
                sort_settings.min_free_disk_space, sort_settings.max_external_merge_fan_in, threshold_tracker);
        });
}

/// Checks `size_limits` on every stream of `stream_type`, each stream counting only its own rows and bytes.
static void addSizeLimitsChecking(
    QueryPipelineBuilder & pipeline, const SizeLimits & size_limits, QueryPipelineBuilder::StreamType stream_type)
{
    StreamLocalLimits limits;
    limits.mode = LimitsMode::LIMITS_CURRENT;
    limits.size_limits = size_limits;

    pipeline.addSimpleTransform(
        [&](const SharedHeader & header, QueryPipelineBuilder::StreamType type) -> ProcessorPtr
        {
            if (type != stream_type)
                return nullptr;

            return std::make_shared<LimitsCheckingTransform>(header, limits);
        });
}

void SortingStep::fullSortStreams(
    QueryPipelineBuilder & pipeline,
    const Settings & sort_settings,
    const SortDescription & result_sort_desc,
    const UInt64 limit_,
    const bool skip_partial_sort,
    TopKThresholdTrackerPtr threshold_tracker,
    const bool sort_totals)
{
    const auto sorted_stream_type = sort_totals ? QueryPipelineBuilder::StreamType::Totals : QueryPipelineBuilder::StreamType::Main;

    if (!skip_partial_sort || limit_)
    {
        auto threshold_collector = createThresholdCollector(threshold_tracker, pipeline.getHeader(), result_sort_desc, limit_);

        pipeline.addSimpleTransform(
            [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                if (stream_type != sorted_stream_type)
                    return nullptr;

                return std::make_shared<PartialSortingTransform>(header, result_sort_desc, limit_, threshold_tracker, threshold_collector);
            });

        addSizeLimitsChecking(pipeline, sort_settings.size_limits, sorted_stream_type);
    }

    mergeSorting(pipeline, sort_settings, result_sort_desc, limit_, threshold_tracker, sort_totals);
}

/// With all-constant keys every row ties, so a merge drains its inputs one after another, and a fan-out
/// that must push to all of its outputs before it consumes again cannot wait that out.
static bool allConstantMergeCanStall(const QueryPipelineBuilder & pipeline, const SortDescription & description)
{
    if (!sortDescriptionIsAllConstant(description, *pipeline.getSharedHeader()))
        return false;

    for (const auto & processor : pipeline.getProcessors())
        if (processor->requiresAllOutputsPushable())
            return true;

    return false;
}

void SortingStep::fullSort(
    QueryPipelineBuilder & pipeline,
    const SortDescription & result_sort_desc,
    const UInt64 limit_,
    QueryPipelineProcessorsCollector & collector,
    const BuildQueryPipelineSettings & build_settings,
    const bool skip_partial_sort)
{
    /// `max_rows_to_sort` and `max_bytes_to_sort` count the rows of every sorting stream. A sorting
    /// partitioned for a `LIMIT BY` keeps the meaning that they have in the plan without the partitions: they
    /// are checked on the input streams before any recent-keys filter drops a row, and not again on the sorts
    /// of the streams or the partitions. So a query exceeds them with and without the partitions alike, and
    /// `sort_overflow_mode = 'break'` stops the same input rows. A sorting that only finished the order of a
    /// read in order checks them nowhere, as the sorting of a read in order without the partitions does. A
    /// window keeps its partitions in every plan, so its partitions are checked.
    Settings streams_sort_settings = sort_settings;
    if (isPartitionedForLimitBy())
    {
        if (limit_by_input_order.empty() && sort_settings.size_limits.hasLimits())
            addSizeLimitsChecking(pipeline, sort_settings.size_limits, QueryPipelineBuilder::StreamType::Main);
        streams_sort_settings.size_limits = {};
    }

    /// An input of fewer streams than threads, such as a single file or `numbers`, is spread over all
    /// threads, as `parallelize_output_from_storages` does after a read, so that the sorts, the scatter and
    /// the partitions use them. Streams that come in an order would lose it, and disjoint streams their
    /// disjointness.
    if (isPartitionedForLimitBy() && limit_by_input_order.empty() && !skip_scatter_by_partition
        && pipeline.getNumStreams() < build_settings.max_threads)
        pipeline.resize(build_settings.max_threads);

    /// A sorting partitioned for a `LIMIT BY` sorts every input stream before the scatter, unless the streams
    /// come sorted, so that the scatter can count the first rows of every key (see
    /// `scatterByPartitionIfNeeded`). A stream read in a prefix of the sort order only sorts the rows that
    /// tie on the prefix, as the plan without the partitions does after its merge, so it holds the rows of
    /// one prefix value instead of all its rows. A filter that compares the rows by the order inside the
    /// groups drops rows before the sort of a stream, when it supports their types. Every partition then only
    /// merges the sorted pieces that it receives. Scattering before the sort would leave the rows that such a
    /// filter lets pass to the partitions of their keys, and a few heavy keys would leave a few partitions to
    /// sort most rows, for example when the rows arrive in the reverse of the sort order.
    ///
    /// The per-stream `LIMIT BY` hint, which needs an order that starts with the `LIMIT BY` columns, keeps
    /// the first rows of every group on every sorted stream by comparing neighbors. That costs less than the
    /// lookups of the filter in the scatter, which the scatter then skips. The `LIMIT BY` above limits every
    /// partition exactly, so the hint does not apply to the partitions.
    const bool scatters_sorted_streams = isPartitionedForLimitBy() && numScatterPartitions(pipeline) > 0;
    /// The filter before the sort and the scatter release the rows that they keep in chunks of the size of a
    /// read block, so that the sorts and the partitions get fewer, longer runs.
    const ChunkCoalescer::Target coalesce{.rows = sort_settings.max_block_size, .bytes = build_settings.preferred_block_size_bytes};
    if (scatters_sorted_streams && sortsStreamsBeforeScatter())
    {
        const RecentKeysFilters filters = recentKeysFilters();
        if (filters.before_sort)
            addRecentKeysFilterBeforeSort(pipeline, coalesce);
        if (limit_by_input_order.empty())
            fullSortStreams(
                pipeline,
                streams_sort_settings,
                result_sort_desc,
                /*limit_=*/ 0,
                /*skip_partial_sort=*/ false,
                /*threshold_tracker=*/ nullptr);
        else
            finishSorting(pipeline, limit_by_input_order, result_sort_desc, /*limit_=*/ 0);
        if (!filters.in_scatter)
        {
            /// `pushLimitByIntoSort` sets the hint only for `LIMIT BY` columns that lead the sort order.
            const auto sort_prefix = getCollationAwareSortPrefixInColumns(result_sort_desc, limit_by_columns, *input_headers.front());
            chassert(sort_prefix.size() == limit_by_columns.size());
            addPerStreamLimitBy(pipeline, sort_prefix);
        }
        sort_before_scatter_stage = collector.detachProcessors(static_cast<size_t>(SortingStage::SortBeforeScatter));
    }

    scatterByPartitionIfNeeded(pipeline, coalesce);
    scatter_stage = collector.detachProcessors(static_cast<size_t>(SortingStage::Scatter));

    fullSortStreams(
        pipeline, streams_sort_settings, result_sort_desc, limit_, skip_partial_sort || scatters_sorted_streams, threshold_tracker);

    if (!isPartitionedForLimitBy())
        addPerStreamLimitByIfNeeded(pipeline, result_sort_desc);

    /// A fixed-shard-count scatter must keep one sorted stream per shard: the join above pairs the shards
    /// of its two sides positionally, and the thread count is a per-side budget, not a shared contract.
    /// If there are several streams, then we merge them into one
    const bool merge_needed = scatter_partitions == 0 && pipeline.getNumStreams() > 1
        && (partition_by_description.empty() || pipeline.getNumThreads() == 1);
    if (merge_needed && !allConstantMergeCanStall(pipeline, result_sort_desc))
    {
        sorting_stage = collector.detachProcessors(static_cast<size_t>(SortingStage::Sort));
        auto transform = std::make_shared<MergingSortedTransform>(
            pipeline.getSharedHeader(),
            pipeline.getNumStreams(),
            result_sort_desc,
            sort_settings.max_block_size,
            /*max_block_size_bytes=*/0,
            /*max_dynamic_subcolumns*/std::nullopt,
            SortingQueueStrategy::Batch,
            limit_,
            always_read_till_end);
        if (threshold_tracker && limit_)
            transform->setTopKThresholdTracker(threshold_tracker, result_sort_desc.front().column_name, limit_);

        pipeline.addTransform(std::move(transform));
        merge_streams = collector.detachProcessors(static_cast<size_t>(SortingStage::MergeStreams));

    }
    else
    {
        if (apply_virtual_row_conversions)
            pipeline.addSimpleTransform(RemoveVirtualRowTransform::create);

        auto tail = collector.detachProcessors(static_cast<size_t>(SortingStage::Sort));
        sorting_stage.insert(sorting_stage.end(), tail.begin(), tail.end());

        if (merge_needed)
        {
            pipeline.resize(1);
            merge_streams = collector.detachProcessors(static_cast<size_t>(SortingStage::MergeStreams));
        }
    }
}

void SortingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    /// We consider that a caller has more information what type of sorting to apply.
    /// The type depends on constructor used to create sorting step.
    /// So we'll try to infer sorting to use only in case of Full sorting
    QueryPipelineProcessorsCollector collector(pipeline, this);

    if (type == Type::MergingSorted)
    {
        addPerStreamLimitByIfNeeded(pipeline, result_description);

        mergingSorted(pipeline, result_description, limit, limit);
        if (dataflow_cache_updater)
            pipeline.addSimpleTransform([&](const SharedHeader & header)
                                        { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });

        merge_streams = collector.detachProcessors(static_cast<size_t>(SortingStage::MergeStreams));
        return;
    }

    if (type == Type::FinishSorting)
    {
        bool need_finish_sorting = (prefix_description.size() < result_description.size());

        /// Do not apply `LIMIT BY` before the final sort order is known. Suffix sort
        /// keys can change which rows are first inside a `LIMIT BY` group.
        if (!need_finish_sorting)
            addPerStreamLimitByIfNeeded(pipeline, result_description);

        mergingSorted(pipeline, prefix_description, (need_finish_sorting ? 0 : limit), limit);

        merge_streams = collector.detachProcessors(static_cast<size_t>(SortingStage::MergeStreams));

        /// A window sorting that reuses the storage order (`query_plan_reuse_storage_ordering_for_window_functions`)
        /// has just merged the streams read in order into a single stream sorted by the prefix. Scatter it by the
        /// hash of the `PARTITION BY` columns, so that every window partition lands in one stream and the suffix
        /// sorting and the window functions run in parallel. Each output of a single scatter is a subsequence of
        /// its sorted input, so it stays sorted by the prefix without a merge after the scatter. Scattering the
        /// streams before the merge instead would need an order-preserving merge per shard, and such merges pull
        /// from their inputs selectively, which deadlocks against a scatter that must push to all its outputs.
        if (hasPartitions() && limit == 0)
        {
            scatterByPartitionIfNeeded(pipeline);
            scatter_stage = collector.detachProcessors(static_cast<size_t>(SortingStage::Scatter));
        }

        if (need_finish_sorting)
            finishSorting(pipeline, prefix_description, result_description, limit);

        if (dataflow_cache_updater)
            pipeline.addSimpleTransform([&](const SharedHeader & header)
                                        { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });

        finalizing = collector.detachProcessors(static_cast<size_t>(SortingStage::FinishSort));
        return;
    }

    if (type == Type::PartitionedFinishSorting)
    {
        /// The input is already partitioned upstream: the primary-key-range join sharding path
        /// (`convertToPartitionedFinishSorting`) feeds one pre-sorted stream per shard, so each stream only
        /// needs its sort suffix finished. No scatter is inserted here - an order-preserving scatter feeding
        /// the selective per-shard merge consumers can deadlock (see `optimizeParallelFullSortingMergeJoin`).
        bool need_finish_sorting = (prefix_description.size() < result_description.size());
        if (need_finish_sorting)
            finishSorting(pipeline, prefix_description, result_description, limit);

        addPerStreamLimitByIfNeeded(pipeline, result_description);

        if (dataflow_cache_updater)
            pipeline.addSimpleTransform([&](const SharedHeader & header)
                                        { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });

        finalizing = collector.detachProcessors(static_cast<size_t>(SortingStage::FinishSort));
        return;
    }

    fullSort(pipeline, result_description, limit, collector, build_settings);
    if (dataflow_cache_updater)
        pipeline.addSimpleTransform([&](const SharedHeader & header)
                                    { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });

    if (!merge_streams.empty())
    {
        auto tail = collector.detachProcessors(static_cast<size_t>(SortingStage::MergeStreams));
        merge_streams.insert(merge_streams.end(), tail.begin(), tail.end());
    }
    else
    {
        auto tail = collector.detachProcessors(static_cast<size_t>(SortingStage::Sort));
        sorting_stage.insert(sorting_stage.end(), tail.begin(), tail.end());
    }
}

void SortingStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    if (!prefix_description.empty())
    {
        settings.out << prefix << "Prefix sort description: ";
        dumpSortDescription(prefix_description, settings);
        settings.out << '\n';

        settings.out << prefix << "Result sort description: ";
        dumpSortDescription(result_description, settings);
        settings.out << '\n';
    }
    else
    {
        settings.out << prefix << "Sort description: ";
        dumpSortDescription(result_description, settings);
        settings.out << '\n';
    }

    if (limit)
        settings.out << prefix << "Limit " << limit << '\n';

    if (skip_scatter_by_partition)
        settings.out << prefix << "Skip scatter by partition: 1\n";

    if (!limit_by_columns.empty() && !(type == Type::FinishSorting && prefix_description.size() < result_description.size()))
    {
        settings.out << prefix << "Per-stream LIMIT BY columns: ";

        bool first = true;
        for (const auto & column : limit_by_columns)
        {
            if (!first)
                settings.out << ", ";
            first = false;

            settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column, settings.pretty_names) : column);
        }
        settings.out << '\n';

        settings.out << prefix << "Per-stream LIMIT BY length " << limit_by_group_length << '\n';

        if (limit_by_outer_limit)
            settings.out << prefix << "Per-stream LIMIT BY outer limit " << limit_by_outer_limit << '\n';
    }

    if (isPartitionedForLimitBy())
    {
        settings.out << prefix << "Partitioned for LIMIT BY columns: ";

        bool first = true;
        for (const auto & column : partition_by_description)
        {
            if (!first)
                settings.out << ", ";
            first = false;

            settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column.column_name, settings.pretty_names) : column.column_name);
        }
        settings.out << '\n';

        settings.out << prefix << "Partitioned for LIMIT BY length " << limit_by_group_limit_end << '\n';

        const RecentKeysFilters filters = recentKeysFilters();
        if (filters.before_sort)
            settings.out << prefix << "Recent keys filter before sort: 1\n";
        if (filters.in_scatter)
            settings.out << prefix << "Recent keys filter in scatter: 1\n";
    }
}

void SortingStep::describeActions(JSONBuilder::JSONMap & map) const
{
    if (!prefix_description.empty())
    {
        map.add("Prefix Sort Description", explainSortDescription(prefix_description));
        map.add("Result Sort Description", explainSortDescription(result_description));
    }
    else
        map.add("Sort Description", explainSortDescription(result_description));

    if (limit)
        map.add("Limit", limit);

    if (skip_scatter_by_partition)
        map.add("Skip scatter by partition", true);

    if (!limit_by_columns.empty() && !(type == Type::FinishSorting && prefix_description.size() < result_description.size()))
    {
        auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & column : limit_by_columns)
            columns_array->add(column);

        map.add("Per-stream LIMIT BY Columns", std::move(columns_array));
        map.add("Per-stream LIMIT BY Length", limit_by_group_length);

        if (limit_by_outer_limit)
            map.add("Per-stream LIMIT BY Outer Limit", limit_by_outer_limit);
    }

    if (isPartitionedForLimitBy())
    {
        auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & column : partition_by_description)
            columns_array->add(column.column_name);

        map.add("Partitioned for LIMIT BY Columns", std::move(columns_array));
        map.add("Partitioned for LIMIT BY Length", limit_by_group_limit_end);

        const RecentKeysFilters filters = recentKeysFilters();
        if (filters.before_sort)
            map.add("Recent keys filter before sort", true);
        if (filters.in_scatter)
            map.add("Recent keys filter in scatter", true);
    }
}

void SortingStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    sort_settings.updatePlanSettings(settings, version);
}

static constexpr UInt64 DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARTITIONED_SORTING = 6;
static constexpr UInt64 DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SORT_LIMIT = 8;

void SortingStep::serialize(Serialization & ctx) const
{
    if (type != Type::Full && type != Type::FinishSorting)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Serialization of SortingStep is implemented only for Full and FinishSorting");

    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARTITIONED_SORTING)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Serialization of SortingStep requires query plan serialization version >= {}; "
            "all nodes must run the same version", DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARTITIONED_SORTING);

    serializeSortDescription(result_description, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    serializeSortDescription(partition_by_description, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    /// `FinishSorting` arises in distributed plans when `applyOrder` sees the step's input is already
    /// sorted by a prefix (e.g. the output of a pushed-down window, or a ReadInOrder distributed read).
    /// The bits 2 and 4 are meaningful only for `FinishSorting` (the reader applies them only when the finish
    /// bit is set). The bit 8 marks a window sorting (`isWindowSorting`): the worker that optimizes the deserialized
    /// fragment again must apply the same restrictions of reading in order. A reader that does not know it ignores it.
    UInt8 flags = 0;
    if (type == Type::FinishSorting)
    {
        flags |= 1;
        if (use_buffering)
            flags |= 2;
        if (apply_virtual_row_conversions)
            flags |= 4;
    }
    if (is_window_sorting)
        flags |= 8;
    writeIntBinary(flags, ctx.out);

    if (type == Type::FinishSorting)
        serializeSortDescription(prefix_description, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    /// The limit matters for a distributed partial top-N: the sort runs on a worker below a
    /// sorted gather, and losing the limit would turn it into an unbounded full sort there.
    /// The field exists only since query plan serialization version 7; an older stream has no
    /// place for it, so throw for a bounded sort rather than send bytes the other side would
    /// misread (the deserialize side checks the same).
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SORT_LIMIT)
        writeVarUInt(limit, ctx.out);
    else if (limit != 0)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "A bounded sort in a distributed plan requires query plan serialization version >= {}; "
            "all nodes must run the same version", DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SORT_LIMIT);
}

QueryPlanStepPtr SortingStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "SortingStep must have one input stream");

    SortingStep::Settings sort_settings(ctx.settings);

    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARTITIONED_SORTING)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Deserialization of SortingStep requires query plan serialization version >= {}; "
            "all nodes must run the same version", DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARTITIONED_SORTING);

    SortDescription result_description;
    deserializeSortDescription(result_description, ctx.in, ctx.version, ctx.max_type_complexity);

    SortDescription partition_by_description;
    deserializeSortDescription(partition_by_description, ctx.in, ctx.version, ctx.max_type_complexity);

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    bool finish_sorting = flags & 1;
    bool use_buffering = flags & 2;
    bool apply_virtual_row_conversions = flags & 4;
    bool is_window_sorting = flags & 8;

    SortDescription prefix_description;
    if (finish_sorting)
        deserializeSortDescription(prefix_description, ctx.in, ctx.version, ctx.max_type_complexity);

    /// A stream older than version 7 has no limit field (see serialize).
    UInt64 limit = 0;
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SORT_LIMIT)
        readVarUInt(limit, ctx.in);

    std::unique_ptr<SortingStep> step;
    if (partition_by_description.empty())
        step = std::make_unique<SortingStep>(
            ctx.input_headers.front(), std::move(result_description), limit, std::move(sort_settings));
    else
        step = std::make_unique<SortingStep>(
            ctx.input_headers.front(), std::move(result_description), std::move(partition_by_description), limit, sort_settings);

    if (finish_sorting)
        step->convertToFinishSorting(std::move(prefix_description), use_buffering, apply_virtual_row_conversions);

    if (is_window_sorting)
        step->setWindowSorting();

    return step;
}

QueryPlanStepPtr SortingStep::clone() const
{
    /// Reconstructing another type as Full would silently drop its ordered-input contract.
    if (type != Type::Full)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone of SortingStep is implemented only for Full sorting");
    /// The merge-join scattered sort carries extra state (`scatter_partitions`, the skip
    /// flag) this reconstruction would drop.
    if (!partition_by_description.empty() && (is_sorting_for_merge_join || scatter_partitions > 0 || skip_scatter_by_partition))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Clone of a partitioned sorting with scatter state is not implemented for SortingStep");

    std::unique_ptr<SortingStep> cloned;
    if (partition_by_description.empty())
        cloned = std::make_unique<SortingStep>(
            input_headers.front(), result_description, limit, sort_settings, is_sorting_for_merge_join);
    else
        cloned = std::make_unique<SortingStep>(
            input_headers.front(), result_description, partition_by_description, limit, sort_settings);
    cloned->always_read_till_end = always_read_till_end;
    cloned->is_partial_top_n = is_partial_top_n;
    cloned->is_window_sorting = is_window_sorting;
    cloned->limit_by_group_limit_end = limit_by_group_limit_end;
    cloned->limit_by_input_order = limit_by_input_order;
    cloned->use_buffering = use_buffering;
    cloned->apply_virtual_row_conversions = apply_virtual_row_conversions;
    cloned->threshold_tracker = threshold_tracker;
    cloned->limit_by_columns = limit_by_columns;
    cloned->limit_by_group_length = limit_by_group_length;
    cloned->limit_by_group_offset = limit_by_group_offset;
    cloned->limit_by_outer_limit = limit_by_outer_limit;
    cloned->limit_by_always_read_till_end = limit_by_always_read_till_end;
    return cloned;
}

VectorWithMemoryTracking<size_t> SortingStep::getStepGroups() const
{
    return { static_cast<size_t>(SortingStage::Scatter),
        static_cast<size_t>(SortingStage::Sort),
        static_cast<size_t>(SortingStage::MergeStreams),
        static_cast<size_t>(SortingStage::FinishSort),
        static_cast<size_t>(SortingStage::SortBeforeScatter)
    };
}

String SortingStep::getStepGroupName(size_t group) const
{
    switch (static_cast<SortingStage>(group))
    {
        case SortingStage::Scatter: return "scatter by partition";
        case SortingStage::Sort: return "sorting";
        case SortingStage::MergeStreams: return "merge sorted streams";
        case SortingStage::FinishSort: return "finish sort";
        case SortingStage::SortBeforeScatter: return "sorting before scatter";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown SortingStage group {}", group);
}

void SortingStep::describePipeline(FormatSettings & settings) const
{
    if (type == Type::Full)
    {
        IQueryPlanStep::describePipeline(finalizing, settings);
        IQueryPlanStep::describePipeline(merge_streams, settings);
        IQueryPlanStep::describePipeline(sorting_stage, settings);
        IQueryPlanStep::describePipeline(scatter_stage, settings);
        IQueryPlanStep::describePipeline(sort_before_scatter_stage, settings);
    }
    else if (type == Type::MergingSorted)
    {
        IQueryPlanStep::describePipeline(merge_streams, settings);
    }
    else if (type == Type::FinishSorting)
    {
        IQueryPlanStep::describePipeline(finalizing, settings);
        IQueryPlanStep::describePipeline(scatter_stage, settings);
        IQueryPlanStep::describePipeline(merge_streams, settings);
    }
    else if (type == Type::PartitionedFinishSorting)
    {
        IQueryPlanStep::describePipeline(finalizing, settings);
    }
}

void registerSortingStep(QueryPlanStepRegistry & registry);
void registerSortingStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("Sorting", SortingStep::deserialize);
}

}
