#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/Pipe.h>
#include <Interpreters/Context.h>
#include <Processors/Chunk.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/MergeTreeReadersChain.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/PatchParts/RangesInPatchParts.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/FailPoint.h>
#include <Common/ThrottlerArray.h>
#include <Common/typeid_cast.h>
#include <base/sleep.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char merge_tree_sequential_source_sleep_before_read[];
    extern const char merge_tree_sequential_source_throw_in_constructor[];
}

namespace Setting
{
    extern const SettingsNonZeroUInt64 merge_tree_min_read_task_size;
    extern const SettingsNonZeroUInt64 apply_patch_parts_join_cache_buckets;
    extern const SettingsNonZeroUInt64 filesystem_prefetch_max_memory_usage;
    extern const SettingsUInt64 filesystem_prefetches_limit;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool cache_temporarily_for_merges;
    extern const MergeTreeSettingsBool force_read_through_cache_for_merges;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsNonZeroUInt64 merge_max_block_size;
    extern const MergeTreeSettingsUInt64 merge_max_block_size_bytes;
}

/// Lightweight (in terms of logic) stream for reading single part from
/// MergeTree, used for merges and mutations.
///
/// NOTE:
///  It doesn't filter out rows that are deleted with lightweight deletes.
///  Use createMergeTreeSequentialSource filter out those rows.
class MergeTreeSequentialSource final : public ISource
{
public:
    MergeTreeSequentialSource(
        SharedHeader result_header,
        MergeTreeSequentialSourceType type,
        const MergeTreeData & storage_,
        StorageSnapshotPtr storage_snapshot_,
        MergeTreeReadTaskInfoPtr read_task_info_,
        std::optional<MarkRanges> mark_ranges_,
        std::shared_ptr<std::atomic<size_t>> filtered_rows_count_,
        bool read_with_direct_io_,
        bool allow_remote_fs_prefetch,
        bool one_granule_per_block);

    ~MergeTreeSequentialSource() override;

    String getName() const override { return "MergeTreeSequentialSource"; }

    size_t getCurrentMark() const { return current_mark; }

    void prefetchBeginOfRange();

protected:
    Chunk generate() override;

private:
    void updateRowsToRead(size_t mark_number);

    /// Drops the rows of `columns` whose part-local offset — `begin` for the first row —
    /// is set in the task's `delete_bitmap`. Returns the surviving row count.
    size_t applyDeleteBitmapFilter(Columns & columns, UInt64 begin, size_t num_rows);

    const MergeTreeData & storage;
    StorageSnapshotPtr storage_snapshot;
    MergeTreeReadTaskInfoPtr read_task_info;

    LoggerPtr log = getLogger("MergeTreeSequentialSource");

    MarkRanges mark_ranges;
    std::vector<MarkRanges> patch_ranges;
    std::shared_ptr<MarkCache> mark_cache;

    MergeTreeReadTask::Readers readers;
    MergeTreeReadersChain readers_chain;
    PatchJoinCachePtr patch_join_cache;

    /// Counter of rows filtered out by this source (rows of a projection part
    /// whose parent rows were dropped by the merge).
    std::shared_ptr<std::atomic<size_t>> filtered_rows_count;

    /// Should read using direct IO
    bool read_with_direct_io;

    /// Current mark at which we stop reading
    size_t current_mark = 0;

    /// Number of rows to read from current mark
    size_t current_rows_to_read = 0;

    /// End of the mark range that the reader reads
    size_t current_range_end = 0;

    /// A block takes the granules of the range while they fit, and it is at least one granule
    size_t full_granule_rows = 0;
    size_t max_block_size_rows = 0;
    size_t max_block_size_bytes = 0;
    std::unique_ptr<MergeTreeBlockSizePredictor> size_predictor;

    /// Closes readers and unlock part locks
    void finish();
};

MergeTreeSequentialSource::MergeTreeSequentialSource(
    SharedHeader result_header,
    MergeTreeSequentialSourceType type,
    const MergeTreeData & storage_,
    StorageSnapshotPtr storage_snapshot_,
    MergeTreeReadTaskInfoPtr read_task_info_,
    std::optional<MarkRanges> mark_ranges_,
    std::shared_ptr<std::atomic<size_t>> filtered_rows_count_,
    bool read_with_direct_io_,
    bool allow_remote_fs_prefetch,
    bool one_granule_per_block)
    : ISource(std::move(result_header))
    , storage(storage_)
    , storage_snapshot(std::move(storage_snapshot_))
    , read_task_info(std::move(read_task_info_))
    , mark_ranges(std::move(mark_ranges_).value_or(MarkRanges{MarkRange(0, read_task_info->data_part_info->getMarksCount())}))
    , mark_cache(storage.getContext()->getMarkCache())
    , filtered_rows_count(std::move(filtered_rows_count_))
    , read_with_direct_io(read_with_direct_io_)
{
    const auto data_part = read_task_info->data_part_info->getDataPart();
    /// This source is only used for background merges/mutations, never the stateless-worker read
    /// path, so the concrete part is always present. Assert it so a future misuse that routes a
    /// borrowed part here fails loudly instead of dereferencing nullptr below.
    chassert(data_part);
    const auto & columns_to_read = read_task_info->task_columns.columns;

    /// Print column name but don't pollute logs in case of many columns.
    if (columns_to_read.size() == 1)
        LOG_DEBUG(log, "Reading {} marks from part {}, total {} rows starting from the beginning of the part, column {}",
            data_part->getMarksCount(), data_part->name, data_part->rows_count, columns_to_read.front().name);
    else
        LOG_DEBUG(log, "Reading {} marks from part {}, total {} rows starting from the beginning of the part",
            data_part->getMarksCount(), data_part->name, data_part->rows_count);

    /// Note, that we don't check setting collaborate_with_coordinator presence, because this source
    /// is only used in background merges.
    addTotalRowsApprox(data_part->rows_count);

    if (!read_task_info->patch_parts.empty())
    {
        size_t merge_tree_min_read_task_size = storage.getContext()->getSettingsRef()[Setting::merge_tree_min_read_task_size];
        RangesInPatchParts ranges_in_patch_parts(merge_tree_min_read_task_size);

        ranges_in_patch_parts.addPart(data_part, read_task_info->patch_parts, mark_ranges);
        ranges_in_patch_parts.optimize();

        patch_ranges = ranges_in_patch_parts.getRanges(data_part, read_task_info->patch_parts, mark_ranges);
        patch_join_cache = std::make_shared<PatchJoinCache>(storage.getContext()->getSettingsRef()[Setting::apply_patch_parts_join_cache_buckets]);
        patch_join_cache->init(ranges_in_patch_parts.getRanges());
    }

    const auto & context = storage.getContext();
    ReadSettings read_settings = context->getReadSettings();
    setMergeCachePolicy(read_settings, *storage.getSettings());

    if (!allow_remote_fs_prefetch)
        read_settings.remote_fs_settings.prefetch = false;

    /// It does not make sense to use pthread_threadpool for background merges/mutations
    /// And also to preserve backward compatibility
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
    if (read_with_direct_io)
        read_settings.local_fs_settings.direct_io_threshold = 1;

    /// Configure throttling
    switch (type)
    {
        case Mutation:
            addThrottler(read_settings.remote_throttler, context->getMutationsThrottler());
            addThrottler(read_settings.local_throttler, context->getMutationsThrottler());
            break;
        case Merge:
            addThrottler(read_settings.remote_throttler, context->getMergesThrottler());
            addThrottler(read_settings.local_throttler, context->getMergesThrottler());
            break;
    }

    /// One set of readers reads all ranges of this source.
    MarkRangesPtr read_request_map;
    std::vector<MarkRangesPtr> patch_read_request_maps;
    if (read_settings.reader_executor.enabled)
    {
        read_request_map = std::make_shared<const MarkRanges>(mark_ranges);
        for (const auto & ranges : patch_ranges)
            patch_read_request_maps.push_back(std::make_shared<const MarkRanges>(ranges));
    }

    MergeTreeReadTask::Extras extras =
    {
        .mark_cache = mark_cache.get(),
        .patch_join_cache = patch_join_cache.get(),
        .reader_settings = MergeTreeReaderSettings::createForMergeMutation(std::move(read_settings)),
        .storage_snapshot = storage_snapshot,
    };

    readers = MergeTreeReadTask::createReaders(read_task_info, extras, mark_ranges, patch_ranges, read_request_map, patch_read_request_maps);

    if (!readers.prewhere.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sequential source doesn't support PREWHERE");

    auto counters = std::make_shared<ReadStepPerformanceCounters>();

    MergeTreeRangeReader range_reader(readers.main.get(), {}, nullptr, counters, true, readers.main->canReadIncompleteGranules());
    readers_chain = MergeTreeReadersChain{{std::move(range_reader)}, readers.patches};

    /// Compact parts have no sizes of columns to estimate the size of a block from
    if (!one_granule_per_block && !read_task_info->data_part_info->isCompactPart())
    {
        const auto storage_settings = storage.getSettings();
        full_granule_rows = (*storage_settings)[MergeTreeSetting::index_granularity];
        max_block_size_rows = (*storage_settings)[MergeTreeSetting::merge_max_block_size];
        max_block_size_bytes = (*storage_settings)[MergeTreeSetting::merge_max_block_size_bytes];
    }

    if (max_block_size_bytes)
    {
        Block sample_block_from_part;
        for (const auto & column : read_task_info->task_columns.columns)
        {
            if (auto column_in_part = read_task_info->data_part_info->tryGetColumnForTable(column.name, storage_snapshot->metadata->getColumns()))
                sample_block_from_part.insert(ColumnWithTypeAndName(column_in_part->type->createColumn(), column_in_part->type, column_in_part->name));
        }

        size_predictor = std::make_unique<MergeTreeBlockSizePredictor>(
            read_task_info->data_part_info,
            sample_block_from_part.getNames(),
            sample_block_from_part,
            storage_snapshot->metadata,
            /*allow_subcolumns_sizes_calculation=*/ false);
    }

    /// Reading may start at a non-zero mark, so track the actual first mark
    if (!mark_ranges.empty())
        current_mark = mark_ranges.front().begin;
    updateRowsToRead(current_mark);

    /// Used in tests to fail building a pipeline that reads several parts after its first source was created.
    fiu_do_on(FailPoints::merge_tree_sequential_source_throw_in_constructor,
    {
        if (read_task_info->part_index_in_query > 0)
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the constructor of the source of part {}", data_part->name);
    });
}

void MergeTreeSequentialSource::prefetchBeginOfRange()
{
    if (!read_task_info->data_part_info->getDataPart()->isEmpty())
        readers.main->prefetchBeginOfRange(Priority{});
}

void MergeTreeSequentialSource::updateRowsToRead(size_t mark_number)
{
    const auto & index_granularity = read_task_info->data_part_info->getIndexGranularity();
    if (mark_number < index_granularity.getMarksCountWithoutFinal())
        current_rows_to_read = index_granularity.getMarkRows(mark_number);
}

Chunk MergeTreeSequentialSource::generate()
try
{
    const auto & index_granularity = read_task_info->data_part_info->getIndexGranularity();
    if (current_mark >= index_granularity.getMarksCountWithoutFinal())
    {
        finish();
        return {};
    }

    if (isCancelled())
        return {};

    /// Used in tests to emulate a merge whose single reading step is very slow
    /// (e.g. applying huge patch parts), to check that shutdown does not wait for it.
    fiu_do_on(FailPoints::merge_tree_sequential_source_sleep_before_read, { sleepForSeconds(10); });

    if (readers_chain.isCurrentRangeFinished() && !mark_ranges.empty())
    {
        /// past a gap between ranges the reader resumes at the next range, not at the next mark
        if (current_mark < mark_ranges.front().begin)
        {
            current_mark = mark_ranges.front().begin;
            updateRowsToRead(current_mark);
        }
        current_range_end = mark_ranges.front().end;
    }

    if (size_predictor)
        size_predictor->startBlock();

    const size_t max_rows = size_predictor
        ? std::min(max_block_size_rows, size_predictor->estimateNumRows(max_block_size_bytes))
        : max_block_size_rows;
    const size_t last_mark = std::min(current_range_end, index_granularity.getMarksCountWithoutFinal());

    /// A granule with less than `index_granularity` rows is limited by `index_granularity_bytes`, so its rows are wide.
    /// It is read alone: the writer sizes granules by the average row of a block, and in a block that also has narrow rows
    /// the granules with the wide rows would exceed `index_granularity_bytes`.
    size_t rows_to_read = current_rows_to_read;
    size_t end_mark = current_mark + 1;
    const bool can_take_more_granules = index_granularity.getMarkRows(current_mark) >= full_granule_rows;
    for (; can_take_more_granules && end_mark < last_mark; ++end_mark)
    {
        const size_t rows_in_mark = index_granularity.getMarkRows(end_mark);
        if (rows_in_mark < full_granule_rows || rows_to_read + rows_in_mark > max_rows)
            break;
        rows_to_read += rows_in_mark;
    }

    auto read_result = readers_chain.read(rows_to_read, mark_ranges, patch_ranges);
    if (!read_result.num_rows)
        return {};

    if (read_result.num_rows > rows_to_read)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Read {} rows, more than requested to read: {}", read_result.num_rows, rows_to_read);

    const UInt64 chunk_first_row
        = index_granularity.getMarkStartingRow(current_mark) + index_granularity.getMarkRows(current_mark) - current_rows_to_read;

    size_t rows_left = read_result.num_rows;
    while (current_mark < end_mark && rows_left >= current_rows_to_read)
    {
        rows_left -= current_rows_to_read;
        ++current_mark;
        updateRowsToRead(current_mark);
    }
    current_rows_to_read -= rows_left;

    const auto & result_header = getPort().getHeader();
    const auto & reader_header = readers_chain.getSampleBlock();

    if (size_predictor)
        size_predictor->update(reader_header, read_result.columns, read_result.num_rows);

    size_t num_result_rows = read_result.num_rows;

    /// Rows of a projection part whose parent rows were dropped by the merge are filtered out.
    /// Empty filter means that all rows survive.
    IColumn::Filter parent_rows_filter;

    Columns result_columns;
    result_columns.reserve(result_header.columns());

    for (size_t i = 0; i < result_header.columns(); ++i)
    {
        const auto & name = result_header.safeGetByPosition(i).name;
        auto pos = reader_header.getPositionByName(name);
        auto & result_column = result_columns.emplace_back(std::move(read_result.columns[pos]));

        /// `_parent_part_offset` of projection parts of different parent parts has to point to the merged parent part.
        /// If the parent merge concatenates the parent parts, the offset is shifted by the part's starting offset,
        /// otherwise it is translated by `merged_part_offsets`. A merge of the temporary parts of one rebuilt projection
        /// has no `merged_part_offsets`: their offsets already point to the new parent part.
        if (read_task_info->merged_part_offsets && read_task_info->data_part_info->isProjectionPart() && name == "_parent_part_offset")
        {
            chassert(read_task_info->merged_part_offsets->isFinalized());

            /// `convertToFullColumnIfSparse` on a non-sparse column returns `getPtr()`, which shares
            /// the same column. We then need unique ownership to mutate the offset data below, so
            /// route through `IColumn::mutate`, which clones when shared and is a no-op otherwise.
            /// Hold the mutable pointer locally so the `assert_cast` below can produce a non-const reference.
            auto mutable_column = IColumn::mutate(result_column->convertToFullColumnIfSparse());
            auto & offset_data = assert_cast<ColumnUInt64 &>(*mutable_column).getData();
            if (isConcatenatedPartOffsets(read_task_info->merged_part_offsets))
            {
                for (auto & offset : offset_data)
                    offset += read_task_info->part_starting_offset_in_query;
            }
            else if (const auto * offsets_with_drops = typeid_cast<const MergedPartOffsetsWithDrops *>(read_task_info->merged_part_offsets.get()))
            {
                size_t num_filtered = 0;
                parent_rows_filter.assign(offset_data.size(), static_cast<UInt8>(1));

                for (size_t row = 0; row < offset_data.size(); ++row)
                {
                    auto new_offset = offsets_with_drops->tryGetNewOffset(read_task_info->part_index_in_query, offset_data[row]);
                    if (new_offset)
                    {
                        offset_data[row] = *new_offset;
                    }
                    else
                    {
                        parent_rows_filter[row] = 0;
                        ++num_filtered;
                    }
                }

                if (num_filtered == 0)
                    parent_rows_filter.clear();
                else
                    num_result_rows -= num_filtered;
            }
            else
            {
                const auto & offsets = assert_cast<const MergedPartOffsets &>(*read_task_info->merged_part_offsets);
                for (auto & offset : offset_data)
                    offset = offsets[read_task_info->part_index_in_query, offset];
            }
            result_column = std::move(mutable_column);
        }

        /// `shrinkToFit` reallocates the column's data. Go through `IColumn::mutate` so a shared
        /// column is cloned first: mutating a column still referenced elsewhere is a use-after-free hazard.
        auto mutable_column = IColumn::mutate(std::move(result_column));
        mutable_column->shrinkToFit();
        result_column = std::move(mutable_column);
    }

    if (!parent_rows_filter.empty())
    {
        for (auto & result_column : result_columns)
            result_column = result_column->filter(parent_rows_filter, num_result_rows);

        if (filtered_rows_count)
            *filtered_rows_count += read_result.num_rows - num_result_rows;
    }

    if (read_task_info->delete_bitmap && !read_task_info->delete_bitmap->empty())
        num_result_rows = applyDeleteBitmapFilter(result_columns, chunk_first_row, num_result_rows);

    /// NOTE: this chunk may have zero rows if all rows were filtered out,
    /// but it must be returned anyway because an empty chunk finishes the source.
    auto result = Chunk(std::move(result_columns), num_result_rows);
    /// Part level is useful for next step for merging non-merge tree table
    bool add_part_level = storage.merging_params.mode != MergeTreeData::MergingParams::Ordinary;

    if (add_part_level)
        result.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(read_task_info->data_part_info->getPartInfo().level));

    return result;
}
catch (...)
{
    /// Suspicion of the broken part. A part is added to the queue for verification.
    if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
        read_task_info->data_part_info->reportBroken();
    throw;
}

size_t MergeTreeSequentialSource::applyDeleteBitmapFilter(Columns & columns, UInt64 begin, size_t num_rows)
{
    IColumn::Filter filter(num_rows, 1);
    const size_t dead = read_task_info->delete_bitmap->clearInFilter(begin, num_rows, filter.data());
    if (dead == 0)
        return num_rows;

    const size_t kept = num_rows - dead;
    for (auto & column : columns)
        column = column->filter(filter, kept);
    return kept;
}

void MergeTreeSequentialSource::finish()
{
    /** Close the files (before destroying the object).
     * When many sources are created, but simultaneously reading only a few of them,
     * buffers don't waste memory.
     */
    readers = {};
    read_task_info.reset();
    size_predictor.reset();
}

MergeTreeSequentialSource::~MergeTreeSequentialSource() = default;


Pipe createMergeTreeSequentialSource(
    MergeTreeSequentialSourceType type,
    const MergeTreeData & storage,
    const StorageSnapshotPtr & storage_snapshot,
    RangesInDataPart data_part,
    AlterConversionsPtr alter_conversions,
    MergedPartOffsetsPtr merged_part_offsets,
    Names columns_to_read,
    std::optional<MarkRanges> mark_ranges,
    std::shared_ptr<std::atomic<size_t>> filtered_rows_count,
    bool apply_deleted_mask,
    bool read_with_direct_io,
    bool allow_remote_fs_prefetch,
    bool one_granule_per_block)
{
    auto info = std::make_shared<MergeTreeReadTaskInfo>();
    info->alter_conversions = std::move(alter_conversions);
    info->data_part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(std::move(data_part.data_part), info->alter_conversions);
    info->merged_part_offsets = std::move(merged_part_offsets);
    info->part_index_in_query = data_part.part_index_in_query;
    info->part_starting_offset_in_query = data_part.part_starting_offset_in_query;
    info->delete_bitmap = std::move(data_part.delete_bitmap);
    info->const_virtual_fields.emplace("_part_index", info->part_index_in_query);
    info->const_virtual_fields.emplace("_part_starting_offset", info->part_starting_offset_in_query);
    /// No `SAMPLE` clause reaches this path, so the sample factor is 1 - the same value
    /// `ReadFromMergeTree` publishes for a query without `SAMPLE`.
    info->const_virtual_fields.emplace("_sample_factor", 1.0);
    /// `_table` and `_database` are constant per table, the same way `ReadFromMergeTree` publishes them.
    info->const_virtual_fields.emplace("_table", storage.getStorageID().getTableName());
    info->const_virtual_fields.emplace("_database", storage.getStorageID().getDatabaseName());

    /// The part might have some rows masked by lightweight deletes
    bool has_lightweight_delete = info->data_part_info->hasLightweightDelete() || info->alter_conversions->hasLightweightDelete();
    const bool need_to_filter_deleted_rows = apply_deleted_mask && has_lightweight_delete && !info->data_part_info->getPartInfo().isPatch();
    const bool has_filter_column = std::ranges::find(columns_to_read, RowExistsColumn::name) != columns_to_read.end();

    if (need_to_filter_deleted_rows)
    {
        if (!has_filter_column)
            columns_to_read.push_back(RowExistsColumn::name);

        info->mutation_steps.push_back(createLightweightDeleteStep(!has_filter_column));
    }

    auto result_header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(columns_to_read));
    const auto & info_for_reader = *info->data_part_info;

    info->task_columns = getReadTaskColumnsForMerge(info_for_reader, storage_snapshot, columns_to_read, info->mutation_steps);
    info->task_columns.moveAllColumnsFromPrewhere();

    if (info->alter_conversions->hasPatches())
    {
        auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader).withSubcolumns();
        auto all_read_columns = info->task_columns.getAllColumnNames();
        auto all_read_columns_list = storage_snapshot->getColumnsByNames(options, all_read_columns);
        info->patch_parts = info->alter_conversions->getPatchesForColumns(all_read_columns_list, need_to_filter_deleted_rows);

        addPatchPartsColumns(
            info->task_columns,
            info_for_reader,
            storage_snapshot,
            /*index_read_tasks*/ {},
            options,
            info->patch_parts,
            all_read_columns,
            need_to_filter_deleted_rows);
    }

    auto column_part_source = std::make_shared<MergeTreeSequentialSource>(
        std::move(result_header),
        type,
        storage,
        storage_snapshot,
        std::move(info),
        std::move(mark_ranges),
        filtered_rows_count,
        read_with_direct_io,
        allow_remote_fs_prefetch,
        one_granule_per_block);

    Pipe pipe(std::move(column_part_source));

    /// Add filtering step that discards deleted rows
    if (need_to_filter_deleted_rows)
    {
        pipe.addSimpleTransform([filtered_rows_count, has_filter_column](const SharedHeader & header)
        {
            return std::make_shared<FilterTransform>(
                header, nullptr, RowExistsColumn::name, !has_filter_column, false, filtered_rows_count);
        });
    }

    return pipe;
}

/// A Query Plan step to read from a single Merge Tree part
/// using Merge Tree Sequential Source (which reads strictly sequentially in a single thread).
/// This step is used for mutations because the usual reading is too tricky.
/// Previously, sequential reading was achieved by changing some settings like max_threads,
/// however, this approach lead to data corruption after some new settings were introduced.
class ReadFromPart final : public ISourceStep
{
public:
    ReadFromPart(
        MergeTreeSequentialSourceType type_,
        const MergeTreeData & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        RangesInDataPart data_part_,
        AlterConversionsPtr alter_conversions_,
        MergedPartOffsetsPtr merged_part_offsets_,
        Names columns_to_read_,
        std::shared_ptr<std::atomic<size_t>> filtered_rows_count_,
        bool apply_deleted_mask_,
        std::optional<ActionsDAG> filter_,
        bool read_with_direct_io_,
        bool allow_remote_fs_prefetch_,
        bool one_granule_per_block_,
        ContextPtr context_,
        LoggerPtr log_)
        : ISourceStep(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns_to_read_)))
        , type(type_)
        , storage(storage_)
        , storage_snapshot(storage_snapshot_)
        , data_part(std::move(data_part_))
        , alter_conversions(std::move(alter_conversions_))
        , merged_part_offsets(std::move(merged_part_offsets_))
        , columns_to_read(std::move(columns_to_read_))
        , filtered_rows_count(std::move(filtered_rows_count_))
        , apply_deleted_mask(apply_deleted_mask_)
        , filter(std::move(filter_))
        , read_with_direct_io(read_with_direct_io_)
        , allow_remote_fs_prefetch(allow_remote_fs_prefetch_)
        , one_granule_per_block(one_granule_per_block_)
        , context(std::move(context_))
        , log(log_)
    {
    }

    [[nodiscard]] String getName() const override { return fmt::format("ReadFromPart({})", data_part.data_part->name); }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        std::optional<MarkRanges> mark_ranges;

        const auto & metadata_snapshot = storage_snapshot->metadata;
        if (filter && metadata_snapshot->hasPrimaryKey())
        {
            const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
            ActionsDAGWithInversionPushDown filter_dag(filter->getOutputs().front(), context, /* boolean_context */ true);
            KeyCondition key_condition(filter_dag, context, primary_key);
            LOG_DEBUG(log, "Key condition: {}", key_condition.toString());

            if (!key_condition.alwaysFalse())
                mark_ranges = MergeTreeDataSelectExecutor::markRangesFromPKRange(
                    data_part,
                    metadata_snapshot,
                    key_condition,
                    /*part_offset_condition=*/nullptr,
                    /*total_offset_condition=*/nullptr,
                    /*exact_ranges=*/nullptr,
                    /*pk_to_minmax_slot=*/nullptr,
                    context->getSettingsRef(),
                    log);

            if (mark_ranges && mark_ranges->empty())
            {
                pipeline.init(Pipe(std::make_unique<NullSource>(output_header)));
                return;
            }
        }

        auto source = createMergeTreeSequentialSource(type,
            storage,
            storage_snapshot,
            data_part,
            alter_conversions,
            merged_part_offsets,
            columns_to_read,
            std::move(mark_ranges),
            filtered_rows_count,
            apply_deleted_mask,
            read_with_direct_io,
            allow_remote_fs_prefetch,
            one_granule_per_block);

        pipeline.init(Pipe(std::move(source)));
    }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromPart>(
            type,
            storage,
            storage_snapshot,
            data_part,
            alter_conversions,
            merged_part_offsets,
            columns_to_read,
            filtered_rows_count,
            apply_deleted_mask,
            filter.has_value() ? std::make_optional(filter->clone()) : std::nullopt,
            read_with_direct_io,
            allow_remote_fs_prefetch,
            one_granule_per_block,
            context,
            log);
    }

private:
    const MergeTreeSequentialSourceType type;
    const MergeTreeData & storage;
    const StorageSnapshotPtr storage_snapshot;
    const RangesInDataPart data_part;
    const AlterConversionsPtr alter_conversions;
    const MergedPartOffsetsPtr merged_part_offsets;
    const Names columns_to_read;
    const std::shared_ptr<std::atomic<size_t>> filtered_rows_count;
    const bool apply_deleted_mask;
    const std::optional<ActionsDAG> filter;
    const bool read_with_direct_io;
    const bool allow_remote_fs_prefetch;
    const bool one_granule_per_block;
    const ContextPtr context;
    const LoggerPtr log;
};

void createReadFromPartStep(
    MergeTreeSequentialSourceType type,
    QueryPlan & plan,
    const MergeTreeData & storage,
    const StorageSnapshotPtr & storage_snapshot,
    RangesInDataPart data_part,
    AlterConversionsPtr alter_conversions,
    MergedPartOffsetsPtr merged_part_offsets,
    Names columns_to_read,
    std::shared_ptr<std::atomic<size_t>> filtered_rows_count,
    bool apply_deleted_mask,
    std::optional<ActionsDAG> filter,
    bool read_with_direct_io,
    bool allow_remote_fs_prefetch,
    bool one_granule_per_block,
    ContextPtr context,
    LoggerPtr log)
{
    auto reading = std::make_unique<ReadFromPart>(
        type,
        storage,
        storage_snapshot,
        std::move(data_part),
        std::move(alter_conversions),
        std::move(merged_part_offsets),
        std::move(columns_to_read),
        filtered_rows_count,
        apply_deleted_mask,
        std::move(filter),
        read_with_direct_io,
        allow_remote_fs_prefetch,
        one_granule_per_block,
        std::move(context),
        log);

    plan.addStep(std::move(reading));
}

void prefetchMergeTreeSequentialSources(const QueryPipeline & pipeline)
{
    for (const auto & processor : pipeline.getProcessors())
        if (auto * source = typeid_cast<MergeTreeSequentialSource *>(processor.get()))
            source->prefetchBeginOfRange();
}

bool canPrefetchInMergeOrMutation(
    const MergeTreeData & storage,
    const MergeTreeData::DataPartsVector & parts,
    const Names & columns_to_read,
    const ContextPtr & task_context)
{
    const auto & settings = task_context->getSettingsRef();

    const size_t prefetches_limit = settings[Setting::filesystem_prefetches_limit];
    if (prefetches_limit && parts.size() * columns_to_read.size() > prefetches_limit)
        return false;

    const size_t buffer_size = storage.getContext()->getReadSettings().remote_fs_settings.buffer_size;
    size_t estimated_memory = 0;
    for (const auto & part : parts)
    {
        for (const auto & column : columns_to_read)
        {
            /// 0 if unknown, e.g. in a Compact part.
            const size_t column_size = part->getColumnSize(column).data_compressed;
            estimated_memory += 2 * (column_size ? std::min<size_t>(column_size, buffer_size) : buffer_size);
        }
    }

    return estimated_memory <= settings[Setting::filesystem_prefetch_max_memory_usage];
}

void setMergeCachePolicy(ReadSettings & read_settings, const MergeTreeSettings & storage_settings)
{
    const bool read_if_exists_otherwise_bypass = !storage_settings[MergeTreeSetting::force_read_through_cache_for_merges];
    read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = read_if_exists_otherwise_bypass;
    read_settings.filesystem_cache_settings.cache_temporarily
        = read_if_exists_otherwise_bypass && storage_settings[MergeTreeSetting::cache_temporarily_for_merges];
#if ENABLE_DISTRIBUTED_CACHE
    read_settings.distributed_cache_settings.read_if_exists_otherwise_bypass = read_if_exists_otherwise_bypass;
#endif
}

static ReadSettings getMergeOrMutationReadSettings(
    const ContextPtr & context, const MergeTreeSettings & storage_settings, const ThrottlerPtr & throttler)
{
    ReadSettings read_settings = context->getReadSettings();
    setMergeCachePolicy(read_settings, storage_settings);
    /// Like the column reads of merges and mutations: a read through `mmap` does not pass the throttler.
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
    addThrottler(read_settings.remote_throttler, throttler);
    addThrottler(read_settings.local_throttler, throttler);
    return read_settings;
}

ReadSettings getMergeReadSettings(const ContextPtr & context, const MergeTreeSettings & storage_settings)
{
    return getMergeOrMutationReadSettings(context, storage_settings, context->getMergesThrottler());
}

ReadSettings getMutationReadSettings(const ContextPtr & context, const MergeTreeSettings & storage_settings)
{
    return getMergeOrMutationReadSettings(context, storage_settings, context->getMutationsThrottler());
}

}
