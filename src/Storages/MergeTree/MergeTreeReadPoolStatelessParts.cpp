#include <Storages/MergeTree/MergeTreeReadPoolStatelessParts.h>

#include <Common/filesystemHelpers.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Interpreters/Context.h>
#include <Disks/IDisk.h>
#include <Disks/SingleDiskVolume.h>
#include <Storages/MergeTree/BorrowedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/DeserializationPrefixesCache.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeDataPartWide.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityAdaptive.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

#include <filesystem>

namespace fs = std::filesystem;

namespace DB
{

namespace Setting
{
    extern const SettingsBool merge_tree_determine_task_size_by_prewhere_columns;
    extern const SettingsUInt64 merge_tree_min_bytes_per_task_for_remote_reading;
    extern const SettingsNonZeroUInt64 merge_tree_min_read_task_size;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

MergeTreeReadPoolStatelessParts::MergeTreeReadPoolStatelessParts(
    ReadFromPartsInfo read_from_parts_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const FilterDAGInfoPtr & row_level_filter_,
    const PrewhereInfoPtr & prewhere_info_,
    const ExpressionActionsSettings & actions_settings_,
    const MergeTreeReaderSettings & reader_settings_,
    const Names & column_names_,
    const PoolSettings & settings_,
    const MergeTreeReadTask::BlockSizeParams & params_,
    const ContextPtr & context_)
    : MergeTreeReadPool(
          /*parts_=*/ {},
          /*mutations_snapshot_=*/ nullptr,
          /*shared_virtual_fields_=*/ {},
          /*index_read_tasks_=*/ {},
          storage_snapshot_,
          row_level_filter_,
          prewhere_info_,
          actions_settings_,
          reader_settings_,
          column_names_,
          settings_,
          params_,
          context_,
          /*updater_=*/ nullptr)
    , read_from_parts_info(std::move(read_from_parts_info_))
    , requested_columns(storage_snapshot_->getSampleBlockForColumns(column_names_).getNamesAndTypesList())
    , storage_settings(read_from_parts_info.buildStorageSettings())
    , min_marks_per_task(
          std::max<size_t>(context_->getSettingsRef()[Setting::merge_tree_min_read_task_size], settings_.min_marks_for_concurrent_read))
    , per_part_min_marks_per_task(read_from_parts_info.parts.size())
    , part_info_built(read_from_parts_info.parts.size())
    , per_part_task_infos(read_from_parts_info.parts.size())
{
    is_part_on_remote_disk.assign(read_from_parts_info.parts.size(), read_from_parts_info.disk->isRemote());
    /// The parts belong to no table, so the columns cache is not used for them, and the cuts of the
    /// tasks need not be aligned to its stripes.
    columns_cache_stripe_marks.assign(read_from_parts_info.parts.size(), 0);
    fillPerThreadInfoForBorrowedParts(pool_settings.threads);
}

/// Right now the same as MergeTreeReadPool::fillPerThreadInfo, except that the marks of a part come
/// from the description instead of from a RangesInDataPart.
void MergeTreeReadPoolStatelessParts::fillPerThreadInfoForBorrowedParts(size_t threads)
{
    if (threads > 1000000ull)
        throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Too many threads ({}) requested", threads);

    std::lock_guard lock(mutex);

    /// threads_tasks is in the base class
    threads_tasks.resize(threads);
    if (!threads)
        return;

    /// Ranges still to be handed out, per part, consumed back to front.
    struct PartInfo
    {
        MarkRanges ranges;
        size_t sum_marks;
        size_t part_idx;
    };

    std::vector<PartInfo> parts_queue;
    parts_queue.reserve(read_from_parts_info.parts.size());

    size_t sum_marks = 0;
    for (size_t i = 0; i < read_from_parts_info.parts.size(); ++i)
    {
        const size_t marks_in_part = read_from_parts_info.parts[i].ranges.getNumberOfMarks();
        if (!marks_in_part)
            continue;

        parts_queue.push_back(PartInfo{read_from_parts_info.parts[i].ranges, marks_in_part, i});
        sum_marks += marks_in_part;
    }

    if (parts_queue.empty())
        return;

    const size_t parts_with_marks = parts_queue.size();
    const size_t min_marks_per_thread = (sum_marks - 1) / threads + 1;

    for (size_t i = 0; i < threads && !parts_queue.empty(); ++i)
    {
        size_t need_marks = min_marks_per_thread;

        while (need_marks > 0 && !parts_queue.empty())
        {
            auto & current_part = parts_queue.back();
            size_t & marks_in_part = current_part.sum_marks;
            const size_t part_idx = current_part.part_idx;
            /// This runs from the constructor, so it must not go through the virtual
            /// getMinMarksPerTask; the override returns exactly this value for every part.
            const size_t min_marks_for_part = min_marks_per_task;

            if (!min_marks_for_part)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Chosen number of marks to read is zero");

            /// Do not get too few marks from a part.
            if (marks_in_part >= min_marks_for_part && need_marks < min_marks_for_part)
                need_marks = min_marks_for_part;

            /// Do not leave too few marks in a part for next time.
            if (marks_in_part > need_marks && marks_in_part - need_marks < min_marks_for_part)
                need_marks = marks_in_part;

            MarkRanges ranges_to_get_from_part;
            size_t marks_in_ranges = need_marks;

            /// Take the whole remainder of the part if it is small enough.
            if (marks_in_part <= need_marks)
            {
                ranges_to_get_from_part = std::move(current_part.ranges);
                marks_in_ranges = marks_in_part;

                need_marks -= marks_in_part;
                parts_queue.pop_back();
            }
            else
            {
                while (need_marks > 0)
                {
                    if (current_part.ranges.empty())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected end of ranges while spreading marks among threads");

                    MarkRange & range = current_part.ranges.front();

                    const size_t marks_in_range = range.end - range.begin;
                    const size_t marks_to_get_from_range = std::min(marks_in_range, need_marks);

                    ranges_to_get_from_part.emplace_back(range.begin, range.begin + marks_to_get_from_range);
                    range.begin += marks_to_get_from_range;
                    marks_in_part -= marks_to_get_from_range;
                    need_marks -= marks_to_get_from_range;
                    if (range.begin == range.end)
                        current_part.ranges.pop_front();
                }
            }

            threads_tasks[i].parts_and_ranges.push_back({part_idx, std::move(ranges_to_get_from_part)});
            threads_tasks[i].sum_marks_in_parts.push_back(marks_in_ranges);
            /// The base class counts down the marks it hands out, to cut the end of the read into smaller tasks.
            remaining_marks += marks_in_ranges;
            if (marks_in_ranges != 0)
                remaining_thread_tasks.insert(i);
        }
    }

    size_t queue_entries = 0;
    size_t max_thread_marks = 0;
    for (const auto & thread_tasks : threads_tasks)
    {
        queue_entries += thread_tasks.parts_and_ranges.size();

        size_t marks_for_thread = 0;
        for (size_t marks : thread_tasks.sum_marks_in_parts)
            marks_for_thread += marks;
        max_thread_marks = std::max(max_thread_marks, marks_for_thread);
    }

    LOG_DEBUG(
        logger,
        "Spread {} marks from {} parts over {} threads: {} queue items, {} threads used, "
        "{} marks targeted per thread, {} is highest marks assigned",
        sum_marks,
        parts_with_marks,
        threads,
        queue_entries,
        remaining_thread_tasks.size(),
        min_marks_per_thread,
        max_thread_marks);
}

RangesInDataPartsDescription MergeTreeReadPoolStatelessParts::buildAnnouncementDescriptions() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} cannot announce ranges: borrowed parts have no data part", getName());
}

MergeTreeReadTaskInfoPtr MergeTreeReadPoolStatelessParts::getOrBuildTaskInfo(size_t part_index) const
{
    std::call_once(
        part_info_built[part_index],
        [&]
        {
            per_part_task_infos[part_index] = buildTaskInfoForPart(read_from_parts_info.parts[part_index], part_index);
            per_part_min_marks_per_task[part_index].store(per_part_task_infos[part_index]->min_marks_per_task, std::memory_order_relaxed);
        });

    return per_part_task_infos[part_index];
}

size_t MergeTreeReadPoolStatelessParts::getMinMarksPerTask(size_t part_idx) const
{
    const size_t for_part = per_part_min_marks_per_task[part_idx].load(std::memory_order_relaxed);
    return for_part ? for_part : min_marks_per_task;
}

/// The compressed size of the data of the columns in the part, from its checksums. A part of a table has
/// the sizes of its columns calculated when it is loaded; a part read without its table has only the checksums.
static size_t getCompressedSizeOfColumns(
    const IMergeTreeDataPartInfoForReader & info, const NamesAndTypesList & columns, const MergeTreeSettingsPtr & storage_settings)
{
    const auto & checksums = info.getChecksums();

    /// The columns of a compact part share one file, so the whole part is the estimate, as for a part of a table.
    if (info.isCompactPart())
        return checksums.getTotalSizeOnDisk();

    size_t size = 0;
    NameSet processed_streams;
    for (const auto & requested_column : columns)
    {
        /// The streams on disk are those of the column in storage, with the type it has in the part.
        const auto column = info.getColumnsDescription().tryGetPhysical(requested_column.getNameInStorage());
        if (!column)
            continue;

        info.getSerialization(*column)->enumerateStreams(
            [&](const ISerialization::SubstreamPath & substream_path)
            {
                const auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
                    *column, substream_path, IMergeTreeDataPart::DATA_FILE_EXTENSION, checksums, storage_settings);
                if (stream_name && processed_streams.insert(*stream_name).second)
                    size += info.getFileSizeOrZero(*stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION);
            },
            column->type);
    }

    return size;
}

std::pair<size_t, size_t> MergeTreeReadPoolStatelessParts::calculateMinMarksPerTask(
    const ReadFromPart & part, const IMergeTreeDataPartInfoForReader & info, const MergeTreeReadTaskColumns & task_columns) const
{
    size_t result = min_marks_per_task;
    size_t avg_mark_bytes = 0;

    if (part.marks_count && read_from_parts_info.disk->isRemote())
    {
        const auto & settings = getContext()->getSettingsRef();

        /// The same choice of columns as in `MergeTreeReadPoolBase`: a `PREWHERE` is expected to filter out
        /// most of the rows, so most of what is read are the columns of its heaviest step.
        size_t compressed_bytes = 0;
        if (settings[Setting::merge_tree_determine_task_size_by_prewhere_columns] && !task_columns.pre_columns.empty())
        {
            for (const auto & step_columns : task_columns.pre_columns)
                compressed_bytes = std::max(compressed_bytes, getCompressedSizeOfColumns(info, step_columns, storage_settings));
        }
        else
        {
            compressed_bytes = getCompressedSizeOfColumns(info, requested_columns, storage_settings);
        }

        /// Nothing is known about the columns to read (`count()`, columns that the part does not have): the
        /// reader takes some column of the part anyway, and the part as a whole is the cautious estimate.
        if (!compressed_bytes)
            compressed_bytes = info.getChecksums().getTotalSizeOnDisk();

        avg_mark_bytes = std::max<size_t>(compressed_bytes / part.marks_count, 1);

        /// The number of tasks should not be too low, so that a slow thread has something to be stolen from:
        /// at least two tasks per thread.
        const size_t heuristic_min_marks = std::min<size_t>(
            pool_settings.sum_marks / std::max<size_t>(pool_settings.threads * pool_settings.total_query_nodes, 1) / 2,
            settings[Setting::merge_tree_min_bytes_per_task_for_remote_reading] / avg_mark_bytes);

        result = std::max(result, heuristic_min_marks);
    }

    if (pool_settings.max_min_marks_per_task)
        result = std::min(result, pool_settings.max_min_marks_per_task);

    return {result, avg_mark_bytes};
}

MergeTreeReadTaskPtr MergeTreeReadPoolStatelessParts::getTask(size_t task_idx, MergeTreeReadTask * previous_task)
{
    /// Nothing sets a refiner on this path yet (only ReadFromMergeTree does, for projection indexes).
    if (ranges_refiner)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} does not support a read ranges refiner", getName());

    while (true)
    {
        size_t part_idx = 0;
        size_t thread_idx = 0;
        size_t need_marks = 0;
        MarkRanges task_ranges;

        if (!cutRangesToRead(task_idx, part_idx, thread_idx, need_marks, task_ranges))
            return nullptr;

        /// A portion can only come back empty if a queue entry held no marks; take the next one.
        if (task_ranges.empty())
            continue;

        auto task_info = getOrBuildTaskInfo(part_idx);

        /// `createTask` reuses the readers of the previous task when the part names match, but the described
        /// parts may come from different directories with the same part name (e.g. two `all_1_1_0`).
        /// Reuse the readers only for the very same part.
        if (previous_task && &previous_task->getInfo() != task_info.get())
            previous_task = nullptr;

        return createTask(
            std::move(task_info), std::move(task_ranges), /*patches_ranges=*/ {}, previous_task, /*updater=*/ nullptr);
    }
}

MergeTreeDataPartInfoForReaderPtr MergeTreeReadPoolStatelessParts::buildReaderInfoFromDisk(
    const ReadFromPart & part, const VolumePtr & volume, const std::string & part_root, const std::string & part_name) const
{
    auto [data_part_storage, mark_type] = MergeTreeDataPartBuilder::getPartStorageAndMarkType(volume, part_root, part_name, getReadSettings());
    if (!data_part_storage || !mark_type)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot determine part storage type and mark type from disk");

    /// The marks on disk tell the actual type of the part; a wrong `Wide` / `Compact` tag would drive the part
    /// through the wrong granularity loading path and fail much later with an obscure error.
    if (mark_type->part_type != part.type.getValue())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Part {} with path {} is described as `{}`, but it is a `{}` part on disk",
                        part_name, part_root, part.type.toString(), MergeTreeDataPartType(mark_type->part_type).toString());

    auto metadata_read_settings = getContext()->getReadSettings().adjustBufferSize(4096);

    /// Part's physical columns; columns absent from the part fill from defaults. Fresh list (readText appends).
    /// A table can rebuild the column list of a wide part without `columns.txt` from its own metadata, but there is
    /// no such metadata here: the query structure says nothing about which columns (e.g. `_row_exists`) the part
    /// physically has, so trusting it would skip the checks below. A part without the file is rejected.
    auto columns_buf = data_part_storage->readFileIfExists("columns.txt", metadata_read_settings, {});
    if (!columns_buf)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Part {} with path {} has no `columns.txt`", part_name, part_root);
    NamesAndTypesList serialization_columns;
    serialization_columns.readText(*columns_buf);

    /// As a table does when it loads the columns of a part (`IMergeTreeDataPart::loadColumns`): the type of an
    /// aggregate function state is written to `columns.txt` without a version when its version is 0, while a type
    /// parsed without a version gets the current default version of the function, which reads another format.
    for (auto & column : serialization_columns)
        setVersionToAggregateFunctions(column.type, true);

    /// The lightweight delete mask is stored in the part as the `_row_exists` column, so whether it exists is a fact
    /// of the part. Trusting a wrong flag would return rows hidden as deleted, or fail to read a missing column.
    const bool part_has_row_exists = serialization_columns.contains(RowExistsColumn::name);
    if (part_has_row_exists != part.has_lightweight_delete)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Part {} with path {} is described with `has_lightweight_delete = {}`, but it {} the `{}` column on disk",
                        part_name, part_root, UInt64(part.has_lightweight_delete),
                        part_has_row_exists ? "has" : "does not have", RowExistsColumn::name);

    SerializationInfoByName serialization_infos({});
    if (data_part_storage->existsFile(IMergeTreeDataPart::SERIALIZATION_FILE_NAME))
        serialization_infos = SerializationInfoByName::readJSON(
            serialization_columns, *data_part_storage->readFile(IMergeTreeDataPart::SERIALIZATION_FILE_NAME, metadata_read_settings, {}));

    MergeTreeIndexGranularityInfo index_granularity_info(
        *mark_type, read_from_parts_info.index_granularity, read_from_parts_info.index_granularity_bytes);

    MergeTreeIndexGranularityPtr index_granularity;

    /// A part always has at least one physical column. Everything below (the marks of a compact part, the
    /// column the reader falls back to when the query asks for no physical column) relies on it.
    if (serialization_columns.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "No columns in part {} with path {}", part_name, part_root);

    /// Compact parts need getTotalSubstreams() (below) when mark_type.with_substreams is true.
    ColumnsSubstreams columns_substreams;
    if (auto buf = data_part_storage->readFileIfExists("columns_substreams.txt", metadata_read_settings, {}))
    {
        columns_substreams.readText(*buf);

        /// The same handling as in `IMergeTreeDataPart::loadColumnsSubstreams`: a wide part can do without
        /// the file, so one that carries the substream names of a renamed column is discarded; otherwise
        /// the file has to describe exactly the columns of the part, in the same order.
        if (part.type == MergeTreeDataPartType::Wide && !columns_substreams.findInvalidSubstreamName().first.empty())
            columns_substreams = {};
        else
            columns_substreams.validateColumns(serialization_columns.getNames(), ErrorCodes::CORRUPTED_DATA);
    }
    else if (part.type == MergeTreeDataPartType::Compact && mark_type->with_substreams)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Compact part {} with path {} has marks with substreams, but no `columns_substreams.txt`", part_name, part_root);
    }

    NameSet invalidated_system_columns;
    if (auto invalidated_buf = data_part_storage->readFileIfExists(IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, metadata_read_settings, {}))
        invalidated_system_columns = IMergeTreeDataPart::readInvalidatedSystemColumns(*invalidated_buf);

    switch (part.type.getValue())
    {
        case MergeTreeDataPartType::Wide:
        {
            index_granularity_info.changeGranularityIfRequired(*data_part_storage);

            /// Granularity is shared across columns; load it from any present column (or its parent).
            NameAndTypePair column = requested_columns.empty() ? serialization_columns.front() : requested_columns.front();
            if (auto in_part = serialization_columns.tryGetByName(column.name))
            {
                /// The streams on disk follow the type stored in the part, not the type from the query structure.
                column = *in_part;
            }
            else
            {
                String storage_name = column.name;
                if (auto resolved = storage_snapshot->metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column.name))
                    storage_name = resolved->getNameInStorage();
                if (auto storage_column = serialization_columns.tryGetByName(storage_name))
                    column = *storage_column;
                else if (!serialization_columns.empty())
                    column = serialization_columns.front();
            }
            /// A column without its own info still follows the part-wide settings (`types_serialization_versions`),
            /// which shape the streams of `Dynamic` and `JSON`.
            auto it = serialization_infos.find(column.getNameInStorage());
            auto serialization = it == serialization_infos.end()
                ? IDataType::getSerialization(column, serialization_infos.getSettings())
                : IDataType::getSerialization(column, *it->second);

            String filename;
            serialization->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
            {
                if (filename.empty())
                {
                    /// Storage-based overload resolves hash-based stream names by checking which .bin exists.
                    auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
                        column, substream_path, IMergeTreeDataPart::DATA_FILE_EXTENSION, *data_part_storage, storage_settings);
                    if (stream_name)
                        filename = *stream_name;
                    else
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "Could not get filename for column {} in part {} with path {}",
                                        column.name, part_name, part_root);
                }
            });

            index_granularity = std::make_shared<MergeTreeIndexGranularityAdaptive>();
            MergeTreeDataPartWide::loadIndexGranularityImpl(index_granularity, index_granularity_info, *data_part_storage, filename, *storage_settings);
            break;
        }
        case MergeTreeDataPartType::Compact:
        {
            /// with_substreams marks store one entry per substream, so pass the substream count.
            size_t marks_per_granule = index_granularity_info.mark_type.with_substreams
                ? columns_substreams.getTotalSubstreams() : serialization_columns.size();
            if (!marks_per_granule)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Zero marks per granule in part {} with path {}", part_name, part_root);
            index_granularity = std::make_shared<MergeTreeIndexGranularityAdaptive>();
            MergeTreeDataPartCompact::loadIndexGranularityImpl(index_granularity, index_granularity_info, marks_per_granule, *data_part_storage, *storage_settings);
            break;
        }
        case MergeTreeDataPartType::Unknown:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Data parts of type `{}` are not allowed", part.type.toString());
    }

    /// `marks_count` is the number of marks in the part including the final one (`marks` in `system.parts`),
    /// and the ranges were checked against it when the arguments were parsed.
    if (index_granularity->getMarksCount() != part.marks_count)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Part {} with path {} is described with `marks_count = {}`, but it has {} marks on disk",
                        part_name, part_root, part.marks_count, index_granularity->getMarksCount());

    MergeTreeDataPartChecksums checksums;
    auto buf = data_part_storage->readFile("checksums.txt", metadata_read_settings, {});
    checksums.read(*buf);

    auto table_name = storage_snapshot->storage.getStorageID().getNameForLogs();

    return std::make_shared<BorrowedMergeTreeDataPartInfoForReader>(
        part.type, data_part_storage, serialization_columns, std::move(columns_substreams), std::move(invalidated_system_columns),
        index_granularity_info, index_granularity, checksums, serialization_infos,
        table_name, part.marks_count, storage_settings, getContext(),
        read_from_parts_info.format_version,
        (*storage_settings)[MergeTreeSetting::share_nested_offsets]);
}

MergeTreeReadTaskInfoPtr MergeTreeReadPoolStatelessParts::buildTaskInfoForPart(const ReadFromPart & part, size_t part_index) const
{
    /// e.g. store/707/<uuid>/20000101_1_1_0  ->  root "store/707/<uuid>", name "20000101_1_1_0"
    fs::path part_relative_path = part.relative_path;
    if (part.relative_path.ends_with("/"))
        part_relative_path = part_relative_path.parent_path();
    std::string part_name = part_relative_path.filename().string();
    std::string part_relative_root_path = part_relative_path.parent_path().string();

    /// A patch part of a lightweight update is not a standalone data part: its rows are updates to be applied to
    /// the rows of other parts, and reading it as an ordinary part would return them as rows of their own.
    /// Applying patches needs the base parts and the patch index, which are not available here, so reject it.
    if (MergeTreePartInfo::fromPartName(part_name, read_from_parts_info.format_version).isPatch())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Part {} with path {} is a patch part of a lightweight update, and patch parts cannot be read",
                        part_name, part.relative_path);

    LOG_DEBUG(
        logger,
        "Initializing reader for {} part {} ({}): {} ranges, {} marks of {}, min_marks_per_task {}, {} streams",
        part.type.toString(),
        part_name,
        part.relative_path,
        part.ranges.size(),
        part.ranges.getNumberOfMarks(),
        part.marks_count,
        min_marks_per_task,
        pool_settings.threads);

    auto disk = read_from_parts_info.disk;

    /// The part path was checked to be inside the root of the disk when it was parsed, but only lexically,
    /// and a local disk follows symlinks, so check where the path actually leads. The same holds for every
    /// file inside the part (metadata, marks, data, projections): a file of a part directory inside the root
    /// can be a symlink to a file outside of it, so check every entry before anything is read from the part.
    ///
    /// An object storage disk with `local` metadata keeps a file for every file of the part in its metadata
    /// directory, which is the path of the disk, and reads them through a local disk, so the same is checked
    /// for it. The files of a local object storage are checked by the object storage when it reads them.
    const auto data_source = disk->getDataSourceDescription();
    if (data_source.type == DataSourceType::Local || data_source.metadata_type == MetadataStorageType::Local)
    {
        fs::path disk_root = disk->getPath();
        fs::path part_full_path = disk_root / part_relative_path;
        if (!pathStartsWith(part_full_path, disk_root))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The path of part {} leads outside of the root of disk {}", part.relative_path, disk->getName());

        if (fs::is_directory(part_full_path))
        {
            /// The iterator does not descend into symlinked directories, but the symlink itself is an entry
            /// and is checked like any other one.
            for (const auto & entry : fs::recursive_directory_iterator(part_full_path))
            {
                if (!pathStartsWith(entry.path(), disk_root))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "The file {} of part {} leads outside of the root of disk {}",
                                    entry.path().lexically_relative(part_full_path).string(), part.relative_path, disk->getName());
            }
        }
    }

    auto single_disk_volume = std::make_shared<SingleDiskVolume>(disk->getName(), disk, 0);

    auto info_for_reader = buildReaderInfoFromDisk(part, single_disk_volume, part_relative_root_path, part_name);

    auto read_task_info = std::make_shared<MergeTreeReadTaskInfo>();
    read_task_info->data_part_info = info_for_reader;
    read_task_info->part_index_in_query = part_index;
    read_task_info->part_starting_offset_in_query = 0;
    read_task_info->alter_conversions = std::make_shared<AlterConversions>();
    read_task_info->min_marks_per_task = min_marks_per_task;

    /// Build the lightweight delete mutation step for this part if needed. Per-part because
    /// different parts may or may not have lightweight deletes.
    if (reader_settings.apply_deleted_mask && part.has_lightweight_delete)
    {
        bool remove_filter_column = std::ranges::find(column_names, RowExistsColumn::name) == column_names.end();
        read_task_info->mutation_steps.push_back(createLightweightDeleteStep(remove_filter_column));
    }

    read_task_info->task_columns = getReadTaskColumns(
        *info_for_reader,
        storage_snapshot,
        column_names,
        row_level_filter,
        prewhere_info,
        read_task_info->mutation_steps,
        /*index_read_tasks=*/ {},
        actions_settings,
        reader_settings,
        /// MergeTree parts support subcolumns (read from the parent column's streams); resolve
        /// them like the regular read pool, which also passes true.
        /*with_subcolumns=*/ true);

    read_task_info->const_virtual_fields = shared_virtual_fields;
    read_task_info->deserialization_prefixes_cache = std::make_shared<DeserializationPrefixesCache>();

    std::tie(read_task_info->min_marks_per_task, read_task_info->approx_size_of_mark)
        = calculateMinMarksPerTask(part, *info_for_reader, read_task_info->task_columns);

    LOG_DEBUG(
        logger,
        "Part {}: {} marks per task, {} bytes of the columns to read per mark",
        part_name, read_task_info->min_marks_per_task, read_task_info->approx_size_of_mark);

    return read_task_info;
}

}
