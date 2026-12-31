#include <Storages/MergeTree/MergeTreeReadPoolBase.h>

#include <Common/SipHash.h>
#include <Common/ProfileEvents.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/DeserializationPrefixesCache.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeReaderParquet.h>
#include <Access/ContextAccess.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>

#include <span>

namespace ProfileEvents
{
    extern const Event ReadPoolRangeRefinerDroppedMarks;
    extern const Event ReadPoolRangeRefinerDroppedCuts;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool merge_tree_determine_task_size_by_prewhere_columns;
    extern const SettingsUInt64 merge_tree_min_bytes_per_task_for_remote_reading;
    extern const SettingsNonZeroUInt64 merge_tree_min_read_task_size;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsNonZeroUInt64 apply_patch_parts_join_cache_buckets;
    extern const SettingsBool allow_calculating_subcolumns_sizes_for_merge_tree_reading;
    extern const SettingsUInt64 columns_cache_max_estimated_bytes_to_write_to_cache;
    extern const SettingsUInt64 columns_cache_max_bytes_to_write_to_cache;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// `from` minus `what`, both sorted by `begin` and disjoint.
MarkRanges subtractMarkRanges(const MarkRanges & from, std::span<const MarkRange> what)
{
    MarkRanges result;
    size_t first = 0;
    for (auto range : from)
    {
        while (first < what.size() && what[first].end <= range.begin)
            ++first;
        for (size_t i = first; i < what.size() && what[i].begin < range.end && range.begin < range.end; ++i)
        {
            if (what[i].begin > range.begin)
                result.emplace_back(range.begin, what[i].begin);
            range.begin = std::max(range.begin, what[i].end);
        }
        if (range.begin < range.end)
            result.push_back(range);
    }
    return result;
}

bool beginsBefore(const MarkRange & lhs, const MarkRange & rhs)
{
    return lhs.begin < rhs.begin;
}

}


/// Return the columns cache for a pool, or nullptr when it should not be used.
/// A zero-sized cache (`columns_cache_size = 0`) accepts no entries, so treat it
/// as absent: this turns off not only the writes but also the read-side probes
/// (lookups counted as misses) and the prefetch-skipping walk
/// when the columns cache is fully disabled, making size 0 mean "fully disabled".
static ColumnsCachePtr getColumnsCacheIfEnabled(const ContextPtr & context, bool use_columns_cache)
{
    if (!use_columns_cache)
        return nullptr;

    ColumnsCachePtr cache = context->getGlobalContext()->getColumnsCache();
    if (cache && cache->maxSizeInBytes() == 0)
        return nullptr;

    return cache;
}

/// Compute the columns cache write policy for a pool.
/// Two budgets, both enforced per query (shared via ColumnsCacheWriteBudget across all
/// of the query's read pools, not per pool):
///   - estimate budget: if the total compressed bytes the query is expected to fetch
///     exceeds it, disable cache writes for the rest of the query, so a single large
///     scan does not displace useful data from the cache. The estimate itself is
///     accumulated per read task, after the full set of read columns
///     is known; readers observe the result through the shared writes-disabled flag.
///   - runtime budget: a query-scoped atomic counter; once it reaches the budget,
///     further writes for the query are skipped.
/// Either value of 0 means "use half of the current size limit of the cache" - the effective
/// limit, which `autoResize` lowers under memory pressure, not the configured `columns_cache_size`.
/// It is resolved against the live limit where the budget is checked, not here, so a long query
/// does not keep the allowance of a cache that has shrunk since the pool was created.
static MergeTreeReaderSettings adjustReaderSettingsForColumnsCacheWrites(
    MergeTreeReaderSettings settings,
    const ContextPtr & context,
    const ColumnsCachePtr & columns_cache,
    bool use_columns_cache)
{
    if (!use_columns_cache || !columns_cache || !settings.enable_columns_cache_writes)
        return settings;

    const size_t cache_size = columns_cache->maxSizeInBytes();
    if (cache_size == 0)
    {
        settings.enable_columns_cache_writes = false;
        return settings;
    }

    const auto & query_settings = context->getSettingsRef();

    /// Per-query shared write accounting. All read pools of one query share this
    /// object so the budgets below apply to the whole query, not to each pool.
    const auto budget = context->getColumnsCacheWriteBudget();

    /// If an earlier pool of this query already exceeded the estimate budget,
    /// writes are disabled for the rest of the query.
    if (budget && budget->writes_disabled.load(std::memory_order_relaxed))
    {
        settings.enable_columns_cache_writes = false;
        return settings;
    }

    settings.columns_cache_max_bytes_to_write_to_cache = query_settings[Setting::columns_cache_max_bytes_to_write_to_cache];
    /// Point the reader at the query-scoped counter and writes-disabled flag
    /// (aliasing shared_ptrs) so the budgets are shared across all of the query's
    /// pools rather than reset to zero per pool.
    if (budget)
    {
        settings.columns_cache_bytes_written_so_far
            = std::shared_ptr<std::atomic<size_t>>(budget, &budget->bytes_written);
        settings.columns_cache_writes_disabled
            = std::shared_ptr<std::atomic<bool>>(budget, &budget->writes_disabled);
        settings.columns_cache_write_budget = budget;
    }
    else
    {
        settings.columns_cache_bytes_written_so_far = std::make_shared<std::atomic<size_t>>(0);
    }
    return settings;
}

/// Identity of the schema this pool reads with, stored in the reader settings and used as the
/// schema token of every columns cache key the pool's readers produce (see
/// `ColumnsCacheKey::schema_identity`). It is a hash of the column list of the query's metadata
/// snapshot, so it is a property of that snapshot alone: a reader can never hold the new schema
/// together with the token of the old one, which is what a separately maintained counter cannot
/// guarantee, because metadata publication and cache invalidation are two distinct steps.
/// Computed once per pool - the columns of a metadata snapshot cannot change under it.
static MergeTreeReaderSettings setColumnsCacheSchemaIdentity(
    MergeTreeReaderSettings settings, const StorageSnapshotPtr & storage_snapshot, const ColumnsCachePtr & columns_cache)
{
    if (!columns_cache || (!settings.enable_columns_cache_reads && !settings.enable_columns_cache_writes))
        return settings;

    SipHash hash;
    hash.update(storage_snapshot->metadata->getColumns().toString(/*include_comments=*/ false));
    settings.columns_cache_schema_identity = hash.get64();
    return settings;
}


MergeTreeReadPoolBase::MergeTreeReadPoolBase(
    RangesInDataParts && parts_,
    MutationsSnapshotPtr mutations_snapshot_,
    VirtualFields shared_virtual_fields_,
    const IndexReadTasks & index_read_tasks_,
    const StorageSnapshotPtr & storage_snapshot_,
    const FilterDAGInfoPtr & row_level_filter_,
    const PrewhereInfoPtr & prewhere_info_,
    const ExpressionActionsSettings & actions_settings_,
    const MergeTreeReaderSettings & reader_settings_,
    const Names & column_names_,
    const PoolSettings & pool_settings_,
    const MergeTreeReadTask::BlockSizeParams & block_size_params_,
    const ContextPtr & context_)
    : WithContext(context_)
    , storage_snapshot(storage_snapshot_)
    , parts_ranges(std::move(parts_))
    , mutations_snapshot(std::move(mutations_snapshot_))
    , shared_virtual_fields(std::move(shared_virtual_fields_))
    , index_read_tasks(index_read_tasks_)
    , row_level_filter(row_level_filter_)
    , prewhere_info(prewhere_info_)
    , actions_settings(actions_settings_)
    , reader_settings(setColumnsCacheSchemaIdentity(
          adjustReaderSettingsForColumnsCacheWrites(
              reader_settings_,
              context_,
              getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache),
              pool_settings_.use_columns_cache),
          storage_snapshot_,
          getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache)))
    , column_names(column_names_)
    , pool_settings(pool_settings_)
    , block_size_params(block_size_params_)
    , owned_mark_cache(context_->getGlobalContext()->getMarkCache())
    , owned_uncompressed_cache(pool_settings_.use_uncompressed_cache ? context_->getGlobalContext()->getUncompressedCache() : nullptr)
    , owned_columns_cache(getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache))
    , patch_join_cache(std::make_shared<PatchJoinCache>(context_->getSettingsRef()[Setting::apply_patch_parts_join_cache_buckets]))
    , header(storage_snapshot->getSampleBlockForColumns(column_names))
    , ranges_in_patch_parts(context_->getSettingsRef()[Setting::merge_tree_min_read_task_size])
    , profile_callback([this](ReadBufferFromFileBase::ProfileInfo info_) { profileFeedback(info_); })
{
    fillPerPartInfos(context_->getSettingsRef());
}

/// Constructor for `MergeTreeReadPoolProjectionIndex`, which reads projection index parts.
///
/// The pool builds its tasks in `getTask` rather than in `fillPerPartInfos`, so the reads of the
/// projection index do not add to the estimate of the bytes the query writes to the columns cache.
/// They are bounded by the runtime write budget of the query, which this pool shares with the
/// others, and they do not write once the estimate of the other pools disables the writes.
MergeTreeReadPoolBase::MergeTreeReadPoolBase(
    MutationsSnapshotPtr mutations_snapshot_,
    const StorageSnapshotPtr & storage_snapshot_,
    const PrewhereInfoPtr & prewhere_info_,
    const ExpressionActionsSettings & actions_settings_,
    const MergeTreeReaderSettings & reader_settings_,
    const Names & column_names_,
    const PoolSettings & pool_settings_,
    const MergeTreeReadTask::BlockSizeParams & block_size_params_,
    const ContextPtr & context_)
    : WithContext(context_)
    , storage_snapshot(storage_snapshot_)
    , mutations_snapshot(std::move(mutations_snapshot_))
    , prewhere_info(prewhere_info_)
    , actions_settings(actions_settings_)
    , reader_settings(setColumnsCacheSchemaIdentity(
          adjustReaderSettingsForColumnsCacheWrites(
              reader_settings_,
              context_,
              getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache),
              pool_settings_.use_columns_cache),
          storage_snapshot_,
          getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache)))
    , column_names(column_names_)
    , pool_settings(pool_settings_)
    , block_size_params(block_size_params_)
    , owned_mark_cache(context_->getGlobalContext()->getMarkCache())
    , owned_uncompressed_cache(pool_settings_.use_uncompressed_cache ? context_->getGlobalContext()->getUncompressedCache() : nullptr)
    , owned_columns_cache(getColumnsCacheIfEnabled(context_, pool_settings_.use_columns_cache))
    , patch_join_cache(std::make_shared<PatchJoinCache>(context_->getSettingsRef()[Setting::apply_patch_parts_join_cache_buckets]))
    , header(storage_snapshot->getSampleBlockForColumns(column_names))
    , ranges_in_patch_parts(context_->getSettingsRef()[Setting::merge_tree_min_read_task_size])
    , profile_callback([this](ReadBufferFromFileBase::ProfileInfo info_) { profileFeedback(info_); })
{
}

/// The size of the data that is read from a part, by the compressed size of the columns that are read. If it is
/// not known (zero), e.g. none of the columns is in the part, it is the size of the smallest column of the part,
/// or of the whole part.
static size_t getSizeOfColumnsOrOfSmallestColumn(const IMergeTreeDataPart & part, size_t data_compressed_size)
{
    if (!data_compressed_size)
    {
        auto all_columns_sizes = part.getColumnSizes();

        for (const auto & [_, size] : *all_columns_sizes)
        {
            if (size.data_compressed && (!data_compressed_size || size.data_compressed < data_compressed_size))
                data_compressed_size = size.data_compressed;
        }
    }

    return data_compressed_size ? data_compressed_size : part.getBytesOnDisk();
}

static size_t getSizeOfColumns(
    const IMergeTreeDataPart & part, const Names & columns_to_read, const ColumnsDescription & table_columns, const Settings & settings)
{
    /// For compact parts we don't know individual column sizes, let's use whole part size as approximation
    if (part.getType() == MergeTreeDataPartType::Compact)
        return part.getBytesOnDisk();

    size_t data_compressed_size = 0;
    for (const auto & col_name : columns_to_read)
    {
        auto column = part.tryGetColumnForTable(col_name, table_columns);
        if (column)
        {
            if (column->isSubcolumn() && settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading])
                data_compressed_size += part.getSubcolumnSize(col_name).data_compressed;
            else
                data_compressed_size += part.getColumnSize(column->getNameInStorage()).data_compressed;
        }
    }

    return getSizeOfColumnsOrOfSmallestColumn(part, data_compressed_size);
}

/// Uncompressed size of `columns_to_read` in a part: the memory their deserialized data takes,
/// which is what the columns cache is charged for, so the columns cache write estimate is made
/// from it and not from the compressed size. With a well-compressing codec the two differ by a
/// large factor, and a gate that compared compressed bytes with a cache limit expressed in
/// uncompressed bytes let a query write several times the size of the cache before it tripped.
/// Returns 0 when nothing is known about the columns (they are absent from the part), so that
/// such a read is not charged for the whole part. The sizes of the columns of a compact part are
/// not known, so the whole part is charged: an overestimate, which only makes the gate stricter.
static size_t getUncompressedSizeOfColumns(
    const IMergeTreeDataPart & part, const Names & columns_to_read, const ColumnsDescription & table_columns, const Settings & settings)
{
    if (part.getType() == MergeTreeDataPartType::Compact)
        return part.getBytesUncompressedOnDisk();

    size_t data_uncompressed_size = 0;
    for (const auto & col_name : columns_to_read)
    {
        auto column = part.tryGetColumnForTable(col_name, table_columns);
        if (!column)
            continue;

        if (column->isSubcolumn() && settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading])
            data_uncompressed_size += part.getSubcolumnSize(col_name).data_uncompressed;
        else
            data_uncompressed_size += part.getColumnSize(column->getNameInStorage()).data_uncompressed;
    }

    return data_uncompressed_size;
}

/// The lists of columns of the readers of a part: of the main reader and of the readers of the steps of PREWHERE,
/// or of the reader of a patch part.
using ColumnsOfReaders = std::vector<const NamesAndTypesList *>;

#if USE_PARQUET
/// The columns of the data file of a part in `Parquet` format that the readers of the part read for `columns_of_readers`.
///
/// A reader of such a part reads (and writes to the columns cache) whole columns of the file, whichever subcolumns
/// are requested, and it tells which ones itself, see `MergeTreeReaderParquet::getColumnsReadFromFile`: the names
/// of the requested columns do not tell it, e.g. if a column has a pending rename, is a path of `JSON`, or is
/// an element of `Nested` that is missing in the part and takes the offsets of another element.
/// A column that several readers of the part read is returned once.
static MergeTreeReaderParquet::ColumnsReadFromFile getColumnsReadFromParquetFile(
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const ColumnsOfReaders & columns_of_readers,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeReaderSettings & reader_settings)
{
    MergeTreeReaderParquet::ColumnsReadFromFile columns_read_from_file;
    NameSet names;
    for (const auto * columns : columns_of_readers)
    {
        auto columns_of_reader = MergeTreeReaderParquet::getColumnsReadFromFile(
            part_info, *columns, storage_snapshot, part_info->getStorageSettings(), reader_settings);
        for (auto & column : columns_of_reader)
            if (names.insert(column.name).second)
                columns_read_from_file.push_back(std::move(column));
    }
    return columns_read_from_file;
}
#endif

/// Uncompressed size of the columns that the readers of `part` read for `columns_of_readers`, see `getUncompressedSizeOfColumns`.
static size_t getUncompressedSizeOfColumnsOfReaders(
    const IMergeTreeDataPart & part,
    [[maybe_unused]] const MergeTreeDataPartInfoForReaderPtr & part_info,
    const ColumnsOfReaders & columns_of_readers,
    const StorageSnapshotPtr & storage_snapshot,
    [[maybe_unused]] const MergeTreeReaderSettings & reader_settings,
    const Settings & settings)
{
#if USE_PARQUET
    /// A column that several readers of the part read is charged once: they write the same entries.
    if (part.getType() == MergeTreeDataPartType::Parquet)
    {
        size_t data_uncompressed_size = 0;
        for (const auto & column : getColumnsReadFromParquetFile(part_info, columns_of_readers, storage_snapshot, reader_settings))
        {
            data_uncompressed_size += part.getColumnSize(column.name).data_uncompressed;
            /// The size of a column in the binary format is the size of its serialized values, while such a column
            /// is read, and written to the cache, as a column of strings, which has an offset for every row as well.
            if (column.binary)
                data_uncompressed_size += part.rows_count * sizeof(IColumn::Offset);
        }
        return data_uncompressed_size;
    }
#endif

    Names columns_to_read;
    for (const auto * columns : columns_of_readers)
        for (const auto & column : *columns)
            columns_to_read.push_back(column.name);

    return getUncompressedSizeOfColumns(part, columns_to_read, storage_snapshot->metadata->getColumns(), settings);
}

/// Estimate the uncompressed bytes a read pool will produce for the columns of the readers of one part,
/// per mark of that part. `getUncompressedSizeOfColumns` returns the size of the whole column in the part,
/// but a query that reads a few marks of a large part should not be charged for the entire part:
/// that would trip the estimate budget on a tiny read and defeat the cache exactly where it
/// helps. The caller multiplies this rate by the marks the query selected in the part.
static double estimateUncompressedColumnsSizePerMark(
    const IMergeTreeDataPart & part,
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const ColumnsOfReaders & columns_of_readers,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeReaderSettings & reader_settings,
    const Settings & settings)
{
    /// Without the final mark: it has no rows, and it is not among the marks that a query selects, so a read
    /// of the whole part would be charged for less than the whole column, half of it for a part of one granule.
    const size_t total_marks = part.index_granularity->getMarksCountWithoutFinal();
    if (total_marks == 0)
        return 0;

    const size_t uncompressed_size
        = getUncompressedSizeOfColumnsOfReaders(part, part_info, columns_of_readers, storage_snapshot, reader_settings, settings);
    return static_cast<double>(uncompressed_size) / static_cast<double>(total_marks);
}

/// Mirror the cache-write eligibility predicate in `IMergeTreeReader::initColumnsCache`: only parts
/// of a table with a non-nil UUID ever write to the shared columns cache. A reader is created per
/// part - the base part and every patch part - so this has to be evaluated for each of them separately.
static bool partCanWriteToColumnsCache(const IMergeTreeDataPart & part)
{
    /// The reader of `Parquet` parts does not use the cache for projection parts.
    return !(part.getType() == MergeTreeDataPartType::Parquet && part.isProjectionPart())
        && canUseColumnsCacheForPart(part.storage.getStorageID().uuid);
}

/// Columns from different prewhere steps are read independently, so it makes sense to use the heaviest set of columns among them as an estimation.
static Names getHeaviestSetOfColumnsAmongPrewhereSteps(
    const IMergeTreeDataPart & part,
    const NamesAndTypesLists & prewhere_steps_columns,
    const ColumnsDescription & table_columns,
    const Settings & settings)
{
    const auto it = std::ranges::max_element(
        prewhere_steps_columns,
        [&](const auto & lhs, const auto & rhs)
        { return getSizeOfColumns(part, lhs.getNames(), table_columns, settings) < getSizeOfColumns(part, rhs.getNames(), table_columns, settings); });
    return it->getNames();
}

/// The compressed size of the data of a part that its tasks read: of the columns of the heaviest step of PREWHERE
/// if `by_prewhere_columns` (see `calculateMinMarksPerTask`), and of all the columns of the query otherwise.
static size_t getSizeOfColumnsOfTasks(
    const IMergeTreeDataPart & part,
    const Names & columns_to_read,
    const MergeTreeReadTaskInfo & read_task_info,
    const StorageSnapshotPtr & storage_snapshot,
    [[maybe_unused]] const MergeTreeReaderSettings & reader_settings,
    bool by_prewhere_columns,
    const Settings & settings)
{
    const auto & prewhere_steps_columns = read_task_info.task_columns.pre_columns;

#if USE_PARQUET
    /// The names of the requested columns do not tell which columns a reader of a part in `Parquet` format reads,
    /// and the sizes of the subcolumns of such a part are not known, see `getColumnsReadFromParquetFile`.
    if (part.getType() == MergeTreeDataPartType::Parquet)
    {
        auto get_size_of_columns_of_readers = [&](const ColumnsOfReaders & columns_of_readers)
        {
            size_t size = 0;
            for (const auto & column : getColumnsReadFromParquetFile(
                     read_task_info.data_part_info, columns_of_readers, storage_snapshot, reader_settings))
                size += part.getColumnSize(column.name).data_compressed;
            return size;
        };

        size_t data_compressed_size = 0;
        if (by_prewhere_columns)
        {
            for (const auto & step_columns : prewhere_steps_columns)
                data_compressed_size = std::max(data_compressed_size, get_size_of_columns_of_readers({&step_columns}));
        }
        else
        {
            ColumnsOfReaders columns_of_readers;
            for (const auto & step_columns : prewhere_steps_columns)
                columns_of_readers.push_back(&step_columns);
            columns_of_readers.push_back(&read_task_info.task_columns.columns);
            data_compressed_size = get_size_of_columns_of_readers(columns_of_readers);
        }
        return getSizeOfColumnsOrOfSmallestColumn(part, data_compressed_size);
    }
#endif

    const auto & table_columns = storage_snapshot->metadata->getColumns();
    if (by_prewhere_columns)
        return getSizeOfColumns(
            part, getHeaviestSetOfColumnsAmongPrewhereSteps(part, prewhere_steps_columns, table_columns, settings), table_columns, settings);
    return getSizeOfColumns(part, columns_to_read, table_columns, settings);
}

static std::pair<size_t, size_t> // (min_marks_per_task, avg_mark_bytes)
calculateMinMarksPerTask(
    const RangesInDataPart & part,
    const Names & columns_to_read,
    const MergeTreeReadTaskInfo & read_task_info,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeReaderSettings & reader_settings,
    const MergeTreeReadPoolBase::PoolSettings & pool_settings,
    const Settings & settings)
{
    size_t min_marks_per_task
        = std::max<size_t>(settings[Setting::merge_tree_min_read_task_size], pool_settings.min_marks_for_concurrent_read);
    size_t avg_mark_bytes = 0;
    /// It is important to obtain marks count from the part itself instead of calling `part.getMarksCount()`,
    /// because `part` will report number of marks selected from this part by the query.
    const size_t part_marks_count = part.data_part->getMarksCount();
    if (part_marks_count)
    {
        if (part.data_part->isStoredOnRemoteDisk())
        {
            /// We assume that most of the time prewhere does it's job good meaning that lion's share of the rows is filtered out.
            /// Which means in turn that for most of the rows we will read only the columns from prewhere clause.
            /// So it makes sense to use only them for the estimation.
            const bool by_prewhere_columns = settings[Setting::merge_tree_determine_task_size_by_prewhere_columns]
                && !read_task_info.task_columns.pre_columns.empty();
            const size_t part_compressed_bytes = getSizeOfColumnsOfTasks(
                *part.data_part, columns_to_read, read_task_info, storage_snapshot, reader_settings, by_prewhere_columns, settings);

            avg_mark_bytes = std::max<size_t>(part_compressed_bytes / part_marks_count, 1);
            const auto & min_bytes_per_task = settings[Setting::merge_tree_min_bytes_per_task_for_remote_reading];
            /// We're taking min here because number of tasks shouldn't be too low - it will make task stealing impossible.
            /// We also create at least two tasks per thread to have something to steal from a slow thread.
            const auto heuristic_min_marks = std::min<size_t>(
                pool_settings.sum_marks / (pool_settings.threads * pool_settings.total_query_nodes) / 2,
                min_bytes_per_task / avg_mark_bytes);

            if (heuristic_min_marks > min_marks_per_task)
            {
                LOG_TEST(
                    &Poco::Logger::get("MergeTreeReadPoolBase"),
                    "Increasing min_marks_per_task from {} to {} based on columns size heuristic",
                    min_marks_per_task,
                    heuristic_min_marks);
                min_marks_per_task = heuristic_min_marks;
            }
        }
        else
        {
            const size_t part_compressed_bytes = getSizeOfColumnsOfTasks(
                *part.data_part, columns_to_read, read_task_info, storage_snapshot, reader_settings, /*by_prewhere_columns=*/ false, settings);
            avg_mark_bytes = std::max<size_t>(part_compressed_bytes / part_marks_count, 1);
        }
    }

    if (pool_settings.max_min_marks_per_task)
        min_marks_per_task = std::min(min_marks_per_task, pool_settings.max_min_marks_per_task);

    if (pool_settings.min_bytes_per_task && avg_mark_bytes)
    {
        /// A task smaller than that costs more in requests than it gives in balance. The limit is the same as above:
        /// two tasks for every thread of every replica at least, so that there is something to steal.
        const size_t min_marks_by_bytes = std::min<size_t>(
            pool_settings.sum_marks / std::max<size_t>(pool_settings.threads * pool_settings.total_query_nodes, 1) / 2,
            pool_settings.min_bytes_per_task / avg_mark_bytes);
        min_marks_per_task = std::max(min_marks_per_task, min_marks_by_bytes);
    }

    LOG_TEST(&Poco::Logger::get("MergeTreeReadPoolBase"), "Will use min_marks_per_task={}", min_marks_per_task);
    return {min_marks_per_task, avg_mark_bytes};
}

MergeTreeReadTaskInfo
MergeTreeReadPoolBase::buildReadTaskInfo(const RangesInDataPart & part_with_ranges, const Settings & settings) const
{
    MergeTreeReadTaskInfo read_task_info;

    const auto & data_part = part_with_ranges.data_part;
    read_task_info.parent_part = part_with_ranges.parent_part;

    if (data_part->isProjectionPart() && !read_task_info.parent_part)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Did not find parent part {} for projection part {}",
            data_part->getParentPartName(),
            data_part->getDataPartStorage().getFullPath());
    }

    read_task_info.part_index_in_query = part_with_ranges.part_index_in_query;
    read_task_info.part_starting_offset_in_query = part_with_ranges.part_starting_offset_in_query;
    /// Only the reader executor uses maps.
    if (reader_settings.read_settings.reader_executor.enabled)
        read_task_info.read_request_map = std::make_shared<const MarkRanges>(part_with_ranges.ranges);
    read_task_info.alter_conversions = MergeTreeData::getAlterConversionsForPart(data_part, mutations_snapshot, getContext()
#if CLICKHOUSE_CLOUD
        , getContext()->getAccess()->getEnabledMaskingPolicies()
#endif
    );
    read_task_info.read_hints = part_with_ranges.read_hints;
    if (const auto * uk_read_snapshot = tryGetDeleteBitmapSnapshot(*storage_snapshot))
    {
        if (auto delete_bitmap = uk_read_snapshot->bitmapAt(data_part->info); !delete_bitmap->empty())
            read_task_info.delete_bitmap = std::move(delete_bitmap);
    }

    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical)
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader)
        .withSubcolumns();

    /// The single part handle stored on the task: an owned part wrapped in the reader abstraction.
    auto data_part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(data_part, read_task_info.alter_conversions);
    read_task_info.data_part_info = data_part_info;
    const auto & part_info = *data_part_info;
    bool has_lightweight_delete = data_part->hasLightweightDelete() || read_task_info.alter_conversions->hasLightweightDelete();

    if (reader_settings.apply_deleted_mask && has_lightweight_delete)
    {
        bool remove_filter_column = std::ranges::find(column_names, RowExistsColumn::name) == column_names.end();
        read_task_info.mutation_steps.push_back(createLightweightDeleteStep(remove_filter_column));
    }

    if (read_task_info.alter_conversions->hasMutations())
    {
        /// A direct read from a text index rewrites the search predicate into a column that the
        /// index reader produces instead of reading the column data. Such a column is not a column of
        /// the table, so it must not be handed to the mutation interpreter below:
        /// `StorageSnapshot::getColumn` would throw `NO_SUCH_COLUMN_IN_TABLE` and no query using the
        /// index could run while a mutation is pending. The on-fly mutation steps read the real
        /// columns their own expressions need; the index column is produced afterwards, on top of
        /// their output.
        ///
        /// The names come from the index read tasks, which is where they were synthesized, rather
        /// than from a test of their `__text_index_` name prefix. That prefix is not reserved, so a
        /// table may declare a column of its own with such a name, and dropping a declared column
        /// here would hide it from `AlterConversions::filterMutationCommands`, which would then
        /// discard a pending `ALTER UPDATE` of it and answer from the stale on-disk values.
        NameSet columns_produced_by_index_reader;
        for (const auto & [_, index_read_task] : index_read_tasks)
            for (const auto & column : index_read_task.columns)
                columns_produced_by_index_reader.insert(column.name);

        Names mutation_column_names;
        mutation_column_names.reserve(column_names.size());
        for (const auto & column_name : column_names)
            if (!columns_produced_by_index_reader.contains(column_name))
                mutation_column_names.push_back(column_name);

        auto columns_list = storage_snapshot->getColumnsByNames(options, mutation_column_names);
        auto mutation_steps
            = read_task_info.alter_conversions->getMutationSteps(part_info, columns_list, storage_snapshot->metadata, getContext());
        read_task_info.has_on_fly_mutation_steps = !mutation_steps.empty();
        std::move(mutation_steps.begin(), mutation_steps.end(), std::back_inserter(read_task_info.mutation_steps));
    }

    read_task_info.task_columns = getReadTaskColumns(
        part_info,
        storage_snapshot,
        column_names,
        row_level_filter,
        prewhere_info,
        read_task_info.mutation_steps,
        index_read_tasks,
        actions_settings,
        reader_settings,
        /*with_subcolumns=*/ true);

    if (read_task_info.alter_conversions->hasPatches())
    {
        auto all_read_columns = read_task_info.task_columns.getAllColumnNames();
        auto all_read_columns_list = storage_snapshot->getColumnsByNames(options, all_read_columns);
        read_task_info.patch_parts = read_task_info.alter_conversions->getPatchesForColumns(all_read_columns_list, reader_settings.apply_deleted_mask);

        addPatchPartsColumns(
            read_task_info.task_columns,
            part_info,
            storage_snapshot,
            index_read_tasks,
            options,
            read_task_info.patch_parts,
            all_read_columns,
            has_lightweight_delete);
    }

    read_task_info.index_read_tasks = index_read_tasks;
    read_task_info.const_virtual_fields = shared_virtual_fields;
    read_task_info.const_virtual_fields.emplace("_part_index", read_task_info.part_index_in_query);
    read_task_info.const_virtual_fields.emplace("_part_starting_offset", read_task_info.part_starting_offset_in_query);

    if (pool_settings.preferred_block_size_bytes > 0)
    {
        const auto & result_column_names = read_task_info.task_columns.columns.getNames();
        NameSet all_column_names(result_column_names.begin(), result_column_names.end());

        for (const auto & pre_columns_per_step : read_task_info.task_columns.pre_columns)
        {
            const auto & pre_column_names = pre_columns_per_step.getNames();
            all_column_names.insert(pre_column_names.begin(), pre_column_names.end());
        }

        Block sample_block_from_part;
        for (const auto & column_name : all_column_names)
        {
            if (auto column_in_part = data_part_info->tryGetColumnForTable(column_name, storage_snapshot->metadata->getColumns()))
                sample_block_from_part.insert(ColumnWithTypeAndName(column_in_part->type->createColumn(), column_in_part->type, column_in_part->name));
        }

        read_task_info.shared_size_predictor = std::make_unique<MergeTreeBlockSizePredictor>(
            data_part_info,
            Names(all_column_names.begin(), all_column_names.end()),
            sample_block_from_part,
            storage_snapshot->metadata,
            settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading]);
    }

    read_task_info.deserialization_prefixes_cache = std::make_shared<DeserializationPrefixesCache>();

    std::tie(read_task_info.min_marks_per_task, read_task_info.approx_size_of_mark)
        = calculateMinMarksPerTask(part_with_ranges, column_names, read_task_info, storage_snapshot, reader_settings, pool_settings, settings);
    return read_task_info;
}

void MergeTreeReadPoolBase::stageColumnsCacheWriteEstimate(
    const RangesInDataPart & part_with_ranges, const MergeTreeReadTaskInfo & read_task_info, const Settings & settings)
{
    if (!reader_settings.enable_columns_cache_writes || !owned_columns_cache)
        return;

    const auto budget = getContext()->getColumnsCacheWriteBudget();
    if (!budget || budget->writes_disabled.load(std::memory_order_relaxed))
        return;

    /// The rate per mark is calculated without the final mark, which has no rows (see `estimateUncompressedColumnsSizePerMark`),
    /// while the ranges of a read of the whole part may end with it.
    const size_t selected_marks = std::min(
        part_with_ranges.ranges.getNumberOfMarks(), part_with_ranges.data_part->index_granularity->getMarksCountWithoutFinal());
    if (selected_marks == 0)
        return;

    /// Eligibility is a property of every part a reader is created for, not of the task:
    /// the base part and each patch part get their own reader and can have different
    /// formats and sizes. Both parts of the estimate are therefore gated by `partCanWriteToColumnsCache`
    /// independently, so the accounted bytes match the set of readers that can really
    /// write, and a query is neither allowed to write unaccounted bytes nor charged for
    /// bytes it can never cache.
    double bytes_per_mark = 0;

    if (partCanWriteToColumnsCache(*part_with_ranges.data_part))
    {
        /// Columns read from the base part: result columns plus columns required for
        /// defaults, prewhere and mutation steps. Estimating from the pool's result
        /// columns alone would let a query that reads a small result column set but heavy
        /// prewhere/mutation columns pass the gate while writing much more data than
        /// estimated. Patch-part columns are read from separate parts and are accounted
        /// for below.
        const auto all_read_columns = read_task_info.task_columns.getAllColumnNames();

        /// Don't apply the estimate gate when there are no columns (e.g. some
        /// projection paths build the column list later).
        if (all_read_columns.empty())
            return;

        ColumnsOfReaders columns_of_readers;
        for (const auto & step_columns : read_task_info.task_columns.pre_columns)
            columns_of_readers.push_back(&step_columns);
        columns_of_readers.push_back(&read_task_info.task_columns.columns);

        bytes_per_mark += estimateUncompressedColumnsSizePerMark(
            *part_with_ranges.data_part, read_task_info.data_part_info, columns_of_readers, storage_snapshot, reader_settings, settings);
    }

    /// `getAllColumnNames` covers only the main and prewhere columns, which are read
    /// from the base part sized above. Readers for patch parts (from lightweight
    /// updates) read `patch_columns` from the patch parts and write them to the cache
    /// through the same path. Those columns live in the patch parts, not the base
    /// `part_with_ranges.data_part`, so sizing them against the base part would miss
    /// their bytes: a lightweight update with a large updated column could pass the
    /// gate on the base part's column size and then cache the much larger patch-part
    /// column. Size each patch part's columns against the patch part itself and add
    /// them to the estimate. The patch ranges a task will select are not known here, so
    /// the whole patch column is spread over the marks of the base part: a query reading
    /// the whole base part is charged for the whole patch column.
    const size_t base_part_marks = part_with_ranges.data_part->index_granularity->getMarksCountWithoutFinal();
    for (size_t i = 0; i < read_task_info.patch_parts.size(); ++i)
    {
        if (i >= read_task_info.task_columns.patch_columns.size() || read_task_info.task_columns.patch_columns[i].empty())
            continue;

        const auto * patch_part_info
            = dynamic_cast<const LoadedMergeTreeDataPartInfoForReader *>(read_task_info.patch_parts[i].part.get());
        if (!patch_part_info)
        {
            /// Cannot tell whether this patch part's reader can write to the cache, nor
            /// size its columns. Fail closed: stop caching for the rest of the query
            /// rather than under-counting the write budget.
            budget->writes_disabled.store(true, std::memory_order_relaxed);
            return;
        }

        const auto & patch_part = *patch_part_info->getDataPart();
        if (!partCanWriteToColumnsCache(patch_part))
            continue;

        if (base_part_marks != 0)
            bytes_per_mark
                += static_cast<double>(getUncompressedSizeOfColumnsOfReaders(
                    patch_part, read_task_info.patch_parts[i].part, {&read_task_info.task_columns.patch_columns[i]},
                    storage_snapshot, reader_settings, settings))
                / static_cast<double>(base_part_marks);
    }

    /// Nothing this part is read for can be written to the cache: charging the per-query
    /// budget for it would let a large uncacheable scan latch `writes_disabled` and suppress
    /// cache writes for later eligible parts of a mixed-format or mixed-database query.
    if (bytes_per_mark <= 0)
        return;

    /// The whole selected range of the part is accounted for before anything is read. Charging
    /// the marks task by task, as the tasks were handed out, let a query that is far over the
    /// budget write the first tasks' worth of data anyway; with data many times the size of
    /// the cache, that was enough to evict everything useful and to pay for copying data that
    /// could not stay in the cache.
    const auto part_estimated_bytes = static_cast<size_t>(bytes_per_mark * static_cast<double>(selected_marks));
    if (part_estimated_bytes == 0)
        return;

    /// Only accumulate here. The pool's total is charged against the query-wide budget by
    /// `commitColumnsCacheWriteEstimate`, which runs once the caller has had its chance to
    /// install a read ranges refiner.
    staged_columns_cache_estimate_bytes += part_estimated_bytes;
    columns_cache_estimate_budget = settings[Setting::columns_cache_max_estimated_bytes_to_write_to_cache];
}

void MergeTreeReadPoolBase::commitColumnsCacheWriteEstimate() const
{
    std::call_once(columns_cache_estimate_committed, [this] { chargeStagedColumnsCacheWriteEstimate(); });
}

void MergeTreeReadPoolBase::chargeStagedColumnsCacheWriteEstimate() const
{
    if (staged_columns_cache_estimate_bytes == 0)
        return;

    /// A read ranges refiner drops marks of the selected ranges right before a task is cut from
    /// them, and it can drop almost all of them - that is what it is for. Those marks are never
    /// read, so for a pool that has a refiner the staged estimate is only an upper bound, and
    /// gating on it would stop a selective query from caching the ranges that do survive. What
    /// the query really writes stays bounded by `columns_cache_max_bytes_to_write_to_cache`,
    /// which defaults to the same half of the cache the estimate budget does, so the estimate
    /// gate stands down for such a pool instead of over-charging it.
    if (ranges_refiner)
        return;

    const auto budget = getContext()->getColumnsCacheWriteBudget();
    if (!budget)
        return;

    /// Accumulate into the query-wide total and compare against the budget, so the gate
    /// enforces a true per-query budget across all pools. Readers observe the flag through
    /// `MergeTreeReaderSettings::columns_cache_writes_disabled`, which they consult at write
    /// time, so a pool that commits after another pool's task was handed out still suppresses
    /// that pool's writes.
    const size_t query_total
        = budget->estimated_bytes.fetch_add(staged_columns_cache_estimate_bytes, std::memory_order_relaxed)
        + staged_columns_cache_estimate_bytes;
    /// 0 is resolved against the size limit the cache has now, which `autoResize` may have
    /// lowered since the pool staged its estimate.
    const size_t estimate_budget = columns_cache_estimate_budget != 0
        ? columns_cache_estimate_budget
        : owned_columns_cache->maxSizeInBytes() / 2;
    if (query_total > estimate_budget)
        budget->writes_disabled.store(true, std::memory_order_relaxed);
}

void MergeTreeReadPoolBase::fillPerPartInfos(const Settings & settings)
{
    std::vector<std::shared_ptr<MergeTreeReadTaskInfo>> infos;
    infos.reserve(parts_ranges.size());
    is_part_on_remote_disk.reserve(parts_ranges.size());

    for (const auto & part_with_ranges : parts_ranges)
    {
#ifndef NDEBUG
        assertSortedAndNonIntersecting(part_with_ranges.ranges);
#endif
        MergeTreeReadTaskInfo read_task_info = buildReadTaskInfo(part_with_ranges, settings);
        stageColumnsCacheWriteEstimate(part_with_ranges, read_task_info, settings);
        if (!read_task_info.patch_parts.empty())
            ranges_in_patch_parts.addPart(part_with_ranges.data_part, read_task_info.patch_parts, part_with_ranges.ranges);
        is_part_on_remote_disk.push_back(part_with_ranges.data_part->isStoredOnRemoteDisk());
        infos.push_back(std::make_shared<MergeTreeReadTaskInfo>(std::move(read_task_info)));
    }

    ranges_in_patch_parts.optimize();
    patch_join_cache->init(ranges_in_patch_parts.getRanges());

    /// The ranges of `Join` patches are final only after `optimize`.
    for (size_t i = 0; i < infos.size(); ++i)
    {
        auto & info = *infos[i];
        if (info.patch_parts.empty() || !info.read_request_map)
            continue;
        for (auto & ranges : ranges_in_patch_parts.getRanges(parts_ranges[i].data_part, info.patch_parts, parts_ranges[i].ranges))
            info.patch_read_request_maps.push_back(std::make_shared<const MarkRanges>(std::move(ranges)));
    }

    per_part_infos.assign(infos.begin(), infos.end());
}

RangesInDataPartsDescription MergeTreeReadPoolBase::buildAnnouncementDescriptions() const
{
    auto descriptions = parts_ranges.getDescriptions();
    chassert(descriptions.size() == per_part_infos.size());
    for (size_t i = 0; i < descriptions.size(); ++i)
    {
        descriptions[i].min_marks_per_task = per_part_infos[i]->min_marks_per_task;
        descriptions[i].read_overlay_hash = per_part_infos[i]->alter_conversions->getReadOverlayHash();
    }
    return descriptions;
}

std::vector<size_t> MergeTreeReadPoolBase::getPerPartSumMarks() const
{
    std::vector<size_t> per_part_sum_marks;
    per_part_sum_marks.reserve(parts_ranges.size());

    for (const auto & part_with_ranges : parts_ranges)
    {
        size_t sum_marks = 0;
        for (const auto & range : part_with_ranges.ranges)
            sum_marks += range.end - range.begin;

        per_part_sum_marks.push_back(sum_marks);
    }

    return per_part_sum_marks;
}

MergeTreeReadTaskPtr MergeTreeReadPoolBase::createTask(
    MergeTreeReadTaskInfoPtr read_info,
    MergeTreeReadTask::Readers task_readers,
    MarkRanges ranges,
    std::vector<MarkRanges> patches_ranges,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater) const
{
    /// Every task of every pool is built here, so this is the one place that is guaranteed to
    /// run before the first task exists and after `setReadRangesRefiner`.
    commitColumnsCacheWriteEstimate();

    auto task_size_predictor = read_info->shared_size_predictor
        ? std::make_unique<MergeTreeBlockSizePredictor>(*read_info->shared_size_predictor)
        : nullptr; /// make a copy

    return std::make_unique<MergeTreeReadTask>(
        std::move(read_info),
        std::move(task_readers),
        std::move(ranges),
        std::move(patches_ranges),
        block_size_params,
        std::move(task_size_predictor),
        std::move(updater));
}

MergeTreeReadTaskPtr MergeTreeReadPoolBase::createTask(
    MergeTreeReadTaskInfoPtr read_info,
    MarkRanges ranges,
    std::vector<MarkRanges> patches_ranges,
    MergeTreeReadTask * previous_task,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    const MarkRangesPtr & read_request_map) const
{
    auto get_part_name = [](const auto & task_info) -> String
    {
        const auto & data_part_info = task_info.data_part_info;

        if (data_part_info->isProjectionPart())
        {
            auto parent_part_name = data_part_info->getParentPartName();

            /// Projections are coordinator-only, so the concrete part is always present here.
            auto parent_part = data_part_info->getDataPart()->storage.getPartIfExists(
                parent_part_name, {MergeTreeDataPartState::PreActive, MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});

            if (!parent_part)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Did not find parent part {} for projection part {}",
                            parent_part_name, data_part_info->getDataPartStorage()->getFullPath());

            return parent_part_name;
        }

        return data_part_info->getPartName();
    };

    MergeTreeReadTask::Readers task_readers;

    const auto map = getActualReadRequestMap(*read_info, read_request_map);
    const auto patch_maps = getActualPatchReadRequestMaps(*read_info, map);

    if (!previous_task)
    {
        task_readers = MergeTreeReadTask::createReaders(read_info, getExtras(), ranges, patches_ranges, map, patch_maps);
    }
    else if (get_part_name(previous_task->getInfo()) != get_part_name(*read_info))
    {
        auto extras = getExtras();
        extras.value_size_map = previous_task->getMainReader().getAvgValueSizeHints();
        task_readers = MergeTreeReadTask::createReaders(read_info, extras, ranges, patches_ranges, map, patch_maps);
    }
    else
    {
        task_readers = previous_task->releaseReaders();
        task_readers.updateAllMarkRanges(ranges, patches_ranges);
        if (map)
            task_readers.updateReadRequestMap(map, patch_maps);
    }

    return createTask(std::move(read_info), std::move(task_readers), std::move(ranges), std::move(patches_ranges), std::move(updater));
}

MergeTreeReadTaskPtr MergeTreeReadPoolBase::createTask(
    MergeTreeReadTaskInfoPtr read_info,
    MarkRanges ranges,
    MergeTreeReadTask * previous_task,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    const MarkRangesPtr & read_request_map) const
{
    /// Patches are coordinator-only; the concrete part is present whenever patch_parts is non-empty.
    auto patches_ranges = ranges_in_patch_parts.getRanges(read_info->data_part_info->getDataPart(), read_info->patch_parts, ranges);
    return createTask(std::move(read_info), std::move(ranges), std::move(patches_ranges), previous_task, std::move(updater), read_request_map);
}

MergeTreeReadTask::Extras MergeTreeReadPoolBase::getExtras() const
{
    return
    {
        .uncompressed_cache = owned_uncompressed_cache.get(),
        .columns_cache = owned_columns_cache.get(),
        .mark_cache = owned_mark_cache.get(),
        .patch_join_cache = patch_join_cache.get(),
        .reader_settings = reader_settings,
        .storage_snapshot = storage_snapshot,
        .profile_callback = profile_callback,
    };
}

MarkRanges MergeTreeReadPoolBase::refineReadRanges(const MergeTreeReadTaskInfo & info, MarkRanges ranges) const
{
    if (!ranges_refiner || ranges.empty())
        return ranges;

    size_t marks_before = ranges.getNumberOfMarks();
    MarkRanges cut;
    if (info.read_request_map)
        cut = ranges;
    auto refined = ranges_refiner->refine(info, std::move(ranges));
    size_t marks_after = refined.getNumberOfMarks();

    if (marks_after > marks_before)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Ranges refiner returned {} marks for a cut of {} marks of part {}, refinement may only drop marks",
            marks_after, marks_before, info.data_part_info->getPartName());

    if (marks_after < marks_before)
    {
        ProfileEvents::increment(ProfileEvents::ReadPoolRangeRefinerDroppedMarks, marks_before - marks_after);
        if (info.read_request_map)
            recordDroppedRanges(info, std::move(cut), refined);
    }

    if (marks_after == 0)
        ProfileEvents::increment(ProfileEvents::ReadPoolRangeRefinerDroppedCuts);

    return refined;
}

void MergeTreeReadPoolBase::recordDroppedRanges(const MergeTreeReadTaskInfo & info, MarkRanges cut, MarkRanges refined) const
{
    std::sort(cut.begin(), cut.end(), beginsBefore);
    std::sort(refined.begin(), refined.end(), beginsBefore);
    auto dropped = subtractMarkRanges(cut, {refined.data(), refined.size()});

    std::lock_guard lock(part_read_request_maps_mutex);
    auto & part = part_read_request_maps[&info];
    part.dropped.insert(part.dropped.end(), dropped.begin(), dropped.end());
}

MarkRangesPtr MergeTreeReadPoolBase::getActualReadRequestMap(const MergeTreeReadTaskInfo & info, const MarkRangesPtr & replica_map) const
{
    if (!ranges_refiner || !info.read_request_map)
        return replica_map;

    const auto & initial_map = replica_map ? replica_map : info.read_request_map;

    std::lock_guard lock(part_read_request_maps_mutex);
    auto it = part_read_request_maps.find(&info);
    if (it == part_read_request_maps.end() || it->second.dropped.empty())
        return initial_map;

    auto & part = it->second;
    if (part.initial_map != initial_map)
    {
        part.initial_map = initial_map;
        part.actual_map = initial_map;
        part.dropped_in_map = 0;
    }

    /// Cuts are refined in any order.
    if (part.dropped.size() > part.dropped_in_map)
    {
        std::span<MarkRange> new_drops(part.dropped.data() + part.dropped_in_map, part.dropped.size() - part.dropped_in_map);
        std::sort(new_drops.begin(), new_drops.end(), beginsBefore);
        part.actual_map = std::make_shared<const MarkRanges>(subtractMarkRanges(*part.actual_map, new_drops));
        part.dropped_in_map = part.dropped.size();
    }
    return part.actual_map;
}

std::vector<MarkRangesPtr> MergeTreeReadPoolBase::getActualPatchReadRequestMaps(const MergeTreeReadTaskInfo & info, const MarkRangesPtr & actual_map) const
{
    if (!actual_map || actual_map == info.read_request_map || info.patch_read_request_maps.empty())
        return {};

    {
        std::lock_guard lock(part_read_request_maps_mutex);
        auto it = part_read_request_maps.find(&info);
        if (it != part_read_request_maps.end() && it->second.patch_maps_source == actual_map)
            return it->second.actual_patch_maps;
    }

    std::vector<MarkRangesPtr> actual_patch_maps;
    for (auto & ranges : ranges_in_patch_parts.getRanges(info.data_part_info->getDataPart(), info.patch_parts, *actual_map))
        actual_patch_maps.push_back(std::make_shared<const MarkRanges>(std::move(ranges)));

    std::lock_guard lock(part_read_request_maps_mutex);
    auto & part = part_read_request_maps[&info];
    part.patch_maps_source = actual_map;
    part.actual_patch_maps = actual_patch_maps;
    return actual_patch_maps;
}

}
