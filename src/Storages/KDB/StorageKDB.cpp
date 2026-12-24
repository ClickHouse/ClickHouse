#include <Storages/KDB/StorageKDB.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/CurrentThread.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/KDB/KDBColumnReader.h>
#include <Storages/KDB/KDBObjectStorageFiles.h>
#include <Storages/KDB/KDBRowSelector.h>
#include <Storages/KDB/KDBSettings.h>
#include <Storages/KDB/KDBWriter.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Storages/StorageFactory.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <condition_variable>
#include <filesystem>
#include <mutex>


namespace fs = std::filesystem;

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_kdb;
    extern const SettingsBool enable_multiple_prewhere_read_steps;
    extern const SettingsUInt64Auto schema_inference_make_columns_nullable;
    extern const SettingsBool use_kdb_sort_order;
    extern const SettingsBool use_query_condition_cache;
}

namespace KDBSetting
{
    extern const KDBSettingsString compression_method;
    extern const KDBSettingsUInt64 compression_level;
    extern const KDBSettingsUInt64 compression_block_size;
    extern const KDBSettingsUInt64 max_repeated_objects_size;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int FAULT_INJECTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

namespace FailPoints
{
    extern const char kdb_fail_to_keep_opened_part[];
}

namespace
{

using namespace KDB;

[[noreturn]] void throwTableDoesNotExist(const StorageKDB::Configuration & configuration)
{
    if (configuration.table_name.empty())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The kdb+ table {} does not exist", configuration.path);
    throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
        "The kdb+ database {} does not have the table {}", configuration.path, configuration.table_name);
}

/// The column of the partition of a partitioned table, for `rows` rows of a partition.
ColumnPtr makePartitionColumn(PartitionKind kind, Int64 value, size_t rows)
{
    DataTypePtr type = getPartitionDataType(kind);
    return type->createColumnConst(rows, Field(value))->convertToFullColumnIfConst();
}

/// The conditions that a source calculates itself, before it reads the columns that they do not need:
/// the filter of a row policy, and then `PREWHERE`. Several conditions of `PREWHERE` are several steps
/// (`enable_multiple_prewhere_read_steps`), the ones on the columns that take less first. A step is calculated
/// for the rows that the steps before it left, and its columns are read from the files for these rows only.
struct SourceFilter
{
    struct Step
    {
        ExpressionActionsPtr actions;
        String filter_column_name;
        /// A column of a filter that is not removed has its own values in the rows that pass:
        /// for `PREWHERE k` it is the column `k`, which is not read again.
        bool remove_filter_column = false;
        /// The columns of the table that the actions take.
        NamesAndTypesList input_columns;
    };

    VectorWithMemoryTracking<Step> steps;
};

/// Calculates the steps of `filter` for `num_rows` rows. `read_columns` puts the columns of the table that a step takes
/// into `block`, for the rows that are left. `leave_rows` is told which of the rows that are left pass a step, if not all do.
/// What is left in `block` is the rows that pass all steps, and `num_rows` is the number of them.
/// Returns false if no rows pass.
template <typename ReadColumns, typename LeaveRows>
bool executeSourceFilter(const SourceFilter & filter, Block & block, size_t & num_rows, ReadColumns && read_columns, LeaveRows && leave_rows)
{
    for (const auto & step : filter.steps)
    {
        read_columns(step.input_columns);
        step.actions->execute(block, num_rows);

        size_t filter_position = block.getPositionByName(step.filter_column_name);
        ColumnPtr filter_column = block.getByPosition(filter_position).column;

        ConstantFilterDescription constant_filter(*filter_column);
        if (constant_filter.always_false)
            return false;

        if (!constant_filter.always_true)
        {
            FilterDescription filter_description(*filter_column);
            size_t num_passed_rows = filter_description.countBytesInFilter();
            if (!num_passed_rows)
                return false;

            if (num_passed_rows != num_rows)
            {
                for (auto & column : block)
                    column.column = filter_description.filter(*column.column, num_passed_rows);
                leave_rows(*filter_description.data, num_passed_rows);
                num_rows = num_passed_rows;
            }
        }

        if (step.remove_filter_column)
            block.erase(filter_position);
    }
    return true;
}

/// The columns of a block in the order of `header`. They are found by name: where the columns that the steps of a filter
/// make are in the block depends on the steps.
Columns getColumnsOfHeader(const Block & block, const Block & header)
{
    Columns columns;
    columns.reserve(header.columns());
    for (const auto & column : header)
        columns.push_back(block.getByName(column.name).column);
    return columns;
}

/// The rows of a part of a table are taken in granules of this many rows for the query condition cache: an entry
/// of the cache tells the granules of a part where no row satisfies a condition, and a query with the same condition
/// does not read them. The files of a table have no marks, so the size of a granule is free. With smaller granules
/// fewer rows are read around the rows that satisfy a condition, and a granule is more rows than `max_rows_between_ranges`,
/// so not reading one is worth reading the files at another place.
constexpr UInt64 query_condition_cache_granule_rows = 1024;

/// How the sources of a query use the query condition cache.
///
/// The condition is the one of `PREWHERE`, which the sources calculate themselves: the conditions of `WHERE` are moved
/// to it by default (`optimize_move_to_prewhere`). The granules that the cache tells to have no rows for the condition
/// are not read. A source tells the cache the granules that it has calculated the condition for all rows of, with no row
/// passing. This is what `MergeTree` and `Memory` tables do with the condition of `PREWHERE`, under the same hash.
///
/// An entry is about the content of the files that the condition takes: see `ReadState::makeCacheKey`.
struct QueryConditionCacheUse
{
    QueryConditionCachePtr cache;
    UUID table_id;
    UInt64 condition_hash = 0;
    /// The condition as a text, for `system.query_condition_cache`.
    String condition;
    /// The columns of the table that the condition takes, in the order of their names.
    NamesAndTypesList columns;
    /// A hash of the columns of the table as they are declared: the values of the files are read as these types.
    UInt64 columns_hash = 0;
    /// False if the sources remove rows before they calculate the condition, as the filter of a row policy does:
    /// then a granule with no row passing can have rows that satisfy the condition, so the granules are only skipped.
    bool write = false;
};

/// What the sources of a query that reads a splayed or a partitioned table share.
struct ReadState
{
    /// What the entries of the query condition cache about a part of the table are found by.
    struct CacheKey
    {
        String part_name;
        size_t num_granules = 0;
    };
    using CacheKeyPtr = std::shared_ptr<const CacheKey>;

    /// The rows of a block: they are of one part, and they are not always next to each other.
    struct Task
    {
        size_t part = 0;
        /// The number of the rows of the part, as its first column tells it.
        UInt64 part_rows = 0;
        RowRanges ranges;
        UInt64 rows = 0;
        /// Set if the source tells the query condition cache what it finds in these rows.
        CacheKeyPtr cache_key;
    };

    ReadState(
        TableLocation location_,
        const Block & source_header,
        const Block & header_,
        SourceFilter filter_,
        size_t max_block_size_,
        UInt64 max_repeated_objects_size_,
        std::shared_ptr<const RowSelector> row_selector_,
        std::optional<QueryConditionCacheUse> cache_use_)
        : location(std::move(location_))
        , header(header_)
        , filter(std::move(filter_))
        , max_block_size(std::max<size_t>(max_block_size_, 1))
        , max_repeated_objects_size(max_repeated_objects_size_)
        , cache_use(std::move(cache_use_))
        , row_selector(std::move(row_selector_))
    {
        for (const auto & column : source_header)
        {
            source_columns.emplace_back(column.name, column.type);
            if (header.has(column.name))
                output_columns.emplace_back(column.name, column.type);
        }
    }

    /// The next rows to read. The number of rows of a table is the number of rows of its first column
    /// at the moment when the first of the rows are asked for: what is appended later is not read.
    /// If the order of the rows tells which of them the conditions of the query can hold for, only these rows are read.
    ///
    /// A part is looked at (the number of its rows, the rows to read) by the source that asks for rows when there are none,
    /// and not under the lock: for a part in an object storage these are requests, and the sources make them at the same time.
    /// The rows of a part that was looked at are for all sources.
    std::optional<Task> getTask()
    {
        std::unique_lock lock(mutex);
        while (true)
        {
            while (!opened_parts.empty())
            {
                OpenedPart & opened = opened_parts.front();
                while (opened.next_range < opened.ranges.size()
                    && opened.ranges[opened.next_range].begin == opened.ranges[opened.next_range].end)
                    ++opened.next_range;
                if (opened.next_range == opened.ranges.size())
                {
                    opened_parts.pop_front();
                    continue;
                }

                /// A block takes the rows of as many ranges as it has room for: a block for every range of a few rows
                /// would take longer than the rows of it.
                Task task;
                task.part = opened.part;
                task.part_rows = opened.rows;
                /// A source tells the query condition cache about the granules that it has all rows of.
                /// So a block ends where a granule ends, if it has room for a granule.
                bool ends_with_granule = cache_use && cache_use->write && opened.cache_key;
                if (ends_with_granule)
                    task.cache_key = opened.cache_key;
                while (task.rows < max_block_size && opened.next_range < opened.ranges.size())
                {
                    RowRange & range = opened.ranges[opened.next_range];
                    UInt64 rows = std::min<UInt64>(max_block_size - task.rows, range.end - range.begin);
                    if (ends_with_granule && rows < range.end - range.begin)
                    {
                        /// The range goes on after the block: the block takes its rows up to the last granule that ends there.
                        /// If no granule ends there, the rows are for the next block, unless this block has no rows yet.
                        UInt64 end = range.begin + rows;
                        UInt64 end_of_granule = end - end % query_condition_cache_granule_rows;
                        if (end_of_granule > range.begin)
                            rows = end_of_granule - range.begin;
                        else if (task.rows)
                            break;
                    }
                    if (rows)
                        task.ranges.push_back({range.begin, range.begin + rows});
                    task.rows += rows;
                    range.begin += rows;
                    if (range.begin == range.end)
                        ++opened.next_range;
                }
                return task;
            }

            if (next_part < location.parts.size())
            {
                size_t part = next_part++;
                ++parts_being_opened;
                /// The sources that wait for this part are told when this source is done with it, whatever comes of it:
                /// also when looking at the part fails, and when the part does not get to the list because of the limit
                /// of memory. Otherwise they would wait for a part that no source looks at any more, and the query
                /// would not end.
                SCOPE_EXIT({
                    if (!lock.owns_lock())
                        lock.lock();
                    --parts_being_opened;
                    part_is_opened.notify_all();
                });

                lock.unlock();
                OpenedPart opened = openPart(part);
                lock.lock();

                /// The part is put to a list, which can fail because of the limit of memory.
                fiu_do_on(FailPoints::kdb_fail_to_keep_opened_part,
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to keep a part of a kdb+ table that was looked at"););
                if (!opened.ranges.empty())
                    opened_parts.push_back(std::move(opened));
                continue;
            }

            if (!parts_being_opened)
                return {};
            /// Another source is looking at a part, and its rows are for this source as well.
            part_is_opened.wait(lock);
        }
    }

    const TableLocation location;
    /// What a source gives: the columns of the table that the query asked for, as the filter leaves them.
    const Block header;
    const SourceFilter filter;
    /// The columns of the table that the query takes: the ones of the filter and the ones of `header`.
    NamesAndTypesList source_columns;
    /// The columns of the table that are in `header`: the ones that the filter did not read are read after it.
    NamesAndTypesList output_columns;
    const size_t max_block_size;
    const UInt64 max_repeated_objects_size;
    const std::optional<QueryConditionCacheUse> cache_use;
    SymbolDomainCache domains;

private:
    /// A part that was looked at, and the rows of it that are not read yet.
    struct OpenedPart
    {
        size_t part = 0;
        UInt64 rows = 0;
        RowRanges ranges;
        size_t next_range = 0;
        /// Nothing if the query condition cache is not used for the part.
        CacheKeyPtr cache_key;
    };

    /// What the entries of the query condition cache about a part are found by: the directory of the part, and what tells
    /// the content that the condition is calculated for. The content is the rows of the files of the columns
    /// that the condition takes, read as the table declares the columns, and for a column of symbols also the list
    /// of the symbols of the database, which has their names. So the name has the number of the rows of the part,
    /// a hash of the columns of the table, and the versions of these files (see `IFiles::getVersionOfFile`): when rows
    /// are appended to the part, or a file is replaced, or a symbol is added to the list, the entries are other ones.
    /// Nothing if something does not tell the content: the cache is not used for the part then.
    [[nodiscard]] CacheKeyPtr makeCacheKey(const TablePart & part, UInt64 rows)
    {
        String version = fmt::format("{}_{:016x}", rows, cache_use->columns_hash);
        for (const auto & column : cache_use->columns)
        {
            /// The partition is not a file: it is the name of the directory, which is in the path of the part.
            if (location.form == TableForm::Partitioned && column.name == partitionColumnName(location.partition_kind))
                continue;

            /// A column that the part does not have fails the query when a source opens it.
            String path = joinPath(part.path, column.name);
            if (!part.files->isFile(path))
                return {};

            /// A column that is one serialized object is loaded as a whole to tell what it holds.
            {
                FileReader file(*part.files, path);
                if (readColumnFileInfo(file).layout == ColumnLayout::Serialized)
                    return {};
            }

            ColumnReader reader(part.files, path, location.root, domains, tryGetKindForDataType(column.type));
            if (reader.getKind().type == TypeCode::Symbol)
            {
                /// The symbols of a column of lists can be in the lists of symbols that the lists themselves refer to.
                auto path_of_symbols = reader.getPathOfSymbolsList();
                if (!path_of_symbols)
                    return {};
                String version_of_symbols = getLocalFiles()->getVersionOfFile(*path_of_symbols);
                if (version_of_symbols.empty())
                    return {};
                version += fmt::format("/{}={}", *path_of_symbols, version_of_symbols);
            }

            /// The file of the column, and the files of its lists and of their symbols, if it has them.
            for (std::string_view suffix : {"", "#", "##"})
            {
                String path_of_file = path + String(suffix);
                if (!suffix.empty() && !part.files->isFile(path_of_file))
                    continue;
                String version_of_file = part.files->getVersionOfFile(path_of_file);
                if (version_of_file.empty())
                    return {};
                version += fmt::format("/{}{}={}", column.name, suffix, version_of_file);
            }
        }

        auto key = std::make_shared<CacheKey>();
        key->part_name = QueryConditionCache::makeFilePartName(part.path, version);
        key->num_granules = (rows + query_condition_cache_granule_rows - 1) / query_condition_cache_granule_rows;
        return key;
    }

    /// The rows of the granules of a part that the query condition cache does not tell to skip.
    /// Nothing if the cache has no entry about the part.
    [[nodiscard]] std::optional<RowRanges> readQueryConditionCache(const TablePart & part, const CacheKey & key, UInt64 rows) const
    {
        auto entry = cache_use->cache->read(cache_use->table_id, key.part_name, cache_use->condition_hash);
        if (!entry)
            return {};

        /// The number of the rows is in the name of the part.
        if (entry->size() != key.num_granules)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The entry of the query condition cache for the part {} of a kdb+ table has {} granules instead of {}",
                part.path, entry->size(), key.num_granules);

        RowRanges res;
        for (size_t granule = 0; granule < key.num_granules; ++granule)
        {
            if (!(*entry)[granule])
                continue;
            UInt64 begin = granule * query_condition_cache_granule_rows;
            UInt64 end = std::min(begin + query_condition_cache_granule_rows, rows);
            if (!res.empty() && res.back().end == begin)
                res.back().end = end;
            else
                res.push_back({begin, end});
        }
        return res;
    }

    OpenedPart openPart(size_t part_index)
    {
        OpenedPart res;
        res.part = part_index;
        const TablePart & part = location.parts[part_index];
        /// A partition in an object storage is in the list of the parts without a look at its files: see `locateTable`.
        if (!hasTable(part))
            return res;

        String column_of_partitions = location.getColumnOfPartitions();

        /// The files of a part in an object storage are read by requests: the first column, which tells the number
        /// of the rows, and the columns of the query are asked for at the same time, and what is brought is for all sources.
        Names columns_to_read;
        if (!part.files->isLocal())
        {
            Names part_columns = readColumnNames(*part.files, part.path, column_of_partitions);
            NameSet names_of_part_columns(part_columns.begin(), part_columns.end());
            Names columns_to_open{part_columns.front()};
            for (const auto & column : source_columns)
                if (column.name != columns_to_open.front() && names_of_part_columns.contains(column.name))
                    columns_to_open.push_back(column.name);

            /// The rows of the columns that the first step of the filter takes are read whatever the filter leaves,
            /// and so are the rows of all columns if there is no filter.
            for (const auto & column : filter.steps.empty() ? source_columns : filter.steps.front().input_columns)
                if (names_of_part_columns.contains(column.name))
                    columns_to_read.push_back(column.name);

            /// The query condition cache can tell that no rows of the part are needed: the rows are asked for after it.
            prefetchColumnFiles(*part.files, part.path, columns_to_open, cache_use ? Names{} : columns_to_read);
        }

        res.rows = countSplayedTableRows(*part.files, part.path, column_of_partitions);

        /// One directory of an object storage can be a partition in two segments: under two names of the host of the storage,
        /// for example, which the URLs of the segments do not tell (see `IFiles::getPlace`). Its rows would be read twice.
        /// So the directories of one partition in the storages are told apart by their files, as the directories
        /// of the file system are told apart by their inodes in `locateTable`. The lists of the files are the ones
        /// that the parts are read with, so this takes no request. The directory that is later in the list is refused.
        if (res.rows && !part.files->isLocal())
        {
            String identity;
            for (size_t i = part_index; i > 0 && location.parts[i - 1].partition_value == part.partition_value; --i)
            {
                const TablePart & other = location.parts[i - 1];
                if (other.files->isLocal())
                    continue;
                if (identity.empty())
                {
                    identity = part.files->getIdentityOfDirectory(part.path);
                    if (identity.empty())
                        break;
                }
                if (identity == other.files->getIdentityOfDirectory(other.path))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The directories {} and {} of the kdb+ table {} have the same files, with the same sizes, tags "
                        "and modification times: they are one directory of an object storage that two URLs lead to, "
                        "so its rows would be read twice",
                        other.path, part.path, location.table_name);
            }
        }

        /// The granules that the query condition cache tells to have no rows for the condition of the query are not read.
        /// If these are all granules of the part, nothing else of the part is looked at.
        std::optional<RowRanges> rows_of_granules_to_read;
        if (cache_use && res.rows)
        {
            res.cache_key = makeCacheKey(part, res.rows);
            if (res.cache_key)
                rows_of_granules_to_read = readQueryConditionCache(part, *res.cache_key, res.rows);
            if (rows_of_granules_to_read && rows_of_granules_to_read->empty())
                return res;
        }

        if (cache_use && !part.files->isLocal())
            prefetchColumnFiles(*part.files, part.path, {}, columns_to_read);

        if (row_selector)
            res.ranges = row_selector->select(part.files, part.path, column_of_partitions, location.root, domains, res.rows);
        else if (res.rows)
            res.ranges.push_back({0, res.rows});

        if (rows_of_granules_to_read)
            res.ranges = intersectRowRanges(res.ranges, *rows_of_granules_to_read);
        return res;
    }

    const std::shared_ptr<const RowSelector> row_selector;

    std::mutex mutex;
    std::condition_variable part_is_opened;
    size_t next_part = 0;
    size_t parts_being_opened = 0;
    /// In the order in which the sources finished looking at them: it is the order of the parts if there is one source.
    DequeWithMemoryTracking<OpenedPart> opened_parts;
};

/// The first position from `pos` where `data` is not zero, or `size`.
size_t skipZeros(const UInt8 * data, size_t pos, size_t size)
{
    while (pos + sizeof(UInt64) <= size && unalignedLoad<UInt64>(data + pos) == 0)
        pos += sizeof(UInt64);
    while (pos < size && !data[pos])
        ++pos;
    return pos;
}

/// The rows of a block that the conditions have left so far, and the rows that are read from the files for them:
/// the rows between two rows that are left are read as well if they are few, see `max_rows_between_ranges`.
struct RowSelection
{
    explicit RowSelection(const ReadState::Task & task)
        : ranges(task.ranges), rows_to_read(task.rows), rows(task.rows)
    {
    }

    /// Leaves the rows that `passed` is not zero for. `passed` is about the rows that are left now.
    void leave(IColumnFilterView passed, size_t num_passed_rows)
    {
        chassert(passed.size() == rows);

        /// Which of the rows that were read are left now.
        IColumn::Filter left(rows_to_read);
        if (mask.empty())
        {
            for (size_t i = 0; i < rows_to_read; ++i)
                left[i] = passed[i] != 0;
        }
        else
        {
            /// `passed` has a value only for a row that was left before: the position in it moves only for such a row.
            size_t pos = 0;
            for (size_t i = 0; i < rows_to_read; ++i)
            {
                left[i] = 0;
                if (mask[i])
                {
                    left[i] = passed[pos] != 0;
                    ++pos;
                }
            }
            chassert(pos == rows);
        }

        RowRanges new_ranges;
        IColumn::Filter new_mask;
        size_t offset = 0;
        for (const auto & range : ranges)
        {
            const UInt8 * data = left.data() + offset;
            size_t size = range.end - range.begin;
            offset += size;

            size_t pos = 0;
            while (true)
            {
                pos = skipZeros(data, pos, size);
                if (pos == size)
                    break;

                /// Up to the last row that is left before more rows that are not left than it is worth to read.
                size_t begin = pos;
                size_t last = pos;
                for (++pos; pos < size; ++pos)
                {
                    if (data[pos])
                        last = pos;
                    else if (pos - last > max_rows_between_ranges)
                        break;
                }

                new_ranges.push_back({range.begin + begin, range.begin + last + 1});
                new_mask.insert(data + begin, data + last + 1);
            }
        }

        ranges = std::move(new_ranges);
        rows_to_read = new_mask.size();
        rows = num_passed_rows;
        if (rows_to_read == rows)
            new_mask = {};
        mask = std::move(new_mask);
    }

    /// The rows to read from the files.
    RowRanges ranges;
    UInt64 rows_to_read;
    /// Which of the rows to read are left. Empty if all of them are.
    IColumn::Filter mask;
    /// The number of the rows that are left.
    UInt64 rows;
};

class KDBSource final : public ISource
{
public:
    explicit KDBSource(std::shared_ptr<ReadState> state_)
        : ISource(std::make_shared<const Block>(state_->header)), state(std::move(state_))
    {
    }

    [[nodiscard]] String getName() const override { return "KDB"; }

protected:
    /// The rows of a block that pass the filter of the source. If none of them pass, it is a block without rows, and not
    /// the next block: so the query sees what was read, checks its limits, and can be cancelled, whatever the filter leaves.
    std::optional<Chunk> tryGenerate() override
    {
        auto task = state->getTask();
        if (!task)
            return {};

        const TablePart & part = state->location.parts[task->part];
        if (!open_part || *open_part != task->part)
        {
            readers.clear();
            part_columns.clear();
            for (auto & name : readColumnNames(*part.files, part.path, state->location.getColumnOfPartitions()))
                part_columns.insert(std::move(name));
            open_part = task->part;

            /// The files of all columns of the query are opened here, and not when their rows are needed. So what is wrong
            /// with a file (it is not there, it is not a column, it has less rows than the table, its list of symbols
            /// is not there) fails the query whatever rows the filter leaves: if a query fails does not depend on where
            /// its conditions are calculated. What is wrong with the rows that are not read is not found.
            for (const auto & column : state->source_columns)
                if (!isPartitionColumn(column.name))
                    getReader(part, column, task->part_rows);
        }

        RowSelection selection(*task);
        Block block;
        size_t num_rows = task->rows;
        size_t read_bytes = 0;

        /// A column is read for the rows that are left when it is needed for the first time.
        auto read_columns = [&](const NamesAndTypesList & columns)
        {
            for (const auto & column : columns)
                if (!block.has(column.name))
                    block.insert({readColumn(part, column, task->part_rows, selection, read_bytes), column.type, column.name});
        };

        bool has_rows = executeSourceFilter(state->filter, block, num_rows, read_columns,
            [&](IColumnFilterView passed, size_t num_passed_rows) { selection.leave(passed, num_passed_rows); });

        if (task->cache_key)
            writeToQueryConditionCache(*task, has_rows, selection);

        if (has_rows)
            read_columns(state->output_columns);

        /// What was read is the rows of the block, as `ReadFromMergeTree` tells it for its `PREWHERE`: so `max_rows_to_read`
        /// and the like are about the rows that were looked at, and not about the rows that pass.
        progress(task->rows, read_bytes);

        if (!has_rows)
            return Chunk();
        return Chunk(getColumnsOfHeader(block, state->header), num_rows);
    }

private:
    /// Tells the query condition cache the granules of a block where no row satisfies the condition of the query.
    /// These are the granules that the block has all rows of, so that the condition was calculated for every row of them,
    /// and that the filter has left no row of. A granule that the order of the rows of the table has left only a part of
    /// is not such a granule: nothing is known about its other rows.
    void writeToQueryConditionCache(const ReadState::Task & task, bool has_rows, const RowSelection & selection) const
    {
        constexpr UInt64 granule_rows = query_condition_cache_granule_rows;
        const auto & cache_use = *state->cache_use;

        /// The granules that have a row which is left.
        UInt64 first_granule = task.ranges.front().begin / granule_rows;
        UInt64 last_granule = (task.ranges.back().end - 1) / granule_rows;
        PODArray<UInt8> granules_with_rows(last_granule - first_granule + 1, 0);
        if (has_rows)
        {
            size_t pos = 0;
            for (const auto & range : selection.ranges)
            {
                for (UInt64 row = range.begin; row < range.end; ++row, ++pos)
                    if (selection.mask.empty() || selection.mask[pos])
                        granules_with_rows[row / granule_rows - first_granule] = 1;
            }
        }

        MarkRanges granules_without_matches;
        for (const auto & range : task.ranges)
        {
            for (UInt64 granule = (range.begin + granule_rows - 1) / granule_rows;; ++granule)
            {
                UInt64 begin = granule * granule_rows;
                UInt64 end = std::min(begin + granule_rows, task.part_rows);
                if (begin >= range.end || end > range.end)
                    break;
                if (granules_with_rows[granule - first_granule])
                    continue;
                if (!granules_without_matches.empty() && granules_without_matches.back().end == granule)
                    ++granules_without_matches.back().end;
                else
                    granules_without_matches.emplace_back(granule, granule + 1);
            }
        }

        if (!granules_without_matches.empty())
            cache_use.cache->write(
                cache_use.table_id, task.cache_key->part_name, cache_use.condition_hash, cache_use.condition,
                granules_without_matches, task.cache_key->num_granules, /*has_final_mark=*/ false);
    }

    /// The rows of a column that are left, as the query reads them.
    [[nodiscard]] bool isPartitionColumn(const String & name) const
    {
        return state->location.form == TableForm::Partitioned && name == partitionColumnName(state->location.partition_kind);
    }

    /// The file of a column of the part that is open.
    ColumnReader & getReader(const TablePart & part, const NameAndTypePair & column, UInt64 part_rows)
    {
        auto & reader = readers[column.name];
        if (reader)
            return *reader;

        if (!part_columns.contains(column.name))
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "The kdb+ table in the directory {} does not have the column {}", part.path, column.name);

        String path = joinPath(part.path, column.name);
        auto new_reader = std::make_unique<ColumnReader>(
            part.files, path, state->location.root, state->domains, tryGetKindForDataType(column.type));
        /// More rows than the table has are not an error: the first column of a table tells the number of its rows,
        /// and it is the last one that gets the rows of an `INSERT`. So what a column has after the rows of the table
        /// is the rows of an `INSERT` that is being done, or of one that was stopped in the middle, and it is not read.
        if (new_reader->rows() < part_rows)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The column {} has {} rows, and the table has {} rows. The columns of the table have different numbers of rows",
                path, new_reader->rows(), part_rows);
        new_reader->loadSymbols();

        reader = std::move(new_reader);
        return *reader;
    }

    ColumnPtr readColumn(
        const TablePart & part, const NameAndTypePair & column, UInt64 part_rows, const RowSelection & selection, size_t & read_bytes)
    {
        if (isPartitionColumn(column.name))
        {
            /// The partition is not a file: it is the name of the directory.
            return convertColumn(
                makePartitionColumn(state->location.partition_kind, part.partition_value, selection.rows),
                getPartitionDataType(state->location.partition_kind),
                column.type);
        }

        ColumnReader & reader = getReader(part, column, part_rows);
        ColumnPtr rows = readRanges(reader, selection);
        read_bytes += rows->byteSize();
        if (!selection.mask.empty())
            rows = rows->filter(selection.mask, selection.rows);
        return convertColumn(rows, reader.getKind(), column.type);
    }

    /// The rows to read, as they are in the file of a column.
    ColumnPtr readRanges(ColumnReader & reader, const RowSelection & selection) const
    {
        const auto & ranges = selection.ranges;
        if (ranges.size() == 1)
            return reader.read(ranges.front().begin, selection.rows_to_read, state->max_repeated_objects_size);

        MutableColumnPtr res;
        for (const auto & range : ranges)
        {
            ColumnPtr rows = reader.read(range.begin, range.end - range.begin, state->max_repeated_objects_size);
            if (!res)
            {
                res = rows->cloneEmpty();
                res->reserve(selection.rows_to_read);
            }
            res->insertRangeFrom(*rows, 0, rows->size());
        }
        return res;
    }

    std::shared_ptr<ReadState> state;
    std::optional<size_t> open_part;
    SetWithMemoryTracking<String> part_columns;
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<ColumnReader>> readers;
};

/// A flat table is a serialized object, so it is loaded as a whole.
class KDBFlatSource final : public ISource
{
public:
    KDBFlatSource(const Block & source_header_, const Block & header_, SourceFilter filter_, String path_, size_t max_block_size_)
        : ISource(std::make_shared<const Block>(header_))
        , source_header(source_header_)
        , header(header_)
        , filter(std::move(filter_))
        , path(std::move(path_))
        , max_block_size(std::max<size_t>(max_block_size_, 1))
    {
    }

    [[nodiscard]] String getName() const override { return "KDBFlat"; }

protected:
    /// As in `KDBSource`: a block without rows if none of its rows pass the filter.
    std::optional<Chunk> tryGenerate() override
    {
        if (!loaded)
        {
            loaded = true;
            FlatTable table = readFlatTable(path, [&](const String & name)
            {
                FlatColumnRequest request;
                if (const auto * column = source_header.findByName(name))
                {
                    request.needed = true;
                    request.hint = tryGetKindForDataType(column->type);
                }
                return request;
            });

            rows = table.rows;
            for (const auto & column : source_header)
            {
                size_t pos = 0;
                while (pos < table.columns.size() && table.columns[pos].name != column.name)
                    ++pos;
                if (pos == table.columns.size())
                    throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                        "The kdb+ table in the file {} does not have the column {}", path, column.name);
                columns.push_back(convertColumn(table.data[pos], table.columns[pos].kind, column.type));
            }
        }

        if (offset >= rows)
            return {};

        size_t count = std::min<UInt64>(max_block_size, rows - offset);
        Block block;
        size_t read_bytes = 0;
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto & column = source_header.getByPosition(i);
            block.insert({columns[i]->cut(offset, count), column.type, column.name});
            read_bytes += block.getByPosition(i).column->byteSize();
        }
        offset += count;

        /// All columns are loaded already, so the filter has nothing to read.
        size_t num_rows = count;
        bool has_rows = executeSourceFilter(filter, block, num_rows, [](const NamesAndTypesList &) {}, [](IColumnFilterView, size_t) {});

        progress(count, read_bytes);

        if (!has_rows)
            return Chunk();
        return Chunk(getColumnsOfHeader(block, header), num_rows);
    }

private:
    /// The columns of the table that the query asked for, and what the source gives: these columns as the filter leaves them.
    Block source_header;
    Block header;
    SourceFilter filter;
    String path;
    size_t max_block_size;
    bool loaded = false;
    Columns columns;
    UInt64 rows = 0;
    UInt64 offset = 0;
};

class ReadFromKDB final : public SourceStepWithFilter
{
public:
    ReadFromKDB(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        StorageKDB::Configuration configuration_,
        size_t max_block_size_,
        size_t num_streams_)
        : SourceStepWithFilter(
            /// The query can have `PREWHERE` and the filter of a row policy already. The sources calculate them,
            /// so what the step gives is the columns as they leave them.
            std::make_shared<const Block>(SourceStepWithFilter::applyPrewhereActions(
                storage_snapshot_->getSampleBlockForColumns(column_names_),
                query_info_.row_level_filter,
                query_info_.prewhere_info)),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , configuration(std::move(configuration_))
        , max_block_size(max_block_size_)
        , num_streams(num_streams_)
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromKDB"; }

    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

        /// The sources calculate `PREWHERE` and the filter of a row policy, and they start as soon as the query is run.
        /// So the sets of the conditions like `k IN (SELECT ...)` are made here, as `ReadFromMemoryStorageStep` does it
        /// and for the reasons that it tells: the step of the plan that makes the sets is not always done before a source reads.
        if (query_info.row_level_filter)
            VirtualColumnUtils::buildSetsForDAG(query_info.row_level_filter->actions, context);
        if (query_info.prewhere_info)
            VirtualColumnUtils::buildSetsForDAG(query_info.prewhere_info->prewhere_actions, context);
        filters_applied = true;

        if (!filter_actions_dag)
            return;

        locate();
        /// A table in one file is loaded as a whole.
        if (location->form == TableForm::Flat)
            return;

        String partition_column_name;
        if (location->form == TableForm::Partitioned)
        {
            partition_column_name = partitionColumnName(location->partition_kind);
            choosePartitions(partition_column_name);
        }

        if (context->getSettingsRef()[Setting::use_kdb_sort_order])
        {
            auto selector = std::make_shared<RowSelector>(
                *filter_actions_dag,
                storage_snapshot->metadata->getColumns(),
                storage_snapshot->metadata->getSortingKeyColumns(),
                partition_column_name,
                context,
                /* calculate_conditions = */ !query_info.row_level_filter);
            row_selector = nullptr;
            if (selector->isUseful())
                row_selector = std::move(selector);
        }
    }

    /// The conditions of `WHERE` that the optimizer moves to `PREWHERE` come here, after `applyFilters`.
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override
    {
        SourceStepWithFilter::updatePrewhereInfo(prewhere_info_value);

        /// Their sets are made here then, apart from the ones of `GLOBAL IN`: see `ReadFromMemoryStorageStep::updatePrewhereInfo`.
        if (filters_applied && query_info.prewhere_info)
            VirtualColumnUtils::buildSetsForDAGExcludingGlobalIn(query_info.prewhere_info->prewhere_actions, context);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        locate();
        const Block & header = *getOutputHeader();
        Block source_header = storage_snapshot->getSampleBlockForColumns(required_source_columns);
        SourceFilter filter = makeSourceFilter(source_header);

        Pipe pipe;
        if (location->form == TableForm::Flat)
        {
            pipe = Pipe(std::make_shared<KDBFlatSource>(source_header, header, std::move(filter), location->path, max_block_size));
        }
        else
        {
            /// Every source opens the files that it reads, so there is no use of more sources than partitions,
            /// unless the table is one directory that all sources read.
            auto state = std::make_shared<ReadState>(
                std::move(*location), source_header, header, std::move(filter), max_block_size,
                configuration.max_repeated_objects_size, row_selector, makeQueryConditionCacheUse(source_header));
            location.reset();

            Pipes pipes;
            size_t streams = std::max<size_t>(num_streams, 1);
            for (size_t i = 0; i < streams; ++i)
                pipes.emplace_back(std::make_shared<KDBSource>(state));
            pipe = Pipe::unitePipes(std::move(pipes));
        }

        /// The limits on what a query reads (`max_rows_to_read` and the like).
        for (const auto & processor : pipe.getProcessors())
            processor->setStorageLimits(query_info.storage_limits);

        pipeline.init(std::move(pipe));
    }

private:
    /// What the sources calculate themselves: see `SourceFilter`.
    [[nodiscard]] SourceFilter makeSourceFilter(const Block & source_header) const
    {
        SourceFilter res;
        ExpressionActionsSettings actions_settings(context);

        /// The filter of a row policy is the first, so that the conditions of the query are never calculated
        /// for the rows that the policy hides. For the same reason the partitions and the groups of `p#` are chosen
        /// without calculating the conditions when there is a row policy: see `choosePartitions` and `RowSelector`.
        if (query_info.row_level_filter)
        {
            const auto & row_level_filter = *query_info.row_level_filter;
            res.steps.push_back({
                .actions = std::make_shared<ExpressionActions>(row_level_filter.actions.clone(), actions_settings),
                .filter_column_name = row_level_filter.column_name,
                .remove_filter_column = row_level_filter.do_remove_column,
                .input_columns = {},
            });
        }

        if (query_info.prewhere_info)
        {
            /// A function whose result depends on the rows that it is calculated for (`rowNumberInBlock`, `rand`)
            /// has to see all rows, and not only the ones that the conditions before it left: such a `PREWHERE` is one step.
            PrewhereExprInfo prewhere_steps;
            if (context->getSettingsRef()[Setting::enable_multiple_prewhere_read_steps]
                && !query_info.prewhere_info->prewhere_actions.hasNonDeterministicOrStatefulFunctions()
                && tryBuildPrewhereSteps(query_info.prewhere_info, actions_settings, prewhere_steps, /*force_short_circuit_execution=*/ false))
            {
                for (const auto & step : prewhere_steps.steps)
                    res.steps.push_back({
                        .actions = step->actions,
                        .filter_column_name = step->filter_column_name,
                        .remove_filter_column = step->remove_filter_column,
                        .input_columns = {},
                    });
            }
            else
            {
                const auto & prewhere_info = *query_info.prewhere_info;
                res.steps.push_back({
                    .actions = std::make_shared<ExpressionActions>(prewhere_info.prewhere_actions.clone(), actions_settings),
                    .filter_column_name = prewhere_info.prewhere_column_name,
                    .remove_filter_column = prewhere_info.remove_prewhere_column,
                    .input_columns = {},
                });
            }
        }

        for (auto & step : res.steps)
        {
            const Names required_columns = step.actions->getRequiredColumns();
            const NameSet required_names(required_columns.begin(), required_columns.end());
            for (const auto & column : source_header)
                if (required_names.contains(column.name))
                    step.input_columns.emplace_back(column.name, column.type);
        }
        return res;
    }

    /// How the sources use the query condition cache, if they do: see `QueryConditionCacheUse`.
    [[nodiscard]] std::optional<QueryConditionCacheUse> makeQueryConditionCacheUse(const Block & source_header) const
    {
        const auto & settings = context->getSettingsRef();
        if (!settings[Setting::use_query_condition_cache] || !query_info.prewhere_info)
            return {};

        /// The granules that the cache tells to skip are not given to the filter of a row policy and to `PREWHERE`,
        /// so they must not depend on the rows that they are calculated together with (`rowNumberInBlock`).
        const auto & prewhere_info = *query_info.prewhere_info;
        if (prewhere_info.prewhere_actions.hasNonDeterministicOrStatefulFunctions()
            || (query_info.row_level_filter && query_info.row_level_filter->actions.hasNonDeterministicOrStatefulFunctions()))
            return {};

        /// The hash of the condition is the one that `MergeTree` and `Memory` tables make of their `PREWHERE`.
        const auto * prewhere_node = prewhere_info.prewhere_actions.tryFindInOutputs(prewhere_info.prewhere_column_name);
        if (!prewhere_node || !VirtualColumnUtils::isDeterministic(prewhere_node))
            return {};

        auto cache = context->getQueryConditionCache();
        if (!cache)
            return {};

        const auto & columns = storage_snapshot->metadata->getColumns();

        QueryConditionCacheUse res;
        res.cache = std::move(cache);
        /// The table of a table function has no UUID: its entries are told from the entries of the other tables
        /// by the columns that it has, and from each other by the files, which are in the names of their parts.
        res.table_id = QueryConditionCache::getTableIdForFileEntries(
            storage_snapshot->storage.getStorageID().uuid, "KDB", "", columns, nullptr, nullptr);
        res.condition_hash = queryConditionCacheHash(prewhere_node->getHash(), queryConditionCacheSettingsSalt(settings));
        res.condition = prewhere_info.prewhere_column_name;
        res.columns_hash = sipHash64(columns.toString(/*include_comments=*/ false));
        res.write = !query_info.row_level_filter;

        Names required_columns = prewhere_info.prewhere_actions.getRequiredColumnsNames();
        std::sort(required_columns.begin(), required_columns.end());
        for (const auto & name : required_columns)
            if (const auto * column = source_header.findByName(name))
                res.columns.emplace_back(column->name, column->type);
        return res;
    }

    /// The partitions are chosen by the conditions on the column of the partition, if the table has this column.
    void choosePartitions(const String & partition_column_name)
    {
        const auto & columns = storage_snapshot->metadata->getColumns();
        if (!columns.hasPhysical(partition_column_name))
            return;

        /// The values of the partitions, as a query reads them from the column. The table can declare the column with another
        /// type than the one of the values of the partitions, and the conditions of the query are on the type of the table.
        DataTypePtr declared_type = columns.getPhysical(partition_column_name).type;
        DataTypePtr partition_type = getPartitionDataType(location->partition_kind);
        auto values_of_partitions = partition_type->createColumn();
        for (const auto & part : location->parts)
            values_of_partitions->insert(Field(part.partition_value));
        ColumnPtr partition_values = convertColumn(std::move(values_of_partitions), partition_type, declared_type);

        VectorWithMemoryTracking<size_t> kept_positions;
        if (query_info.row_level_filter)
        {
            /// The conditions of a query are not calculated for the rows that a row policy hides, and a partition can have
            /// only such rows: a condition that fails for the value of a partition, as `throwIf` does, would tell that
            /// there is such a partition. So the conditions are only analysed, as for the partitions of a `MergeTree` table.
            kept_positions = selectValuesByAnalysis(*filter_actions_dag, partition_column_name, declared_type, *partition_values, context);
        }
        else
        {
            /// The conditions that need this column and nothing else are calculated for the values of the partitions.
            Block block;
            block.insert({declared_type->createColumn(), declared_type, partition_column_name});
            auto partition_filter_dag
                = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &block, context);
            if (!partition_filter_dag)
                return;
            auto partition_filter = VirtualColumnUtils::buildFilterExpression(std::move(*partition_filter_dag), context);

            auto positions = ColumnUInt64::create();
            for (size_t i = 0; i < location->parts.size(); ++i)
                positions->insertValue(i);

            /// The conditions were taken for a block of the first column alone, so they do not see the second one,
            /// whatever columns the table has.
            block.getByPosition(0).column = partition_values;
            block.insert({std::move(positions), make_intrusive<DataTypeUInt64>(), "_position"});
            VirtualColumnUtils::filterBlockWithExpression(partition_filter, block);

            const auto & positions_left = assert_cast<const ColumnUInt64 &>(*block.getByPosition(1).column).getData();
            kept_positions.assign(positions_left.begin(), positions_left.end());
        }

        VectorWithMemoryTracking<TablePart> parts;
        parts.reserve(kept_positions.size());
        for (size_t position : kept_positions)
            parts.push_back(std::move(location->parts[position]));
        location->parts = std::move(parts);
    }

    void locate()
    {
        if (location)
            return;
        location = StorageKDB::locateTable(configuration, context);
        if (!location->exists)
            throwTableDoesNotExist(configuration);
    }

    StorageKDB::Configuration configuration;
    size_t max_block_size;
    size_t num_streams;
    std::optional<TableLocation> location;
    std::shared_ptr<const RowSelector> row_selector;
    bool filters_applied = false;
};

class KDBSink final : public SinkToStorage
{
public:
    KDBSink(SharedHeader header, std::unique_ptr<TableWriter> writer_)
        : SinkToStorage(std::move(header)), writer(std::move(writer_))
    {
    }

    [[nodiscard]] String getName() const override { return "KDBSink"; }

protected:
    void consume(Chunk & chunk) override
    {
        writer->write(getHeader().cloneWithColumns(chunk.getColumns()));
    }

    void onFinish() override
    {
        writer->finish();
    }

private:
    std::unique_ptr<TableWriter> writer;
};

}


StorageKDB::StorageKDB(
    const StorageID & table_id_,
    const Configuration & configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    const ASTPtr & partition_by,
    const ASTPtr & order_by,
    ContextPtr context)
    : IStorage(table_id_)
    , configuration(configuration_)
{
    configuration.requested_partition_kind = parsePartitionBy(partition_by);

    StorageInMemoryMetadata metadata;
    metadata.setColumns(columns_.empty() ? getTableStructureFromData(configuration, context) : columns_);
    metadata.setConstraints(constraints_);
    metadata.setComment(comment);
    if (order_by)
        metadata.sorting_key = KeyDescription::getKeyFromAST(order_by, metadata.columns, {}, context);
    setInMemoryMetadata(metadata);
}

void StorageKDB::checkDefinitionOfNewTable(ContextPtr context) const
{
    auto metadata = getInMemoryMetadataPtr(context, false);
    const auto & columns = metadata->getColumns();

    String partition_column_name;
    if (configuration.requested_partition_kind)
    {
        /// What `PARTITION BY` requires whatever files there are. A table without it could be created,
        /// and then no query could insert into it.
        partition_column_name = partitionColumnName(*configuration.requested_partition_kind);
        if (configuration.table_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A kdb+ table with PARTITION BY {} is a table of a partitioned database: "
                "specify the directory of the database and the name of the table",
                partition_column_name);

        if (!columns.hasPhysical(partition_column_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A kdb+ table with PARTITION BY {} has to have the column `{}` that is stored (not `ALIAS` or `EPHEMERAL`), "
                "and the columns that it stores are: {}",
                partition_column_name, partition_column_name, fmt::join(columns.getNamesOfPhysical(), ", "));
    }

    /// What is wrong with the path or with the name of the table is found as every query to the table would find it.
    TableLocation location = locateTable(configuration, context);

    /// The column of the partitions is what the files tell: a table that is told to have another one
    /// would have a column that no query can read, and no `INSERT` could write to it.
    if (configuration.requested_partition_kind)
        checkRequestedPartitionKind(location, *configuration.requested_partition_kind);

    /// The key is the columns that the rows are in the order of in the files, so it is made of the columns that are files.
    Names key_columns = metadata->getSortingKeyColumns();
    const auto & reverse_flags = metadata->getSortingKey().reverse_flags;
    if (std::find(reverse_flags.begin(), reverse_flags.end(), true) != reverse_flags.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The rows of a kdb+ table are in the ascending order of its key: DESC is not supported in ORDER BY");
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        const String & name = key_columns[i];
        if (!columns.hasPhysical(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The key of a kdb+ table (ORDER BY) is a list of columns that the table stores, and `{}` is not such a column", name);
        if (name == partition_column_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The key of a kdb+ table (ORDER BY) is the order of the rows inside of every partition, "
                "so the column of the partitions `{}` is not a part of it", name);
        if (std::find(key_columns.begin(), key_columns.begin() + i, name) != key_columns.begin() + i)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The key of a kdb+ table (ORDER BY) has the column `{}` twice", name);
    }
    if (!key_columns.empty() && location.exists && location.form == TableForm::Flat)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The kdb+ table {} is a table in one file, which is loaded as a whole, so a key (ORDER BY) is of no use for it", location.path);

    /// A column of the key has to have an order that kdb+ and ClickHouse agree on, and to be read with a type that keeps it:
    /// otherwise the key would be of no use for the queries, and nothing would tell that.
    auto check_key_column = [&](const String & name, const ColumnKind & kind)
    {
        DataTypePtr type = columns.getPhysical(name).type;
        if (!canBeOrdered(kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` cannot be in the key of a kdb+ table (ORDER BY): its values are {} in kdb+, "
                "and the columns of a key are symbols, numbers, dates or times. The symbols are `LowCardinality(String)`",
                name, kind.depth == 0 ? typeName(kind.type) : kindName(kind));
        if (!keepsOrder(getDataType(kind, true), type))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column `{}` cannot be in the key of a kdb+ table (ORDER BY) with the type {}: its values are {} in kdb+, "
                "and they are not in the same order when they are converted to this type. Declare the column as {}",
                name, type->getName(), typeName(kind.type), getDataType(kind, false)->getName());
    };

    if (!key_columns.empty() && location.exists)
    {
        /// The files of the latest partition tell what the columns are, as they tell the columns of the table.
        /// Only the columns of the key are looked at: the table can have a column that cannot be read,
        /// and it is read without that column.
        SymbolDomainCache domains;
        TableColumns table_columns = readSplayedTableColumns(
            location.parts.back().files, location.parts.back().path, location.root, domains, location.getColumnOfPartitions(), &key_columns);
        for (const auto & name : key_columns)
        {
            auto it = std::find_if(table_columns.begin(), table_columns.end(), [&](const TableColumn & column) { return column.name == name; });
            if (it == table_columns.end())
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                    "The kdb+ table in the directory {} does not have the column {} of the key (ORDER BY)", location.parts.back().path, name);
            check_key_column(name, it->kind);
        }
    }

    /// The columns of a table with files are columns that the files have: a table with another column would be created,
    /// and then every query that reads this column would fail, and `SELECT *` is such a query.
    /// Only the names are checked, and what the columns hold is not looked at: the table can be read with other types
    /// of its columns, and a column that is not listed can be one that cannot be read.
    if (location.exists)
    {
        Names names_in_files;
        if (location.form == TableForm::Flat)
        {
            /// The file is loaded, as every query to the table loads it. Nothing is needed of its columns, so they are only listed.
            FlatTable table = readFlatTable(location.path, [](const String &) { return FlatColumnRequest{}; });
            for (const auto & column : table.columns)
                names_in_files.push_back(column.name);
        }
        else
        {
            /// The column of the partitions is not a file: its values are the names of the directories of the partitions.
            /// If the directories of the table have a column with its name, that column is not seen.
            String column_of_partitions = location.getColumnOfPartitions();
            if (!column_of_partitions.empty())
                names_in_files.push_back(column_of_partitions);
            /// The latest partition tells the columns of a partitioned table, as it is in kdb+.
            for (auto & name : readColumnNames(*location.parts.back().files, location.parts.back().path, column_of_partitions))
                names_in_files.push_back(std::move(name));
        }

        SetWithMemoryTracking<String> columns_in_files(names_in_files.begin(), names_in_files.end());
        for (const auto & name : columns.getNamesOfPhysical())
            if (!columns_in_files.contains(name))
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                    "The kdb+ table in the {} {} does not have the column {}, so a table with this column cannot be created over it. "
                    "It has the columns: {}",
                    location.form == TableForm::Flat ? "file" : "directory",
                    location.form == TableForm::Flat ? location.path : location.parts.back().path,
                    name, fmt::join(names_in_files, ", "));
    }

    /// The rest is what `write` requires of a table that it creates, so that a table that no `INSERT` can write is not created.
    /// A table with files can be read with other types of its columns, with any type of the column of its partitions
    /// and with only this column, so this is only for a table that does not exist yet: inserting into it is the only use it has.
    if (location.exists)
        return;

    /// Rows are not inserted into the tables of a database that has a segment in an object storage
    /// (see `refuseSegmentInObjectStorage`), so nothing could write this table.
    if (location.has_remote_segments)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The kdb+ database {} does not have the table {}, and the table cannot be created: the database has a segment "
            "in an object storage, and rows are not inserted into the tables of such a database. "
            "What is in an object storage is only read, as it is for kdb+",
            configuration.path, configuration.table_name);

    NamesAndTypesList stored_columns = columns.getAllPhysical();
    if (configuration.requested_partition_kind)
    {
        if (stored_columns.size() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A partitioned kdb+ table has to have columns besides the column of its partitions");
        checkTypeOfPartitionColumnToInsert(*configuration.requested_partition_kind, columns.getPhysical(partition_column_name).type);
        /// It is not a file: its values are the names of the directories of the partitions.
        stored_columns.remove_if([&](const NameAndTypePair & column) { return column.name == partition_column_name; });
    }
    checkColumnsOfNewTable(stored_columns, location.path);
    for (const auto & name : key_columns)
        check_key_column(name, getKindForDataType(columns.getPhysical(name).type));

    /// The directory of a table that is not partitioned is known now, so it is checked as the first `INSERT` would check it.
    /// The directories of a partitioned table are created in the directory of the database, when the rows tell the partitions.
    if (configuration.requested_partition_kind)
        checkPlaceForNewDirectories(location.root);
    else
        checkDirectoryForNewTable(location.path);
}

std::optional<PartitionKind> StorageKDB::parsePartitionBy(const ASTPtr & partition_by)
{
    if (!partition_by)
        return {};

    if (const auto * identifier = partition_by->as<ASTIdentifier>())
    {
        for (auto kind : {PartitionKind::Date, PartitionKind::Month, PartitionKind::Year, PartitionKind::Int})
            if (identifier->name() == partitionColumnName(kind))
                return kind;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "A kdb+ table is partitioned by a column with the name `date`, `month`, `year` or `int`: the name tells the kind of the partitions. "
        "Got: PARTITION BY {}", partition_by->formatForErrorMessage());
}

TableLocation StorageKDB::locateTable(const Configuration & configuration, const ContextPtr & context)
{
    return KDB::locateTable(
        configuration.path, configuration.table_name, configuration.policy, configuration.requested_partition_kind,
        [&](const String & url) { return makeObjectStorageFiles(url, context); });
}

TableLocation StorageKDB::locateTableForInsert(const Configuration & configuration)
{
    return KDB::locateTable(
        configuration.path, configuration.table_name, configuration.policy, configuration.requested_partition_kind,
        refuseSegmentInObjectStorage);
}

StorageKDB::Configuration StorageKDB::getConfiguration(ASTs & args, const KDBSettings & settings, ContextPtr context)
{
    if (args.empty() || args.size() > 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "The `KDB` table engine and the `kdb` table function require 1 or 2 arguments: "
            "the path and, for a table of a database, the name of the table");

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    String path = checkAndGetLiteralArgument<String>(args[0], "path");
    String table_name;
    if (args.size() == 2)
    {
        table_name = checkAndGetLiteralArgument<String>(args[1], "table");
        if (table_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a kdb+ table is empty");
    }

    Configuration res;

    /// Like the other table engines that work with files: in the server, only the files inside of `user_files_path` can be used.
    String configured_user_files_path = context->getUserFilesPath();
    String user_files_path = pathToString(fs::weakly_canonical(pathFromString(configured_user_files_path)));
    res.policy.restricted = context->getApplicationType() == Context::ApplicationType::SERVER;
    res.policy.user_files_path = user_files_path;
    res.policy.configured_user_files_path = configured_user_files_path;

    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path to a kdb+ table is empty");
    fs::path full_path = pathFromString(path);
    if (full_path.is_relative())
        full_path = pathFromString(user_files_path) / full_path;
    res.path = pathToString(full_path);
    res.table_name = table_name;

    res.compression.algorithm = parseCompressionAlgorithm(settings[KDBSetting::compression_method]);
    UInt64 level = settings[KDBSetting::compression_level];
    if (level > std::numeric_limits<UInt8>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The compression level {} is too high for kdb+ files", level);
    res.compression.level = static_cast<UInt8>(level);
    res.compression.block_size = settings[KDBSetting::compression_block_size];
    validateCompressionParams(res.compression);
    res.max_repeated_objects_size = settings[KDBSetting::max_repeated_objects_size];

    return res;
}

ColumnsDescription StorageKDB::getTableStructureFromData(
    const Configuration & configuration, ContextPtr context, const ColumnsDescription & hint)
{
    TableLocation location = locateTable(configuration, context);
    if (!location.exists)
        throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
            "The kdb+ table {}{}{} does not exist, so its columns are not known. "
            "To create it, insert the result of a SELECT query or specify the columns in a CREATE TABLE query with the `KDB` engine",
            configuration.path, configuration.table_name.empty() ? "" : " / ", configuration.table_name);

    /// The values of many types of kdb+ can be nulls, and nothing in a file tells if a column has nulls.
    bool make_nullable = context->getSettingsRef()[Setting::schema_inference_make_columns_nullable].valueOr(2) != 0;

    NamesAndTypesList columns;
    /// The columns whose files do not tell what they hold.
    NameSet columns_of_any_lists;
    switch (location.form)
    {
        case TableForm::Flat:
        {
            FlatTable table = readFlatTable(location.path, [](const String &)
            {
                FlatColumnRequest request;
                request.kind_needed = true;
                return request;
            });
            for (const auto & column : table.columns)
                columns.emplace_back(column.name, getDataType(column.kind, make_nullable));
            break;
        }
        case TableForm::Splayed:
        case TableForm::Partitioned:
        {
            /// The columns of a partitioned table are the columns in its latest partition, as it is in kdb+.
            /// If the directories of the table have a column with the name of the column of the partitions,
            /// that column is not seen, and its file is not opened.
            SymbolDomainCache domains;
            TableColumns table_columns = readSplayedTableColumns(
                location.parts.back().files, location.parts.back().path, location.root, domains, location.getColumnOfPartitions());

            /// The column of the partitions is the first one.
            if (location.form == TableForm::Partitioned)
                columns.emplace_back(partitionColumnName(location.partition_kind), getPartitionDataType(location.partition_kind));

            for (const auto & column : table_columns)
            {
                columns.emplace_back(column.name, getDataType(column.kind, make_nullable));
                if (!column.kind_is_told)
                    columns_of_any_lists.insert(column.name);
            }
            break;
        }
    }

    if (columns.empty())
        throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE, "The kdb+ table {} has no columns", location.path);

    if (!columns_of_any_lists.empty() && hint.size() == columns.size())
    {
        auto hinted = hint.begin();
        for (auto & column : columns)
        {
            /// Only a type of lists can be the type of a column of lists.
            if (columns_of_any_lists.contains(column.name))
            {
                auto kind = tryGetKindForDataType(hinted->type);
                if (kind && kind->depth > 0)
                    column.type = hinted->type;
            }
            ++hinted;
        }
    }
    return ColumnsDescription(columns);
}

void StorageKDB::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum,
    size_t max_block_size,
    size_t num_streams)
{
    query_plan.addStep(std::make_unique<ReadFromKDB>(
        column_names, query_info, storage_snapshot, context, configuration, max_block_size, num_streams));
}

IStorage::ColumnSizeByName StorageKDB::getColumnSizes(const Names & columns, bool) const
{
    /// A value of a fixed size takes its size, and a symbol is a position in a list of symbols.
    /// A string or a list is a reference to another file, with the bytes of it there: it is not known how many,
    /// and it is more than every value of a fixed size takes.
    static constexpr UInt64 bytes_of_symbol = 8;
    static constexpr UInt64 bytes_of_variable_size = 64;

    const auto metadata = getInMemoryMetadataPtr(nullptr, false);
    const auto & table_columns = metadata->getColumns();
    ColumnSizeByName res;
    for (const auto & name : columns)
    {
        auto column = table_columns.tryGetPhysical(name);
        if (!column)
            continue;

        UInt64 bytes = bytes_of_variable_size;
        if (column->type->lowCardinality())
            bytes = bytes_of_symbol;
        else if (DataTypePtr type = removeNullable(column->type); type->haveMaximumSizeOfValue())
            bytes = type->getMaximumSizeOfValueInMemory();

        res[name] = ColumnSize{.marks = 0, .data_compressed = bytes, .data_uncompressed = bytes};
    }
    return res;
}

IStorage::ColumnSizeByName StorageKDB::getColumnSizes() const
{
    /// The table is looked for with the rights of the query: a segment of its database can be in an object storage.
    ContextPtr context = CurrentThread::tryGetQueryContext();
    if (!context)
        return {};

    String column_of_partitions = locateTable(configuration, context).getColumnOfPartitions();
    if (column_of_partitions.empty())
        return {};

    const auto metadata = getInMemoryMetadataPtr(nullptr, false);
    ColumnSizeByName res = getColumnSizes(metadata->getColumns().getNamesOfPhysical(), false);
    /// The table can be declared without this column.
    if (auto it = res.find(column_of_partitions); it != res.end())
        it->second = ColumnSize{};
    return res;
}

SinkToStoragePtr StorageKDB::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, bool)
{
    /// What is found here tells the columns that the query has to insert, and what cannot be inserted is refused before
    /// the query does its work. The table is found again before every block is written: see `TableWriter::refreshLocation`.
    const auto & requested_partition_kind = configuration.requested_partition_kind;
    std::optional<PartitionKind> partition_kind
        = getPartitionKindForInsert(locateTableForInsert(configuration), configuration.table_name, requested_partition_kind);

    /// All columns that are stored: a `MATERIALIZED` column is calculated by the query and written as the other columns are.
    Block header = metadata_snapshot->getSampleBlock();
    if (partition_kind)
    {
        String partition_column_name = partitionColumnName(*partition_kind);
        if (!header.has(partition_column_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The kdb+ table is partitioned by `{}`, so the table has to have the column `{}` to insert into it",
                partition_column_name, partition_column_name);
        if (header.columns() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A partitioned kdb+ table has to have columns besides the column of its partitions");
        checkTypeOfPartitionColumnToInsert(*partition_kind, header.getByName(partition_column_name).type);
    }

    return std::make_shared<KDBSink>(
        std::make_shared<const Block>(header),
        std::make_unique<TableWriter>(
            configuration.path, configuration.table_name, requested_partition_kind, partition_kind,
            header, metadata_snapshot->getSortingKeyColumns(), configuration.compression, configuration.policy));
}

std::optional<UInt64> StorageKDB::totalRows(ContextPtr) const
{
    /// In an object storage the number of the rows of every partition is a few requests. A query that reads the table
    /// makes them from all its sources at the same time, and here they would be made one after another. So nothing
    /// is told for a database with a segment there, and nothing is asked from the storage: this is also called
    /// for `system.tables`, for every table.
    bool has_remote_segments = false;
    TableLocation location = KDB::locateTable(
        configuration.path, configuration.table_name, configuration.policy, configuration.requested_partition_kind,
        [&](const String &)
        {
            has_remote_segments = true;
            return getNoFiles();
        });
    if (has_remote_segments)
        return {};
    /// A flat table has to be loaded to tell the number of its rows.
    if (!location.exists || location.form == TableForm::Flat)
        return {};

    UInt64 rows = 0;
    for (const auto & part : location.parts)
        rows += countSplayedTableRows(*part.files, part.path, location.getColumnOfPartitions());
    return rows;
}


void registerStorageKDB(StorageFactory & factory);
void registerStorageKDB(StorageFactory & factory)
{
    factory.registerStorage("KDB", [](const StorageFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_kdb])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The `KDB` table engine is experimental. Set the setting `enable_kdb` to enable it");

        /// Before the files are looked at: a table without a list of columns takes the columns from the files, and what is wrong
        /// with them would be told instead of this. The files of another replica are other files.
        throwIfUnreplicatedTableDataNotAllowed(args);

        if (args.storage_def->primary_key || args.storage_def->sample_by)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The `KDB` table engine does not support PRIMARY KEY and SAMPLE BY. The order of the rows of a table is told by ORDER BY");

        KDBSettings settings;
        settings.loadFromQuery(*args.storage_def);

        auto configuration = StorageKDB::getConfiguration(args.engine_args, settings, args.getLocalContext());
        /// A table is not created over the files that the server must not use.
        /// A table that exists is loaded anyway: every query to it checks the path.
        if (isFreshDefinition(args.mode))
            configuration.policy.check(configuration.path);

        /// The files are looked at with the rights of the query that creates the table, which is its local context:
        /// the columns of a table without a list of them are taken from the files, and the definition of a new table
        /// is checked against the files. A segment of the database in an object storage is read only with the grant
        /// for it, and `args.getContext` is the global context, which has every grant: with it, the one who creates
        /// a table would learn the columns of a segment that they cannot read. When the server loads a table,
        /// its columns are known, and the files are not looked at.
        auto storage = std::make_shared<StorageKDB>(
            args.table_id,
            configuration,
            args.columns,
            args.constraints,
            args.comment,
            args.storage_def->partition_by ? args.storage_def->partition_by->ptr() : nullptr,
            args.storage_def->order_by ? args.storage_def->order_by->ptr() : nullptr,
            args.getLocalContext());

        /// Like the check of the path: a table that exists is loaded anyway, and its queries tell what is wrong with it.
        if (isFreshDefinition(args.mode))
            storage->checkDefinitionOfNewTable(args.getLocalContext());

        return storage;
    },
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        /// For `PARTITION BY` and `ORDER BY`.
        .supports_sort_order = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::FILE,
        .has_builtin_setting_fn = KDBSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
The `KDB` engine reads the tables that kdb+ and KDB-X keep on disk: splayed tables, the tables of partitioned and segmented databases, and tables that are serialized into one file. It writes splayed tables and the tables of partitioned and segmented databases; a table in one file can only be read.

ClickHouse reads and writes the files itself. Neither kdb+ nor its libraries are needed, and the data does not go through a kdb+ process.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `KDB` table engine and the `kdb` table function with the setting [enable_kdb](/reference/settings/session-settings/enable#enable_kdb):

`SET enable_kdb = 1`.
</Info>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name
(
    name1 type1,
    name2 type2,
    ...
) ENGINE = KDB(path[, table])
[PARTITION BY date | month | year | int]
[ORDER BY name | (name1, name2, ...)]
[SETTINGS name=value, ...]
```

The list of columns can be omitted if the kdb+ table exists: then the columns are the ones that are found in its files, with the types from the section [Data types](#data-types).

If the columns are listed:

- The names of the columns have to be the names of the columns of the kdb+ table. To read, a subset of the columns can be listed, in any order. To insert, all columns of the kdb+ table have to be listed.
- If the kdb+ table exists, a table with a column that it does not have is not created: the query fails with the error `NO_SUCH_COLUMN_IN_TABLE`, which lists the columns of the kdb+ table. The columns of a partitioned table are the columns of its latest partition and the column of the partitions. Only the names are compared, so the files of the columns are not opened; a table in one file is loaded for that. If the kdb+ table does not exist yet, or if its files are replaced after the table is created, a query that reads a column that the files do not have fails with the same error.
- A column with a `DEFAULT` or a `MATERIALIZED` expression is a column of the kdb+ table as any other: its values are calculated by the query that inserts and written to the file of the column. A column with an `ALIAS` expression is not stored.
- The types of the columns may differ from the types that correspond to the types in kdb+. A value is converted with the rules of [CAST](/reference/functions/regular-functions/type-conversion-functions#CAST). An integer that does not fit into the type of the file of a column is not inserted: the query fails. Neither is a string that is not a value of that type, such as `'abc'` or an empty string for a column of `int`: it is not written as a null. To write a null, insert `NULL`.
- If a column is not [Nullable](/reference/data-types/nullable), a null of `short`, `int`, `long` and of the temporal types of kdb+ is read as the default value of the type of the column: a zero, an empty string, the first date of the type. In a column of a type that holds `NULL` without being `Nullable`, such as [Variant](/reference/data-types/variant), it is `NULL`. The nulls of the other types of kdb+ are values in ClickHouse (see [Nulls and infinities](#nulls-and-infinities)), and they are converted as these values: the null of `float` is `nan` in a column of `String`.

**Engine Parameters**

- `path` — The path to a table or to a database (see [Tables on disk](#tables-on-disk)). On a server it has to be inside of [user_files_path](/reference/settings/server-settings/settings/user#user_files_path), and a path that is not absolute is a path in that directory. `clickhouse-local` uses any path. A symbolic link inside of `user_files_path` is followed, as it is for the [file](/reference/functions/table-functions/file) table function, so a database can be on another disk. A `..` after a link is taken from where the link leads to, and the path that it gives has to be inside of `user_files_path`. If `user_files_path` itself is a symbolic link, or goes through one, an absolute path can be written both ways: as it is in the configuration, and with the links followed.
- `table` — The name of a table of the database at `path`. Optional.

`ORDER BY` tells the columns that the rows of the table are in the order of: see [Sorted tables](#sorted-tables). `PRIMARY KEY` and `SAMPLE BY` are not supported.

The files do not belong to the table of ClickHouse: `DROP TABLE` does not remove them, and several tables can be created over the same files.

The files are in a directory of one server, and ClickHouse does not replicate them. In a database with the [Replicated](/reference/engines/database-engines/replicated) engine, every replica reads and writes the files that it has at the path, so the same table can have other rows on another replica, or no files at all. If the setting [database_replicated_allow_only_replicated_engine](/reference/settings/session-settings/database-replicated#database_replicated_allow_only_replicated_engine) is set, such a database does not take a `KDB` table, with a list of columns or without it, or a table that is created with `CREATE TABLE ... AS kdb(...)`: the query fails before the files are looked at.

## Tables on disk {#tables-on-disk}

| Arguments | What is on disk | kdb+ table |
|-----------|-----------------|------------|
| `KDB('/db/trade')` | `/db/trade` is a directory with the file `.d`. | A splayed table: a file for every column. |
| `KDB('/db', 'trade')` | `/db/trade` is such a directory. | The same table. |
| `KDB('/db', 'trade')` | `/db` has the directories `2024.01.02/trade`, `2024.01.03/trade`, ... | A table of a partitioned database. |
| `KDB('/db', 'trade')` | `/db` has the file `par.txt`. | A table of a segmented database. |
| `KDB('/db/trades')` | `/db/trades` is a file. | A table, or a keyed table, that is serialized into a file. Such a table can only be read, and it is loaded into memory as a whole. |

A table that does not exist yet is created by the first `INSERT`, in a directory that does not exist or is empty. A directory that has files and does not have the file `.d` is not a table, and nothing is written there: the `INSERT` fails. The `INSERT` writes the table in a directory next to its place, with another name (the name of the table, a dot, 16 hexadecimal digits and `.tmp`), and gives the directory the name of the table when the table is complete. So the place of a new table is not a symbolic link: the table would be put in place of the link, and such an `INSERT` fails. A link on the way to the place of a table is followed.

The columns of symbols of kdb+ tables are enumerations over a list of symbols, usually the file `sym` in the directory of the database. ClickHouse looks for the file with the name of the list in the directory that is `path` if `table` is specified, and in the parent directory of the table otherwise: `KDB('/db/trade')` and `KDB('/db', 'trade')` are the same table with the same lists of symbols. New symbols are appended to the file, as kdb+ does it. A table with a column of symbols cannot have the name of the list (`sym`): the list is the file with this name in the directory of the database, where the tables are looked for by their names.

The directory of a table inside of a partition (`/db/2024.01.02/trade`) is not a table by itself: its lists of symbols are in the directory of the database, not in the directory of the partition, and nothing tells if a directory is a partition or a database. Read a partition as a table of the database, `KDB('/db', 'trade')`, with a condition on the column of the partitions. If a column has symbols of a list that is not found, a query that reads the column fails, and so does an `INSERT` into a table that has rows: a new list is created only for the columns that have no rows yet.

### Partitioned databases {#partitioned-databases}

The partitions of a database are the directories that are named as a date (`2024.01.02`), a month (`2024.01`), a year (`2024`) or a number (`17`). The names tell the kind of the partitions, the same for all tables of a database: by date if there are dates, by month if there are months, by year if all names are numbers of four digits, and by number otherwise. A number is a value of `Int64` that is not negative, written without leading zeros, such as `100000000000`: a directory with a longer name of digits is not a partition.

The value of the partition is not in the files. It is the first column of the table, with the name that kdb+ gives it:

| Partitions | Column  | Type of the column                         |
|------------|---------|--------------------------------------------|
| By date    | `date`  | `Date32`                                   |
| By month   | `month` | `Date32`, the first day of the month       |
| By year    | `year`  | `Int32`                                    |
| By number  | `int`   | `Int64`                                    |

The conditions of a query on this column tell which partitions to read. The files of the other partitions are not opened.

If the directory of the table in a partition lists a column with the name of the column of the partitions, that column is not a column of the table: its file is not read, it does not tell the number of the rows of the table, and its order is not used to skip rows. An `INSERT` into such a partition is refused, because it would not write to that file, and a new partition is written without it. The directory of the table in the partition can be read with all its columns as a table of its own: `kdb('/db/2024.01.01/trade')`.

The columns of a partitioned table are the columns of its latest partition, as it is in kdb+. If a partition does not have a column that a query reads, the query fails.

To create a partitioned table, specify the directory of the database, the name of the table, and `PARTITION BY` with the name of the column of the partitions:

```sql
CREATE TABLE trade (date Date32, sym LowCardinality(String), price Float64, size Int64)
ENGINE = KDB('/db', 'trade') PARTITION BY date;
```

A `CREATE TABLE` query with `PARTITION BY` is refused if it does not specify the name of the table, or if the table does not have the column of the partitions among the columns that it stores: nothing could be inserted into such a table. The column of the partitions is what the directories tell, so the query is also refused if the table exists on disk and it is not partitioned or its partitions are of another kind (a table in the partitions by `date` is not a table with `PARTITION BY month`), or if the table does not exist yet and the database has partitions of another kind. If the table does not exist on disk yet, it is also refused if the type of the column of the partitions is not one that an `INSERT` takes (see below), or if the table stores no other column. A table over the files that exist can be for reading, so it can declare the column of the partitions with another type, or only this column.

A `CREATE TABLE` query finds the table as the queries to it do, so it is refused if the name of the table cannot be a name of a kdb+ table, or if the path is not a place for a table. If the table does not exist on disk yet, only an `INSERT` can use it, so the query is also refused if an `INSERT` could not create the table: a column has a type that is not stored in kdb+ tables or a name that cannot be the name of a file, the directory of the table has something that is not a table, or something on the way to the directory is not a directory (see "Inserting"). The directories of a partitioned table are in its partitions, so they are checked by the `INSERT` that creates them.

An `INSERT` creates the directories of the new partitions and appends rows to the tables in the partitions that exist. The partitions by year are from 0 to 9999, and the partitions by number are from 0 to 9223372036854775807.

The values of the column of the partitions that an `INSERT` gets have to be of the type `Date` or `Date32` for `date` and `month`, and integers for `year` and `int`: convert the values of other types in the query. A value that cannot be a partition, such as the year 10000 or a negative number, is not inserted, and neither are the other rows of its block: the query fails.

A name of four digits is a year, and it is a number as well, so the names do not always tell if the partitions are years or numbers. If all names are numbers, `PARTITION BY year` or `PARTITION BY int` decides for the table: in the `CREATE TABLE` query of a `KDB` table, or in an `INSERT` into the `kdb` table function. A table that is partitioned by year has the partitions with the names of four digits only, and a table that is partitioned by number has all of them. Without `PARTITION BY`, the names decide, as they do for kdb+: a query that reads a table with the `kdb` table function gets the column `year` if all names have four digits, and the column `int` otherwise.

A partition has a table if the directory of the table has the file `.d` there. An `INSERT` writes a table in a new partition as it writes a new table: in a directory with another name, which gets the name of the table when the table is complete, so a table in a partition that is being written for the first time is not seen until all of it is there. A file `.d` that is empty, lists no columns or ends in the middle of a name is an error, not a table without columns.

### Segmented databases {#segmented-databases}

If the directory of the database has the file `par.txt`, its lines are the directories of the segments, where the partitions are. A line is an absolute path or a path from the directory of the database, or the URL of a segment in an object storage: see [Segments in an object storage](#segments-in-object-storage). On a server every segment has to be inside of `user_files_path` as well. A directory that is listed twice, in whatever way it is written, is an error: the rows of its tables would be read twice. So are two URLs that tell the same endpoint, bucket and path of an object storage, in whatever way they are written. One storage under two names of its host is not told by the URLs: it is found when a partition is read, by the files of its directories in the two segments, which have the same names, sizes, tags and modification times, and the query fails.

A partition can be in several segments, and then its rows are the rows of all of them. The directories of the table in these segments have to be different directories. If two paths lead to one directory (a segment has a symbolic link to a partition of another segment, or to the directory of the table in it), it is an error as well, for every query to the table. A symbolic link to a partition under another name is another partition with the same rows.

A new partition is created in the segment with the number that is the remainder of the division of the value of the partition, as kdb+ counts it, by the number of the segments. It is what `.Q.par` of kdb+ does.

### Segments in an object storage {#segments-in-object-storage}

kdb+ keeps the partitions of a database in an object storage this way: the directory of the database is on the local file system, with the file `par.txt` and the lists of symbols (`sym`), and a line of `par.txt` is the URL of the segment instead of a directory, without a slash at its end. The partitions are in the storage under that URL:

```text
db/par.txt       s3://bucket/hdb
db/sym
s3://bucket/hdb/2024.01.02/trade/.d
s3://bucket/hdb/2024.01.02/trade/price
```

Such a table is read as any other table of the database: by `KDB('db', 'trade')` and by `kdb('db', 'trade')`. A database can have segments in directories and segments in an object storage at once.

- The storages with the interface of S3 are supported. The scheme of a URL tells the storage as it does for the [URL](/reference/engines/table-engines/special/url) table engine: `s3://`, `gs://`, `gcs://` and `oss://`. The endpoint of a scheme is told by [url_scheme_mappers](/reference/settings/server-settings/settings/other#url_scheme_mappers) in the configuration of the server, and `s3://bucket` is `https://bucket.s3.amazonaws.com` without it: this is where the endpoint of another storage with the interface of S3 is set, which kdb+ takes from the environment variable `KX_S3_ENDPOINT`. A line with `http://` or `https://` is the URL of such an endpoint with the bucket and the path, as the [s3](/reference/functions/table-functions/s3) table function takes it; the documentation of kdb+ does not describe such a line. A URL with user information, with a query or with a fragment is refused: a segment is told by the scheme, the bucket or the host of the endpoint, and the path. Azure Blob Storage (`ms://` in kdb+) and other storages are not supported yet.
- The storage is used as the `s3` table function with the URL as its only argument uses it. A line of `par.txt` has no place for credentials: they are set in the configuration of the server, see [Credentials of a segment](#segments-in-object-storage-credentials).
- Everyone who can write to the directory of the database can write `par.txt`, so a query reads such a segment with its own rights: it needs the grant to read from the source `S3` for the URL of the segment with a slash at its end (see [SOURCES](/reference/statements/grant#sources)). It needs the grant for every segment of the database that is in an object storage, whatever partitions it reads: the partitions of a table are found by listing all segments, and without a segment that the query must not read, its result could lack rows with nothing to tell it. A query that creates a `KDB` table needs the grant as well: it looks at the files to take the columns from them or to check the columns that it lists, so without the grant the table is not created, and nothing about the files of the segment is told. The host has to be allowed by [remote_url_allow_hosts](/reference/settings/server-settings/settings/remote#remote_url_allow_hosts).
- The partitions of such a segment are only read. An `INSERT` into a table of a database that has such a segment fails, and a table that such a database does not have is not created by `CREATE TABLE` either: no `INSERT` could write it. kdb+ does not write its tables to an object storage either: by its documentation, a database is written to local files, which are then copied to the storage.
- The names of the partitions are listed by a query, a thousand of them by one request. What tells if a partition has the table is asked when the partition is read, and a partition without the table is passed by: so a query asks about the partitions that the conditions on the column of the partitions leave, and not about every partition. Only the latest partition is asked about by every query, because it tells the columns of the table, as in kdb+.
- For every partition that a query reads, the files of the table are listed by one request, which tells their sizes. Of every file of a column that the query reads, the first 128 KiB are read by one request: they are all that is needed of a small file, and they tell the number of the rows. A file of up to 8 MiB is brought whole, by one or two more requests. A larger file is read by pieces: its last 64 KiB tell where the blocks of a compressed file are, the rows that are read one after another are brought by pieces of 1 MiB to 4 MiB, and a place that is searched for, such as the rows of a key of a sorted table, by a piece of 256 KiB. The requests for the files of the columns of a partition are made at the same time, and the sources of a query do this for different partitions at the same time, so more threads read a table faster than they would read local files.
- The files are read as the table engines of object storages read theirs, so what was read can be kept for the next queries: in the filesystem cache that the setting [filesystem_cache_name](/reference/settings/session-settings/filesystem-cache#filesystem_cache_name) names (see [Data cache](/reference/engines/table-engines/integrations/s3#data-cache) of the `S3` table engine), in the [userspace page cache](/concepts/features/performance/caches/userspace-page-cache) if the server has one (the setting [use_page_cache_for_object_storage](/reference/settings/session-settings/use-page#use_page_cache_for_object_storage)), and in the distributed cache of ClickHouse Cloud (the setting [table_engine_read_through_distributed_cache](/reference/settings/session-settings/table#table_engine_read_through_distributed_cache)). A cache keeps a file by its name and its version, so it does not give what a file had before it was replaced. A file is read in the version that the list of its directory told about: if it is replaced while a query reads it, the query fails (the setting [s3_validate_etag_on_read](/reference/settings/session-settings/s3-validate#s3_validate_etag_on_read)). The lists of the files are not kept: every query asks the storage for them.
- The number of the rows of a table is not known without these requests for every partition, so `count()` over the whole table reads the table: only the column of the partitions is taken, and for every partition the first column of the table is asked about.

#### Credentials of a segment {#segments-in-object-storage-credentials}

The credentials of a segment are the ones that the configuration of the server has for the endpoint of its URL (see [Endpoint-based settings](/reference/engines/table-engines/integrations/s3#endpoint-settings)): `access_key_id` and `secret_access_key`, or `no_sign_request` for a bucket that is read without credentials. The endpoint of such a section is the URL that the scheme is mapped to, so it is `https://bucket.s3.amazonaws.com/hdb/` for the line `s3://bucket/hdb`:

```xml
<s3>
    <hdb>
        <endpoint>https://bucket.s3.amazonaws.com/hdb/</endpoint>
        <access_key_id>...</access_key_id>
        <secret_access_key>...</secret_access_key>
    </hdb>
</s3>
```

A query on a server does not use the credentials of the environment of the server, unless [s3_allow_server_credentials_in_user_queries](/reference/settings/session-settings/s3-allow#s3_allow_server_credentials_in_user_queries) lets it. So a query fails if the endpoint has neither the keys nor `no_sign_request`, while `use_environment_credentials` is enabled for it, as it is by default. `clickhouse-local` uses the credentials of its environment, and it reads without credentials if there are none.

## Data types {#data-types}

### Reading {#data-types-reading}

| kdb+                                  | ClickHouse                                  |
|---------------------------------------|---------------------------------------------|
| `boolean`                             | `Bool`                                      |
| `guid`                                | `UUID`                                      |
| `byte`                                | `UInt8`                                     |
| `short`                               | `Int16`                                     |
| `int`                                 | `Int32`                                     |
| `long`                                | `Int64`                                     |
| `real`                                | `Float32`                                   |
| `float`                               | `Float64`                                   |
| `char`                                | `FixedString(1)`                            |
| `symbol`, an enumeration              | `LowCardinality(String)`                    |
| `timestamp`                           | `DateTime64(9, 'UTC')`                      |
| `month`                               | `Date32`, the first day of the month        |
| `date`                                | `Date32`                                    |
| `datetime`                            | `DateTime64(3, 'UTC')`                      |
| `timespan`                            | `Time64(9)`                                 |
| `minute`, `second`                    | `Time`                                      |
| `time`                                | `Time64(3)`                                 |
| A list of `char` (a string)           | `String`                                    |
| A list of values of another type      | `Array(T)`; a symbol in a list is a `String` |
| A list of lists                       | `Array(Array(T))`, `Array(String)`          |

A column whose rows are lists has to have lists of one type in all rows. The first list that has a type tells it, wherever it is in the column: a list with values, or an empty vector, which has the type of its values in kdb+ (an empty string is an empty vector of characters). The empty lists without a type (`()` in q) before it tell nothing: they are looked through, and they are read as the empty lists of the type that is found. In the rows after it, an empty vector of any type is read as an empty list as well. A column with rows of different types, with dictionaries or with tables in its rows cannot be read, but it does not prevent from reading the other columns of the table. Create a `KDB` table with the columns listed in the `CREATE TABLE` query: without that column, or with it, and do not select it then. The columns of a table with dictionaries or tables in the rows of a column are not found automatically, so the `kdb` table function does not read such table.

If all lists of a column are empty lists without a type, or the table has no rows, nothing tells what the lists are made of. In a partitioned table it is the latest partition that tells the columns, so it is enough that all lists of the column are such lists there: if the earlier partitions have lists with values, list the columns in a `CREATE TABLE` query. Such a column is a column of strings, unless the column is told to be an array: in the list of the columns of a `CREATE TABLE` query, or by the type of the column that an `INSERT` into the `kdb` table function inserts.

### Nulls and infinities {#nulls-and-infinities}

The nulls of kdb+ are values of the type: the smallest number of `short`, `int`, `long` and of the temporal types, a NaN of `real` and `float`, the empty symbol, the space of `char`, the zero `guid`. `boolean` and `byte` have no null.

- The types whose null is not a value of the type in ClickHouse are read as [Nullable](/reference/data-types/nullable): `short`, `int`, `long`, and the temporal types. This is controlled by the setting [schema_inference_make_columns_nullable](/reference/settings/formats/schema-inference#schema_inference_make_columns_nullable): if it is `0`, they are not `Nullable`, and a null is the default value of the type.
- `real`, `float`, `symbol`, `char` and `guid` are not read as `Nullable`: their null is a NaN, an empty string, a space and a zero UUID in ClickHouse as well. If a column of such type is declared as `Nullable` in a `CREATE TABLE` query, these values are read as `NULL`. The same holds for the values inside of the lists: an empty symbol of a list is a `NULL` in a column that is declared as `Array(Nullable(String))`. A string that is not a symbol is never a null.
- A `NULL` is written as the null of kdb+. A `NULL` of `Bool` and of `UInt8` is written as `false` and `0`, and a `NULL` of a `String` is written as an empty string.
- An integer or a value of a temporal type that is not a `NULL` is never written as the null of kdb+: the smallest value of `Int16`, `Int32` and `Int64` is written as the next one.
- The infinities of the temporal types of kdb+, and the other values out of the range of the type of ClickHouse, are read as the closest value of the type.

### Writing {#data-types-writing}

When an `INSERT` creates a table or a partition, the types of ClickHouse tell the types of kdb+:

| ClickHouse                                         | kdb+                              |
|----------------------------------------------------|-----------------------------------|
| `Bool`                                             | `boolean`                         |
| `UInt8`                                            | `byte`                            |
| `Int8`, `Int16`                                    | `short`                           |
| `UInt16`, `Int32`                                  | `int`                             |
| `UInt32`, `Int64`, `UInt64`                        | `long`                            |
| `Float32`                                          | `real`                            |
| `Float64`                                          | `float`                           |
| `UUID`                                             | `guid`                            |
| `LowCardinality(String)`, `Enum8`, `Enum16`        | `symbol`, enumerated over `sym`   |
| `LowCardinality(FixedString(N))`                   | `symbol`, enumerated over `sym`   |
| `String`, `FixedString(N)`                         | A list of `char`                  |
| `FixedString(1)`                                   | `char`                            |
| `Date`, `Date32`                                   | `date`                            |
| `DateTime`, `DateTime64`                           | `timestamp`                       |
| `Time`                                             | `second`                          |
| `Time64` with a scale up to 3                      | `time`                            |
| `Time64` with a larger scale                       | `timespan`                        |
| `Array(T)`                                         | A list of the values of `T`       |

`Nullable(T)` is written as `T`, and so is `LowCardinality(T)` of the types that are not strings. A table with a column of another type, such as `Decimal`, `Map` or `Tuple`, cannot be written. `Array(FixedString(1))` cannot be written either: a list of `char` is a string in kdb+, so it would not be read back as an array. Arrays can be nested up to 17 levels (16 levels for arrays of strings).

A value of `UInt64` that is larger than the largest `long` is not inserted: the query fails. A symbol cannot have a zero byte. A value of `Time64` that the `time` of kdb+ cannot hold (it is 32 bits of milliseconds, about 596 hours) is written as the closest value that it can hold.

When rows are appended to a table that exists, the files tell the types: the values are converted to the type of the file of the column. So a `datetime` or a `minute` column that kdb+ wrote stays what it is, although a new table gets `timestamp` and `second` for the same types of ClickHouse.

## Inserting {#inserting}

An `INSERT` appends rows to the files of the columns, and creates the table, the partitions and the file of symbols that do not exist yet. An `INSERT` of no rows creates an empty splayed table. It does not create a partitioned table: there is no partition for it to be in.

- The columns to insert have to be all columns of the kdb+ table, and nothing else. A new partition of a table that is in other partitions gets the columns of the table (of its latest partition), in their order.
- Rows are not inserted into a table of a database that has a segment in an object storage: see [Segments in an object storage](#segments-in-object-storage).
- An `INSERT` into the `kdb` table function of a table that exists gives the columns of the query to the columns of the table by position, and converts the values as every `INSERT ... SELECT` does: an integer that does not fit into the type of the column wraps around. Insert the values of the types of the table, or insert into a `KDB` table whose columns are declared with the types of the query: then such a value is not inserted, and the query fails.
- The files of a column keep their format: a table that was written by an old version of kdb+ stays readable by it. New tables are written in the format of kdb+ 3.6 and newer versions.
- A new partition of a table is written like its latest partition. A column of symbols is enumerated over the same list of symbols, which can be another file than `sym`, and a column that is in a format of kdb+ before 3.6 there (an enumeration with indices of 32 bits, lists with their values in one file) gets the same format. A partition with a column in such a format cannot be created compressed.
- The attribute `s#` of a column stays if every new row has a greater value of the column than the row before it, from the last row of the file on. If the rows are inserted into a table whose key begins with the column, it stays with equal values too, because the rows are in the order of the whole key then: see [Sorted tables](#sorted-tables). Otherwise it is removed: an `INSERT` that does not know a key cannot tell if the rows with equal values of the column are in the order of a key of several columns that a table declares for these files. The attributes `u#`, `p#` and `g#` of the columns that have rows appended are always removed, with their indices, because the new rows can break them. Set them again in kdb+ if needed.
- Rows cannot be appended to a compressed column whose attribute has to be removed (`u#`, `p#`, `g#`, and `s#` if it does not stay), to a compressed column in the format of kdb+ before 3.6, to a column that is stored as a serialized list, and to a table in one file. Rows are not appended to a file of a column that does not end where its last row ends either: a file that was cut in the middle of a row is neither appended to nor read.
- A table with a key gets the rows of every block in the order of the key, and only the rows that are not before its last row: see [Sorted tables](#sorted-tables).
- A block of rows is written to all its partitions or to none. The columns of the block are converted and checked for all partitions before the files are changed, so the usual reasons of a failure, such as a value that cannot be converted or the limit of memory, leave the table as it was, with the attributes of its columns: the files and the directories that the block created are removed. Only the list of symbols of the database (`sym`) keeps the new symbols, where no row refers to them, and it stays if the block created it as well, with the directory that it is in: a list of symbols only grows, as it does in kdb+, because another program that writes to the database can refer to its symbols as soon as they are in the file. But an `INSERT` is not atomic: the blocks that were written before a failure stay. If writing itself fails in the middle of a block, ClickHouse cuts the files back, in the partitions of the block that were already written as well; this can fail too, and the attributes with an index (`u#`, `p#`, `g#`) of the columns that were already written are not brought back.
- If the server is stopped in the middle of an `INSERT` that creates a table or a partition, the directory where the table was written can stay next to the place of the table, with files of columns: its name is the name of the table, a dot, 16 hexadecimal digits and `.tmp`. It is not a table, and nothing is in the place of the table: the queries do not see it, the next `INSERT` creates the table as if it were not there, and it can be removed. If the server is stopped while rows are appended to a table, the columns after the first one can have the rows that the first one did not get: the table is read as it was before these rows, and an `INSERT` into it fails until its columns have the same number of rows again. If the server is stopped while the file of one column is being written, that file can end in the middle of a row, and a compressed file can be left without the list of its blocks, which is at the end of the file and is written again after the new blocks. Then the queries that read this column fail, an `INSERT` into the table fails, and every query to the table fails if it is the first column, until the file is put right by hand: ClickHouse does not repair it. The files are not synced to the disk, so after a failure of the machine the last tables that were written can be incomplete.
- The inserts of one server into kdb+ tables are done one after another, and every block of rows is checked against the table and the database as they are when the block is written. So if two inserts create a table or its partitions at the same time, and their columns or the kinds of their partitions differ, the one that writes second fails, as it does when they are run one after another. Nothing coordinates the inserts with the other programs: do not insert into a table while kdb+ or another server writes to it. A kdb+ process that has a table mapped sees the new rows after it loads the database again.
- A query that reads a table is not isolated from an `INSERT` into it. The number of the rows of a table is the number of the rows of its first column, and an `INSERT` appends to the first column last, so a query does not read the rows that are not in all columns yet. While the files are written, a query can see a file that ends in the middle of a row, or a compressed file whose end is being written again: it fails then, and it succeeds when it is run again after the `INSERT`. An `INSERT` that removes the index of an attribute (see [Sorted tables](#sorted-tables)) cuts the index off first, removes the attribute after that, and only then changes the number of the rows in the header and writes the rows, and a query asks for the size of a file after it has read the header: the bytes of the index are not taken for rows, whenever the query looks at the file. A query loads the list of symbols of a database once. When a row refers to a symbol that the loaded list does not have, the query loads the list again: the file of symbols only grows, and the symbol could be appended to it by an `INSERT` or by kdb+ after the query has loaded it. So a query that reads a partitioned table for a long time reads the partitions that were appended to in the meantime as they are when it opens them.

## Reading {#reading}

- Only the files of the columns that a query needs are read, and only the partitions that the conditions on the column of the partition allow.
- `count()` over the whole table, without conditions, reads no column: the number of the rows of a table is told by the file of its first column, in every partition (the setting [optimize_trivial_count_query](/reference/settings/session-settings/optimize-trivial#optimize_trivial_count_query)). A table in one file is loaded for it, and a table with partitions in an object storage is read for it: see [Segments in an object storage](#segments-in-object-storage). The column of the partitions is not a file either, so a query that takes only this column, such as the number of the rows of every partition, reads no file of a column. Another query that takes no column of the table, such as a query that selects only constants, reads one column to count the rows: the column of the partitions in a partitioned table, and the column of the smallest type in another one.
- If a column has the attribute `s#` or `p#`, or the table has a key, only the rows that the conditions of the query can hold for are read: see [Sorted tables](#sorted-tables).
- `PREWHERE` is supported, and the conditions of `WHERE` are moved to it as for a `MergeTree` table (the setting [optimize_move_to_prewhere](/reference/settings/session-settings/optimize-move-to-prewhere#optimize_move_to_prewhere)). The columns of a condition are read first, and the other columns of the query are read only for the rows that the condition holds for: if a few rows of a block of the table are left, only the pieces of the files with these rows are read, and if none is left, the other columns of the block are not read at all. The files of all columns of a query are still opened in every part of the table that is read: a file that is not there, is not a column, or has less rows than the table, and a list of symbols that is not there, fail the query whatever rows are left, so if a query fails does not depend on where its conditions are calculated. What is wrong with the rows that are not read is not found: a row that refers to a symbol that the list of symbols does not have, or a row of another type in a column of lists. The conditions on the columns that take less are calculated first, each for the rows that the previous ones left (the setting [enable_multiple_prewhere_read_steps](/reference/settings/session-settings/enable#enable_multiple_prewhere_read_steps)). A file does not tell what a column takes without being read, so the types tell it: a number takes its size, a symbol takes 8 bytes, a string or a list is taken for 64 bytes. The filter of a row policy is calculated the same way, before `PREWHERE`. The conditions of a query are not calculated for the rows that a row policy hides. A partition, and a group of a column with the attribute `p#`, can have only such rows, so when a query has a row policy, the partitions and the groups are chosen by the analysis of its conditions, as the parts of a `MergeTree` table are, and not by calculating the conditions for the values of the partitions and of the groups. A condition that the analysis tells nothing about, such as `sym LIKE '%A%'`, does not choose them then.
- The [query condition cache](/concepts/features/performance/caches/query-condition-cache) is used for the condition of `PREWHERE`, as it is for a `MergeTree` table (the setting [use_query_condition_cache](/reference/settings/session-settings/use-query#use_query_condition_cache), enabled by default), by the `KDB` engine and by the `kdb` table function. The rows of a splayed table, or of every partition of a table, are taken in granules of 1024 rows. A query remembers the granules where no row satisfies its condition, and a later query with the same condition does not read them; if these are all granules of a partition, nothing else of the partition is looked at. An entry of the cache is about the content of the files of the columns that the condition takes. It is found by the path of the directory of the table, the number of its rows, and the modification time, the inode and the size of every such file (the tag of an object in an object storage); for a column of symbols, also by the same of the list of symbols, which has their names. So when rows are appended to a table, a file of it is replaced or a symbol is added to the list, the entries about the table are not found any more: they are for the content as it was, and the cache drops them when it needs the room. A local file that was changed in the last few seconds can still be changed with the same modification time and size, so the cache is not used for it yet. What is not remembered: a granule that the order of the rows of the table left only a part of (see [Sorted tables](#sorted-tables)), a condition on a column of lists of symbols or on a column that is stored as one serialized object, a condition that stays in `WHERE`, and what a query with a row policy finds: the filter of the policy is calculated first, so its granules without rows can have rows that satisfy the condition. Such a query still does not read the granules that the queries without the policy have remembered.
- A table is read by several threads, and the rows of different parts of it come in any order. Use `ORDER BY`, or [max_threads](/reference/settings/session-settings/max-threads#max_threads) `= 1` to get the rows in the order of the table.
- A list of symbols is loaded as a whole, once for a query, whatever number of threads reads the table: the list of the database, such as `sym`, for a column of symbols, and the file with the names of the symbols of a column of lists of symbols (the name of the column with `##` appended), if the query takes such a column. Besides the list, a thread takes memory for a column of symbols by the rows that it reads at once, not by the size of the list.
- kdb+ appends to a list in a file without changing the number of the items in the header of the file: the lists of symbols and the logs of a tickerplant are such files. So in a file with a serialized list, what follows the items of the list is more items of it, and they are read. What follows an object of another kind, such as a table in one file, is not a part of it: the file is incorrect, and the query fails.
- A column that is stored as one serialized object is loaded as a whole. Such a file does not tell where its rows are: an item of a list takes as many bytes as it has, and the header does not tell the number of the items that were appended. So the file takes the memory of its size and of its items, up to the limit of memory of the query, for a query that reads the column, whatever rows the conditions and `PREWHERE` leave, and for every query to the table if it is the first column, which tells the number of the rows. It is also loaded when the types of the columns are found from the files: when a table is created without a list of columns, and by every query to the [kdb](/reference/functions/table-functions/kdb) table function. kdb+ writes a column this way when it is neither a vector nor a list of vectors of one type, for example an empty list without a type; the files of the other columns are read by the pieces that a query needs.
- The rows of a column go up to the end of its file, unless an index of an attribute follows them. A file that ends in the middle of a row was cut, or something was added to it: a query that reads this column fails, and so does every query to the table if it is the first column, which tells the number of the rows. The same holds for the file of the values of a column of lists in the format of kdb+ before 3.6.
- The number of the rows of a table, or of a partition of it, is the number of the rows of its first column, for every query, whatever columns it reads. A column with less rows fails the queries that read it. A column with more rows is read up to the rows of the table: an `INSERT` appends to the first column last, so what follows is the rows of an `INSERT` that is being done, or of one that was stopped in the middle, see [Inserting](#inserting).
- In a column with the attribute `p#` or `g#`, an index follows the rows, and both the header of the file and the index tell the number of the rows. A file where the two numbers differ is not read: a part of its index would be taken for rows, or a part of its rows would be left out. The index of `u#` does not tell the number of the rows, so the header alone tells where the rows of such a column end.
- A compressed file is read by blocks, of the size that the file tells: a power of two from 4096 to 1048576 bytes, as kdb+ and ClickHouse write them. A file that tells another size of a block is not read. Neither is a file with a compressed block of more than twice that size: no codec makes a block that much larger than its content.
- A compressed file tells the size of its content itself. The memory is taken for the blocks that have been decompressed, not for that size: a small file that tells more than its blocks have is found at its first wrong block, also when it is read as a whole, as the list of symbols, the names of the columns and a table in one file are.
- The files that kdb+ 3 and 4 and KDB-X write are read, compressed or not. The files in the format of kdb+ 2 are not supported, and an enumeration in the format of kdb+ before 3.6 is supported only if the name of its list of symbols is short, as `sym` is.

## Sorted tables {#sorted-tables}

kdb+ finds the rows of a query quickly in a table that is sorted, and it marks the columns that it can rely on with attributes: `s#` on a column whose values do not decrease, and `p#` on a column where equal values are together, with the first row of every group of them in the file. A table of trades is usually kept with `p#` on the symbols and with the times sorted in every symbol. ClickHouse uses both attributes, and the order that a table is declared with.

### The attributes `s#` and `p#` {#sorted-and-parted-attributes}

A query reads only the rows that its conditions can hold for:

- In a column with `s#`, the rows are searched for by halving: the values of the first and of the last row of a range tell what is between them. The search stops at ranges of 8192 rows, which are read as a whole.
- In a column with `p#`, the conditions on the column are calculated for the value of every group, and the rows of the groups that they hold for are read. The conditions can be any expressions of the column.
- The conditions on several columns leave the rows that all of them leave.
- If not more than 512 rows are between two ranges of rows that are left, these rows are read as well: this takes less time than to skip them. So what a column with `p#` and many groups of a few rows costs a query is the time to read its index and to calculate the conditions for its groups: about as much as to read the column itself if every group has two rows, and less with larger groups.

This is done in every partition of a table, for compressed files as well, by the `KDB` table engine and by the `kdb` table function. The conditions are still checked for the rows that are read, so the result of a query is the same with and without the attributes.

- The attributes are used for the columns of symbols and of the types of a fixed size, except `char` and `guid`.
- `s#` is used if the type of the column in ClickHouse keeps the order of the values of the file: the type that corresponds to the type in kdb+, with or without `Nullable` and `LowCardinality`, a wider integer, `Float64` for `real`, a `DateTime64` of a smaller precision. `p#` is used with every type.
- The nulls of kdb+ are the first in the order. If the column is not `Nullable`, they are read as other values, such as zeros, which are elsewhere in the order: the rows around the nulls are read as well then, so these values are found.
- The symbols are in the order of the bytes of their text.

The attributes are a promise of the program that wrote the files. ClickHouse checks the form of the index of `p#` (the number of its groups, and that they follow each other from the first row to the last one), and it checks the order of the rows that it looks at during a search: if the index is not what kdb+ writes, or these rows are not in the order, the query fails. It does not look at the other rows, and it does not compare the values of the groups in the index with the rows: that takes reading the whole column, which is what the attributes are there to avoid. So a column that has `s#` and is not sorted, or a column with `p#` whose rows are not what its index tells, can give a result without some of its rows. The setting [use_kdb_sort_order](/reference/settings/session-settings/use#use_kdb_sort_order) `= 0` reads all rows of the partitions of a query, without the attributes and without the key.

### `ORDER BY` {#order-by}

```sql
CREATE TABLE trade (date Date32, sym LowCardinality(String), time DateTime64(9, 'UTC'), price Float64, size Int64)
ENGINE = KDB('db', 'trade') PARTITION BY date ORDER BY (sym, time);
```

The key of a table is a list of its columns: the rows of the table, or of every partition of it, are in the order of the first column, then of the second one, and so on, as kdb+ orders the values. The columns of the key are columns of symbols, numbers, dates and times, with the types that keep the order of the values of the files (see above); the column of the partitions is not one of them. Expressions and `DESC` are not supported, and neither is a key for a table in one file. A column of the key can be read with one value for different values of its file: a column that is declared as a `DateTime64` of a smaller precision than the file has, a `datetime` of kdb+, which is a number of days with a fraction and is read with milliseconds, and the values of a temporal type that are out of the range of the type of ClickHouse (see [Nulls and infinities](#nulls-and-infinities)). The rows are searched for by such a column, and by the columns of the key after it only among the rows that have one value of it in the file: the other rows are in the order of its values in the file, which the conditions do not see.

When rows are inserted into a table with a key:

- The rows of every block are sorted by the key before they are written. The rows that are equal in the key stay in the order of the block. The rows are compared by the values that the files get, and two values of a column can be written as one, which is then one value of the key: the smallest value of an integer type and the next one, a `NULL` and a NaN of a float, a `NULL` and an empty symbol (see [Nulls and infinities](#nulls-and-infinities)).
- Rows are only appended to a kdb+ table. So the rows of a block must not be before the last row of the table, or of the partition, in the order of the key: the `INSERT` fails otherwise, and nothing of the block is written. Insert the rows in the order of the key by one query: `INSERT INTO trade SELECT ... ORDER BY sym, time`.
- The first column of the key gets the attribute `s#` when its file is created, and keeps it: kdb+ finds the rows by this column quickly too. ClickHouse does not write `p#`; set it in kdb+ if needed.

When the table is read, the key is used in the partitions where the file of its first column has an attribute that certifies the order:

- With `s#`, the rows are searched for by the conditions on the first columns of the key together: on `sym` and `time` in the table above.
- With `p#`, the groups of the first column are chosen by the conditions on it, and the rows are searched for in every group of more than 8192 rows by the conditions on the next columns of the key; a smaller group is read as a whole. This is how the tables that kdb+ writes are usually laid out.
- Without an attribute, the key is not used, and all rows of the partition are read. Rows can be appended by the `kdb` table function and by a table without the key as well, and such an `INSERT` does not know the key: it removes `s#` unless every new row has a greater value of the column than the row before it (see [Inserting](#inserting)), so the attribute that stays tells that the order of the key was not broken. To append rows with equal values of the first column of the key, insert them into the table with the key.

For the files that another program wrote or appended rows to, and for the files that rows are inserted into through a table with another key, the key is a promise of the one who declares it: that in every group of equal values of the first columns of the key, the values of the next one do not decrease. As with the attributes, the query fails if the rows that a search looks at are not in the order.

## Settings {#settings}

The settings are specified in the `SETTINGS` clause of the table. The settings of the compression are about the files that an `INSERT` creates: a file that exists keeps its compression, and rows are appended to it with its method.

### `compression_method` {#compression-method}

How to compress the files of the columns:

- `none` — do not compress.
- `q` — the compression of the IPC protocol of kdb+.
- `gzip`
- `snappy`
- `lz4`
- `zstd`

The files `.d` and `sym` are never compressed. Check that the version of kdb+ that will read the files supports the method.

Default value: `none`.

### `compression_level` {#compression-level}

The level of compression for `gzip` (from 1 to 9), `lz4` (from 1 to 16) and `zstd` (from 1 to 22). Zero is the default level of the method: 6, 9 and 3.

Default value: `0`.

### `compression_block_size` {#compression-block-size}

The size of the blocks that a compressed file is made of, in bytes: a power of two from 4096 to 1048576.

Default value: `131072`.

### `max_repeated_objects_size` {#max-repeated-objects-size}

In the format of kdb+ 3.6 and later, the rows of a column of lists refer to the objects of a file, and so do the items of a list. They can refer to the same object many times, and a column of ClickHouse has every row by itself, so the rows can be larger than the file. This setting is how many bytes larger than the file the rows that are read at once can be: an object takes the size of its values every time it is referred to. It prevents a small incorrect file from taking all the memory. If the rows are larger, the query fails: read fewer rows at once (the setting [max_block_size](/reference/settings/session-settings/max#max_block_size)) or increase this setting. Zero means no limit.

Default value: `1073741824`.

## Examples {#examples}

Reading a table of a partitioned database, with the columns that are found in its files:

```sql
SET enable_kdb = 1;

CREATE TABLE trade ENGINE = KDB('/var/lib/clickhouse/user_files/db', 'trade');

SELECT date, sym, sum(size) FROM trade WHERE date >= '2024-01-01' GROUP BY date, sym;
```

Writing a table that kdb+ loads with `\l db`:

```sql
CREATE TABLE quote (date Date32, time DateTime64(9, 'UTC'), sym LowCardinality(String), bid Float64, ask Float64)
ENGINE = KDB('db', 'quote') PARTITION BY date
SETTINGS compression_method = 'lz4';

INSERT INTO quote SELECT toDate32(time), time, sym, bid, ask FROM quotes_in_clickhouse;
```

Writing a table that is sorted by the symbol and the time in every partition, and finding the rows of a symbol in it:

```sql
CREATE TABLE trade_by_sym (date Date32, sym LowCardinality(String), time DateTime64(9, 'UTC'), price Float64, size Int64)
ENGINE = KDB('db', 'trade_by_sym') PARTITION BY date ORDER BY (sym, time);

INSERT INTO trade_by_sym SELECT toDate32(time), sym, time, price, size FROM trades_in_clickhouse ORDER BY sym, time;

SELECT max(price) FROM trade_by_sym WHERE date = '2024-01-02' AND sym = 'AAPL' AND time >= '2024-01-02 14:30:00';
```

## See also {#see-also}

- [The `kdb` table function](/reference/functions/table-functions/kdb)
)DOCS_MD"});
}

}
