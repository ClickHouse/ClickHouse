#include <base/pathToString.h>
#include <Common/CurrentThread.h>
#include <Formats/FormatSettings.h>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Core/Settings.h>

#include <Interpreters/TemporaryDataOnDisk.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <boost/noncopyable.hpp>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/Context.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/AlterCommands.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMemory.h>
#include <Storages/MemorySettings.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Storages/VirtualColumnUtils.h>

#include <IO/WriteHelpers.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Columns/FilterDescription.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/ISource.h>
#include <Core/Streaming/Settings.h>
#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/QuerySnapshots/CursorSnapshot.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotParticipant.h>
#include <Common/randomSeed.h>
#include <Storages/SelectQueryInfo.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Parsers/ASTCreateQuery.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromAppendOnlyFile.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupEntryFromSmallFile.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupEntriesLazyBatch.h>
#include <Backups/RestorerFromBackup.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <Disks/TemporaryFileOnDisk.h>
#include <IO/copyData.h>
#include <Common/FailPoint.h>
#include <Common/FileChecker.h>
#include <Common/formatReadable.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_temporary_table_memory_usage;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace MemorySetting
{
    extern const MemorySettingsBool compress;
    extern const MemorySettingsUInt64 max_bytes_to_keep;
    extern const MemorySettingsUInt64 max_rows_to_keep;
    extern const MemorySettingsUInt64 min_bytes_to_keep;
    extern const MemorySettingsUInt64 min_rows_to_keep;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int LOGICAL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TOO_MANY_BYTES;
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_SLOW;
}

namespace FailPoints
{
    extern const char backup_add_empty_memory_table[];
}

/// Enforces `max_temporary_table_memory_usage`, zero means no limit.
static void checkTemporaryTableMemoryUsage(UInt64 total_bytes, UInt64 max_temporary_table_memory_usage)
{
    if (max_temporary_table_memory_usage && total_bytes > max_temporary_table_memory_usage)
        throw Exception(ErrorCodes::TOO_MANY_BYTES,
            "The temporary table would use {} of memory, the maximum is {} (the `max_temporary_table_memory_usage` setting)",
            ReadableSize(total_bytes), ReadableSize(max_temporary_table_memory_usage));
}

class MemorySink final : public SinkToStorage
{
public:
    MemorySink(
        StorageMemory & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        ContextPtr context)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , storage(storage_)
        , storage_snapshot(storage_.getStorageSnapshot(metadata_snapshot_, context))
    {
        if (storage.is_temporary_table)
            max_temporary_table_memory_usage = context->getSettingsRef()[Setting::max_temporary_table_memory_usage];
    }

    String getName() const override { return "MemorySink"; }

    void consume(Chunk & chunk) override
    {
        auto block = getHeader().cloneWithColumns(chunk.getColumns());
        storage_snapshot->metadata->check(block, true);
        const auto memory_settings = storage.getMemorySettings();
        if ((*memory_settings)[MemorySetting::compress])
        {
            Block compressed_block;
            for (const auto & elem : block)
                compressed_block.insert({elem.column->compress(/*force_compression=*/true), elem.type, elem.name});
            new_blocks.push_back(std::move(compressed_block));
        }
        else
        {
            new_blocks.push_back(std::move(block));
        }

        /// Fail early instead of buffering the whole `INSERT` in memory. The eviction by `max_bytes_to_keep`
        /// and `max_rows_to_keep` may still make room at the end, so leave that case to `onFinish`.
        if (max_temporary_table_memory_usage)
        {
            new_blocks_bytes += new_blocks.back().allocatedBytes();
            if (!(*memory_settings)[MemorySetting::max_bytes_to_keep] && !(*memory_settings)[MemorySetting::max_rows_to_keep])
                checkTemporaryTableMemoryUsage(storage.data.get()->bytes + new_blocks_bytes);
        }
    }

    void onFinish() override
    {
        size_t inserted_bytes = 0;
        size_t inserted_rows = 0;

        for (const auto & block : new_blocks)
        {
            inserted_bytes += block.allocatedBytes();
            inserted_rows += block.rows();
        }

        std::lock_guard lock(storage.mutex);

        auto new_data = std::make_unique<StorageMemory::BlocksWithCounts>(*(storage.data.get()));
        new_data->rows += inserted_rows;
        new_data->bytes += inserted_bytes;
        /// Under `storage.mutex`, which `alter` holds while it trims the data and installs new settings.
        const auto memory_settings_snapshot = storage.getMemorySettings();
        const auto & memory_settings = *memory_settings_snapshot;
        while (!new_data->blocks.empty()
               && ((memory_settings[MemorySetting::max_bytes_to_keep] && new_data->bytes > memory_settings[MemorySetting::max_bytes_to_keep])
                   || (memory_settings[MemorySetting::max_rows_to_keep] && new_data->rows > memory_settings[MemorySetting::max_rows_to_keep])))
        {
            Block oldest_block = new_data->blocks.front();
            UInt64 rows_to_remove = oldest_block.rows();
            UInt64 bytes_to_remove = oldest_block.allocatedBytes();
            if (new_data->bytes - bytes_to_remove < memory_settings[MemorySetting::min_bytes_to_keep]
                || new_data->rows - rows_to_remove < memory_settings[MemorySetting::min_rows_to_keep])
            {
                break; // stop - removing next block will put us under min_bytes / min_rows threshold
            }

            // delete old block from current storage table
            new_data->rows -= rows_to_remove;
            new_data->bytes -= bytes_to_remove;
            new_data->blocks.erase(new_data->blocks.begin());
            ++new_data->first_block_number;
        }

        checkTemporaryTableMemoryUsage(new_data->bytes);

        // append new data to modified storage table and commit
        new_data->blocks.insert(new_data->blocks.end(), new_blocks.begin(), new_blocks.end());

        storage.setData(std::move(new_data));
    }

private:
    void checkTemporaryTableMemoryUsage(UInt64 total_bytes) const
    {
        DB::checkTemporaryTableMemoryUsage(total_bytes, max_temporary_table_memory_usage);
    }

    Blocks new_blocks;
    UInt64 new_blocks_bytes = 0;
    UInt64 max_temporary_table_memory_usage = 0;
    StorageMemory & storage;
    StorageSnapshotPtr storage_snapshot;
};


StorageMemory::StorageMemory(
    const StorageID & table_id_,
    ColumnsDescription columns_description_,
    ConstraintsDescription constraints_,
    const String & comment,
    const MemorySettings & memory_settings_)
    : StorageWithCommonVirtualColumns(table_id_)
    , data(std::make_unique<const BlocksWithCounts>())
    , memory_settings(std::make_unique<const MemorySettings>(memory_settings_))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(std::move(columns_description_));
    storage_metadata.setConstraints(std::move(constraints_));
    storage_metadata.setComment(comment);
    storage_metadata.setSettingsChanges(memory_settings_.getSettingsChangesQuery());
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageMemory::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

StorageMemory::~StorageMemory() = default;

StorageSnapshotPtr StorageMemory::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    /// A pinned snapshot is captured in advance for atomic `CREATE MATERIALIZED VIEW ... POPULATE`,
    /// so the population reads exactly the data that existed when the view was subscribed to new inserts.
    if (query_context)
    {
        if (auto pinned = query_context->getPinnedStorageSnapshot(getStorageID().uuid))
            return pinned;
    }

    auto current_data = data.get();
    auto snapshot_data = std::make_unique<SnapshotData>();
    /// The blocks and the row count come from the same version of `data`, so they are consistent.
    snapshot_data->blocks = std::shared_ptr<const Blocks>(current_data, &current_data->blocks);
    snapshot_data->rows = current_data->rows;
    snapshot_data->generation = current_data->generation;
    snapshot_data->first_block_number = current_data->first_block_number;
    return std::make_shared<StorageSnapshot>(*this, metadata_snapshot, std::move(snapshot_data));
}

size_t StorageMemory::getMaxReadStreams(size_t num_streams, ContextPtr)
{
    /// `ReadFromMemoryStorageStep::makePipe` clamps the stream count by the number of blocks
    /// and produces a single source for an empty table or a delayed global-subquery read.
    return std::min(num_streams, std::max(1uz, data.get()->blocks.size()));
}

#if defined(OS_LINUX) || defined(OS_DARWIN)

/// Reads the blocks of a `Memory` table for a streaming query (`SELECT ... FROM memory_table STREAM`): the blocks that
/// the table has at the start of the query, and then every block inserted later, in the order of the blocks of the table.
/// It waits for new blocks asynchronously, without holding a thread of the pipeline. A bounded stream (`STREAM BOUNDED`)
/// reads the blocks that the table has at the start of the query.
///
/// The blocks are numbered within a generation of the data, see `StorageMemory::BlocksWithCounts`. If the data is replaced
/// (by a mutation or a restore), the stream fails rather than read the replaced rows again. If the blocks that
/// the stream has not read yet are removed (by `max_rows_to_keep` or `max_bytes_to_keep`), the stream fails as well.
///
/// The cursor is {'epoch': <random number of the server process>, 'generation': ..., 'block_number': <the last read block>}.
/// It is meant for an incremental refresh of a materialized view: the bounded stream gives it in the snapshot of the query
/// when it reaches its end (see `IQuerySnapshotParticipant`). A cursor of
/// another process or of a generation that started empty (`TRUNCATE`) means that all the blocks are new; a cursor of a
/// generation that a mutation rewrote cannot be resumed.
///
/// The row-level security filter is applied by the source itself, see `readFiltered`.
class MemoryStreamingSource final : public ISource
{
public:
    /// The row-level security filter of the read.
    struct RowLevelFilter
    {
        ExpressionActionsPtr actions;
        String column_name;
        bool remove_column = false;
        /// The columns of the read that the filter takes as input.
        NamesAndTypesList input_columns;
    };

    MemoryStreamingSource(
        SharedHeader header_,
        NamesAndTypesList columns_,
        Names nested_arrays_,
        std::optional<RowLevelFilter> row_level_filter_,
        std::shared_ptr<const StorageMemory> storage_,
        bool bounded_,
        bool tail_,
        CursorTreeNodePtr cursor_,
        ContextPtr context_,
        QuerySnapshotParticipantPtr query_snapshot_participant_,
        String step_id_)
        : ISource(header_)
        , columns_to_read(std::move(columns_))
        , nested_arrays(std::move(nested_arrays_))
        , row_level_filter(std::move(row_level_filter_))
        , storage(std::move(storage_))
        , bounded(bounded_)
        , tail(tail_)
        , resume_cursor(std::move(cursor_))
        , context(std::move(context_))
        , wakeup(storage->stream_subscribers->subscribe())
        , query_snapshot_participant(std::move(query_snapshot_participant_))
        , step_id(std::move(step_id_))
    {
    }

    /// A random number of the server process: the generations of the data are numbered anew in every process.
    static UInt64 processEpoch()
    {
        static const UInt64 epoch = randomSeed() >> 1;
        return epoch;
    }

    String getName() const override { return "MemoryStreamingSource"; }

    /// An unbounded read waits for new blocks forever, so the pipeline must not choose transforms that emit
    /// their result only at the end of the input, such as `ExternalDistinctTransform` and `ExternalLimitByTransform`.
    bool isUnboundedSource() const override { return !bounded; }

    Status prepare() override
    {
        /// A read that the query stopped before its end (e.g. by `LIMIT`) gives no cursor: the snapshot of the query is
        /// not completed, and an incremental refresh fails rather than skip the blocks that were not read.
        if (isCancelled() || getPort().isFinished())
        {
            getPort().finish();
            return Status::Finished;
        }

        if (is_async_state)
            return Status::Async;

        return ISource::prepare();
    }

    int schedule() override { return wakeup->fd(); }

    /// Called instead of `prepare` while the source waits for new blocks (`Status::Async`): if the output is closed
    /// then, wake the source up, so that it finishes without waiting for another change of the data.
    void onUpdatePorts() override
    {
        if (getPort().isFinished())
            wakeup->notify();
    }

    void onCancel() noexcept override
    {
        try
        {
            wakeup->notify();
        }
        catch (...)
        {
            tryLogCurrentException("MemoryStreamingSource");
        }
    }

protected:
    /// The first look at the data. It is done when the query starts to read rather than when it is planned: the table
    /// of a materialized CTE or of a `GLOBAL` subquery is filled during the execution of the query, and the pipeline
    /// lets this source read only after that (see `StorageMemory::delayReadForGlobalSubqueries`).
    /// The subscription is created before it (in the constructor), so that no change is missed.
    void initialize()
    {
        const auto snapshot = storage->data.get();
        generation = snapshot->generation;
        next_block_number = snapshot->first_block_number;
        end_block_number = snapshot->first_block_number + snapshot->blocks.size();

        /// `TAIL` skips the blocks that the table already has: the read starts after them. It cannot be combined with
        /// a cursor (the parser does not allow it).
        if (tail)
        {
            next_block_number = end_block_number;
            initialized = true;
            return;
        }

        /// An empty cursor is reported by a read that was skipped before it looked at the data (e.g. by a constant false
        /// filter): it carries no position, so the read starts from the first block, as without a cursor.
        if (resume_cursor && resume_cursor->begin() != resume_cursor->end())
        {
            if (!resume_cursor->hasValue("epoch") || !resume_cursor->hasValue("generation") || !resume_cursor->hasValue("block_number"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The cursor of a Memory table must have 'epoch', 'generation' and 'block_number'");

            const bool same_generation = static_cast<UInt64>(resume_cursor->getValue("epoch")) == processEpoch()
                && static_cast<UInt64>(resume_cursor->getValue("generation")) == generation;
            if (same_generation)
            {
                const Int64 last_block_number = resume_cursor->getValue("block_number");
                if (last_block_number < -1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid block number {} in the cursor", last_block_number);
                /// The increment is done in unsigned arithmetic: the cursor is an input of the query (or comes from the
                /// stored metadata of a refresh), so the block number can be as large as the maximum of `Int64`.
                next_block_number = static_cast<UInt64>(last_block_number) + 1;
                if (next_block_number > end_block_number)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The block number {} in the cursor is beyond the blocks of the Memory table", last_block_number);
            }
            else if (snapshot->rows_rewritten && static_cast<UInt64>(resume_cursor->getValue("epoch")) == processEpoch())
                throw Exception(ErrorCodes::ABORTED,
                    "The data of the Memory table {} was rewritten by a mutation since the cursor was taken",
                    storage->getStorageID().getNameForLogs());
            /// Otherwise the data started anew (by `TRUNCATE` or a restart of the server) after the cursor: all the blocks are new.
        }
        initialized = true;
    }

    std::optional<Chunk> tryGenerate() override
    {
        if (isCancelled())
            return {};

        if (!initialized)
            initialize();

        /// The blocks where the row-level security filter passes no row are skipped.
        while (true)
        {
            if (bounded && next_block_number >= end_block_number)
            {
                reportFinalCursor();
                return {};
            }

            (*wakeup).reset();
            const auto snapshot = storage->data.get();

            if (snapshot->generation != generation)
                throw Exception(ErrorCodes::ABORTED,
                    "The data of the Memory table {} was replaced (by a mutation or a restore) during the streaming query",
                    storage->getStorageID().getNameForLogs());

            if (next_block_number < snapshot->first_block_number)
                throw Exception(ErrorCodes::TOO_SLOW,
                    "The streaming query fell behind the Memory table {}: the blocks it has not read yet were removed by "
                    "max_rows_to_keep or max_bytes_to_keep", storage->getStorageID().getNameForLogs());

            const size_t index = next_block_number - snapshot->first_block_number;
            if (index >= snapshot->blocks.size())
            {
                is_async_state = true;
                return Chunk();
            }
            is_async_state = false;

            const auto & block = snapshot->blocks[index];
            ++next_block_number;

            if (row_level_filter)
            {
                if (auto chunk = readFiltered(block))
                    return chunk;
                if (isCancelled())
                    return {};
                continue;
            }

            /// The same as an ordinary read: decompresses the columns, casts them to the types at the start of the query
            /// (the structure of the table may have changed since), and fills the columns absent from older blocks.
            Columns columns = readColumnsFromMemoryBlock(block, columns_to_read, nested_arrays);
            for (auto & column : columns)
                column = column->convertToFullColumnIfConst();
            return Chunk(std::move(columns), block.rows());
        }
    }

private:
    /// Reads a stored block with the row-level security filter, or returns std::nullopt if no row passes it.
    /// The filter is evaluated on its own columns first, and the other columns are converted (decompressed, cast to
    /// the types at the start of the query) only for the rows that pass it: a conversion can fail on a value, and its
    /// exception must not disclose a row that the policy hides (e.g. a `String` value in a block inserted before
    /// `ALTER TABLE ... MODIFY COLUMN` to `UInt64`). For the same reason, the filter is not a transform after the source.
    ///
    /// Reports the read progress explicitly, with all the rows of the block, like the ordinary read does.
    std::optional<Chunk> readFiltered(const Block & src)
    {
        const size_t num_src_rows = src.rows();
        size_t num_rows = num_src_rows;
        size_t num_read_bytes = 0;

        Block block;
        {
            Columns columns = readColumnsFromMemoryBlock(src, row_level_filter->input_columns, nested_arrays);
            auto column_it = columns.begin();
            for (const auto & name_and_type : row_level_filter->input_columns)
            {
                ColumnPtr column = (*column_it)->convertToFullColumnIfConst();
                ++column_it;
                num_read_bytes += column->byteSize();
                block.insert({column, name_and_type.type, name_and_type.name});
            }
        }

        row_level_filter->actions->execute(block, num_rows);

        const size_t filter_column_position = block.getPositionByName(row_level_filter->column_name);
        const ColumnPtr filter_column = block.getByPosition(filter_column_position).column;

        /// The rows of the stored block that pass the filter. Empty if all of them pass.
        IColumn::Filter mask;
        ConstantFilterDescription constant_filter(*filter_column);
        if (constant_filter.always_false)
        {
            progress(num_src_rows, num_read_bytes);
            return std::nullopt;
        }
        if (!constant_filter.always_true)
        {
            FilterDescription filter_description(*filter_column);
            const size_t num_passed_rows = filter_description.countBytesInFilter();
            if (num_passed_rows == 0)
            {
                progress(num_src_rows, num_read_bytes);
                return std::nullopt;
            }
            if (num_passed_rows != num_rows)
            {
                for (auto & elem : block)
                    elem.column = filter_description.filter(*elem.column, num_passed_rows);
                mask.assign(filter_description.data->begin(), filter_description.data->end());
            }
            num_rows = num_passed_rows;
        }

        if (row_level_filter->remove_column)
            block.erase(filter_column_position);

        /// The other columns of the read.
        NamesAndTypesList missing;
        for (const auto & elem : getPort().getHeader())
        {
            if (block.has(elem.name))
                continue;
            const auto name_and_type = columns_to_read.tryGetByName(elem.name);
            if (!name_and_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The column {} of the streaming read of a Memory table is neither read nor produced by the row-level filter", elem.name);
            missing.push_back(*name_and_type);
        }

        if (!missing.empty())
        {
            /// Only the stored columns that the missing columns are read from (including the arrays that give the sizes
            /// of the absent members of a `Nested`) are cut to the passing rows, before they are converted.
            Block filtered_src;
            if (!mask.empty())
            {
                NameSet stored_names(nested_arrays.begin(), nested_arrays.end());
                for (const auto & name_and_type : missing)
                    stored_names.insert(name_and_type.getNameInStorage());
                for (const auto & elem : src)
                    if (stored_names.contains(elem.name))
                        filtered_src.insert({elem.column->decompress()->filter(mask, num_rows), elem.type, elem.name});
            }

            /// If none of them is stored in the block, they are filled with the defaults, which disclose nothing.
            const bool read_filtered = !mask.empty() && filtered_src.columns() != 0;
            Columns columns = readColumnsFromMemoryBlock(read_filtered ? filtered_src : src, missing, nested_arrays);
            auto column_it = columns.begin();
            for (const auto & name_and_type : missing)
            {
                ColumnPtr column = (*column_it)->convertToFullColumnIfConst();
                ++column_it;
                if (!mask.empty() && !read_filtered)
                    column = column->filter(mask, num_rows);
                num_read_bytes += column->byteSize();
                block.insert({column, name_and_type.type, name_and_type.name});
            }
        }

        progress(num_src_rows, num_read_bytes);

        Columns result_columns;
        result_columns.reserve(getPort().getHeader().columns());
        for (const auto & elem : getPort().getHeader())
        {
            /// A constant of the header (e.g. a constant computed by the filter) stays constant, as after `FilterTransform`.
            ColumnPtr column = block.getByName(elem.name).column;
            if (!elem.column || !isColumnConst(*elem.column))
                column = column->convertToFullColumnIfConst();
            result_columns.push_back(std::move(column));
        }
        return Chunk(std::move(result_columns), num_rows);
    }

    /// Gives the cursor after all the blocks of the bounded read to the requested snapshot of the query, if there is one
    /// (only an incremental refresh of a materialized view requests it).
    void reportFinalCursor()
    {
        if (!query_snapshot_participant || reported)
            return;

        const auto snapshot_id = query_snapshot_participant->getRequestedSnapshotId();
        if (!snapshot_id.has_value())
            return;
        reported = true;

        auto snapshot = std::make_shared<CursorProcessorSnapshot>();
        snapshot->cursor = std::make_shared<CursorTreeNode>();
        snapshot->cursor->setValue("epoch", static_cast<Int64>(processEpoch()));
        snapshot->cursor->setValue("generation", static_cast<Int64>(generation));
        snapshot->cursor->setValue("block_number", static_cast<Int64>(next_block_number) - 1);
        query_snapshot_participant->addProcessorSnapshot(*snapshot_id, step_id, std::move(snapshot));
    }

    const NamesAndTypesList columns_to_read;
    const Names nested_arrays;
    const std::optional<RowLevelFilter> row_level_filter;
    const std::shared_ptr<const StorageMemory> storage;
    const bool bounded;
    /// Whether the read starts after the blocks that the table has when it starts (`STREAM TAIL`).
    const bool tail;
    /// The cursor to resume the read after, if any.
    const CursorTreeNodePtr resume_cursor;
    const ContextPtr context;
    const MemoryTableWakeupPtr wakeup;
    /// Takes the cursor of a bounded read for the snapshot of the query, see `reportFinalCursor`.
    const QuerySnapshotParticipantPtr query_snapshot_participant;
    const String step_id;
    bool reported = false;
    bool initialized = false;

    UInt64 generation = 0;
    UInt64 next_block_number = 0;
    UInt64 end_block_number = 0;
    bool is_async_state = false;
};

/// The step of a streaming read. It is a `SourceStepWithFilter`, so that the planner sees the stream settings of the read
/// (see `hasUnboundedSource`) and plans an unbounded stream as a streaming query.
///
/// The planner gives the row-level security filter and `PREWHERE` to the storage (as `Memory` supports `PREWHERE`)
/// and does not filter the rows itself. They are applied inside the pipe of this step, so that no optimization of the query
/// plan can merge them with an expression of the user. The row-level filter is applied first, by the source itself,
/// so that no expression of the user and no conversion of a column of the read is ever evaluated on the rows the policy
/// hides (see `MemoryStreamingSource::readFiltered`), and `PREWHERE` is applied after it, in a transform.
class ReadFromMemoryStream final : public SourceStepWithFilter
{
public:
    ReadFromMemoryStream(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        std::shared_ptr<const StorageMemory> storage_)
        : SourceStepWithFilter(
            std::make_shared<const Block>(makeOutputHeader(
                storage_snapshot_->getSampleBlockForColumns(column_names_), query_info_.row_level_filter, query_info_.prewhere_info)),
            column_names_, query_info_, storage_snapshot_, context_)
        , storage(std::move(storage_))
    {
        setStepDescription("Read from Memory STREAM");
    }

    [[nodiscard]] String getName() const override { return "ReadFromMemoryStream"; }

    /// A correlated subquery clones the outer input to build its domain when `correlated_subqueries_use_in_memory_buffer` is disabled.
    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<ReadFromMemoryStream>(*this); }

    /// The row-level filter and `PREWHERE` are evaluated inside the pipe of this step, so their sets of `IN (subquery)`
    /// are built in place, for the same reason as in `ReadFromMemoryStorageStep::applyFilters`: the pipeline-level
    /// `CreatingSetsStep` is not enough, and at the end of `QueryPlan::optimize` the subquery plans are taken out of the sets.
    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));
        if (query_info.row_level_filter)
            VirtualColumnUtils::buildSetsForDAG(query_info.row_level_filter->actions, context);
        if (query_info.prewhere_info)
            VirtualColumnUtils::buildSetsForDAG(query_info.prewhere_info->prewhere_actions, context);
        filters_applied = true;
    }

    /// `optimizePrewhere` can move the conditions of `WHERE` to `PREWHERE`.
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override
    {
        query_info.prewhere_info = prewhere_info_value;
        output_header = std::make_shared<const Block>(makeOutputHeader(
            storage_snapshot->getSampleBlockForColumns(required_source_columns), query_info.row_level_filter, query_info.prewhere_info));

        /// `optimizePrewhere` runs after `applyFilters`, so the moved condition needs its sets built in place too.
        /// Sets of `GLOBAL IN` are excluded, as in `ReadFromMemoryStorageStep::updatePrewhereInfo`.
        if (filters_applied && query_info.prewhere_info)
            VirtualColumnUtils::buildSetsForDAGExcludingGlobalIn(query_info.prewhere_info->prewhere_actions, context);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override
    {
        const auto & stream_settings = *query_info.table_expression_modifiers->getStreamSettings();
        const bool bounded = !stream_settings.subscribe_for_updates;

        /// A bounded read takes part in the snapshot of the query (an incremental refresh resumes from its cursor).
        QuerySnapshotParticipantPtr query_snapshot_participant = bounded ? settings.query_snapshot_participant : nullptr;
        const auto step_id = getUniqID();
        if (query_snapshot_participant)
        {
            query_snapshot_participant->registerStep(step_id, std::make_shared<CursorStepSnapshotFactory>());
            query_snapshot_participant->registerProcessor(step_id);
        }

        auto columns = storage_snapshot->getColumnsByNames(
            GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), required_source_columns);
        auto nested_arrays = getArraysOfRequestedNestedFromMemory(columns, storage_snapshot);
        const ExpressionActionsSettings actions_settings(context);
        auto header = std::make_shared<const Block>(makeOutputHeader(
            storage_snapshot->getSampleBlockForColumns(required_source_columns), query_info.row_level_filter, nullptr));

        std::optional<MemoryStreamingSource::RowLevelFilter> source_row_level_filter;
        if (query_info.row_level_filter)
        {
            const auto & row_level_filter = *query_info.row_level_filter;
            source_row_level_filter.emplace();
            source_row_level_filter->actions = std::make_shared<ExpressionActions>(row_level_filter.actions.clone(), actions_settings);
            source_row_level_filter->column_name = row_level_filter.column_name;
            source_row_level_filter->remove_column = row_level_filter.do_remove_column;

            const Names required_columns = source_row_level_filter->actions->getRequiredColumns();
            const NameSet required_column_names(required_columns.begin(), required_columns.end());
            for (const auto & name_and_type : columns)
                if (required_column_names.contains(name_and_type.name))
                    source_row_level_filter->input_columns.push_back(name_and_type);
        }

        auto source = std::make_shared<MemoryStreamingSource>(
            header, std::move(columns), std::move(nested_arrays), std::move(source_row_level_filter), storage,
            bounded, stream_settings.tail, stream_settings.cursor, context, std::move(query_snapshot_participant), step_id);
        source->setStorageLimits(query_info.storage_limits);

        Pipe pipe(std::move(source));
        if (query_info.prewhere_info)
        {
            const auto & prewhere_info = *query_info.prewhere_info;
            auto actions = std::make_shared<ExpressionActions>(prewhere_info.prewhere_actions.clone(), actions_settings);
            pipe.addSimpleTransform([&](const SharedHeader & input_header)
            {
                return std::make_shared<FilterTransform>(
                    input_header, actions, prewhere_info.prewhere_column_name, prewhere_info.remove_prewhere_column);
            });
        }

        for (const auto & processor : pipe.getProcessors())
            processors.emplace_back(processor);
        pipeline.init(std::move(pipe));
    }

private:
    bool filters_applied = false;

    /// The header after the transforms of `initializePipeline`.
    static Block makeOutputHeader(Block header, const FilterDAGInfoPtr & row_level_filter, const PrewhereInfoPtr & prewhere_info)
    {
        if (row_level_filter)
            header = FilterTransform::transformHeader(
                header, &row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column);
        if (prewhere_info)
            header = FilterTransform::transformHeader(
                header, &prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, prewhere_info->remove_prewhere_column);
        return header;
    }

    const std::shared_ptr<const StorageMemory> storage;
};

#endif

void StorageMemory::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    if (query_info.isStream())
    {
        const auto & stream_settings = *query_info.table_expression_modifiers->getStreamSettings();
        if (stream_settings.time)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WATERMARK and PROCTIME are not supported for STREAM from a table with engine Memory");

#if defined(OS_LINUX) || defined(OS_DARWIN)
        query_plan.addStep(std::make_unique<ReadFromMemoryStream>(
            column_names, query_info, storage_snapshot, context, std::static_pointer_cast<const StorageMemory>(shared_from_this())));
        return;
#else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Streaming queries from a Memory table are not supported on this platform");
#endif
    }

    query_plan.addStep(std::make_unique<ReadFromMemoryStorageStep>(
        column_names, query_info, storage_snapshot, context, shared_from_this(), num_streams, delay_read_for_global_subqueries));
}


SinkToStoragePtr StorageMemory::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool /*async_insert*/)
{
    return std::make_shared<MemorySink>(*this, metadata_snapshot, context);
}


UInt64 StorageMemory::BlocksWithCounts::nextGeneration()
{
    static std::atomic<UInt64> next_generation{0};
    return next_generation.fetch_add(1, std::memory_order_relaxed);
}

void StorageMemory::setData(std::unique_ptr<BlocksWithCounts> new_data)
{
    setCurrentQueryMemoryDriftExpected();

    /// The replaced blocks are dropped inside this scope, unless a reader still holds them.
    ServerOwnedMemoryScope table_data_not_charged_to_the_query;
    auto replaced = data.get();
    data.set(std::move(new_data));
    stream_subscribers->notify();
}

void StorageMemory::drop()
{
    setData(std::make_unique<BlocksWithCounts>());
}

static inline void updateBlockData(Block & old_block, const Block & new_block)
{
    /// A stored block keeps the column types of its INSERT, so the type is replaced together with the data.
    for (const auto & column : new_block)
    {
        if (auto * old_column = old_block.findByName(column.name))
            *old_column = column;
        else
            old_block.insert(column);
    }
}

void StorageMemory::checkMutationIsPossible(const MutationCommands & /*commands*/, const Settings & /*settings*/) const
{
    /// Some validation will be added
}

void StorageMemory::mutate(const MutationCommands & commands, ContextPtr context)
{
    std::lock_guard lock(mutex);

    /// Filter mutation commands that have no per-row data effect on a `Memory` engine.
    /// `Memory` keeps raw column blocks in RAM and has no on-storage analog of skip
    /// indices, projections, statistics, patch parts, the `_row_exists` deletion mask,
    /// or rewritten parts. Reaching `MutationsInterpreter` with such a command set
    /// produces a pipeline that returns one zero-row block per input block, after which
    /// the partial-column path below fails the per-block row-count invariant with
    /// `Mutation of \`Memory\` table produced incomplete output: block 0 has 0 rows, expected N`.
    /// A real `UPDATE` / `DELETE` / `MATERIALIZE COLUMN` mixed into the same `ALTER` still
    /// executes normally.
    ///
    /// Only the kinds that can actually reach this method are filtered:
    ///   - `DROP INDEX` / `DROP PROJECTION` / `DROP STATISTICS` are rejected earlier by
    ///     `StorageMemory::checkAlterIsPossible`, never reach `mutate`.
    ///   - `MATERIALIZE TTL` is rejected by `MutationsInterpreter::prepare` during
    ///     pre-mutation validation when there is no TTL on the table, never reaches `mutate`.
    MutationCommands commands_to_run;
    commands_to_run.reserve(commands.size());
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case MutationCommand::APPLY_PATCHES:
            case MutationCommand::APPLY_DELETED_MASK:
            case MutationCommand::MATERIALIZE_INDEX:
            case MutationCommand::MATERIALIZE_PROJECTION:
            case MutationCommand::MATERIALIZE_STATISTICS:
            case MutationCommand::REWRITE_PARTS:
                continue;
            default:
                commands_to_run.push_back(command);
                break;
        }
    }

    if (commands_to_run.empty())
        return;

    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    auto storage = getStorageID();
    auto storage_ptr = DatabaseCatalog::instance().getTable(storage, context);

    /// When max_threads > 1, the order of returning blocks is uncertain,
    /// which will lead to inconsistency after updateBlockData.
    auto new_context = Context::createCopy(context);
    new_context->setSetting("max_streams_to_max_threads_ratio", 1);
    new_context->setSetting("max_threads", 1);

    MutationsInterpreter::Settings settings(true);
    auto interpreter = std::make_unique<MutationsInterpreter>(storage_ptr, metadata_snapshot, commands_to_run, new_context, settings);
    auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
    PullingPipelineExecutor executor(pipeline);

    const auto memory_settings_snapshot = getMemorySettings();
    Blocks out;
    Block block;
    while (executor.pull(block))
    {
        if ((*memory_settings_snapshot)[MemorySetting::compress])
            for (auto & elem : block)
                elem.column = elem.column->compress(/*force_compression=*/true);

        out.push_back(block);
    }

    const auto process_list_element = pipeline.getProcessListElement();
    const bool cancelled = process_list_element && !process_list_element->checkTimeLimitSoft();
    auto throw_on_cancellation = [&]
    {
        if (process_list_element->isKilled() && process_list_element->getCancelReason() != CancelReason::TIMEOUT)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled while mutating `Memory` table");

        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while mutating `Memory` table");
    };

    std::unique_ptr<BlocksWithCounts> new_data;

    // all column affected
    if (interpreter->isAffectingAllColumns())
    {
        /// Replacing the entire data set: we cannot validate completeness precisely (some mutations
        /// legitimately change the block count). Fail-close on cancellation rather than silently
        /// swap in a possibly-truncated result.
        if (cancelled)
            throw_on_cancellation();
        new_data = std::make_unique<BlocksWithCounts>();
        new_data->blocks = out;
    }
    else
    {
        /// just some of the column affected, we need update it with new column
        const auto & old_blocks = data.get()->blocks;
        /// Partial-column mutations preserve the input block count *and* per-block row counts.
        /// Both shape checks are required before suppressing a late cancellation flag, because
        /// `PullingPipelineExecutor::pull(Block)` can return `true` with an empty block on
        /// timeout. A block-count match alone would let that empty trailing block slip past:
        /// `updateBlockData` no-ops on a block with no columns, silently keeping the
        /// un-mutated old block.
        auto reject_incomplete = [&](const String & reason)
        {
            if (cancelled)
                throw_on_cancellation();
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Mutation of `Memory` table produced incomplete output: {}",
                reason);
        };

        if (out.size() != old_blocks.size())
            reject_incomplete(fmt::format(
                "got {} blocks, expected {}", out.size(), old_blocks.size()));

        for (size_t i = 0; i < out.size(); ++i)
        {
            if (out[i].rows() != old_blocks[i].rows())
                reject_incomplete(fmt::format(
                    "block {} has {} rows, expected {}", i, out[i].rows(), old_blocks[i].rows()));
        }

        new_data = std::make_unique<BlocksWithCounts>();
        new_data->blocks = old_blocks;
        auto data_it = new_data->blocks.begin();
        auto out_it = out.begin();

        while (data_it != new_data->blocks.end())
        {
            /// Mutation does not change the number of blocks
            chassert(out_it != out.end());

            updateBlockData(*data_it, *out_it);
            ++data_it;
            ++out_it;
        }

        chassert(out_it == out.end());
    }

    for (const auto & buffer : new_data->blocks)
    {
        new_data->rows += buffer.rows();
        new_data->bytes += buffer.allocatedBytes();
    }
    new_data->rows_rewritten = true;

    /// A mutation can make the data larger (e.g. `UPDATE` with longer strings or `MATERIALIZE COLUMN`).
    if (is_temporary_table)
        checkTemporaryTableMemoryUsage(new_data->bytes, context->getSettingsRef()[Setting::max_temporary_table_memory_usage]);

    setData(std::move(new_data));
}


void StorageMemory::truncate(
    const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &)
{
    setData(std::make_unique<BlocksWithCounts>());
}

void StorageMemory::alter(const DB::AlterCommands & params, DB::ContextPtr context, DB::IStorage::AlterLockHolder & /*alter_lock_holder*/, DB::DDLGuardPtr & /*ddl_guard*/)
{
    auto table_id = getStorageID();
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, context);

    /// Check that the resulting metadata does not exceed max_query_size before mutating any in-memory state.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, context);

    std::unique_lock<std::mutex> lock;
    std::unique_ptr<MemorySettings> changed_settings_ptr;
    std::unique_ptr<BlocksWithCounts> new_data;
    if (std::ranges::any_of(params, &AlterCommand::isSettingsAlter))
    {
        const auto settings_changes_ast = new_metadata.getSettingsChanges();
        auto & settings_changes = settings_changes_ast->as<ASTSetQuery &>();
        const auto current_settings_snapshot = memory_settings.get();
        const auto & current_settings = *current_settings_snapshot;
        changed_settings_ptr = std::make_unique<MemorySettings>(current_settings);
        auto & changed_settings = *changed_settings_ptr;
        changed_settings.applyChanges(settings_changes.changes);
        changed_settings.sanityCheck();

        /// Installed under `mutex` together with the trimmed data, so that an `INSERT` finishing meanwhile
        /// (`MemorySink::onFinish`) evicts by either the old or the new limits, and never reads freed settings.
        /// Both are installed only after `alterTable` stored the new definition, so `mutex` is held until then.
        lock = std::unique_lock(mutex);

        /// When modifying the values of max_bytes_to_keep and max_rows_to_keep to be smaller than the old values,
        /// the old data needs to be removed.
        if (!current_settings[MemorySetting::max_bytes_to_keep] || current_settings[MemorySetting::max_bytes_to_keep] > changed_settings[MemorySetting::max_bytes_to_keep]
            || !current_settings[MemorySetting::max_rows_to_keep] || current_settings[MemorySetting::max_rows_to_keep] > changed_settings[MemorySetting::max_rows_to_keep])
        {
            new_data = std::make_unique<BlocksWithCounts>(*(data.get()));
            while (!new_data->blocks.empty()
                   && ((changed_settings[MemorySetting::max_bytes_to_keep] && new_data->bytes > changed_settings[MemorySetting::max_bytes_to_keep])
                       || (changed_settings[MemorySetting::max_rows_to_keep] && new_data->rows > changed_settings[MemorySetting::max_rows_to_keep])))
            {
                Block oldest_block = new_data->blocks.front();
                UInt64 rows_to_remove = oldest_block.rows();
                UInt64 bytes_to_remove = oldest_block.allocatedBytes();
                if (new_data->bytes - bytes_to_remove < changed_settings[MemorySetting::min_bytes_to_keep]
                    || new_data->rows - rows_to_remove < changed_settings[MemorySetting::min_rows_to_keep])
                {
                    break; // stop - removing next block will put us under min_bytes / min_rows threshold
                }

                // delete old block from current storage table
                new_data->rows -= rows_to_remove;
                new_data->bytes -= bytes_to_remove;
                new_data->blocks.erase(new_data->blocks.begin());
                ++new_data->first_block_number;
            }
        }
    }

    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(context, table_id, new_metadata, /*validate_new_create_query=*/true);

    /// The new definition is stored, so applying it to the running table must not fail on a memory limit.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    if (new_data)
        setData(std::move(new_data));
    if (changed_settings_ptr)
        memory_settings.set(std::move(changed_settings_ptr));
    setInMemoryMetadata(new_metadata);
}


namespace
{
    class MemoryBackup : public IBackupEntriesLazyBatch, boost::noncopyable
    {
    public:
        MemoryBackup(
            ContextPtr context_,
            const StorageMetadataPtr & metadata_snapshot_,
            const std::shared_ptr<const Blocks> & blocks_,
            const String & data_path_in_backup,
            const TemporaryDataOnDiskScopePtr & tmp_data_,
            const ReadSettings & read_settings_)
            : context(context_)
            , process_list_element(context_->getProcessListElement())
            , metadata_snapshot(metadata_snapshot_)
            , blocks(blocks_)
            , tmp_data(tmp_data_)
            , read_settings(read_settings_)
        {
            data_bin_pos = file_paths.size();
            file_paths.emplace_back(joinBackupPath(data_path_in_backup, "data.bin"));
            index_mrk_pos= file_paths.size();
            file_paths.emplace_back(joinBackupPath(data_path_in_backup, "index.mrk"));
            columns_txt_pos = file_paths.size();
            file_paths.emplace_back(joinBackupPath(data_path_in_backup, "columns.txt"));
            count_txt_pos = file_paths.size();
            file_paths.emplace_back(joinBackupPath(data_path_in_backup, "count.txt"));
            sizes_json_pos = file_paths.size();
            file_paths.emplace_back(joinBackupPath(data_path_in_backup, "sizes.json"));
        }

    private:
        size_t getSize() const override
        {
            return file_paths.size();
        }

        const String & getName(size_t i) const override
        {
            return file_paths[i];
        }

        BackupEntries generate() override
        {
            BackupEntries backup_entries;
            backup_entries.resize(file_paths.size());

            /// Writing data.bin
            IndexForNativeFormat index;
            {
                auto data_out = std::make_unique<TemporaryDataBuffer>(tmp_data);
                NativeWriter block_out{data_out->getCompressedWriteBuffer(), 0, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()), std::nullopt, false, &index};
                for (const auto & block : *blocks)
                {
                    if (process_list_element)
                        process_list_element->checkTimeLimit();
                    block_out.write(block);
                }
                if (process_list_element)
                    process_list_element->checkTimeLimit();
                data_out->finishWriting();
                backup_entries[data_bin_pos]
                    = {file_paths[data_bin_pos], std::make_shared<BackupEntryFromAppendOnlyFile>(std::move(data_out))};
            }

            /// Writing index.mrk
            {
                auto index_mrk_out = std::make_unique<TemporaryDataBuffer>(tmp_data);
                index.write(*index_mrk_out);
                index_mrk_out->finishWriting();
                backup_entries[index_mrk_pos]
                    = {file_paths[index_mrk_pos], std::make_shared<BackupEntryFromAppendOnlyFile>(std::move(index_mrk_out))};
            }

            /// Writing columns.txt
            {
                auto columns_desc = metadata_snapshot->getColumns().getAllPhysical().toString();
                backup_entries[columns_txt_pos] = {file_paths[columns_txt_pos], std::make_shared<BackupEntryFromMemory>(columns_desc)};
            }

            /// Writing count.txt
            {
                size_t num_rows = 0;
                for (const auto & block : *blocks)
                    num_rows += block.rows();
                backup_entries[count_txt_pos] = {file_paths[count_txt_pos], std::make_shared<BackupEntryFromMemory>(toString(num_rows))};
            }

            /// Writing sizes.json
            {
                std::map<String, size_t> file_sizes;
                for (size_t i = 0; i != file_paths.size(); ++i)
                {
                    if (i == sizes_json_pos)
                        continue;
                    file_sizes[backupPathBaseName(file_paths[i])] = backup_entries[i].second->getSize();
                }

                WriteBufferFromOwnString write_buffer;
                FileChecker::save(write_buffer, file_sizes);
                backup_entries[sizes_json_pos] = {file_paths[sizes_json_pos], std::make_shared<BackupEntryFromMemory>(std::move(write_buffer.str()))};
            }

            /// We don't need to keep `blocks` any longer.
            blocks.reset();
            metadata_snapshot.reset();

            return backup_entries;
        }

        ContextPtr context;
        QueryStatusPtr process_list_element;
        StorageMetadataPtr metadata_snapshot;
        std::shared_ptr<const Blocks> blocks;
        TemporaryDataOnDiskScopePtr tmp_data;
        ReadSettings read_settings;
        Strings file_paths;
        size_t data_bin_pos, index_mrk_pos, columns_txt_pos, count_txt_pos, sizes_json_pos;
    };
}

void StorageMemory::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    if (totalBytes(backup_entries_collector.getContext()) == 0)
    {
        bool skip_empty_entry = true;
        fiu_do_on(FailPoints::backup_add_empty_memory_table, { skip_empty_entry = false; });
        if (skip_empty_entry)
            return;
    }

    TemporaryDataOnDiskSettings tmp_data_settings;
    tmp_data_settings.buffer_size = backup_entries_collector.getContext()->getSettingsRef()[Setting::temporary_files_buffer_size];
    auto tmp_data = std::make_shared<TemporaryDataOnDiskScope>(backup_entries_collector.getContext()->getTempDataOnDisk(), tmp_data_settings);
    const auto & read_settings = backup_entries_collector.getReadSettings();

    const auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    auto current_data = data.get();
    backup_entries_collector.addBackupEntries(std::make_shared<MemoryBackup>(
        backup_entries_collector.getContext(),
        metadata_snapshot,
        std::shared_ptr<const Blocks>(current_data, &current_data->blocks),
        data_path_in_backup,
        tmp_data,
        read_settings)->getBackupEntries());
}

void StorageMemory::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    if (!restorer.isNonEmptyTableAllowed() && data.get()->bytes)
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageMemory>(shared_from_this()), backup, data_path_in_backup, context = restorer.getContext()]
        { storage->restoreDataImpl(backup, data_path_in_backup, context); });
}

void StorageMemory::restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup, const ContextPtr & context)
{
    /// Our data are in the StripeLog format.


    /// Reading index.mrk
    IndexForNativeFormat index;
    {
        String index_file_path = joinBackupPath(data_path_in_backup, "index.mrk");
        if (!backup->fileExists(index_file_path))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", index_file_path);

        auto file_size = backup->getFileSize(index_file_path);
        std::unique_ptr<ReadBufferFromFileBase> in = nullptr;
        try
        {
            in = backup->readFile(index_file_path);
        }
        catch (const DB::Exception & e)
        {
            if (e.code() == ErrorCodes::BACKUP_ENTRY_NOT_FOUND && file_size == 0)
            {
                LOG_ERROR(
                    getLogger("StorageMemory"),
                    "File '{}' with size 0 is listed in backup metadata but is not found in the backup, skipping",
                    index_file_path);
                return;
            }
            else
                throw;
        }
        CompressedReadBuffer compressed_in{*in};
        index.read(compressed_in);
    }

    /// Reading data.bin
    Blocks new_blocks;
    size_t new_bytes = 0;
    size_t new_rows = 0;
    {
        String data_file_path = joinBackupPath(data_path_in_backup, "data.bin");
        if (!backup->fileExists(data_file_path))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", data_file_path);

        auto in = backup->readFile(data_file_path);
        std::unique_ptr<ReadBufferFromFileBase> in_from_file{static_cast<ReadBufferFromFileBase *>(in.release())};
        CompressedReadBufferFromFile compressed_in{std::move(in_from_file)};
        NativeReader block_in{compressed_in, 0, index.blocks.begin(), index.blocks.end()};

        const auto memory_settings_snapshot = getMemorySettings();
        for (auto block = block_in.read(); !block.empty(); block = block_in.read())
        {
            if ((*memory_settings_snapshot)[MemorySetting::compress])
            {
                Block compressed_block;
                for (const auto & elem : block)
                    compressed_block.insert({elem.column->compress(/*force_compression=*/true), elem.type, elem.name});

                new_blocks.push_back(std::move(compressed_block));
            }
            else
            {
                new_blocks.push_back(std::move(block));
            }

            new_bytes += new_blocks.back().allocatedBytes();
            new_rows += new_blocks.back().rows();
        }
    }

    /// Under `mutex`, like `INSERT`, `ALTER` and mutations, so that they and this restore do not overwrite each other's data.
    std::lock_guard lock(mutex);

    /// Append old blocks with the new ones.
    auto old_and_new_data = std::make_unique<BlocksWithCounts>(*(data.get()));
    old_and_new_data->blocks.insert(
        old_and_new_data->blocks.end(), std::make_move_iterator(new_blocks.begin()), std::make_move_iterator(new_blocks.end()));
    old_and_new_data->bytes += new_bytes;
    old_and_new_data->rows += new_rows;

    /// The restored data is checked against the settings of the `RESTORE` query, as for `INSERT` and `ALTER`.
    if (is_temporary_table)
        checkTemporaryTableMemoryUsage(old_and_new_data->bytes, context->getSettingsRef()[Setting::max_temporary_table_memory_usage]);

    /// Finish restoring.
    setData(std::move(old_and_new_data));
}

void StorageMemory::checkAlterIsPossible(const AlterCommands & commands, ContextPtr) const
{
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::MODIFY_COLUMN
            && command.type != AlterCommand::Type::DROP_COLUMN && command.type != AlterCommand::Type::COMMENT_COLUMN
            && command.type != AlterCommand::Type::COMMENT_TABLE && command.type != AlterCommand::Type::RENAME_COLUMN
            && command.type != AlterCommand::Type::MODIFY_SETTING)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());
    }
}

std::optional<NameSet> StorageMemory::supportedPrewhereColumns() const
{
    const auto metadata_snapshot = getInMemoryMetadataPtr(nullptr, false);

    /// A column with a `DEFAULT` expression is absent from the blocks that were written before
    /// `ALTER TABLE ... ADD COLUMN`, and the in-source filter reads such a column as the default
    /// value of its type rather than evaluating the expression. Exclude these columns from the
    /// `PREWHERE` contract, the same way `StorageFile` does. `ALIAS` and `EPHEMERAL` columns are
    /// excluded as well, because they are never stored.
    const NameSet columns_without_default_expressions = metadata_snapshot->getColumnsWithoutDefaultExpressions({});

    NameSet supported_columns;
    for (const auto & column : metadata_snapshot->getColumns().getAllPhysical())
        if (columns_without_default_expressions.contains(column.name))
            supported_columns.insert(column.name);
    return supported_columns;
}

IStorage::ColumnSizeByName StorageMemory::getColumnSizes() const
{
    auto current_data = data.get();

    ColumnSizeByName column_sizes;
    for (const auto & block : current_data->blocks)
    {
        for (const auto & elem : block)
        {
            /// For a table with `compress = true` the stored columns are `ColumnCompressed`,
            /// whose `byteSize` is the compressed size - the amount of data a read of the
            /// column has to decompress, which is exactly the weight the WHERE -> PREWHERE
            /// optimization orders conditions by.
            column_sizes[elem.name].data_compressed += elem.column->byteSize();
        }
    }

    return column_sizes;
}

bool StorageMemory::supportsTrivialCountOptimization(const StorageSnapshotPtr & /*storage_snapshot*/, ContextPtr /*query_context*/) const
{
    /// The table behind a materialized CTE or a `GLOBAL` subquery is filled during query
    /// execution, after the planner would have observed `totalRows` (as zero).
    if (delay_read_for_global_subqueries || getMaterializedCTE())
        return false;
    return true;
}

std::optional<UInt64> StorageMemory::totalRows(ContextPtr) const
{
    /// The counter is stored together with the blocks it describes, so this is the exact number of
    /// rows of one of the committed states of the table. When run concurrently with a write we are
    /// fine with any of them: "before" or "after".
    return data.get()->rows;
}

std::optional<UInt64> StorageMemory::totalBytes(ContextPtr) const
{
    return data.get()->bytes;
}

void registerStorageMemory(StorageFactory & factory);
void registerStorageMemory(StorageFactory & factory)
{
    factory.registerStorage("Memory", [](const StorageFactory::Arguments & args)
    {
        if (!args.engine_args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Engine {} doesn't support any arguments ({} given)",
                args.engine_name, args.engine_args.size());

        bool has_settings = args.storage_def->settings;
        MemorySettings settings;
        if (has_settings)
            settings.loadFromQuery(*args.storage_def);

        settings.sanityCheck();

        auto storage = std::make_shared<StorageMemory>(args.table_id, args.columns, args.constraints, args.comment, settings);

        /// Internal temporary tables (external data, `GLOBAL IN`, CTEs) construct `StorageMemory` directly,
        /// so a `Memory` table created by a query in the temporary database comes from `CREATE TEMPORARY TABLE`.
        if (args.table_id.database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            storage->markAsTemporaryTable();

        return storage;
    },
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        .supports_parallel_insert = true,
        .has_builtin_setting_fn = MemorySettings::hasBuiltin,
        .stores_no_table_data = true,
        .supports_temporary = true,
        .supports_drop_without_loading = true,
    },
    Documentation{
        .description = R"DOCS_MD(
<Note>
When using the Memory table engine on ClickHouse Cloud, data is not replicated across all nodes (by design). To guarantee that all queries are routed to the same node and that the Memory table engine works as expected, you can do one of the following:
- Execute all operations in the same session
- Use a client that uses TCP or the native interface (which enables support for sticky connections) such as [clickhouse-client](/concepts/features/interfaces/client)
</Note>

The Memory engine stores data in RAM, in uncompressed form. Data is stored in exactly the same form as it is received when read. In other words, reading from this table is completely free.
Concurrent data access is synchronized. Locks are short: read and write operations do not block each other.
Indexes are not supported. Reading is parallelized.

Reads support `PREWHERE`, including the automatic move of `WHERE` conditions controlled by the [`optimize_move_to_prewhere`](/reference/settings/session-settings#optimize_move_to_prewhere) setting: only the columns of the conditions are read at first, and the remaining columns are read only for the blocks where some rows pass, and only for the passing rows. A conjunction of conditions is evaluated in steps, like in `MergeTree` with the [`enable_multiple_prewhere_read_steps`](/reference/settings/session-settings#enable_multiple_prewhere_read_steps) setting: the columns of each next condition are read only for the rows that passed the previous ones. This is especially beneficial together with `compress = true`, because for a selective condition, most columns are never decompressed. `SELECT count() FROM table` without a filter is served from metadata without reading the data.

Maximal productivity (over 10 GB/sec) is reached on simple queries, because there is no reading from the disk, decompressing, or deserializing data. (We should note that in many cases, the productivity of the MergeTree engine is almost as high.)
When restarting a server, data disappears from the table and the table becomes empty.
Normally, using this table engine is not justified. However, it can be used for tests, and for tasks where maximum speed is required on a relatively small number of rows (up to approximately 100,000,000).

The Memory engine is used by the system for temporary tables with external query data (see the section "External data for processing a query"), and for implementing `GLOBAL IN` (see the section "IN operators").

Upper and lower bounds can be specified to limit Memory engine table size, effectively allowing it to act as a circular buffer (see [Engine Parameters](#engine-parameters)).

## Engine parameters {#engine-parameters}

- `min_bytes_to_keep` — Minimum bytes to keep when memory table is size-capped.
  - Default value: `0`
  - Requires `max_bytes_to_keep`
- `max_bytes_to_keep` — Maximum bytes to keep within memory table where oldest rows are deleted on each insertion (i.e circular buffer). Max bytes can exceed the stated limit if the oldest batch of rows to remove falls under the `min_bytes_to_keep` limit when adding a large block.
  - Default value: `0`
- `min_rows_to_keep` — Minimum rows to keep when memory table is size-capped.
  - Default value: `0`
  - Requires `max_rows_to_keep`
- `max_rows_to_keep` — Maximum rows to keep within memory table where oldest rows are deleted on each insertion (i.e circular buffer). Max rows can exceed the stated limit if the oldest batch of rows to remove falls under the `min_rows_to_keep` limit when adding a large block.
  - Default value: `0`
- `compress` - Whether to compress data in memory.
  - Default value: `false`

## Usage {#usage}

**Initialize settings**
```sql
CREATE TABLE memory (i UInt32) ENGINE = Memory SETTINGS min_rows_to_keep = 100, max_rows_to_keep = 1000;
```

**Modify settings**
```sql
ALTER TABLE memory MODIFY SETTING min_rows_to_keep = 100, max_rows_to_keep = 1000;
```

**Note:** Both `bytes` and `rows` capping parameters can be set at the same time, however, the lower bounds of `max` and `min` will be adhered to.

## Streaming queries {#streaming-queries}

A streaming query (`SELECT ... FROM memory_table STREAM`, an experimental feature enabled by `enable_streaming_queries`) returns the blocks that the table has at the start of the query, and then every block inserted later, in the order of the blocks of the table. Any number of queries can insert into the table and read it with `STREAM` at the same time. `STREAM BOUNDED` returns the blocks that the table has at the start of the query.

```sql
SELECT * FROM memory_table STREAM WHERE level = 'Error'
```

The query fails if the data of the table is replaced while it runs (by a mutation or a restore), and with `TOO_SLOW` if the blocks it has not read yet are removed by `max_rows_to_keep` or `max_bytes_to_keep`. Like any other `SELECT`, a streaming query holds the table, so `TRUNCATE` and `DROP` wait for it to finish (up to `lock_acquire_timeout`). `WATERMARK` is not supported.

A `Memory` table can be the source of an incremental refresh of a refreshable materialized view (`APPEND INCREMENTAL`): every refresh appends the blocks inserted after the previous one. After a restart of the server or `TRUNCATE`, all the blocks of the table are new; after a mutation, the refresh fails, as the rows it already appended were rewritten.

## Examples {#examples}
```sql
CREATE TABLE memory (i UInt32) ENGINE = Memory SETTINGS min_bytes_to_keep = 4096, max_bytes_to_keep = 16384;

/* 1. testing oldest block doesn't get deleted due to min-threshold - 3000 rows */
INSERT INTO memory SELECT * FROM numbers(0, 1600); -- 8'192 bytes

/* 2. adding block that doesn't get deleted */
INSERT INTO memory SELECT * FROM numbers(1000, 100); -- 1'024 bytes

/* 3. testing oldest block gets deleted - 9216 bytes - 1100 */
INSERT INTO memory SELECT * FROM numbers(9000, 1000); -- 8'192 bytes

/* 4. checking a very large block overrides all */
INSERT INTO memory SELECT * FROM numbers(9000, 10000); -- 65'536 bytes

SELECT total_bytes, total_rows FROM system.tables WHERE name = 'memory' AND database = currentDatabase();
```

```text
┌─total_bytes─┬─total_rows─┐
│       65536 │      10000 │
└─────────────┴────────────┘
```

also, for rows:

```sql
CREATE TABLE memory (i UInt32) ENGINE = Memory SETTINGS min_rows_to_keep = 4000, max_rows_to_keep = 10000;

/* 1. testing oldest block doesn't get deleted due to min-threshold - 3000 rows */
INSERT INTO memory SELECT * FROM numbers(0, 1600); -- 1'600 rows

/* 2. adding block that doesn't get deleted */
INSERT INTO memory SELECT * FROM numbers(1000, 100); -- 100 rows

/* 3. testing oldest block gets deleted - 9216 bytes - 1100 */
INSERT INTO memory SELECT * FROM numbers(9000, 1000); -- 1'000 rows

/* 4. checking a very large block overrides all */
INSERT INTO memory SELECT * FROM numbers(9000, 10000); -- 10'000 rows

SELECT total_bytes, total_rows FROM system.tables WHERE name = 'memory' AND database = currentDatabase();
```

```text
┌─total_bytes─┬─total_rows─┐
│       65536 │      10000 │
└─────────────┴────────────┘
```
)DOCS_MD",
        .syntax = "ENGINE = Memory"});
}

}
