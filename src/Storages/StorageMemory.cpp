#include <base/pathToString.h>
#include <Common/CurrentThread.h>
#include <Formats/FormatSettings.h>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/assert_cast.h>
#include <Core/Settings.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/addMissingDefaults.h>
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
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/AlterCommands.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMemory.h>
#include <Storages/MemorySettings.h>
#include <Storages/VirtualColumnsDescription.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Parsers/ASTColumnDeclaration.h>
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
#include <Common/quoteString.h>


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
    extern const int UNFINISHED;
    extern const int INCONSISTENT_METADATA_FOR_BACKUP;
    extern const int TOO_MANY_BYTES;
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
        ContextPtr context_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , storage(storage_)
        , storage_snapshot(storage_.getStorageSnapshot(metadata_snapshot_, context_))
        , metadata_version(metadata_snapshot_->getMetadataVersion())
        , context(std::move(context_))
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
        std::lock_guard lock(storage.mutex);

        /// The blocks have the column names of `metadata_version`.
        for (const auto & entry : storage.column_changes)
        {
            ExpressionActionsPtr fill_actions;
            if (entry.metadata_version > metadata_version)
                for (auto & block : new_blocks)
                    StorageMemory::applyColumnChanges(
                        block, entry, (*storage.getMemorySettings())[MemorySetting::compress], context, fill_actions);
        }

        size_t inserted_bytes = 0;
        size_t inserted_rows = 0;

        for (const auto & block : new_blocks)
        {
            inserted_bytes += block.allocatedBytes();
            inserted_rows += block.rows();
        }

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
    const Int32 metadata_version;
    const ContextPtr context;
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
    snapshot_data->columns_version = current_data->columns_version;
    return std::make_shared<StorageSnapshot>(*this, metadata_snapshot, std::move(snapshot_data));
}

size_t StorageMemory::getMaxReadStreams(size_t num_streams, ContextPtr)
{
    /// `ReadFromMemoryStorageStep::makePipe` clamps the stream count by the number of blocks
    /// and produces a single source for an empty table or a delayed global-subquery read.
    return std::min(num_streams, std::max(1uz, data.get()->blocks.size()));
}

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
    const auto & snapshot_data = assert_cast<const SnapshotData &>(*storage_snapshot->data);
    if (storage_snapshot->metadata->getMetadataVersion() < snapshot_data.columns_version)
        throw Exception(
            ErrorCodes::UNFINISHED,
            "Columns of table {} were renamed or dropped by a concurrent ALTER, retry the query",
            getStorageID().getNameForLogs());
    storage_snapshot->check(column_names);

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

    new_data->columns_version = data.get()->columns_version;
    for (const auto & buffer : new_data->blocks)
    {
        new_data->rows += buffer.rows();
        new_data->bytes += buffer.allocatedBytes();
    }

    /// A mutation can make the data larger (e.g. `UPDATE` with longer strings or `MATERIALIZE COLUMN`).
    if (is_temporary_table)
        checkTemporaryTableMemoryUsage(new_data->bytes, context->getSettingsRef()[Setting::max_temporary_table_memory_usage]);

    setData(std::move(new_data));
}


void StorageMemory::truncate(
    const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &)
{
    auto new_data = std::make_unique<BlocksWithCounts>();
    new_data->columns_version = data.get()->columns_version;
    setData(std::move(new_data));
}

std::vector<StorageMemory::ColumnChange> StorageMemory::getColumnChanges(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, ContextPtr context)
{
    /// Replays the commands as `AlterCommands::apply` does and records the columns each rename or drop removes,
    /// so the stored blocks follow the metadata exactly (`DROP COLUMN IF EXISTS n` of a `Nested` is a no-op there).
    std::vector<ColumnChange> changes;
    StorageInMemoryMetadata metadata = old_metadata;
    for (const auto & command : commands)
    {
        if (command.ignore)
            continue;

        const bool is_rename = command.type == AlterCommand::Type::RENAME_COLUMN;
        Names names_before;
        if (is_rename || command.type == AlterCommand::Type::DROP_COLUMN)
            for (const auto & column : metadata.columns)
                names_before.push_back(column.name);

        command.apply(metadata, context, /*share_nested_offsets=*/ true, &old_metadata.columns);

        for (const auto & name : names_before)
            if (!metadata.columns.has(name))
                changes.push_back({name, is_rename ? command.rename_to : ""});
    }
    return changes;
}

namespace
{

/// The actions computing the physical columns for a block without columns as an `INSERT` that omits them does.
ExpressionActionsPtr makeFillActions(const ColumnsDescription & columns, const ContextPtr & context)
{
    /// The default expressions are resolved against the header, so its only column must not be a column of the table.
    String header_column = "_dummy";
    while (columns.has(header_column) || columns.hasNested(header_column))
        header_column += "_";
    const auto physical_columns = columns.getAllPhysical();
    auto dag = addMissingDefaults(
        Block{{ColumnUInt8::create(), make_intrusive<DataTypeUInt8>(), header_column}}, physical_columns, columns, context);
    dag.removeUnusedActions(physical_columns.getNames());
    return std::make_shared<ExpressionActions>(std::move(dag), ExpressionActionsSettings(context));
}

}

void StorageMemory::applyColumnChanges(
    Block & block, const ColumnChangesEntry & entry, bool compress, const ContextPtr & context, ExpressionActionsPtr & fill_actions)
{
    const size_t rows = block.rows();
    for (const auto & change : entry.changes)
    {
        const auto * column = block.findByName(change.name);
        if (!column)
            continue;

        ColumnWithTypeAndName renamed = *column;
        block.erase(change.name);
        if (change.new_name.empty())
            continue;

        /// A restored block can already hold a column under the new name.
        if (block.has(change.new_name))
            block.erase(change.new_name);
        renamed.name = change.new_name;
        block.insert(std::move(renamed));
    }

    if (block.columns() == 0)
    {
        if (entry.fill_with_defaults)
        {
            if (!fill_actions)
                fill_actions = makeFillActions(*entry.fill_with_defaults, context);
            size_t fill_rows = rows;
            fill_actions->execute(block, fill_rows);
        }
        else
        {
            const auto & type = entry.fill_column.type;
            block.insert({type->createColumnConstWithDefaultValue(rows)->convertToFullColumnIfConst(), type, entry.fill_column.name});
        }
        if (compress)
            for (auto & column : block)
                column.column = column.column->compress(/*force_compression=*/true);
    }
}

void StorageMemory::setFillColumn(ColumnChangesEntry & entry, const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();
    const auto physical_columns = columns.getAllPhysical();
    auto fill_column = std::find_if(physical_columns.begin(), physical_columns.end(),
        [&](const auto & column) { return !columns.hasDefault(column.name); });
    if (fill_column != physical_columns.end())
        entry.fill_column = *fill_column;
    else
        entry.fill_with_defaults = std::make_shared<const ColumnsDescription>(columns);
}

void StorageMemory::alter(const DB::AlterCommands & params, DB::ContextPtr context, DB::IStorage::AlterLockHolder & /*alter_lock_holder*/, DB::DDLGuardPtr & /*ddl_guard*/)
{
    auto table_id = getStorageID();
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, context);
    new_metadata.setMetadataVersion(metadata_snapshot->getMetadataVersion() + 1);
    auto column_changes_of_alter = getColumnChanges(params, *metadata_snapshot, context);

    /// Check that the resulting metadata does not exceed max_query_size before mutating any in-memory state.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, context);

    /// Only the publication remains after `alterTable`, which rejects an `ALTER` that leaves no physical columns.
    const bool changes_stored_columns = !column_changes_of_alter.empty() && !new_metadata.getColumns().getAllPhysical().empty();

    std::unique_lock<std::mutex> lock;
    std::unique_ptr<MemorySettings> changed_settings_ptr;
    std::unique_ptr<BlocksWithCounts> new_data;
    ColumnChangesEntry column_changes_entry;
    const auto current_settings_snapshot = memory_settings.get();
    const auto & current_settings = *current_settings_snapshot;
    if (std::ranges::any_of(params, &AlterCommand::isSettingsAlter))
    {
        const auto settings_changes_ast = new_metadata.getSettingsChanges();
        auto & settings_changes = settings_changes_ast->as<ASTSetQuery &>();
        changed_settings_ptr = std::make_unique<MemorySettings>(current_settings);
        auto & changed_settings = *changed_settings_ptr;
        changed_settings.applyChanges(settings_changes.changes);
        changed_settings.sanityCheck();
    }

    /// Installed under `mutex` together with the trimmed data, so that an `INSERT` finishing meanwhile
    /// (`MemorySink::onFinish`) evicts by either the old or the new limits, and never reads freed settings.
    /// Both are installed only after `alterTable` stored the new definition, so `mutex` is held until then.
    /// The blocks of such an `INSERT` are either converted here or converted by it with `column_changes`.
    if (changed_settings_ptr || changes_stored_columns)
        lock = std::unique_lock(mutex);

    if (changes_stored_columns)
    {
        setFillColumn(column_changes_entry, new_metadata);
        column_changes_entry.metadata_version = new_metadata.getMetadataVersion();
        column_changes_entry.changes = std::move(column_changes_of_alter);

        /// Not a copy, so that the blocks get a new generation: the same name can be another column after this `ALTER`.
        new_data = std::make_unique<BlocksWithCounts>();
        new_data->blocks = data.get()->blocks;
        new_data->rows = data.get()->rows;
        new_data->columns_version = column_changes_entry.metadata_version;
        const bool compress = (changed_settings_ptr ? *changed_settings_ptr : current_settings)[MemorySetting::compress];
        ExpressionActionsPtr fill_actions;
        for (auto & block : new_data->blocks)
        {
            applyColumnChanges(block, column_changes_entry, compress, context, fill_actions);
            new_data->bytes += block.allocatedBytes();
        }
        column_changes.reserve(column_changes.size() + 1);
    }

    if (changed_settings_ptr)
    {
        const auto & changed_settings = *changed_settings_ptr;

        /// When modifying the values of max_bytes_to_keep and max_rows_to_keep to be smaller than the old values,
        /// the old data needs to be removed.
        if (!current_settings[MemorySetting::max_bytes_to_keep] || current_settings[MemorySetting::max_bytes_to_keep] > changed_settings[MemorySetting::max_bytes_to_keep]
            || !current_settings[MemorySetting::max_rows_to_keep] || current_settings[MemorySetting::max_rows_to_keep] > changed_settings[MemorySetting::max_rows_to_keep])
        {
            if (!new_data)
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

    /// The columns that replace the dropped ones can be larger. Other `ALTER`s of a table over the limit are allowed.
    if (is_temporary_table && new_data && new_data->bytes > data.get()->bytes)
        checkTemporaryTableMemoryUsage(new_data->bytes, context->getSettingsRef()[Setting::max_temporary_table_memory_usage]);

    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(context, table_id, new_metadata, /*validate_new_create_query=*/true);

    /// The new definition is stored, so applying it to the running table must not fail on a memory limit.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    if (new_data)
        setData(std::move(new_data));
    if (changes_stored_columns)
        column_changes.push_back(std::move(column_changes_entry));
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
    if (totalRows(backup_entries_collector.getContext()) == 0)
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

    /// `columns.txt` is written from the metadata, `data.bin` from the blocks: they must have the same column names.
    StorageMetadataPtr metadata_snapshot;
    MultiVersion<BlocksWithCounts>::Version current_data;
    {
        std::lock_guard lock(mutex);
        auto metadata_handle = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
        metadata_snapshot = metadata_handle;
        current_data = data.get();
    }
    /// The collector writes the table definition before it collects the data, so an `ALTER` in between would make them differ.
    if (const auto create_query = backup_entries_collector.getTableCreateQuery(*this))
    {
        const auto & create = create_query->as<const ASTCreateQuery &>();
        if (create.columns_list && create.columns_list->columns)
        {
            std::unordered_map<String, DataTypePtr> definition_columns;
            for (const auto & child : create.columns_list->columns->children)
            {
                const auto & declaration = child->as<const ASTColumnDeclaration &>();
                if (declaration.default_specifier != ColumnDefaultSpecifier::Alias
                    && declaration.default_specifier != ColumnDefaultSpecifier::Ephemeral)
                {
                    const auto type_ast = declaration.getType();
                    definition_columns.emplace(declaration.name, type_ast ? DataTypeFactory::instance().tryGet(type_ast) : nullptr);
                }
            }
            const auto data_columns = metadata_snapshot->getColumns().getAllPhysical();
            bool same_columns = definition_columns.size() == data_columns.size();
            for (const auto & column : data_columns)
            {
                const auto it = definition_columns.find(column.name);
                same_columns = same_columns && it != definition_columns.end() && (!it->second || it->second->equals(*column.type));
            }
            if (!same_columns)
                throw Exception(
                    ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP,
                    "Columns of table {} were changed by an ALTER during the backup, retry the backup",
                    getStorageID().getNameForLogs());
        }
    }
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

    if (!restorer.isNonEmptyTableAllowed() && data.get()->rows)
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    /// The blocks in the backup have the column names of its `columns.txt`, which can differ from this table's without
    /// a rename or drop: the inner table of a materialized view is created with the columns of the view.
    auto metadata_snapshot = getInMemoryMetadataPtr(restorer.getContext(), false);
    bool names_verified = false;
    NameSet unmapped_names;
    const String columns_file_path = joinBackupPath(data_path_in_backup, "columns.txt");
    if (!restorer.getRestoreSettings().allow_different_table_def && backup->fileExists(columns_file_path))
    {
        String columns_text;
        auto in = backup->readFile(columns_file_path);
        readStringUntilEOF(columns_text, *in);

        NameSet backup_names;
        for (const auto & column : NamesAndTypesList::parse(columns_text))
            backup_names.insert(column.name);
        NameSet table_names;
        for (const auto & column : metadata_snapshot->getColumns().getAllPhysical())
            table_names.insert(column.name);

        if (backup_names == table_names)
        {
            names_verified = true;
        }
        else
        {
            std::lock_guard lock(mutex);
            if (!column_changes.empty())
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "The column names of table {} in the backup do not match the table, whose columns were renamed or dropped",
                    getStorageID().getNameForLogs());
        }

        /// If the table has a column that the backup lacks, a column of the backup that the table lacks may hold its data under a new name.
        bool table_has_other_columns = false;
        for (const auto & name : table_names)
            table_has_other_columns = table_has_other_columns || !backup_names.contains(name);
        if (table_has_other_columns)
            for (const auto & name : backup_names)
                if (!table_names.contains(name))
                    unmapped_names.insert(name);
    }

    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageMemory>(shared_from_this()), backup, data_path_in_backup,
         metadata_version = metadata_snapshot->getMetadataVersion(), names_verified, unmapped_names, context = restorer.getContext()]
        { storage->restoreDataImpl(backup, data_path_in_backup, metadata_version, names_verified, unmapped_names, context); });
}

void StorageMemory::restoreDataImpl(
    const BackupPtr & backup, const String & data_path_in_backup, Int32 metadata_version, bool names_verified,
    const NameSet & unmapped_names, const ContextPtr & context)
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
    const auto memory_settings_snapshot = getMemorySettings();
    Blocks new_blocks;
    {
        String data_file_path = joinBackupPath(data_path_in_backup, "data.bin");
        if (!backup->fileExists(data_file_path))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", data_file_path);

        auto in = backup->readFile(data_file_path);
        std::unique_ptr<ReadBufferFromFileBase> in_from_file{static_cast<ReadBufferFromFileBase *>(in.release())};
        CompressedReadBufferFromFile compressed_in{std::move(in_from_file)};

        /// A reader converts every block to the columns of its first one, but the blocks of a table can differ, e.g. those
        /// inserted before an `ADD COLUMN` or a `MODIFY COLUMN`, so each block is read on its own.
        for (auto index_block = index.blocks.cbegin(); index_block != index.blocks.cend(); ++index_block)
        {
            NativeReader block_in{compressed_in, 0, index_block, std::next(index_block)};
            auto block = block_in.read();
            if (block.empty())
                break;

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
        }
    }

    /// Under `mutex`, like `INSERT`, `ALTER` and mutations, so that they and this restore do not overwrite each other's data.
    std::lock_guard lock(mutex);

    for (const auto & entry : column_changes)
    {
        if (entry.metadata_version <= metadata_version)
            continue;
        if (!names_verified)
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "Columns of table {} were renamed or dropped by an ALTER during the restore, "
                "and the column names in the backup are not verified",
                getStorageID().getNameForLogs());
        ExpressionActionsPtr fill_actions;
        for (auto & block : new_blocks)
            applyColumnChanges(block, entry, (*memory_settings_snapshot)[MemorySetting::compress], context, fill_actions);
    }

    /// A stored column that the table does not have would be read by a later `ADD COLUMN` with its name.
    const auto metadata = getInMemoryMetadataPtr(nullptr, false);
    NameSet table_columns;
    for (const auto & column : metadata->getColumns().getAllPhysical())
        table_columns.insert(column.name);
    ColumnChangesEntry unknown_columns;
    setFillColumn(unknown_columns, *metadata);
    ExpressionActionsPtr fill_actions;
    for (auto & block : new_blocks)
    {
        unknown_columns.changes.clear();
        for (const auto & column : block)
        {
            if (table_columns.contains(column.name))
                continue;
            if (unmapped_names.contains(column.name))
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "Column {} of table {} in the backup is not in the table, which has columns that are not in the backup, "
                    "so it may have been renamed. Set allow_different_table_def to restore the columns by their names",
                    backQuote(column.name), getStorageID().getNameForLogs());
            unknown_columns.changes.push_back({column.name, ""});
        }
        if (!unknown_columns.changes.empty())
            applyColumnChanges(block, unknown_columns, (*memory_settings_snapshot)[MemorySetting::compress], context, fill_actions);
    }

    size_t new_bytes = 0;
    size_t new_rows = 0;
    for (const auto & block : new_blocks)
    {
        new_bytes += block.allocatedBytes();
        new_rows += block.rows();
    }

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
