#include <Storages/MergeTree/MergeTreeSink.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxnCommit.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Common/SharedMutex.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/FailPoint.h>
#include <Common/thread_local_rng.h>
#include <Core/Settings.h>
#include <base/sleep.h>

#include <exception>
#include <memory>
#include <shared_mutex>

namespace ProfileEvents
{
    extern const Event DuplicatedInsertedBlocks;
    extern const Event SelfDuplicatedAsyncInserts;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicationElapsedMicroseconds;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int INSERT_WAS_DEDUPLICATED;
}

namespace Setting
{
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsBool wait_for_part_commit_in_dependent_materialized_views;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 non_replicated_deduplication_window;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace FailPoints
{
    extern const char merge_tree_sink_on_start_random_sleep[];
    extern const char mt_insert_pause_before_commit[];
}

/// Converts a block written with `old_metadata` to `new_metadata`, `column_alters` are the renames and drops between them.
static Block applyColumnAlters(
    const Block & old_block,
    const StorageInMemoryMetadata & old_metadata,
    const StorageInMemoryMetadata & new_metadata,
    const MutationCommands & column_alters,
    bool share_nested_offsets,
    const ContextPtr & context)
{
    /// The writer leaves the columns it calculated for the sorting key and indices in the block, skip them.
    Block block;
    for (const auto & column : old_metadata.getColumns().getAllPhysical())
        block.insert(old_block.getByName(column.name));

    /// One by one, because a name can be reused by the next `ALTER`.
    for (const auto & command : column_alters)
    {
        if (command.type == MutationCommand::RENAME_COLUMN)
        {
            if (const auto * renamed = block.findByName(command.column_name))
            {
                ColumnWithTypeAndName column(renamed->column, renamed->type, command.rename_to);
                block.erase(command.column_name);
                block.insert(std::move(column));
            }
            continue;
        }

        for (const auto & name : block.getNames())
            if (name == command.column_name || (share_nested_offsets && Nested::extractTableName(name) == command.column_name))
                block.erase(name);
    }

    const auto & columns = new_metadata.getColumns();
    const auto physical_columns = columns.getAllPhysical();
    performRequiredConversions(block, physical_columns, context, columns);

    auto actions = addMissingDefaults(
        block, physical_columns, columns, context, /*null_as_default=*/ false, share_nested_offsets);
    ExpressionActions(std::move(actions), ExpressionActionsSettings(context)).execute(block);
    return block;
}

MergeTreeSink::~MergeTreeSink()
{
    if (!delayed_chunk)
        return;

    chassert(isCancelled() || std::uncaught_exceptions());

    for (auto & partition : delayed_chunk->partitions)
    {
        partition.temp_part->cancel();
    }

    delayed_chunk.reset();
}

MergeTreeSink::MergeTreeSink(
    StorageMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    size_t max_parts_per_block_,
    ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(metadata_snapshot_)
    , max_parts_per_block(max_parts_per_block_)
    , context(context_)
    , storage_snapshot(storage.getStorageSnapshotWithoutData(metadata_snapshot, context_))
    , deduplicate((*storage.getSettings())[MergeTreeSetting::non_replicated_deduplication_window] > 0 && storage.getDeduplicationLog() != nullptr)
    , parts_to_sync([&storage_](const MergeTreeDataPartPtr & part) { storage_.detachPartAfterFailedFsync(part); })
{
    LOG_TEST(storage.log, "Create MergeTreeSink, deduplicate={}", deduplicate);

    defer_fsync = DeferredPartsSync::isEnabled(storage, metadata_snapshot);
    sync_existing_parts = DeferredPartsSync::shouldSyncExistingParts(storage);

    /// It's only allowed to throw "too many parts" before write,
    /// because interrupting long-running INSERT query in the middle is not convenient for users.
    /// The check has to run here, on the query thread while the insert pipeline is being built,
    /// and not in onStart: a plain INSERT fans out to multiple parallel sinks, and a sink whose
    /// onStart runs late would count the parts already committed by its sibling sinks and
    /// spuriously reject the very insert that wrote them. All sinks are constructed before the
    /// pipeline executes, so the check never sees this query's own parts. The throw itself is
    /// deferred to onStart, so that the error still surfaces during execution, where the callers
    /// expect it (e.g. `materialized_views_ignore_errors` and async insert flushes handle errors
    /// thrown by an executing sink, not errors thrown while the insert chain is being built).
    try
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ true, /*allow_delay=*/ false);
    }
    catch (...)
    {
        too_many_parts_exception = std::current_exception();
    }
}

void MergeTreeSink::setHasDependentMaterializedViews(bool has_dependent_views)
{
    synchronously_commit_part_for_dependent_views
        = has_dependent_views && context->getSettingsRef()[Setting::wait_for_part_commit_in_dependent_materialized_views];
}

void MergeTreeSink::onStart()
{
    /// Used by tests: skews the start of the parallel sinks of one insert, widening the window
    /// between one sink committing its part and a sibling sink starting.
    fiu_do_on(FailPoints::merge_tree_sink_on_start_random_sleep, { sleepForMicroseconds(thread_local_rng() % 3000); });

    /// The "too many parts" check was evaluated at sink construction (see the constructor for why);
    /// here it only surfaces its result.
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);

    /// Delay only: the parts were already counted at sink construction, and counting them again
    /// here would include the parts committed by the sibling sinks of this very insert.
    storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);
}

void MergeTreeSink::onFinish()
{
    if (isCancelled())
        return;

    finishDelayedChunk();
    parts_to_sync.syncAll();
}

void MergeTreeSink::consume(Chunk & chunk)
{
    if (num_blocks_processed > 0)
        storage.delayInsertOrThrowIfNeeded(nullptr, context, false);

    auto block = getHeader().cloneWithColumns(chunk.getColumns());

    auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    IColumn::Selector partition_selector;
    auto part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    using DelayedPartitions = std::vector<MergeTreeDelayedChunk::Partition>;
    DelayedPartitions partitions;

    const Settings & settings = context->getSettingsRef();
    size_t total_streams = 0;
    bool support_parallel_write = false;
    size_t max_insert_delayed_streams_for_parallel_write = 0;

    auto process_list_element = context->getProcessListElement();

    if (deduplication_info && deduplicate && !deduplication_info->isDisabled())
    {
        /// Preserve the pre-loop interrupt point that used to be the first checkTimeLimit()
        /// inside the partition loop: a killed or timed-out insert should be noticed before
        /// the full O(N) prewarm hash pass, not after it.
        if (process_list_element)
            process_list_element->checkTimeLimit();

        /// Warm the data hashes once here: the per-partition infos produced by filterToPartition
        /// below copy these tokens with their cached hash, so a token whose rows span several
        /// partitions is hashed once instead of once per partition it landed in.
        /// Time it under DuplicationElapsedMicroseconds like the per-partition dedup below, so
        /// the profile event still reflects the total deduplication CPU.
        ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        deduplication_info->prewarmDataHashes();
    }

    for (size_t part_index = 0; part_index < part_blocks.size(); ++part_index)
    {
        auto & current_block = part_blocks[part_index];

        /// A single INSERT can split into very many parts (e.g. high-cardinality partition key with
        /// max_partitions_per_insert_block); honor cancellation/timeout between them.
        if (process_list_element)
            process_list_element->checkTimeLimit();

        ProfileEvents::Counters part_counters;
        auto partition_scope = std::make_unique<ProfileEventsScope>(&part_counters);

        /// Keep only the tokens whose own rows landed in this partition, so a coalesced async
        /// insert does not register a token in partitions it never wrote to.
        auto current_deduplication_info = deduplication_info->filterToPartition(partition_selector, part_index, deduplicate);

        {
            ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);

            auto result = current_deduplication_info->deduplicateSelf(deduplicate, current_block.partition_id, context);
            if (result.removed_rows > 0)
            {
                ProfileEvents::increment(ProfileEvents::SelfDuplicatedAsyncInserts, result.removed_tokens);
                LOG_DEBUG(
                    storage.log,
                    "In partition {} self deduplication removed tokens {} out of {}, left rows {} in tokens {}, debug: {}",
                    current_block.partition_id,
                    result.removed_tokens,
                    current_deduplication_info->getCount(),
                    result.filtered_block->rows(),
                    result.deduplication_info->getCount(),
                    result.deduplication_info->debug());

                current_block.block = std::move(result.filtered_block);
                current_deduplication_info = std::move(result.deduplication_info);
            }
        }

        UInt64 elapsed_ns = 0;
        TemporaryPartPtr temp_part;

        MergeTreeTransactionHolder uk_txn;
        if (metadata_snapshot->hasUniqueKey())
            uk_txn = beginUniqueKeyTransaction(context, "INSERT");

        {
            Stopwatch watch;
            temp_part = writeNewTempPart(current_block, uk_txn.getTransaction());
            elapsed_ns = watch.elapsed();
        }

        /// If optimize_on_insert setting is true, current_block could become empty after merge
        /// and we didn't create part.
        if (!temp_part->part)
            continue;

        LOG_DEBUG(
            storage.log,
            "Wrote block with {} rows and deduplication blocks: {}, deduplication info: {}",
            current_block.block->rows(),
            fmt::join(getDeduplicationBlockIds(current_deduplication_info->getDeduplicationHashes(current_block.partition_id, deduplicate)), ", "),
            current_deduplication_info->debug());

        if (!support_parallel_write && temp_part->part->getDataPartStorage().supportParallelWrite())
            support_parallel_write = true;

        if (settings[Setting::max_insert_delayed_streams_for_parallel_write].changed)
            max_insert_delayed_streams_for_parallel_write = settings[Setting::max_insert_delayed_streams_for_parallel_write];
        else if (support_parallel_write)
            max_insert_delayed_streams_for_parallel_write = DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE;
        else
            max_insert_delayed_streams_for_parallel_write = 0;

        /// In case of too much columns/parts in block, flush explicitly.
        size_t current_streams = 0;
        for (const auto & stream : temp_part->streams)
            current_streams += stream.stream->getNumberOfOpenStreams();

        if (total_streams + current_streams > max_insert_delayed_streams_for_parallel_write)
        {
            finishDelayedChunk();
            delayed_chunk = std::make_unique<MergeTreeDelayedChunk>();
            delayed_chunk->partitions = std::move(partitions);
            finishDelayedChunk();

            total_streams = 0;
            support_parallel_write = false;
            partitions = DelayedPartitions{};
        }

        // partition_scope must be reset before part_counters is moved
        partition_scope.reset();

        partitions.emplace_back(MergeTreeDelayedChunk::Partition
        {
            .log = storage.log.load(),
            .block_with_partition = std::move(current_block),
            .deduplication_info = std::move(current_deduplication_info),
            .temp_part = std::move(temp_part),
            .elapsed_ns = elapsed_ns,
            .part_counters = std::move(part_counters),
            .uk_txn = std::move(uk_txn),
        });

        total_streams += current_streams;
    }

    finishDelayedChunk();

    delayed_chunk = std::make_unique<MergeTreeDelayedChunk>();
    delayed_chunk->partitions = std::move(partitions);
    /// Streaming `INSERT` flushes partial blocks on a timeout, so commit the just-written
    /// part immediately to make its rows visible without waiting for the next consume()
    /// or onFinish(); the normal write/commit pipelining is preferred otherwise.
    if (settings[Setting::input_format_max_block_wait_ms] != 0)
        finishDelayedChunk();

    if (synchronously_commit_part_for_dependent_views)
        finishDelayedChunk();

    /// Delaying the final part flush lets it overlap with writing the next part, which helps only where writes are parallel
    /// (e.g. S3). With `max_insert_delayed_streams_for_parallel_write` = 0 (the default otherwise) nothing is delayed, so do
    /// not keep the just-written part, with its whole block and its write buffers, until the next `consume()`.
    if (max_insert_delayed_streams_for_parallel_write == 0)
        finishDelayedChunk();

    ++num_blocks_processed;
}

void MergeTreeSink::finishDelayedChunk()
{
    if (!delayed_chunk)
        return;

    auto process_list_element = context->getProcessListElement();

    for (auto & partition : delayed_chunk->partitions)
    {
        /// Honor cancellation/timeout between parts; finalizing each can be slow on object storage.
        /// onFinish() skips finishDelayedChunk() when cancelled, so a normal finish never throws here.
        if (process_list_element)
            process_list_element->checkTimeLimit();

        Stopwatch watch;
        auto profile_events_scope = std::make_unique<ProfileEventsScope>(&partition.part_counters);

        /// The metadata `temp_part` is written with.
        StorageMetadataPtr part_metadata = metadata_snapshot;

        auto retry_times = 0;
        while (true)
        {
            partition.temp_part->finalize();
            partition.temp_part->part->getDataPartStorage().commitTransaction();

            FailPointInjection::pauseFailPoint(FailPoints::mt_insert_pause_before_commit);

            /// The block number of the part is allocated at commit, so the mutations of the `ALTER` queries that have
            /// finished since the `INSERT` started will not be applied to it. Write it again with the current columns.
            std::shared_lock column_alter_lock(storage.column_alter_mutex);
            const auto current_metadata = storage.getInMemoryMetadataPtr(nullptr, /*bypass_metadata_cache=*/ true);
            if (current_metadata->getMetadataAlterVersion() > part_metadata->getMetadataAlterVersion())
            {
                auto column_alters = storage.getColumnAlters(
                    part_metadata->getMetadataAlterVersion(), current_metadata->getMetadataAlterVersion());
                column_alter_lock.unlock();

                LOG_DEBUG(storage.log, "Columns were renamed or dropped during the INSERT, writing part {} again", partition.temp_part->part->name);

                auto & block = partition.block_with_partition;
                block.block = std::make_shared<Block>(applyColumnAlters(
                    *block.block, *part_metadata, *current_metadata, column_alters,
                    (*storage.getSettings())[MergeTreeSetting::share_nested_offsets], context));
                block.partition = MergeTreePartition(partition.temp_part->part->partition.value);
                part_metadata = current_metadata;
                partition.temp_part = storage.writer.writeTempPart(
                    block, part_metadata, context, /*may_have_leftover=*/ true, defer_fsync, partition.uk_txn.getTransaction());

                if (!partition.temp_part->part)
                    break;

                continue;
            }

            auto & part = partition.temp_part->part;
            auto deduplication_hashes = partition.deduplication_info->getDeduplicationHashes(part->info.getPartitionId(), deduplicate);
            auto outcome = metadata_snapshot->hasUniqueKey()
                ? commitUniqueKeyPart(partition, part_metadata, deduplication_hashes)
                : UniqueKeyInsertOutcome{.conflicting_blocks = commitPart(part, deduplication_hashes)};
            column_alter_lock.unlock();

            /// Every row conflicted under IGNORE: nothing published, no retry.
            if (outcome.part_discarded)
                break;

            auto conflicts = std::move(outcome.conflicting_blocks);

            if (conflicts.empty())
            {
                if (defer_fsync)
                    parts_to_sync.add(part);

                partition.temp_part->prewarmCaches();

                profile_events_scope.reset();
                partition.elapsed_ns += watch.elapsed();
                auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());

                PartLog::addNewPart(
                    storage.getContext(),
                    PartLog::PartLogEntry(part, partition.elapsed_ns, counters_snapshot),
                    getDeduplicationBlockIds(deduplication_hashes));
                StorageMergeTree::incrementInsertedPartsProfileEvent(part->getType());

                /// Initiate async merge - it will be done if it's good time for merge and if there are space in 'background_pool'.
                storage.background_operations_assignee.trigger();
                break;
            }

            ProfileEvents::increment(ProfileEvents::DuplicatedInsertedBlocks, conflicts.size());

            auto result = partition.deduplication_info->deduplicateBlock(
                conflicts,
                partition.block_with_partition.partition_id,
                context);

            if (partition.deduplication_info->isAsyncInsert())
                ProfileEvents::increment(ProfileEvents::DuplicatedAsyncInserts, result.removed_tokens);
            else
                ProfileEvents::increment(ProfileEvents::DuplicatedInsertedBlocks, result.removed_tokens);

            LOG_DEBUG(
                storage.log,
                "After filtering by collision at {} try,"
                " removed rows {}/{}"
                " removed tokets {}/{} from origin block,"
                " after retry remaining rows: {},"
                " remaining tokens: {},"
                " new deduplication info debug: {}",\
                retry_times,
                result.removed_rows,
                partition.deduplication_info->getRows(),
                result.removed_tokens,
                partition.deduplication_info->getCount(),
                result.filtered_block->rows(),
                result.deduplication_info->getCount(),
                result.deduplication_info->debug());

            if (result.filtered_block->rows() == 0)
            {
                LOG_DEBUG(
                    storage.log,
                    "All rows are deduplicated for part with block IDs: {}, skipping the part commit.",
                    fmt::join(conflicts, ", "));

                profile_events_scope.reset();
                partition.elapsed_ns += watch.elapsed();
                auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());

                PartLog::addNewPart(
                    storage.getContext(),
                    PartLog::PartLogEntry(partition.temp_part->part, partition.elapsed_ns, counters_snapshot),
                    getDeduplicationBlockIds(deduplication_hashes),
                    ExecutionStatus(ErrorCodes::INSERT_WAS_DEDUPLICATED, "The part was deduplicated"));

                break;
            }

            partition.block_with_partition.block = result.filtered_block;
            partition.deduplication_info = std::move(result.deduplication_info);

            /// writeTempPart moves the partition value out of block_with_partition into the part,
            /// so restore it from the just-written part before rewriting the filtered block.
            partition.block_with_partition.partition = MergeTreePartition(partition.temp_part->part->partition.value);
            /// The conflict rolled the UNIQUE KEY transaction back.
            if (metadata_snapshot->hasUniqueKey())
                partition.uk_txn = beginUniqueKeyTransaction(context, "INSERT");
            part_metadata = metadata_snapshot;
            partition.temp_part = writeNewTempPart(partition.block_with_partition, partition.uk_txn.getTransaction());

            /// If optimize_on_insert setting is true, the rewritten partition.block_with_partition
            /// could become empty after merge and then no part is created.
            if (!partition.temp_part->part)
                break;

            ++retry_times;
        }
    }

    /// Any partition transaction that never reached a commit -- a deduplicated block, a
    /// discarded part -- is rolled back by its `MergeTreeTransactionHolder` here.
    delayed_chunk.reset();

    parts_to_sync.syncOld();
}

MergeTreeTemporaryPartPtr MergeTreeSink::writeNewTempPart(BlockWithPartition & block, const MergeTreeTransactionPtr & txn)
{
    return storage.writer.writeTempPart(block, metadata_snapshot, context, /*may_have_leftover=*/ true, defer_fsync, txn);
}

UniqueKeyInsertOutcome MergeTreeSink::commitUniqueKeyPart(
    MergeTreeDelayedChunk::Partition & partition,
    const StorageMetadataPtr & part_metadata,
    const std::vector<DeduplicationHash> & deduplication_hashes)
{
    return UniqueKeyTxnCommit::insert(
        {.storage = storage,
         .metadata_snapshot = part_metadata,
         .context = context,
         .temp_part = *partition.temp_part,
         .block = partition.block_with_partition.block,
         .deduplication_hashes = deduplication_hashes,
         .transaction = partition.uk_txn});
}

std::vector<std::string> MergeTreeSink::commitPart(MergeTreeMutableDataPartPtr & part, const std::vector<DeduplicationHash> & deduplication_hashes)
{
    /// It's important to create it outside of lock scope because
    /// otherwise it can lock parts in destructor and deadlock is possible.
    MergeTreeData::Transaction transaction(storage, context->getCurrentTransaction().get());
    {
        auto lock = storage.lockParts();

        /// Under `leader_election`, check that this node is still the writable leader BEFORE anything in this
        /// critical section touches shared object storage (the part rename below). `transaction.commit`
        /// re-checks the lease, but by then the rename has already happened, so the check must be here.
        /// The lease alone is not enough: while a takeover sync is in progress, the block number counter
        /// that `fillNewPartName` reads is not yet advanced past the parts of the previous leader.
        if (storage.hasLeaderElection())
            storage.assertNotReadonly();

        auto block_holder = storage.fillNewPartName(part, lock);

        /// Check the size limits of a temporary table under the same lock as the deduplication and the commit,
        /// so that concurrent inserts cannot make the table exceed them. A block that is already in
        /// the deduplication log is not committed as is: `addPart` reports the conflict, and the part is either
        /// skipped or rewritten from the remaining rows, which is checked on the next try.
        std::vector<std::string> block_ids;
        if (!deduplication_hashes.empty())
            block_ids = getDeduplicationBlockIds(deduplication_hashes);

        auto * deduplication_log = storage.getDeduplicationLog();
        if (block_ids.empty() || !deduplication_log || !deduplication_log->containsAny(block_ids))
            storage.throwIfTemporaryTableSizeLimitsExceededForReplacement(context, lock, {part}, std::nullopt);

        if (!block_ids.empty())
        {
            chassert(deduplication_log);
            auto result = deduplication_log->addPart(block_ids, part->info);

            std::vector<std::string> conflict_block_ids;
            for (const auto & res : result)
            {
                LOG_INFO(storage.log, "Block with ID {} already exists as part {}; ignoring it", res.block_id, res.part_info.getPartNameForLogs());
                conflict_block_ids.push_back(res.block_id);

                /// The existing part may be committed by another insert that has not synced it yet,
                /// or its sync may have failed. This insert relies on it, so it must not be acknowledged
                /// before the part is durable, even if this insert syncs its own parts inline.
                if (sync_existing_parts)
                    if (auto existing_part = storage.getActiveContainingPart(res.part_info, MergeTreeDataPartState::Active, lock))
                        parts_to_sync.add(existing_part);
            }

            if (!conflict_block_ids.empty())
                return conflict_block_ids;
        }

        /// FIXME: renames for MergeTree should be done under the same lock
        /// to avoid removing extra covered parts after merge.
        ///
        /// Image the following:
        /// - T1: all_2_2_0 is in renameParts()
        /// - T2: merge assigned for [all_1_1_0, all_3_3_0]
        /// - T1: renameParts() finished, part had been added as Active
        /// - T2: merge finished, covered parts removed, and it will include all_2_2_0!
        ///
        /// Hence, for now rename_in_transaction is false.
        storage.renameTempPartAndAdd(part, transaction, lock, /*rename_in_transaction=*/ false);
        transaction.commit(lock);
    }

    return {};
}

}
