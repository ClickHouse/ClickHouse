#include <Common/timespanFromSeconds.h>
#include <base/pathToString.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQuorumAddedParts.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQuorumEntry.h>
#include <Storages/MergeTree/ReplicatedMergeTreeSink.h>
#include <Storages/MergeTree/KafkaInsert.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/MergeAlgorithm.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/AsyncBlockIDsCache.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <IO/Operators.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ThreadFuzzer.h>
#include <Common/thread_local_rng.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <fmt/core.h>
#include <fmt/format.h>
#include <algorithm>
#include <vector>

namespace ProfileEvents
{
    extern const Event DuplicatedInsertedBlocks;
    extern const Event SelfDuplicatedAsyncInserts;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicationElapsedMicroseconds;

    extern const Event QuorumParts;
    extern const Event QuorumWaitMicroseconds;
    extern const Event QuorumFailedInserts;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool async_insert_use_deduplication_cache;
    extern const SettingsFloat insert_keeper_fault_injection_probability;
    extern const SettingsUInt64 insert_keeper_fault_injection_seed;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsBool optimize_on_insert;
    extern const SettingsBool wait_for_part_commit_in_dependent_materialized_views;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool assign_kafka_offsets;
    extern const MergeTreeSettingsMilliseconds sleep_before_commit_local_part_in_replicated_table_ms;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
}

namespace FailPoints
{
    extern const char replicated_merge_tree_commit_zk_fail_after_op[];
    extern const char replicated_merge_tree_insert_quorum_fail_0[];
    extern const char replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault[];
    extern const char replicated_merge_tree_insert_retry_pause[];
    extern const char replicated_merge_tree_restore_attach_retry[];
    extern const char rmt_commit_part_pause_before_multi[];
    extern const char rmt_delay_commit_part[];
    extern const char rmt_delay_dedup_conflict_resolution[];
    extern const char rmt_dedup_cache_keeps_vanished_hash[];
    extern const char rmt_dedup_conflict_node_missing[];
    extern const char rmt_dedup_conflict_part_name_missing[];
    extern const char merge_tree_sink_on_start_random_sleep[];
}

namespace ErrorCodes
{
    extern const int TOO_FEW_LIVE_REPLICAS;
    extern const int UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE;
    extern const int UNEXPECTED_ZOOKEEPER_ERROR;
    extern const int READONLY;
    extern const int UNKNOWN_STATUS_OF_INSERT;
    extern const int INSERT_WAS_DEDUPLICATED;
    extern const int DUPLICATE_DATA_PART;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int QUERY_WAS_CANCELLED;
    extern const int UNFINISHED;
}

namespace
{
    /// Convert block id vector to string. Output at most 50 ids.
    template<typename T>
    inline String toString(const std::vector<T> & vec)
    {
        size_t size = vec.size();
        size = std::min<size_t>(size, 50);
        return fmt::format("({})", fmt::join(vec.begin(), vec.begin() + size, ","));
    }
}

ReplicatedMergeTreeSink::ReplicatedMergeTreeSink(
    bool async_insert_,
    StorageReplicatedMergeTree & storage_,
    const StorageMetadataPtr & metadata_snapshot_,
    size_t quorum_size,
    size_t quorum_timeout_ms_,
    size_t max_parts_per_block_,
    bool quorum_parallel_,
    bool majority_quorum,
    ContextPtr context_,
    bool is_attach_,
    bool allow_attach_while_readonly_,
    std::optional<ZooKeeperRetriesInfo> keeper_retries_info_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(metadata_snapshot_)
    , required_quorum_size(majority_quorum ? std::nullopt : std::make_optional<size_t>(quorum_size))
    , quorum_timeout_ms(quorum_timeout_ms_)
    , max_parts_per_block(max_parts_per_block_)
    , is_attach(is_attach_)
    , allow_attach_while_readonly(allow_attach_while_readonly_)
    , quorum_parallel(quorum_parallel_)
    , deduplicate(
        [&]
        {
            /// Sync and async inserts share the unified deduplication_hashes directory;
            /// replicated_deduplication_window governs both enabling and retention.
            const auto & mt_settings = *storage.getSettings();
            return mt_settings[MergeTreeSetting::replicated_deduplication_window] != 0;
        }())
    , log(getLogger(storage.getLogName() + " (Replicated OutputStream)"))
    , context(context_)
    , storage_snapshot(storage.getStorageSnapshotWithoutData(metadata_snapshot, context_))
    , keeper_retries_info(std::move(keeper_retries_info_))
    , is_async_insert(async_insert_)
{
    /// The quorum value `1` has the same meaning as if it is disabled.
    if (required_quorum_size == 1)
        required_quorum_size = 0;

    if (is_async_insert && isQuorumEnabled() && !quorum_parallel)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Should be checked earlier: async inserts with quorum only make sense with enabled insert_quorum_parallel setting");

    defer_fsync = DeferredPartsSync::isEnabled(storage, metadata_snapshot);
    sync_existing_parts = DeferredPartsSync::shouldSyncExistingParts(storage);

    LOG_TEST(log, "Create ReplicatedMergeTreeSink {} async_insert={}, deduplicate={}, quorum_size={}, max_parts_per_block={}, quorum_parallel={}, is_attach={}",
        storage.getStorageID().getNameForLogs(),
        is_async_insert,
        deduplicate,
        required_quorum_size.has_value() ? toString(*required_quorum_size) : "majority",
        max_parts_per_block_,
        quorum_parallel_,
        is_attach_);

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

ReplicatedMergeTreeSink::~ReplicatedMergeTreeSink()
{
    if (delayed_parts.empty())
        return;

    chassert(isCancelled() || std::uncaught_exceptions());

    for (auto & partition : delayed_parts)
    {
        partition.temp_part->cancel();
    }
    delayed_parts.clear();
}

void ReplicatedMergeTreeSink::setHasDependentMaterializedViews(bool has_dependent_views)
{
    synchronously_commit_part_for_dependent_views
        = has_dependent_views && context->getSettingsRef()[Setting::wait_for_part_commit_in_dependent_materialized_views];
}

void ReplicatedMergeTreeSink::setCheckPreconditionsOnStart(bool value)
{
    check_preconditions_on_start = value;
}

size_t ReplicatedMergeTreeSink::checkQuorumPrecondition(const ZooKeeperWithFaultInjectionPtr & zookeeper)
{
    if (!isQuorumEnabled())
        return 0;

    size_t replicas_number = 0;

    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesControl quorum_retries_ctl(
        "checkQuorumPrecondition",
        log,
        {settings[Setting::insert_keeper_max_retries],
         settings[Setting::insert_keeper_retry_initial_backoff_ms],
         settings[Setting::insert_keeper_retry_max_backoff_ms],
         context->getProcessListElement()});
    quorum_retries_ctl.retryLoop(
        [&]()
        {
            zookeeper->setKeeper(storage.getZooKeeper());

            /// Stop retries if in shutdown, note that we need to check
            /// shutdown_prepared_called, not shutdown_called, since the table
            /// will be marked as readonly after calling
            /// StorageReplicatedMergeTree::flushAndPrepareForShutdown(), and
            /// the final shutdown() can not be called if you have Buffer table
            /// that writes to this replicated table, until all the retries
            /// will be made.
            if (storage.is_readonly && storage.shutdown_prepared_called)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode due to shutdown: replica_path={}", storage.replica_path);

            quorum_info.status_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "status");

            Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(storage.zookeeper_path, "replicas"));

            Strings exists_paths;
            exists_paths.reserve(replicas.size());
            for (const auto & replica : replicas)
                if (replica != storage.replica_name)
                    exists_paths.emplace_back(zkutil::joinZooKeeperPath(storage.zookeeper_path, "replicas", replica, "is_active"));

            auto exists_result = zookeeper->exists(exists_paths);
            auto get_results = zookeeper->get(Strings{storage.replica_path + "/is_active", storage.replica_path + "/host"});

            Coordination::Error keeper_error = Coordination::Error::ZOK;
            size_t active_replicas = 1; /// Assume current replica is active (will check below)
            for (size_t i = 0; i < exists_paths.size(); ++i)
            {
                auto error = exists_result[i].error;
                if (error == Coordination::Error::ZOK)
                    ++active_replicas;
                else if (Coordination::isHardwareError(error))
                    keeper_error = error;
            }

            replicas_number = replicas.size();
            size_t quorum_size = getQuorumSize(replicas_number);

            if (active_replicas < quorum_size)
            {
                if (Coordination::isHardwareError(keeper_error))
                    throw Coordination::Exception::fromMessage(keeper_error, "Failed to check number of alive replicas");

                throw Exception(
                    ErrorCodes::TOO_FEW_LIVE_REPLICAS,
                    "Number of alive replicas ({}) is less than requested quorum ({}/{}).",
                    active_replicas,
                    quorum_size,
                    replicas_number);
            }

            /** Is there a quorum for the last part for which a quorum is needed?
                * Write of all the parts with the included quorum is linearly ordered.
                * This means that at any time there can be only one part,
                *  for which you need, but not yet reach the quorum.
                * Information about this part will be located in `/quorum/status` node.
                * If the quorum is reached, then the node is deleted.
                */

            String quorum_status;
            if (!quorum_parallel && zookeeper->tryGet(quorum_info.status_path, quorum_status))
                throw Exception(
                    ErrorCodes::UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE,
                    "Quorum for previous write has not been satisfied yet. Status: {}",
                    quorum_status);

            /// Both checks are implicitly made also later (otherwise there would be a race condition).

            auto is_active = get_results[0];
            auto host = get_results[1];

            if (is_active.error == Coordination::Error::ZNONODE || host.error == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::READONLY, "Replica is not active right now");

            quorum_info.is_active_node_version = is_active.stat.version;
            quorum_info.host_node_version = host.stat.version;
        });

    return replicas_number;
}

void ReplicatedMergeTreeSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeTreeSink::consume");
    if (num_blocks_processed > 0)
        storage.delayInsertOrThrowIfNeeded(&storage.partial_shutdown_event, context, false);

    auto block = getHeader().cloneWithColumns(chunk.getColumns());

    const auto & settings = context->getSettingsRef();

    ZooKeeperWithFaultInjectionPtr zookeeper = createKeeper("ReplicatedMergeTreeSink::consume");

    /** If write is with quorum, then we check that the required number of replicas is now alive,
    *  and also that for all previous parts for which quorum is required, this quorum is reached.
    * And also check that during the insertion, the replica was not reinitialized or disabled (by the value of `is_active` node).
    * TODO Too complex logic, you can do better.
    */
    /// Only the sinks that receive rows check it, so the idle sinks of a parallel INSERT do not access Keeper.
    if (!quorum_precondition_checked && chunk.getNumRows() != 0)
    {
        total_replicas_count = checkQuorumPrecondition(zookeeper);
        quorum_precondition_checked = true;
    }

    auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    std::shared_ptr<IInsertCommitParticipant> commit_participant;
    if (auto info = chunk.getChunkInfos().get<InsertCommitParticipantInfo>(); info && info->table == storage.getStorageID().uuid)
        commit_participant = info->participant;
    if (!commit_participant && (*storage.getSettings())[MergeTreeSetting::assign_kafka_offsets])
    {
        /// Two equal records are two records.
        deduplication_info = deduplication_info->cloneSelf();
        deduplication_info->ignoreDataHashes();
        if (block.rows() > static_cast<size_t>(kafka_offsets_per_block) && deduplication_info->isDisabled())
        {
            /// One block would not have enough offsets. With a token it must stay whole: the parts would be duplicates of each other.
            for (size_t begin = 0; begin < block.rows(); begin += kafka_offsets_per_block)
            {
                const auto rows = block.cloneWithCutColumns(begin, std::min<size_t>(kafka_offsets_per_block, block.rows() - begin));
                Chunk piece(rows.getColumns(), rows.rows());
                piece.getChunkInfos().add(deduplication_info->cloneSelf());
                consume(piece);
            }
            return;
        }
        commit_participant = startKafkaInsert(zookeeper);
        deduplication_info->setPrepareRows([commit_participant](Block & rows) { commit_participant->beforeSplit(rows); });
        commit_participant->beforeSplit(block);
    }

    IColumn::Selector partition_selector;
    BlocksWithPartition part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    decltype(delayed_parts) current_parts;

    size_t total_streams = 0;
    bool support_parallel_write = false;
    size_t max_insert_delayed_streams_for_parallel_write = 0;

    if (deduplication_info && deduplicate && !deduplication_info->isDisabled())
    {
        /// A killed or timed-out insert should be noticed before the O(N) prewarm hash pass,
        /// not only at the much later Keeper interaction; same interrupt point as in `MergeTreeSink`.
        if (auto process_list_element = context->getProcessListElement())
            process_list_element->checkTimeLimit();

        /// Warm the data hashes once here so the per-partition infos from filterToPartition below
        /// reuse the cached token hash instead of rehashing a token that spans several partitions.
        /// Time it under DuplicationElapsedMicroseconds like the per-partition dedup below.
        ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        deduplication_info->prewarmDataHashes();
    }

    for (size_t part_index = 0; part_index < part_blocks.size(); ++part_index)
    {
        auto & current_block = part_blocks[part_index];

        Stopwatch watch;

        ProfileEvents::Counters part_counters;
        auto profile_events_scope = std::make_unique<ProfileEventsScope>(&part_counters);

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
                    log,
                    "In partition {} self deduplication removed tokens {} out of {}, left rows {} in tokens {}, debug: {}",
                    current_block.partition_id,
                    result.removed_tokens,
                    current_deduplication_info->getCount(),
                    result.filtered_block->rows(),
                    result.deduplication_info->getCount(),
                    result.deduplication_info->debug());

                current_block.block = result.filtered_block;
                current_deduplication_info = result.deduplication_info;
            }
        }

        /// Write part to the filesystem under temporary name. Calculate a checksum.
        if (commit_participant)
            commit_participant->beforeWrite(*current_block.block);
        auto temp_part = writeNewTempPart(current_block);

        /// If optimize_on_insert setting is true, current_block could become empty after merge
        /// and we didn't create part.
        if (!temp_part->part)
            continue;

        if (!support_parallel_write && temp_part->part->getDataPartStorage().supportParallelWrite())
            support_parallel_write = true;

        LOG_DEBUG(
            log,
            "Wrote block with {} rows{} and deduplication blocks: {}, deduplication info: {}",
            current_block.block->rows(), quorumLogMessage(),
            fmt::join(getDeduplicationBlockIds(current_deduplication_info->getDeduplicationHashes(current_block.partition_id, deduplicate)), ", "),
            current_deduplication_info->debug());

        profile_events_scope.reset();
        UInt64 elapsed_ns = watch.elapsed();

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
            finishDelayed(zookeeper);
            delayed_parts = std::move(current_parts);
            finishDelayed(zookeeper);

            total_streams = 0;
            support_parallel_write = false;
            current_parts.clear();
        }

        current_parts.push_back(
            {
                .log = log,
                .block_with_partition = std::move(current_block),
                .deduplication_info = std::move(current_deduplication_info),
                .temp_part = std::move(temp_part),
                .commit_participant = commit_participant,
                .elapsed_ns = elapsed_ns,
                .part_counters = std::move(part_counters),
            });

        total_streams += current_streams;
    }

    finishDelayed(zookeeper);

    delayed_parts = std::move(current_parts);
    /// Streaming `INSERT` flushes partial blocks on a timeout, so commit the just-written
    /// part immediately to make its rows visible without waiting for the next consume()
    /// or onFinish(); the normal write/commit pipelining is preferred otherwise.
    if (settings[Setting::input_format_max_block_wait_ms] != 0)
        finishDelayed(zookeeper);

    if (synchronously_commit_part_for_dependent_views)
        finishDelayed(zookeeper);

    /// Delaying the final part flush lets it overlap with writing the next part, which helps only where writes are parallel
    /// (e.g. S3). With `max_insert_delayed_streams_for_parallel_write` = 0 (the default otherwise) nothing is delayed, so do
    /// not keep the just-written part, with its whole block and its write buffers, until the next `consume()`.
    if (max_insert_delayed_streams_for_parallel_write == 0)
        finishDelayed(zookeeper);

    ++num_blocks_processed;
}

std::shared_ptr<IInsertCommitParticipant> ReplicatedMergeTreeSink::startKafkaInsert(const ZooKeeperWithFaultInjectionPtr & zookeeper)
{
    const auto & settings = context->getSettingsRef();
    std::shared_ptr<IInsertCommitParticipant> result;
    ZooKeeperRetriesControl retries_ctl(
        "startKafkaInsert",
        log,
        {settings[Setting::insert_keeper_max_retries],
         settings[Setting::insert_keeper_retry_initial_backoff_ms],
         settings[Setting::insert_keeper_retry_max_backoff_ms],
         context->getProcessListElement()});
    retries_ctl.retryLoop([&]
    {
        zookeeper->setKeeper(storage.getZooKeeper());
        const Int64 unix_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        const auto & path = storage.getZooKeeperPath();
        result = std::make_shared<KafkaInsert>(path, KafkaDay::get(zookeeper, path, unix_ms), unix_ms);
    });
    return result;
}

MergeTreeTemporaryPartPtr ReplicatedMergeTreeSink::writeNewTempPart(BlockWithPartition & block)
{
    return storage.writer.writeTempPart(block, metadata_snapshot, context, /*may_have_leftover=*/ true, defer_fsync);
}

void ReplicatedMergeTreeSink::finishDelayed(const ZooKeeperWithFaultInjectionPtr & zookeeper)
{
    if (delayed_parts.empty())
        return;

    for (auto & partition : delayed_parts)
    {
        ExecutionStatus status;
        std::vector<std::string> block_ids_for_log;

        {
            Stopwatch watch;
            SCOPE_EXIT({
                partition.elapsed_ns += watch.elapsed();
            });
            auto profile_events_scope = std::make_unique<ProfileEventsScope>(&partition.part_counters);

            std::set<std::string> parts_to_wait_for_quorum;
            bool has_unresolved_quorum_conflict = false;

            size_t retry_times = 0;
            UInt64 deduplication_cache_min_version = 0;
            while (true)
            {
                partition.temp_part->finalize();
                partition.temp_part->part->getDataPartStorage().commitTransaction();
                auto deduplication_hashes = partition.deduplication_info->getDeduplicationHashes(partition.block_with_partition.partition_id, deduplicate);
                auto deduplication_blocks_ids = getDeduplicationBlockIds(deduplication_hashes);

                auto commit_result = commitPart(
                    zookeeper,
                    partition.temp_part->part,
                    deduplication_hashes,
                    deduplication_blocks_ids,
                    deduplication_cache_min_version,
                    partition.commit_participant.get());
                auto & conflicts = commit_result.conflicts;
                deduplication_cache_min_version = commit_result.deduplication_cache_min_version;

                if (isQuorumEnabled())
                {
                    if (conflicts.empty())
                        parts_to_wait_for_quorum.insert(partition.temp_part->part->name);
                    else
                    {
                        for (const auto & hash : conflicts)
                            if (hash.hasConflictPartName())
                                parts_to_wait_for_quorum.insert(hash.getConflictPartName());
                            else
                                has_unresolved_quorum_conflict = true;
                    }
                }

                if (conflicts.empty())
                {
                    // Successfully committed
                    if (defer_fsync)
                        parts_to_sync.add(partition.temp_part->part);

                    block_ids_for_log = deduplication_blocks_ids;
                    partition.temp_part->prewarmCaches();
                    break;
                }

                /// The existing local part may be committed by another insert that has not synced it yet,
                /// or its sync may have failed. This insert relies on it, so it must not be acknowledged
                /// before the part is durable, even if this insert syncs its own parts inline.
                if (sync_existing_parts)
                {
                    for (const auto & hash : conflicts)
                        if (hash.hasConflictPartName())
                            if (auto existing_part = storage.getActiveContainingPart(hash.getConflictPartName()))
                                parts_to_sync.add(existing_part);
                }

                ++retry_times;
                // TODO: sync debuplication could use cache too

                storage.deduplication_hashes_cache.triggerCacheUpdate();

                {
                    ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);

                    LOG_DEBUG(log, "Found duplicate block IDs: {}, retry times {}", fmt::join(getDeduplicationBlockIds(conflicts), ", "), retry_times);

                    auto result = partition.deduplication_info->deduplicateBlock(
                        getDeduplicationBlockIds(conflicts),
                        partition.block_with_partition.partition_id,
                        context);

                    if (is_async_insert)
                        ProfileEvents::increment(ProfileEvents::DuplicatedAsyncInserts, result.removed_tokens);
                    else
                        ProfileEvents::increment(ProfileEvents::DuplicatedInsertedBlocks, result.removed_tokens);

                    LOG_DEBUG(
                        log,
                        "After filtering by collision, removed rows {}/{}, removed tokets {}/{} from origin block, after retry remaining rows: {}, remaining tokens: {}, elapsed {} ms, new deduplication info debug: {}",
                        result.removed_rows,
                        partition.deduplication_info->getRows(),
                        result.removed_tokens,
                        partition.deduplication_info->getCount(),
                        result.filtered_block->rows(),
                        result.deduplication_info->getCount(),
                        duplication_elapsed.elapsed() / 1000,
                        result.deduplication_info->debug());

                    partition.block_with_partition.block = result.filtered_block;
                    partition.deduplication_info = std::move(result.deduplication_info);
                }

                if (partition.block_with_partition.block->rows() == 0)
                {
                    // Whole block was deduplicated

                    if (!is_async_insert)
                    {
                        chassert(conflicts.size() == 1);
                        auto block_id = conflicts.front().getBlockId();
                        /// Every surviving conflict carries a part name; only the test failpoint in
                        /// resolve_duplicate_stage leaves it unresolved.
                        if (conflicts.front().hasConflictPartName())
                        {
                            auto actual_part_name = conflicts.front().getConflictPartName();
                            bool exists_locally = bool(storage.getActiveContainingPart(actual_part_name));
                            LOG_INFO(
                                log,
                                "Block with ID {} {} as part {}; ignoring it.",
                                block_id,
                                exists_locally ? "already exists locally" : "already exists on other replicas",
                                actual_part_name);
                        }
                        else
                        {
                            LOG_INFO(log, "Block with ID {} was deduplicated; ignoring it.", block_id);
                        }
                    }

                    block_ids_for_log = getDeduplicationBlockIds(conflicts);
                    status = ExecutionStatus(ErrorCodes::INSERT_WAS_DEDUPLICATED, "The part was deduplicated");
                    break;
                }

                partition.block_with_partition.partition = MergeTreePartition(partition.temp_part->part->partition.value);
                /// partition.temp_part is already finalized, no need to call cancel
                if (partition.commit_participant)
                    partition.commit_participant->beforeWrite(*partition.block_with_partition.block);
                partition.temp_part = writeNewTempPart(partition.block_with_partition);

                /// If optimize_on_insert setting is true, the rewritten partition.block_with_partition
                /// could become empty after merge and then no part is created.
                if (!partition.temp_part->part)
                    break;
            }

            // Do it before logging part to have correct elapsed time and profile events in PartLog
            if (isQuorumEnabled())
            {
                if (has_unresolved_quorum_conflict)
                    throw Exception(
                        ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                        "Unknown quorum status. A block was deduplicated against a part whose deduplication hash was removed in "
                        "the meantime, so its quorum cannot be verified. Retry the insert");

                for (const auto & part : parts_to_wait_for_quorum)
                    resolveQuorum(zookeeper, part);

                /// Streaming reads did not see the part until now.
                storage.triggerStreamingSubscriptionEnrichment();
            }
        }

        /// The part is null if the retry loop above exited on a block that became empty after merge.
        if (!partition.temp_part->part)
            continue;

        // profile_events_scope has to be destroyed in the scope above
        auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
        PartLog::addNewPart(
            storage.getContext(),
            PartLog::PartLogEntry(partition.temp_part->part, partition.elapsed_ns, counters_snapshot),
            block_ids_for_log, // it is either blocks for committed part, or conflicting blocks for deduplicated part
            status);
    }

    delayed_parts.clear();

    parts_to_sync.syncOld();
}

bool ReplicatedMergeTreeSink::writeExistingPart(MergeTreeData::MutableDataPartPtr & part, bool deduplicate_part)
{
    /// NOTE: No delay in this case. That's Ok.
    auto origin_zookeeper = storage.getZooKeeper();
    auto zookeeper = std::make_shared<ZooKeeperWithFaultInjection>(origin_zookeeper);

    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    String original_part_dir = part->getDataPartStorage().getPartDirectory();
    auto try_rollback_part_rename = [this, &part, &original_part_dir] ()
    {
        if (original_part_dir == part->getDataPartStorage().getPartDirectory())
            return;

        if (part->new_part_was_committed_to_zookeeper_after_rename_on_disk)
            return;

        /// Probably we have renamed the part on disk, but then failed to commit it to ZK.
        /// We should rename it back, otherwise it will be lost (e.g. if it was a part from detached/ and we failed to attach it).
        try
        {
            part->renameTo(original_part_dir, /*remove_new_dir_if_exists*/ false);
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    };

    part->info.mutation = 0;
    part->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);
    std::vector<DeduplicationHash> deduplication_hashes;
    if (deduplicate && deduplicate_part)
        deduplication_hashes.emplace_back(DeduplicationHash::createUnifiedHash(part->checksums.getTotalChecksumUInt128(), part->info.getPartitionId()));

    auto deduplication_ids = getDeduplicationBlockIds(deduplication_hashes);

    try
    {
        auto [conflicts, _] = commitPart(zookeeper, part, deduplication_hashes, deduplication_ids);
        bool deduplicated = !conflicts.empty();

        int error = 0;
        String error_message;
        /// Set a special error code if the block is duplicate
        if (deduplicate && deduplicated)
        {
            error = ErrorCodes::INSERT_WAS_DEDUPLICATED;
            error_message = "The part was deduplicated";

            const auto & relative_path = part->getDataPartStorage().getRelativePath();
            const auto part_dir = fs::path(relative_path).parent_path().filename().string();

            if (relative_path.ends_with("detached/attaching_" + part->name + "/"))
            {
                /// Part came from ATTACH PART - rename back to detached/ (remove attaching_ prefix)
                fs::path new_relative_path = fs::path("detached") / part->getNewName(part->info);
                part->renameTo(pathToGenericString(new_relative_path), false);
            }
            else if (part_dir.starts_with("tmp_restore_" + part->name))
            {
                /// Part came from RESTORE with a temporary directory.
                /// Just remove the temporary part since it's a duplicate.
                LOG_DEBUG(log, "Removing deduplicated part {} from temporary path {}", part->name, relative_path);
                part->removeIfNeeded();
            }
            else
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected deduplicated part with relative path '{}' and part directory '{}'. "
                    "Expected relative path to end with 'detached/attaching_{}/' or part directory to start with 'tmp_restore_{}'.",
                    relative_path, part_dir, part->name, part->name);
            }
        }
        PartLog::addNewPart(storage.getContext(), PartLog::PartLogEntry(part, watch.elapsed(), profile_events_scope.getSnapshot()), deduplication_ids, ExecutionStatus(error, error_message));
        return deduplicated;
    }
    catch (...)
    {
        try_rollback_part_rename();
        PartLog::addNewPart(storage.getContext(), PartLog::PartLogEntry(part, watch.elapsed(), profile_events_scope.getSnapshot()), deduplication_ids, ExecutionStatus::fromCurrentException("", true));
        throw;
    }
}

struct CommitRetryContext
{
    enum Stages
    {
        LOCK_AND_COMMIT,
        RESOLVE_CONFLICTS,
        FILTER_CONFLICTS_AND_RETRY,
        SUCCESS,
        ERROR
    };

    /// Possible ways:

    /// LOCK_AND_COMMIT -> RESOLVE_CONFLICTS
    /// LOCK_AND_COMMIT -> FILTER_CONFLICTS_AND_RETRY
    /// LOCK_AND_COMMIT -> SUCCESS
    /// LOCK_AND_COMMIT -> ERROR

    /// RESOLVE_CONFLICTS -> FILTER_CONFLICTS_AND_RETRY
    /// RESOLVE_CONFLICTS -> LOCK_AND_COMMIT
    /// RESOLVE_CONFLICTS -> ERROR

    Stages stage = LOCK_AND_COMMIT;

    String actual_part_name;
    std::vector<DeduplicationHash> conflict_deduplication_hashes;
    bool skip_cache_prefilter = false;
};


ReplicatedMergeTreeSink::CommitPartResult ReplicatedMergeTreeSink::commitPart(
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    MergeTreeData::MutableDataPartPtr & part,
    const std::vector<DeduplicationHash> & deduplication_hashes,
    const std::vector<String> & deduplication_block_ids,
    UInt64 deduplication_cache_min_version,
    IInsertCommitParticipant * commit_participant)
{
    /// It is possible that we alter a part with different types of source columns.
    /// In this case, if column was not altered, the result type will be different with what we have in metadata.
    /// For now, consider it is ok. See 02461_alter_update_respect_part_column_type_bug for an example.
    ///
    /// metadata_snapshot->check(part->getColumns());
#if CLICKHOUSE_CLOUD
    part->is_prewarmed = true;
#endif

    CommitRetryContext retry_context;

    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesInfo retries_info = keeper_retries_info.value_or(ZooKeeperRetriesInfo{
        settings[Setting::insert_keeper_max_retries],
        settings[Setting::insert_keeper_retry_initial_backoff_ms],
        settings[Setting::insert_keeper_retry_max_backoff_ms],
        context->getProcessListElement()});
    ZooKeeperRetriesControl retries_ctl(
        "commitPart",
        log,
        retries_info);

    auto resolve_duplicate_stage = [&] () -> CommitRetryContext::Stages
    {
        chassert(!retry_context.conflict_deduplication_hashes.empty());

        fiu_do_on(FailPoints::rmt_delay_dedup_conflict_resolution, { sleepForSeconds(5); });

        /// This block was already written to some replica. Get the part name for it.
        auto deduplication_paths = getDeduplicationPaths(storage.zookeeper_path, retry_context.conflict_deduplication_hashes);
        auto response = zookeeper->tryGet(deduplication_paths);

        /// Keeper is the authority for deduplication: a conflict whose node is already gone
        /// (concurrent DROP PARTITION/TRUNCATE, or dedup window expiry) must not suppress rows.
        std::vector<DeduplicationHash> surviving_hashes;
        surviving_hashes.reserve(retry_context.conflict_deduplication_hashes.size());

        for (size_t i = 0; i < retry_context.conflict_deduplication_hashes.size(); ++i)
        {
            auto & deduplication_hash = retry_context.conflict_deduplication_hashes[i];
            const auto & resp = response[i];

            bool simulate_missing_node = false;
            fiu_do_on(FailPoints::rmt_dedup_conflict_node_missing, { simulate_missing_node = true; });

            if (resp.error == Coordination::Error::ZNONODE || simulate_missing_node)
                continue;

            /// tryGet does not check per-item errors on the MULTI_READ transport.
            if (resp.error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(resp.error, deduplication_paths[i]);

            bool simulate_missing_part_name = false;
            fiu_do_on(FailPoints::rmt_dedup_conflict_part_name_missing, { simulate_missing_part_name = true; });

            if (!simulate_missing_part_name)
                deduplication_hash.setConflictPartName(resp.data);

            surviving_hashes.push_back(deduplication_hash);
        }

        retry_context.conflict_deduplication_hashes = std::move(surviving_hashes);

        if (retry_context.conflict_deduplication_hashes.empty())
        {
            /// truncate() spares later inserts the vanished hash, but an in-flight cache update can still
            /// republish it, so this retry skips the cache and asks Keeper.
            bool simulate_republished_hash = false;
            fiu_do_on(FailPoints::rmt_dedup_cache_keeps_vanished_hash, { simulate_republished_hash = true; });

            if (!simulate_republished_hash)
                storage.deduplication_hashes_cache.truncate();
            retry_context.skip_cache_prefilter = true;
            return CommitRetryContext::LOCK_AND_COMMIT;
        }

        return CommitRetryContext::FILTER_CONFLICTS_AND_RETRY;
    };

    auto get_quorum_ops = [&] (Coordination::Requests & ops)
    {
        if (isQuorumEnabled())
        {
            quorum_info.status_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "status");
            if (quorum_parallel)
                quorum_info.status_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "parallel", retry_context.actual_part_name);

            if (!required_quorum_size && total_replicas_count == 1)
            {
                /// The writer already satisfies the quorum. Publish the sequential watermark
                /// in the part commit so an interrupted insert cannot leave a pending quorum.
                if (!quorum_parallel)
                {
                    zkutil::addCheckNotExistsRequest(ops, *zookeeper, quorum_info.status_path);

                    const auto last_part_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "last_part");
                    Coordination::Stat stat;
                    const auto value = zookeeper->get(last_part_path, &stat);
                    ReplicatedMergeTreeQuorumAddedParts parts(storage.format_version);
                    if (!value.empty())
                        parts.fromString(value);

                    /// Concurrent writers can commit out of block number order.
                    const auto & partition_id = part->info.getPartitionId();
                    auto it = parts.added_parts.find(partition_id);
                    if (it == parts.added_parts.end()
                        || MergeTreePartInfo::fromPartName(it->second, storage.format_version).max_block < part->info.max_block)
                    {
                        parts.added_parts[partition_id] = part->name;
                        ops.emplace_back(zkutil::makeSetRequest(last_part_path, parts.toString(), stat.version));
                    }
                    else
                        ops.emplace_back(zkutil::makeCheckRequest(last_part_path, stat.version));
                }
            }
            else
            {
                /// Other replicas add their acknowledgements and remove the node once quorum is reached.
                ReplicatedMergeTreeQuorumEntry quorum_entry;
                quorum_entry.part_name = part->name;
                quorum_entry.required_number_of_replicas = getQuorumSize(total_replicas_count);
                quorum_entry.replicas.insert(storage.replica_name);
                ops.emplace_back(zkutil::makeCreateRequest(quorum_info.status_path, quorum_entry.toString(), zkutil::CreateMode::Persistent));
            }

            /// Make sure that during the insertion time, the replica was not reinitialized or disabled (when the server is finished).
            ops.emplace_back(
                    zkutil::makeCheckRequest(
                            storage.replica_path + "/is_active",
                            quorum_info.is_active_node_version));

            /// Unfortunately, just checking the above is not enough, because `is_active`
            /// node can be deleted and reappear with the same version.
            /// But then the `host` value will change. We will check this.
            /// It's great that these two nodes change in the same transaction (see MergeTreeRestartingThread).
            ops.emplace_back(
                    zkutil::makeCheckRequest(
                            storage.replica_path + "/host",
                            quorum_info.host_node_version));
        }
    };

    auto get_logs_ops = [&] (Coordination::Requests & ops)
    {
        ReplicatedMergeTreeLogEntryData log_entry;

        if (is_attach)
        {
            log_entry.type = ReplicatedMergeTreeLogEntry::ATTACH_PART;

            /// We don't need to involve ZooKeeper to obtain checksums as by the time we get
            /// MutableDataPartPtr here, we already have the data thus being able to
            /// calculate the checksums.
            log_entry.part_checksum = part->checksums.getTotalChecksumHex();
        }
        else
            log_entry.type = ReplicatedMergeTreeLogEntry::GET_PART;

        log_entry.create_time = time(nullptr);
        log_entry.source_replica = storage.replica_name;
        log_entry.new_part_name = part->name;
        /// TODO maybe add UUID here as well?
        log_entry.quorum = getQuorumSize(total_replicas_count);
        log_entry.new_part_format = part->getFormat();

        /// An async part has one id per squashed insert; only a failed quorum reads them.
        if (!deduplication_hashes.empty() && deduplicate && (!is_async_insert || log_entry.quorum))
        {
            chassert(is_async_insert || deduplication_hashes.size() == 1);
            log_entry.deduplication_block_ids = deduplication_block_ids;
        }

        /// Prepare an entry for log.
        ops.emplace_back(zkutil::makeCreateRequest(
                storage.zookeeper_path + "/log/log-",
                log_entry.toString(),
                zkutil::CreateMode::PersistentSequential));
    };

    auto sleep_before_commit_for_tests = [&] ()
    {
        const UInt64 sleep_ms = (*storage.getSettings())[MergeTreeSetting::sleep_before_commit_local_part_in_replicated_table_ms].totalMilliseconds();
        if (!sleep_ms)
            return;
        LOG_INFO(log, "committing part {}, triggered sleep_before_commit_local_part_in_replicated_table_ms {}", part->name, sleep_ms);
        /// Ends at server shutdown, which waits for asynchronous inserts before it shuts down the tables.
        for (UInt64 slept_ms = 0; slept_ms < sleep_ms && !context->isShutdownCalled(); slept_ms += 100)
            sleepForMilliseconds(std::min<UInt64>(100, sleep_ms - slept_ms));
    };

    auto commit_new_part_stage = [&]() -> CommitRetryContext::Stages
    {
        if (is_attach)
        {
            fiu_do_on(FailPoints::replicated_merge_tree_restore_attach_retry,
            {
                retries_ctl.setUserError(
                    Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Injected read-only error while attaching restored part"));
                return CommitRetryContext::LOCK_AND_COMMIT;
            });
        }

        if (storage.is_readonly)
        {
            /// stop retries if in shutdown
            if (storage.shutdown_prepared_called)
                throw Exception(
                    ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode due to shutdown: replica_path={}", storage.replica_path);

            /// Usually parts should not be attached in read-only mode. So we retry until the table is not read-only.
            /// However there is one case when it's necessary to attach in read-only mode - during execution of the RESTORE REPLICA command.
            if (!allow_attach_while_readonly)
            {
                retries_ctl.setUserError(
                    Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode: replica_path={}", storage.replica_path));
                return CommitRetryContext::LOCK_AND_COMMIT;
            }
        }

        UInt64 checked_cache_version = 0;
        if (is_async_insert && settings[Setting::async_insert_use_deduplication_cache] && !retry_context.skip_cache_prefilter)
        {
            /// prefilter by cache
            auto cache_conflicts = storage.deduplication_hashes_cache.detectConflicts(deduplication_hashes, deduplication_cache_min_version);
            checked_cache_version = cache_conflicts.version;
            std::move(cache_conflicts.hashes.begin(), cache_conflicts.hashes.end(), std::back_inserter(retry_context.conflict_deduplication_hashes));

            if (!retry_context.conflict_deduplication_hashes.empty())
            {
                return CommitRetryContext::RESOLVE_CONFLICTS;
            }
        }

        /// Save the current temporary path and name in case we need to revert the change to retry (ZK connection loss) or in case part is deduplicated.
        const String temporary_part_relative_path = part->getDataPartStorage().getPartDirectory();
        const String initial_part_name = part->name;

        /// Obtain incremental block number and lock it. The lock holds our intention to add the block to the filesystem.
        /// We remove the lock just after renaming the part. In case of exception, block number will be marked as abandoned.
        /// Also, make deduplication check. If a duplicate is detected, no nodes are created.

        /// Allocate new block number and check for duplicates
        auto block_data = serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart);
        auto block_id_pathes = getDeduplicationPaths(storage.zookeeper_path, deduplication_hashes);
        auto block_number_lock = storage.allocateBlockNumber(part->info.getPartitionId(), zookeeper, block_id_pathes, "", block_data); /// 1 RTT

        ThreadFuzzer::maybeInjectSleep();

        {
            std::filesystem::path conflict_path = block_number_lock.getConflictPath();
            if (!conflict_path.empty())
            {
                LOG_DEBUG(log, "Cannot get lock, the conflict path is {}", conflict_path);
                auto conflicted_hash_it = std::find_if(
                    deduplication_hashes.begin(),
                    deduplication_hashes.end(),
                    [&](const DeduplicationHash & hash)
                    {
                        return hash.getBlockId() == conflict_path.filename().string();
                    });
                chassert(conflicted_hash_it != deduplication_hashes.end());
                retry_context.conflict_deduplication_hashes.push_back(*conflicted_hash_it);
                deduplication_cache_min_version = checked_cache_version + 1;

                return CommitRetryContext::RESOLVE_CONFLICTS;
            }
        }

        auto block_number = block_number_lock.getNumber();

        /// Set part attributes according to part_number.
        part->info.min_block = block_number;
        part->info.max_block = block_number;

        part->setName(part->getNewName(part->info));
        retry_context.actual_part_name = part->name;

        /// Prepare transaction to ZooKeeper
        /// It will simultaneously add information about the part to all the necessary places in ZooKeeper and remove block_number_lock.
        Coordination::Requests ops;

        get_logs_ops(ops);

        /// Deletes the information that the block number is used for writing.
        size_t block_unlock_op_idx = ops.size();
        block_number_lock.getUnlockOp(ops);

        get_quorum_ops(ops);

        const size_t participant_ops_begin = ops.size();
        if (commit_participant)
            commit_participant->addOperations(block_number, part->rows_count, ops);
        const size_t participant_ops_end = ops.size();

        size_t shared_lock_ops_id_begin = ops.size();
        storage.getLockSharedDataOps(*part, zookeeper, /*replace_zero_copy_lock*/ false, {}, ops);
        size_t shared_lock_op_id_end = ops.size();

        storage.getCommitPartOps(ops, part, block_id_pathes);

        /// It's important to create it outside of lock scope because
        /// otherwise it can lock parts in destructor and deadlock is possible.
        MergeTreeData::Transaction transaction(storage, NO_TRANSACTION_RAW); /// If you can not add a part to ZK, we'll remove it back from the working set.
        try
        {
            auto lock = storage.lockParts();
            storage.renameTempPartAndAdd(part, transaction, lock, /*rename_in_transaction=*/ true);
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::DUPLICATE_DATA_PART || e.code() == ErrorCodes::PART_IS_TEMPORARILY_LOCKED)
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Part with name {} is already written by concurrent request."
                                " It should not happen for non-duplicate data parts because unique names are assigned for them. It's a bug",
                                part->name);
            }

            throw;
        }

        /// Rename parts before committing to ZooKeeper without holding DataPartsLock.
        transaction.renameParts();

        ThreadFuzzer::maybeInjectSleep();

        fiu_do_on(FailPoints::replicated_merge_tree_commit_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });

        fiu_do_on(FailPoints::rmt_delay_commit_part, { sleepForSeconds(5); });

        FailPointInjection::pauseFailPoint(FailPoints::rmt_commit_part_pause_before_multi);

        Coordination::Responses responses;
        Coordination::Error multi_code = zookeeper->tryMultiNoThrow(ops, responses, /* check_session_valid */ true); /// 1 RTT
        if (multi_code == Coordination::Error::ZOK)
        {
            sleep_before_commit_for_tests();
            transaction.commit();
            part->new_part_was_committed_to_zookeeper_after_rename_on_disk = true;

            /// Lock nodes have been already deleted, do not delete them in destructor
            block_number_lock.assumeUnlocked();
            return CommitRetryContext::SUCCESS;
        }

        if (Coordination::isHardwareError(multi_code))
        {
            LOG_DEBUG(
                log, "Insert of part {} failed when committing to keeper (Reason: {}). Attempting to recover it", part->name, multi_code);
            ZooKeeperRetriesControl new_retry_controller = retries_ctl;

            /// We are going to try to verify if the transaction was written into keeper
            /// If we fail to do so (keeper unavailable) then we don't know if the changes were applied or not so
            /// we can't delete the local part, as if the changes were applied then inserted block appeared in
            /// `/blocks/`, and it can not be inserted again.
            ///
            /// `actionAfterLastFailedRetry` is deliberately not used here: it only runs when the retry
            /// controller itself terminates the loop (the retry limit is reached or `stopRetries` is called),
            /// while this site must keep control on every unsuccessful exit (query timeout, `KILL QUERY`,
            /// non-retryable errors). Instead, any exception leaving the recovery loop is treated as
            /// "the commit status is unknown", and the local part is preserved - rolling it back could
            /// lose data that Keeper has committed.
            auto preserve_part_and_throw_unknown_status = [&](const String & recovery_failure)
            {
                storage.addPartWithUnknownCommit(part->name);
                {
                    /// While we could not verify in keeper whether the part was committed, the failed-quorum
                    /// cleanup (ReplicatedMergeTreeRestartingThread::removeFailedQuorumParts) could have concurrently
                    /// moved the still PreActive part to detached and removed it from the working set, changing its
                    /// state away from PreActive. Committing it then would raise a "Part doesn't exist" logical error,
                    /// so we check the state under the parts lock to make the decision free of a race with the cleanup.
                    auto parts_lock = storage.lockParts();
                    if (part->getState() == MergeTreeDataPartState::PreActive)
                    {
                        transaction.commit(parts_lock);
                        /// The Keeper commit may have succeeded, so `writeExistingPart` must not
                        /// move the locally committed part back to its original directory.
                        part->new_part_was_committed_to_zookeeper_after_rename_on_disk = true;
                        /// The part stays in the table, so it is synced when the sink is destroyed.
                        if (defer_fsync)
                            parts_to_sync.add(part);
                    }
                    else
                    {
                        /// The cleanup already committed the part storage transaction and moved the part
                        /// to detached (see forcefullyMovePartToDetachedAndRemoveFromMemory). The part state
                        /// can only leave PreActive after that commit succeeded, so there is nothing left
                        /// to materialize here; just drop the part from the precommitted set.
                        LOG_DEBUG(log, "Part {} was already discarded by the failed-quorum cleanup, nothing to commit", part->name);
                        transaction.clear();
                    }
                }
                storage.enqueuePartForCheck(part->name, MAX_AGE_OF_LOCAL_PART_THAT_WASNT_ADDED_TO_ZOOKEEPER);
                throw Exception(
                    ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                    "Unknown status of part {} (Initial Keeper error: {}, recovery failed with: {}). "
                    "Data was written locally but we don't know the status in keeper. "
                    "The status will be verified automatically in ~{} seconds (the part will be kept if present in keeper or dropped if not)",
                    part->name,
                    multi_code,
                    recovery_failure,
                    MAX_AGE_OF_LOCAL_PART_THAT_WASNT_ADDED_TO_ZOOKEEPER);
            };

            bool node_exists = false;
            bool quorum_fail_exists = false;
            /// The loop will be executed at least once
            try
            {
                new_retry_controller.retryLoop([&]
                {
                    fiu_do_on(FailPoints::replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault, { zookeeper->forceFailureBeforeOperation(); });
                    FailPointInjection::pauseFailPoint(FailPoints::replicated_merge_tree_insert_retry_pause);
                    zookeeper->setKeeper(storage.getZooKeeper());
                    /// The request can still be on its way to Keeper. It removes this node too, so without the node it cannot
                    /// succeed anymore, and the checks below are final.
                    zookeeper->tryRemove(block_number_lock.getPath());
                    node_exists = zookeeper->exists(zkutil::joinZooKeeperPath(storage.replica_path, "parts", part->name));
                    quorum_fail_exists
                        = isQuorumEnabled()
                        && zookeeper->exists(zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "failed_parts", part->name));
                });
            }
            catch (...)
            {
                preserve_part_and_throw_unknown_status(getCurrentExceptionMessage(/* with_stacktrace */ false));
            }

            /// if it has quorum fail node, the restarting thread will clean the garbage.
            if (quorum_fail_exists)
            {
                LOG_INFO(log, "Part {} fails to commit and will not retry or clean garbage. Restarting Thread will do everything.", part->name);
                transaction.clear();
            /// `quorum/failed_parts/part_name` exists because table is read only for a while, So we return table is read only.
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode due to shutdown: replica_path={}", storage.replica_path);
            }

            if (node_exists)
            {
                LOG_DEBUG(log, "Insert of part {} recovered from keeper successfully. It will be committed", part->name);
                sleep_before_commit_for_tests();
                transaction.commit();
                part->new_part_was_committed_to_zookeeper_after_rename_on_disk = true;
                block_number_lock.assumeUnlocked();
                return CommitRetryContext::SUCCESS;
            }

            LOG_DEBUG(log, "Insert of part {} was not committed to keeper. Will try again with a new block", part->name);
            /// We checked in keeper and the the data in ops being written so we can retry the process again, but
            /// there is a caveat: as we lost the connection the block number that we got (EphemeralSequential)
            /// might or might not be there (and it belongs to a different session anyway) so we need to assume
            /// it's not there and will be removed automatically, and start from scratch
            /// In order to start from scratch we need to undo the changes that we've done as part of the
            /// transaction: renameTempPartAndAdd
            transaction.rollbackPartsToTemporaryState();
            part->is_temp = true;
            part->setName(initial_part_name);
            part->renameTo(temporary_part_relative_path, false);
            /// Throw an exception to set the proper keeper error and force a retry (if possible)
            zkutil::KeeperMultiException::check(multi_code, ops, responses);
        }

        if (!Coordination::isUserError(multi_code))
        {
            transaction.rollback();
            throw Exception(
                    ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                    "Unexpected ZooKeeper error while adding block {} with ID '{}': {}",
                    block_number,
                    fmt::join(deduplication_block_ids, ", "),
                    multi_code);
        }

        auto failed_op_idx = zkutil::getFailedOpIndex(multi_code, responses);
        std::filesystem::path failed_op_path = ops[failed_op_idx]->getPath();

        if (multi_code == Coordination::Error::ZNODEEXISTS && !block_id_pathes.empty() && std::ranges::contains(block_id_pathes, failed_op_path.string()))
        {
            /// Block with the same id have just appeared in table (or other replica), rollback the insertion.
            LOG_INFO(log, "Block with ID {} already exists (it was just appeared) for part {}. Ignore it.",
                     failed_op_path, part->name);

            transaction.rollbackPartsToTemporaryState();
            part->is_temp = true;
            part->setName(initial_part_name);
            part->renameTo(temporary_part_relative_path, false);

            auto conflicted_hash_it = std::find_if(
                deduplication_hashes.begin(),
                deduplication_hashes.end(),
                [&](const DeduplicationHash & hash)
                {
                    return hash.getBlockId() == failed_op_path.filename().string();
                });
            chassert(conflicted_hash_it != deduplication_hashes.end());
            retry_context.conflict_deduplication_hashes.push_back(*conflicted_hash_it);
            deduplication_cache_min_version = checked_cache_version + 1;

            LOG_TRACE(log, "conflict when committing, the conflict block ids are {}",
                fmt::join(getDeduplicationBlockIds(retry_context.conflict_deduplication_hashes), ", "));
            return CommitRetryContext::RESOLVE_CONFLICTS;
        }

        if (multi_code == Coordination::Error::ZBADVERSION
            && failed_op_path == zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "last_part"))
        {
            /// Retry the uncommitted part with a fresh block number and watermark.
            transaction.rollbackPartsToTemporaryState();
            part->is_temp = true;
            part->setName(initial_part_name);
            part->renameTo(temporary_part_relative_path, false);
            retries_ctl.setUserError(
                Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR, "Quorum watermark changed while committing block {}", block_number));
            return CommitRetryContext::LOCK_AND_COMMIT;
        }

        transaction.rollback();

        if (participant_ops_begin <= failed_op_idx && failed_op_idx < participant_ops_end)
        {
            commit_participant->onConflict();
            throw Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR, "Another insert has changed {}: {}", failed_op_path, multi_code);
        }

        if (multi_code == Coordination::Error::ZNONODE && failed_op_idx == block_unlock_op_idx)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                            "Insert query (for block {}) was canceled by concurrent ALTER PARTITION or TRUNCATE",
                            block_number_lock.getPath());

        if (shared_lock_ops_id_begin <= failed_op_idx && failed_op_idx < shared_lock_op_id_end)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Creating shared lock for part {} has failed with error: {}. It's a bug. "
                            "No race is possible since it is a new part.",
                            part->name, multi_code);

        if (multi_code == Coordination::Error::ZNODEEXISTS && failed_op_path == quorum_info.status_path)
            throw Exception(ErrorCodes::UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE,
                            "Another quorum insert has been already started");

        throw Exception(
                ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                "Unexpected logical error while adding block {} with ID '{}': {}, path {}",
                block_number,
                fmt::join(deduplication_block_ids, ", "),
                multi_code,
                failed_op_path);
    };

    auto stage_switcher = [&] ()
    {
        try
        {
            switch (retry_context.stage)
            {
                case CommitRetryContext::LOCK_AND_COMMIT:
                    retry_context.stage = commit_new_part_stage();
                    break;
                case CommitRetryContext::RESOLVE_CONFLICTS:
                    retry_context.stage = resolve_duplicate_stage();
                    break;
                case CommitRetryContext::FILTER_CONFLICTS_AND_RETRY:
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                                    "Operation is already has a result.");
                case CommitRetryContext::SUCCESS:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Operation is already succeed.");
                case CommitRetryContext::ERROR:
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                                    "Operation is already in error state.");
            }
        }
        catch (const zkutil::KeeperException &)
        {
            throw;
        }
        catch (DB::Exception &)
        {
            retry_context.stage = CommitRetryContext::ERROR;
            throw;
        }

        return retry_context.stage;
    };

    size_t vanished_conflict_resolutions = 0;

    retries_ctl.retryLoop([&]()
    {
        zookeeper->setKeeper(storage.getZooKeeper());

        while (true)
        {
            const auto prev_stage = retry_context.stage;

            stage_switcher();

            if (prev_stage == retry_context.stage)
            {
                /// trigger next retry in retries_ctl.retryLoop when stage has not changed
                return;
            }

            if (retry_context.stage == CommitRetryContext::SUCCESS
                || retry_context.stage == CommitRetryContext::FILTER_CONFLICTS_AND_RETRY)
            {
                /// operation is done
                return;
            }

            /// A concurrent insert can re-create the node a resolution has just found gone, so
            /// RESOLVE_CONFLICTS -> LOCK_AND_COMMIT is the only edge here that can repeat.
            if (prev_stage == CommitRetryContext::RESOLVE_CONFLICTS)
            {
                ++vanished_conflict_resolutions;
                if (vanished_conflict_resolutions > 1)
                {
                    /// retries_ctl counts the attempt against insert_keeper_max_retries and backs off.
                    retries_ctl.setUserError(Exception(
                        ErrorCodes::UNFINISHED,
                        "Deduplication nodes for block IDs '{}' keep being created and removed by concurrent queries",
                        fmt::join(deduplication_block_ids, ", ")));
                    return;
                }
            }
        }
    });

    if (retry_context.stage == CommitRetryContext::FILTER_CONFLICTS_AND_RETRY)
    {
        chassert(!retry_context.conflict_deduplication_hashes.empty());
    }

    if (retry_context.stage == CommitRetryContext::SUCCESS)
    {
        chassert(retry_context.conflict_deduplication_hashes.empty());
        storage.merge_selecting_task->schedule();
    }

    return {std::move(retry_context.conflict_deduplication_hashes), deduplication_cache_min_version};
}

void ReplicatedMergeTreeSink::onStart()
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
    storage.delayInsertOrThrowIfNeeded(&storage.partial_shutdown_event, context, /*allow_throw=*/ false);

    /// When another table of the same INSERT can be written first (a materialized view or TimeSeries target), check before any data flows.
    if (check_preconditions_on_start && isQuorumEnabled())
    {
        auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeTreeSink::onStart");
        ZooKeeperWithFaultInjectionPtr zookeeper = createKeeper("ReplicatedMergeTreeSink::onStart");
        total_replicas_count = checkQuorumPrecondition(zookeeper);
        quorum_precondition_checked = true;
    }
}

void ReplicatedMergeTreeSink::onFinish()
{
    if (isCancelled())
        return;

    ZooKeeperWithFaultInjectionPtr zookeeper = createKeeper("ReplicatedMergeTreeSink::onFinish");
    auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeTreeSink::onFinish");
    finishDelayed(zookeeper);
    parts_to_sync.syncAll();
}

void ReplicatedMergeTreeSink::waitForQuorum(
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const std::string & part_name,
    const std::string & quorum_path,
    int is_active_node_version,
    int host_node_version) const
{
    /// We are waiting for quorum to be satisfied.
    LOG_DEBUG(log, "Waiting for quorum '{}' for part {}{}", quorum_path, part_name, quorumLogMessage());

    fiu_do_on(FailPoints::replicated_merge_tree_insert_quorum_fail_0, { zookeeper->forceFailureBeforeOperation(); });

    /// Granularity of the quorum wait: how often we wake up to re-check whether the query was cancelled.
    static constexpr UInt64 quorum_wait_step_ms = 1000;

    while (true)
    {
        Coordination::EventPtr event = std::make_shared<Poco::Event>();

        std::string value;
        /// `get` instead of `exists` so that `watch` does not leak if the node is no longer there.
        if (!zookeeper->tryGet(quorum_path, value, nullptr, event))
            break;

        LOG_TRACE(log, "Quorum node {} still exists, will wait for updates", quorum_path);

        ReplicatedMergeTreeQuorumEntry quorum_entry(value);

        /// If the node has time to disappear, and then appear again for the next insert.
        if (quorum_entry.part_name != part_name)
            break;

        /// Wait for the quorum watch to fire, but in bounded steps so that a cancelled query stops waiting
        /// promptly instead of blocking for the whole quorum_timeout_ms. The watch is only signalled when the
        /// quorum node changes, so on a `KILL QUERY` (or once max_execution_time is exceeded with
        /// timeout_overflow_mode = 'throw') nothing would wake us up: without this a cancelled quorum INSERT can
        /// stay in the processlist for the entire (possibly very large) insert_quorum_timeout and trip the
        /// hung-check. checkTimeLimit() throws QUERY_WAS_CANCELLED on a kill and TIMEOUT_EXCEEDED on
        /// max_execution_time when timeout_overflow_mode = 'throw'. This matches the check ZooKeeperRetriesControl
        /// performs between retries.
        auto process_list_element = context->getProcessListElement();
        Stopwatch quorum_watch;
        bool quorum_updated = false;
        while (true)
        {
            const UInt64 elapsed_ms = quorum_watch.elapsedMilliseconds();
            if (elapsed_ms >= quorum_timeout_ms)
                break;

            if (event->tryWait(toPocoMilliseconds(std::min<UInt64>(quorum_wait_step_ms, quorum_timeout_ms - elapsed_ms))))
            {
                quorum_updated = true;
                break;
            }

            /// checkTimeLimit() throws on a kill (QUERY_WAS_CANCELLED) or on a 'throw'-mode max_execution_time
            /// timeout (TIMEOUT_EXCEEDED), which is what we need to stop waiting promptly. With
            /// timeout_overflow_mode = 'break' it returns false instead of throwing: there is nothing to "break"
            /// to here (a quorum INSERT cannot report a partial success), so we deliberately ignore the false and
            /// keep waiting until the quorum is satisfied or quorum_timeout_ms elapses (the wait's own bound,
            /// reported as UNKNOWN_STATUS_OF_INSERT). A kill is still honored every step regardless of the mode.
            if (process_list_element)
                process_list_element->checkTimeLimit();
        }

        if (!quorum_updated)
            throw Exception(
                ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "Unknown quorum status. The data was inserted in the local replica but we could not verify quorum. Reason: "
                "Timeout while waiting for quorum");

        LOG_TRACE(log, "Quorum {} for part {} updated, will check quorum node still exists", quorum_path, part_name);
    }

    /// The quorum node is removed both when the quorum is reached and when it is marked as failed, and a deduplicated
    /// insert waits for a part of another replica, so its own `is_active` does not tell the two apart.
    /// Note: checking is_active is not enough since it's ephemeral, and the version can be the same after recreation,
    /// so need to check host node as well
    auto get_results = zookeeper->tryGet(Strings{
        storage.replica_path + "/is_active",
        storage.replica_path + "/host",
        zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "failed_parts", part_name)});
    const auto & is_active = get_results[0];
    const auto & host = get_results[1];
    const auto & failed_part = get_results[2];
    if (failed_part.error == Coordination::Error::ZOK)
        throw Exception(
            ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "Unknown quorum status. The quorum for part {} was marked as failed while waiting for it, "
            "so the data may be stored on no replica. Retry the insert",
            part_name);
    if ((is_active.error == Coordination::Error::ZNONODE || is_active.stat.version != is_active_node_version)
        || (host.error == Coordination::Error::ZNONODE || host.stat.version != host_node_version))
        throw Exception(
            ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "Unknown quorum status. The data was inserted in the local replica, but we could not verify the quorum. Reason: "
            "Replica became inactive while waiting for quorum");

    LOG_TRACE(log, "Quorum '{}' for part {} satisfied", quorum_path, part_name);
}

String ReplicatedMergeTreeSink::quorumLogMessage() const
{
    if (!isQuorumEnabled())
        return "";
    return fmt::format(" (quorum {} of {} replicas)", getQuorumSize(total_replicas_count), total_replicas_count);
}

size_t ReplicatedMergeTreeSink::getQuorumSize(size_t total_replicas) const
{
    if (!isQuorumEnabled())
        return 0;

    if (required_quorum_size)
        return required_quorum_size.value();

    return total_replicas / 2 + 1;
}

bool ReplicatedMergeTreeSink::isQuorumEnabled() const
{
    return !required_quorum_size.has_value() || required_quorum_size.value() > 1;
}

void ReplicatedMergeTreeSink::resolveQuorum(const ZooKeeperWithFaultInjectionPtr & zookeeper, std::string actual_part_name)
{
    if (actual_part_name.empty())
        return;

    if (!isQuorumEnabled())
        return;

    ProfileEvents::increment(ProfileEvents::QuorumParts);
    ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::QuorumWaitMicroseconds);

    quorum_info.status_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "status");
    if (quorum_parallel)
        quorum_info.status_path = zkutil::joinZooKeeperPath(storage.zookeeper_path, "quorum", "parallel", actual_part_name);

    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesControl quorum_retries_ctl(
        "waitQuorum",
        log,
        ZooKeeperRetriesInfo{
            settings[Setting::insert_keeper_max_retries],
            settings[Setting::insert_keeper_retry_initial_backoff_ms],
            settings[Setting::insert_keeper_retry_max_backoff_ms],
            context->getProcessListElement()
        });

    quorum_retries_ctl.actionAfterLastFailedRetry([&]
    {
        ProfileEvents::increment(ProfileEvents::QuorumFailedInserts);
        /// We do not know whether or not data has been inserted in other replicas
        quorum_retries_ctl.setUserError(
            Exception(
                ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "Unknown quorum status. The data was inserted in the local replica but we could not verify quorum. Reason: {}",
                quorum_retries_ctl.getLastKeeperErrorMessage()));
    });

    quorum_retries_ctl.retryLoop([&]()
    {
        zookeeper->setKeeper(storage.getZooKeeper());
        waitForQuorum(
            zookeeper,
            actual_part_name,
            quorum_info.status_path,
            quorum_info.is_active_node_version,
            quorum_info.host_node_version);
    });
}

ZooKeeperWithFaultInjectionPtr ReplicatedMergeTreeSink::createKeeper(String name)
{
    const auto & settings = context->getSettingsRef();
    return ZooKeeperWithFaultInjection::createInstance(
        static_cast<double>(settings[Setting::insert_keeper_fault_injection_probability]),
        settings[Setting::insert_keeper_fault_injection_seed],
        storage.getZooKeeper(),
        name,
        log);
}
}
