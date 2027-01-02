#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedMergeTreeSink.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageSimpleReplicatedMergeTree.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>


namespace ProfileEvents
{
    extern const Event DuplicatedInsertedBlocks;
    extern const Event SelfDuplicatedAsyncInserts;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicationElapsedMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsBool wait_for_part_commit_in_dependent_materialized_views;
}

namespace ErrorCodes
{
    extern const int INSERT_WAS_DEDUPLICATED;
}

SimpleReplicatedMergeTreeSink::SimpleReplicatedMergeTreeSink(
    StorageSimpleReplicatedMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    size_t max_parts_per_block_,
    bool deduplicate_,
    ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(metadata_snapshot_)
    , max_parts_per_block(max_parts_per_block_)
    , deduplicate(deduplicate_)
    , context(context_)
    , storage_snapshot(storage.getStorageSnapshotWithoutData(metadata_snapshot, context_))
{
    /// It's only allowed to throw "too many parts" before write,
    /// because interrupting long-running INSERT query in the middle is not convenient for users.
    /// The check is done here, while the pipeline is being built, and not when the sink starts:
    /// a sink that starts late would count the parts that are already committed by the other sinks of the same query.
    try
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ true, /*allow_delay=*/ false);
    }
    catch (...)
    {
        too_many_parts_exception = std::current_exception();
    }
}

SimpleReplicatedMergeTreeSink::~SimpleReplicatedMergeTreeSink()
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeTreeSink::~SimpleReplicatedMergeTreeSink");
    if (!delayed_chunk)
        return;

    /// The parts that are not finalized have to be cancelled explicitly. The finalized ones are removed along with their objects.
    for (auto & partition : delayed_chunk->partitions)
        if (partition.temp_part && !partition.is_finalized)
            partition.temp_part->cancel();

    delayed_chunk.reset();
}

void SimpleReplicatedMergeTreeSink::onStart()
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeTreeSink::onStart");
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);

    storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);

    /// When another table of the same `INSERT` can be written first (a materialized view or a target of `TimeSeries`),
    /// the number of active replicas for the quorum is checked before any data flows.
    if (check_preconditions_on_start)
    {
        const auto & insert_quorum = context->getSettingsRef()[Setting::insert_quorum];
        if (insert_quorum.is_auto || insert_quorum.valueOr(0) > 1)
            storage.getInsertQuorum(storage.getZooKeeper(), context);
    }
}

void SimpleReplicatedMergeTreeSink::onFinish()
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeTreeSink::onFinish");
    if (isCancelled())
        return;

    finishDelayedChunk();
}

void SimpleReplicatedMergeTreeSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeTreeSink::consume");
    if (num_blocks_processed > 0)
        storage.delayInsertOrThrowIfNeeded(nullptr, context, false);

    auto block = getHeader().cloneWithColumns(chunk.getColumns());

    auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    IColumn::Selector partition_selector;
    auto part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    std::vector<Partition> partitions;
    auto process_list_element = context->getProcessListElement();

    const Settings & settings = context->getSettingsRef();
    size_t total_streams = 0;
    bool support_parallel_write = false;
    size_t max_insert_delayed_streams_for_parallel_write = 0;

    if (deduplication_info && deduplicate && !deduplication_info->isDisabled())
    {
        if (process_list_element)
            process_list_element->checkTimeLimit();

        ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        deduplication_info->prewarmDataHashes();
    }

    for (size_t part_index = 0; part_index < part_blocks.size(); ++part_index)
    {
        auto & current_block = part_blocks[part_index];

        if (process_list_element)
            process_list_element->checkTimeLimit();

        ProfileEvents::Counters part_counters;
        auto partition_scope = std::make_unique<ProfileEventsScope>(&part_counters);

        /// Keep only the tokens whose own rows landed in this partition.
        auto current_deduplication_info = deduplication_info->filterToPartition(partition_selector, part_index, deduplicate);

        {
            ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);

            auto result = current_deduplication_info->deduplicateSelf(deduplicate, current_block.partition_id, context);
            if (result.removed_rows > 0)
            {
                ProfileEvents::increment(ProfileEvents::SelfDuplicatedAsyncInserts, result.removed_tokens);
                LOG_DEBUG(
                    storage.log,
                    "In partition {} self deduplication removed tokens {} out of {}, left rows {} in tokens {}",
                    current_block.partition_id,
                    result.removed_tokens,
                    current_deduplication_info->getCount(),
                    result.filtered_block->rows(),
                    result.deduplication_info->getCount());

                current_block.block = std::move(result.filtered_block);
                current_deduplication_info = std::move(result.deduplication_info);
            }
        }

        UInt64 elapsed_ns = 0;
        MergeTreeTemporaryPartPtr temp_part;
        {
            Stopwatch watch;
            temp_part = storage.writer.writeTempPart(current_block, metadata_snapshot, context);
            elapsed_ns = watch.elapsed();
        }

        /// If optimize_on_insert setting is true, current_block could become empty after merge and we didn't create part.
        if (!temp_part->part)
            continue;

        /// partition_scope must be reset before part_counters is moved
        partition_scope.reset();

        if (!support_parallel_write && temp_part->part->getDataPartStorage().supportParallelWrite())
            support_parallel_write = true;

        max_insert_delayed_streams_for_parallel_write = 0;
        if (settings[Setting::max_insert_delayed_streams_for_parallel_write].changed)
            max_insert_delayed_streams_for_parallel_write = settings[Setting::max_insert_delayed_streams_for_parallel_write];
        else if (support_parallel_write)
            max_insert_delayed_streams_for_parallel_write = DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE;

        size_t current_streams = 0;
        for (const auto & stream : temp_part->streams)
            current_streams += stream.stream->getNumberOfOpenStreams();

        if (total_streams + current_streams > max_insert_delayed_streams_for_parallel_write)
        {
            /// Too many streams are open, and every stream has buffers in memory: for example, if the block has many columns
            /// or belongs to many partitions. The previous chunk is committed, and the parts of this chunk that are written so far
            /// are flushed: they are added to the table along with the rest of the parts of the chunk.
            finishDelayedChunk();
            finalizePartitions(partitions);

            total_streams = 0;
            support_parallel_write = false;
        }

        total_streams += current_streams;

        partitions.emplace_back(Partition{
            .block_with_partition = std::move(current_block),
            .deduplication_info = std::move(current_deduplication_info),
            .temp_part = std::move(temp_part),
            .is_finalized = false,
            .elapsed_ns = elapsed_ns,
            .part_counters = std::move(part_counters),
        });
    }

    /// The previous chunk is committed while the current one is being written, and the current one is committed when the next one is written.
    finishDelayedChunk();

    delayed_chunk = std::make_unique<DelayedChunk>();
    delayed_chunk->partitions = std::move(partitions);

    /// A streaming `INSERT` forms a block from the rows that have arrived by a timeout, and the next block can come much later:
    /// the parts are committed at once, so the rows are visible while the query is waiting for more rows.
    if (settings[Setting::input_format_max_block_wait_ms] != 0)
        finishDelayedChunk();

    /// The block is passed to the dependent materialized views when this method returns, and a view can read this table.
    if (synchronously_commit_part_for_dependent_views)
        finishDelayedChunk();

    /// Delaying the commit lets the final flush of the parts overlap with writing the next parts, which helps only where writes
    /// are parallel (e.g. S3). Otherwise the parts, with their blocks and write buffers, are not kept until the next `consume`.
    if (max_insert_delayed_streams_for_parallel_write == 0)
        finishDelayedChunk();

    ++num_blocks_processed;
}

void SimpleReplicatedMergeTreeSink::setHasDependentMaterializedViews(bool has_dependent_views)
{
    synchronously_commit_part_for_dependent_views
        = has_dependent_views && context->getSettingsRef()[Setting::wait_for_part_commit_in_dependent_materialized_views];
}

void SimpleReplicatedMergeTreeSink::finalizePartitions(std::vector<Partition> & partitions)
{
    for (auto & partition : partitions)
    {
        if (partition.is_finalized)
            continue;

        ProfileEventsScope profile_events_scope(&partition.part_counters);
        partition.temp_part->finalize();
        partition.temp_part->part->getDataPartStorage().commitTransaction();
        partition.is_finalized = true;

        /// The parts of a chunk are added to the table together, and a chunk can have parts in many partitions.
        /// The streams keep their buffers in memory after they are finalized: release them, and keep only the marks for the caches.
        auto & temp_part = *partition.temp_part;
        for (auto & stream : temp_part.streams)
            temp_part.released_projection_marks.push_back(
                {stream.projection_name, stream.stream->releaseCachedMarks(), stream.stream->releaseCachedIndexMarks()});
        temp_part.streams.clear();
    }
}

void SimpleReplicatedMergeTreeSink::finishDelayedChunk()
{
    if (!delayed_chunk)
        return;

    auto process_list_element = context->getProcessListElement();
    auto & partitions = delayed_chunk->partitions;

    Stopwatch watch;
    size_t retry_times = 0;

    while (!partitions.empty())
    {
        if (process_list_element)
            process_list_element->checkTimeLimit();

        std::vector<StorageSimpleReplicatedMergeTree::NewPart> new_parts;
        std::vector<std::vector<DeduplicationHash>> deduplication_hashes;

        finalizePartitions(partitions);

        for (auto & partition : partitions)
        {
            auto & part = partition.temp_part->part;
            auto hashes = partition.deduplication_info->getDeduplicationHashes(part->info.getPartitionId(), deduplicate);

            StorageSimpleReplicatedMergeTree::NewPart new_part;
            new_part.part = part;
            new_part.block_ids = getDeduplicationBlockIds(hashes);
            new_part.temporary_directory_lock = &partition.temp_part->temporary_directory_lock;
            new_parts.push_back(std::move(new_part));
            deduplication_hashes.push_back(std::move(hashes));
        }

        /// All parts of the block are committed by one transaction.
        auto conflicts = storage.commitNewParts(new_parts, metadata_snapshot->getMetadataVersion(), context);

        if (conflicts.empty())
        {
            for (size_t i = 0; i < partitions.size(); ++i)
            {
                auto & partition = partitions[i];
                /// The part object in the temporary part has got the new name.
                partition.temp_part->part = new_parts[i].part;
                partition.temp_part->prewarmCaches();

                auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
                PartLog::addNewPart(
                    storage.getContext(),
                    PartLog::PartLogEntry(partition.temp_part->part, partition.elapsed_ns + watch.elapsed(), counters_snapshot),
                    new_parts[i].block_ids);
                StorageSimpleReplicatedMergeTree::incrementInsertedPartsProfileEvent(partition.temp_part->part->getType());
            }
            break;
        }

        /// Some blocks were already inserted. Remove their rows and write the remaining rows again.
        std::vector<Partition> remaining_partitions;

        for (size_t i = 0; i < partitions.size(); ++i)
        {
            auto & partition = partitions[i];

            if (conflicts[i].empty())
            {
                remaining_partitions.push_back(std::move(partition));
                continue;
            }

            for (const auto & block_id : conflicts[i])
                LOG_INFO(storage.log, "Block with ID {} already exists; ignoring it", block_id);

            ProfileEventsScope profile_events_scope(&partition.part_counters);

            auto result = partition.deduplication_info->deduplicateBlock(conflicts[i], partition.block_with_partition.partition_id, context);

            if (partition.deduplication_info->isAsyncInsert())
                ProfileEvents::increment(ProfileEvents::DuplicatedAsyncInserts, result.removed_tokens);
            else
                ProfileEvents::increment(ProfileEvents::DuplicatedInsertedBlocks, result.removed_tokens);

            LOG_DEBUG(
                storage.log,
                "After filtering by collision at {} try, removed rows {}/{}, removed tokens {}/{}, remaining rows: {}",
                retry_times,
                result.removed_rows,
                partition.deduplication_info->getRows(),
                result.removed_tokens,
                partition.deduplication_info->getCount(),
                result.filtered_block->rows());

            if (result.filtered_block->rows() == 0)
            {
                auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
                PartLog::addNewPart(
                    storage.getContext(),
                    PartLog::PartLogEntry(partition.temp_part->part, partition.elapsed_ns + watch.elapsed(), counters_snapshot),
                    conflicts[i],
                    ExecutionStatus(ErrorCodes::INSERT_WAS_DEDUPLICATED, "The part was deduplicated"));

                /// The temporary part is removed along with its object.
                continue;
            }

            partition.block_with_partition.block = result.filtered_block;
            partition.deduplication_info = std::move(result.deduplication_info);

            /// writeTempPart moves the partition value out of block_with_partition into the part,
            /// so restore it from the just-written part before rewriting the filtered block.
            partition.block_with_partition.partition = MergeTreePartition(partition.temp_part->part->partition.value);
            partition.temp_part = storage.writer.writeTempPart(partition.block_with_partition, metadata_snapshot, context);
            partition.is_finalized = false;

            if (!partition.temp_part->part)
                continue;

            remaining_partitions.push_back(std::move(partition));
        }

        partitions = std::move(remaining_partitions);
        ++retry_times;
    }

    delayed_chunk.reset();
}

}
