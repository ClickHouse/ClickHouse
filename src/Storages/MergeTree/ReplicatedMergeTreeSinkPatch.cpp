#include <Storages/MergeTree/ReplicatedMergeTreeSinkPatch.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Interpreters/InsertDeduplication.h>
#include <Common/ZooKeeper/KeeperException.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

ReplicatedMergeTreeSinkPatch::ReplicatedMergeTreeSinkPatch(
    StorageReplicatedMergeTree & storage_,
    PatchPartMetadata patch_metadata_,
    LightweightUpdateHolderInKeeper update_holder_,
    ContextPtr context_)
    : ReplicatedMergeTreeSink(
        /*async_insert=*/ false,
        storage_,
        patch_metadata_.metadata,
        /*quorum=*/ 0,
        /*quorum_timeout_ms=*/ 0,
        /*max_parts_per_block=*/ 0,
        /*quorum_parallel=*/ false,
        /*majority_quorum=*/ false,
        std::move(context_),
        /*is_attach=*/ false,
        /*allow_attach_while_readonly=*/ false,
        /*keeper_retries_info=*/ std::nullopt,
        /*check_database_rows_limit=*/ false)
    , update_holder(std::move(update_holder_))
    , patch_metadata(std::move(patch_metadata_))
{
    deduplicate = false;
}

ReplicatedMergeTreeSinkPatch::~ReplicatedMergeTreeSinkPatch()
{
    auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeTreeSinkPatch::~ReplicatedMergeTreeSinkPatch");
    update_holder.reset();

    try
    {
        storage.merge_selecting_task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void ReplicatedMergeTreeSinkPatch::finishDelayed(const ZooKeeperWithFaultInjectionPtr & zookeeper)
{
    if (delayed_parts.empty())
        return;

    for (auto & partition : delayed_parts)
    {
        ProfileEventsScope scoped_attach(&partition.part_counters);
        partition.temp_part->finalize();
        partition.temp_part->part->getDataPartStorage().commitTransaction();

        auto & part = partition.temp_part->part;
        if (!part->info.isPatch())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected patch part, got part with name: {}", part->name);

        auto deduplication_hashes = partition.deduplication_info->getDeduplicationHashes(partition.block_with_partition.partition_id, deduplicate);
        auto deduplication_blocks_ids = getDeduplicationBlockIds(deduplication_hashes);
        try
        {
            auto [conflicts, _] = commitPart(zookeeper, part, deduplication_hashes, deduplication_blocks_ids);
            if (!conflicts.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch part {} was deduplicated. It's a bug", part->name);

            auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
            PartLog::addNewPart(storage.getContext(), PartLog::PartLogEntry(part, partition.elapsed_ns, counters_snapshot), deduplication_blocks_ids, ExecutionStatus(0));
            StorageReplicatedMergeTree::incrementInsertedPartsProfileEvent(part->getType());
        }
        catch (...)
        {
            auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
            PartLog::addNewPart(storage.getContext(), PartLog::PartLogEntry(part, partition.elapsed_ns, counters_snapshot), deduplication_blocks_ids, ExecutionStatus::fromCurrentException(__PRETTY_FUNCTION__));
            throw;
        }
    }

    delayed_parts.clear();
}

TemporaryPartPtr ReplicatedMergeTreeSinkPatch::writeNewTempPart(BlockWithPartition & block)
{
    storage.throwLightweightUpdateIfNeeded(block.block->bytes());

    auto partition_id = getPartitionIdForPatch(block.partition);
    auto data_version = getDataVersionInPartition(partition_id);
    auto patch_part_index = buildPatchPartIndex(*block.block, data_version, patch_metadata);

    return storage.writer.writeTempPatchPart(block, patch_metadata.metadata, std::move(partition_id), std::move(patch_part_index), context);
}

void ReplicatedMergeTreeSinkPatch::addCommitChecks(const IMergeTreeDataPart & part, Coordination::Requests & ops) const
{
    update_holder.partition_block_numbers.getCheckLockOp(part.info.getOriginalPartitionId(), ops);
}

void ReplicatedMergeTreeSinkPatch::throwCommitCheckFailed(const IMergeTreeDataPart & part) const
{
    const auto partition_id = part.info.getOriginalPartitionId();
    throw zkutil::KeeperException(
        Coordination::Error::ZNONODE,
        "Cannot commit patch part {}: the block number {} of the lightweight update in partition {} is not locked anymore: {}. "
        "Patch parts the update has already committed are kept",
        part.name,
        update_holder.partition_block_numbers.getBlockNumbers().at(partition_id),
        partition_id,
        update_holder.zookeeper->expired()
            ? "the Keeper session that held the lock expired"
            : "the lock was removed from Keeper while its session was still active");
}

UInt64 ReplicatedMergeTreeSinkPatch::getDataVersionInPartition(const String & partition_id) const
{
    auto original_partition_id = getOriginalPartitionIdOfPatch(partition_id);

    const auto & block_numbers = update_holder.partition_block_numbers.getBlockNumbers();
    auto it = block_numbers.find(original_partition_id);

    if (it == block_numbers.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not found block for partition id {}", original_partition_id);

    return it->second;
}

}
