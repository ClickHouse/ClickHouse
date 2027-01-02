#pragma once

#include <Interpreters/InsertDeduplication.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/ProfileEvents.h>

#include <exception>


namespace DB
{

class StorageSimpleReplicatedMergeTree;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/** Writes the data to a `SimpleReplicatedMergeTree` table.
  *
  * A block of data is split by partitions and written to temporary parts. Then all parts of the block
  * are added to the common set of parts in Keeper by one transaction, along with the identifiers of the block
  * for deduplication, so an insert into multiple partitions is atomic. After that the parts are added to the working set of the replica.
  * If the block was already inserted, the transaction fails, the rows of the block that were already inserted are removed and the remaining rows are written again.
  */
class SimpleReplicatedMergeTreeSink : public SinkToStorage
{
public:
    SimpleReplicatedMergeTreeSink(
        StorageSimpleReplicatedMergeTree & storage_,
        StorageMetadataPtr metadata_snapshot_,
        size_t max_parts_per_block_,
        bool deduplicate_,
        ContextPtr context_);

    ~SimpleReplicatedMergeTreeSink() override;

    String getName() const override { return "SimpleReplicatedMergeTreeSink"; }
    void consume(Chunk & chunk) override;
    void onStart() override;
    void onFinish() override;
    void setHasDependentMaterializedViews(bool has_dependent_views) override;
    void setCheckPreconditionsOnStart(bool value) override { check_preconditions_on_start = value; }

private:
    struct Partition
    {
        BlockWithPartition block_with_partition;
        DeduplicationInfo::Ptr deduplication_info;
        MergeTreeTemporaryPartPtr temp_part;
        bool is_finalized = false;
        UInt64 elapsed_ns = 0;
        ProfileEvents::Counters part_counters;
    };

    struct DelayedChunk
    {
        std::vector<Partition> partitions;
    };

    void finishDelayedChunk();
    /// Flushes the data of the parts to the disk and closes their streams. The parts are not added to the table.
    static void finalizePartitions(std::vector<Partition> & partitions);

    StorageSimpleReplicatedMergeTree & storage;
    StorageMetadataPtr metadata_snapshot;
    size_t max_parts_per_block;
    bool deduplicate;
    ContextPtr context;
    StorageSnapshotPtr storage_snapshot;

    /// The result of the "too many parts" check, evaluated at the construction of the sink and thrown when the sink starts.
    std::exception_ptr too_many_parts_exception;
    UInt64 num_blocks_processed = 0;
    /// The parts of a block are added to the table before the block is passed to the dependent materialized views,
    /// see the `wait_for_part_commit_in_dependent_materialized_views` setting.
    bool synchronously_commit_part_for_dependent_views = false;
    /// Whether the preconditions of the `INSERT` (the number of active replicas for the quorum) are checked when the sink starts,
    /// see `SinkToStorage::setCheckPreconditionsOnStart`.
    bool check_preconditions_on_start = false;

    /// The previous chunk is committed while the next chunk is being written.
    std::unique_ptr<DelayedChunk> delayed_chunk;
};

}
