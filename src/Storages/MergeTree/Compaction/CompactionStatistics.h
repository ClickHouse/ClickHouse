#pragma once

#include <Common/BufferAllocationPolicy.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

struct FutureMergedMutatedPart;
struct MergeTreeSettings;
struct WriteSettings;

namespace CompactionStatistics
{

/** Per-stream multipart write buffer memory of a merge's destination disk, for the up-front merge memory
  * reservation (see estimateNeededMemoryForMerge below). It comes from the disk's own request settings,
  * which a background writer uses instead of the query/session settings, and is 0 for disks whose writer
  * has no multipart upload buffers (a plain local disk, or a remote disk such as HDFS that writes through
  * a normal buffer).
  */
struct DiskWriteBufferMemory
{
    /// The multipart allocation policy of the destination disk. Its full ceiling includes the buffer being
    /// filled plus all in-flight upload parts; the estimate narrows it to the largest tier reachable by
    /// the merge's bounded output volume.
    MultipartUploadMemory memory;

    /// Whether the destination disk lets a merge keep delayed per-column writers alive during the vertical
    /// stage (IDisk::supportParallelWrite - the same predicate MergeTask asks the part storage for). It is
    /// NOT implied by a non-zero ceiling above: the Azure ADLS Gen2 endpoint advertises parallel write and
    /// has no multipart upload buffers at all.
    bool supports_parallel_write = false;
};

/** Estimate approximate amount of disk space needed for merge. With a surplus.
  * `current_time` is the moment expired parts are recognized at; 0 means the local clock.
  */
UInt64 estimateNeededDiskSpaceForMerge(
    const MergeTreeDataPartsVector & source_parts, const bool & account_for_deleted = false, time_t current_time = 0);

/** Estimate approximate amount of disk space needed to mutate a part. With a surplus.
  * A mutation may write back the rows of a part whose TTL has expired, so such a part counts like any other.
  */
UInt64 estimateNeededDiskSpaceForMutation(const MergeTreeDataPartPtr & source_part);

/** Estimate the amount of memory used by the input and output IO buffers of a merge:
  *   (number of input column streams over all source parts) * read IO buffer size
  * + (number of output column streams of the result part)   * write IO buffer size.
  * "Source parts" here includes future_part.patch_parts as well as future_part.parts: when
  * apply_patches_on_merge applies a patch part during the merge, MergeTreeReadTask::createReaders opens a
  * genuine reader (and IO buffers) for it too, and its columns count towards the output substream estimate
  * exactly like any other source part.
  * The number of on-disk streams of a wide part is taken from its actual substream layout
  * (columns_substreams.txt), so that dynamic substreams of JSON / Dynamic columns are counted correctly
  * instead of being collapsed to a single stream by the default serialization.
  * Multipart object storage (S3 / Azure) write buffers are large and double-buffered, so they are
  * accounted separately, controlled by remote_write_buffer_memories:
  *   - a non-empty set contains the known per-stream sizing of possible destination disks (see
  *     getDiskWriteBufferMemory - background writes take their sizes from the disk configuration,
  *     not from the query/session settings);
  *   - a zero ceiling in that set means a destination disk has no multipart upload
  *     buffers (a local disk, or a remote disk such as HDFS whose writer uses a normal buffer), so the
  *     local per-stream estimate applies even when output_on_remote_disk is true;
  *   - an empty set means the destination disk is not chosen yet, so if output_on_remote_disk is true the
  *     worst case over the S3 / Azure upload settings of the context is used as a
  *     pre-disk-selection guess.
  * Since upload buffers only ever hold data that has already flown through them, their contribution is
  * capped by the data volume of the merge (see the implementation for details).
  * Projection IO is included as well: a projection whose parts are present in every source part is merged
  * by a nested MergeTask over those parts, priced by applying this same estimate recursively, and a
  * projection the merge rebuilds from scratch (a row-reducing merge, a commit-order projection, or
  * materialize_projections_on_merge) is priced as one set of temp-part writer streams plus the read-back
  * of the temporary parts, at the per-stream worst case (a projection expression is not size-monotone,
  * so the merge's input data volume is not a valid cap there).
  * Pass deduplicate / cleanup when the merge was requested with them (OPTIMIZE ... DEDUPLICATE / CLEANUP,
  * or the corresponding flags of a replication log entry): together with the TTL state of the source
  * parts and their lightweight-delete masks they decide, exactly as the merge itself will
  * (merge_may_reduce_rows in MergeTask), whether projections are rebuilt from the merged rows even when
  * some source parts do not have them - a rebuild that would otherwise be priced as "dropped".
  * time_of_merge must be the same timestamp the merge itself will run with (MergeTask's time_of_merge:
  * the selection time stored in MergeMutateSelectedEntry for a non-replicated merge, entry.create_time
  * for a replicated one). The TTL trigger of merge_may_reduce_rows compares the source parts'
  * part_min_ttl against it; pricing against a different clock than the merge executes with would let a
  * merge selected just before a TTL boundary flip to the row-reducing TTL path after its reservation is
  * already fixed.
  * mutations_snapshot must be the pending-mutations snapshot for the source parts, built with the same
  * parameters MergeTask builds its own (see the call sites): a pending, not yet materialized
  * RENAME COLUMN old TO new is applied on-fly at read time, so the merge keeps `new` alive and reads the
  * source parts' `old` while writing `new` - the estimate mirrors that by probing the source parts under
  * the old name (see the pending-rename handling in the implementation). Pass nullptr when the source
  * parts can have no pending on-fly renames (the nested projection-merge recursion does: renaming a
  * column used in a projection is forbidden).
  * A merge reserves this amount up front (see MergeMemoryReservation) so that many merges starting
  * at once - for example right after a mutation - do not all grow their buffers and oversubscribe memory.
  */
/** The default codec of the result part of a merge, resolved like `MergeTask` resolves it
  * (`MergeTreeData::getCompressionCodecForPart`) from the union of the source parts' TTL infos, their
  * total compressed size, the frozen settings snapshot `settings` and `time_of_merge`. Stored in
  * `FutureMergedMutatedPart::merged_part_codec` before the memory of the merge is estimated, it is the
  * codec both the estimate and the merge use.
  */
MergeTreeData::PartCompressionCodec resolveMergedPartCodec(
    const FutureMergedMutatedPart & future_part,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & settings,
    time_t time_of_merge);

UInt64 estimateNeededMemoryForMerge(
    const FutureMergedMutatedPart & future_part,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context,
    const MergeTreeSettings & settings,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    time_t time_of_merge,
    bool output_on_remote_disk,
    const std::vector<DiskWriteBufferMemory> & remote_write_buffer_memories = {},
    bool deduplicate = false,
    bool cleanup = false);

/** The per-stream multipart write buffer memory sizing of a merge's destination disk (see
  * DiskWriteBufferMemory above); both values are 0 for disks whose writer has no multipart upload buffers
  * (a plain local disk, or a remote disk such as HDFS that writes through a normal buffer). Decorator
  * disks (encrypted, read-only) are unwrapped down to the disk they delegate to, so a wrapped S3 / Azure
  * disk reports the same sizes as a bare one. Pass the result into estimateNeededMemoryForMerge as
  * remote_write_buffer_memory once the destination disk is known, so the reservation reflects the disk's
  * own multipart upload sizes rather than the query/session settings that a background writer ignores.
  * Whether the writer may upload parts in parallel is the exception: that comes from the write settings the
  * writer is created with (the merge context's), and a writer without a parallel upload scheduler runs its
  * uploads inline and cannot hold the configured number of detached buffers at once, so pass the same write
  * settings the merge will write with. The disk's supportParallelWrite() is reported alongside them,
  * because it - not the presence of multipart buffers - is what decides whether a vertical merge keeps
  * delayed per-column writers alive.
  */
DiskWriteBufferMemory getDiskWriteBufferMemory(const DiskPtr & disk, const WriteSettings & write_settings);

/** Estimate approximate amount of disk space needed to be free before schedule such merge.
  */
UInt64 estimateAtLeastAvailableSpace(const PartsRange & range);

/** Get maximum total size of parts to do merge, at current moment of time.
  * It depends on number of free threads in background_pool and amount of free space in disk.
  * `respect_min_unreserved_space` keeps the min_unreserved_disk_space_for_merge headroom out of the limit.
  */
UInt64 getMaxSourcePartsBytesForMerge(const MergeTreeData & data, bool respect_min_unreserved_space = true);

/** For explicitly passed size of pool and number of used tasks.
  * This method could be used to calculate threshold depending on number of tasks in replication queue.
  */
UInt64 getMaxSourcePartsBytesForMerge(
    const MergeTreeData & data, size_t max_count, size_t scheduled_tasks_count, bool respect_min_unreserved_space = true);

/** Same as above but with settings specification.
  */
UInt64 getMaxSourcePartsBytesForMerge(
    size_t max_count,
    size_t scheduled_tasks_count,
    size_t max_unreserved_free_space,
    size_t size_lowering_threshold,
    size_t size_limit_at_min_pool_space,
    size_t size_limit_at_max_pool_space);

/** Get maximum total size of parts to do mutation, at current moment of time.
  * It depends only on amount of free space in disk.
  */
UInt64 getMaxSourcePartBytesForMutation(const MergeTreeData & data, String * out_log_comment = nullptr);

/** Get the maximum number of parts to merge at once, so that the fixed memory cost of a merge, proportional to
  * `source parts * columns`, fits the memory limit of the server (see `merge_memory_estimate_per_source_part_column`).
  */
size_t getMaxPartsToMergeAtOnceForMemory(const MergeTreeData & data);
size_t getMaxPartsToMergeAtOnceForMemory(Int64 memory_limit, size_t num_columns, size_t bytes_per_source_part_column);

/** Returns maximal allowed number of rows in part for the storage.
  * If storage has text or vector similarity indexes, the number of rows in part cannot exceed 2^32.
  */
UInt64 getMaxResultPartRowsCount(const MergeTreeData & data);

/** Returns upper bound on number of rows in result part after merge.
  * Actual rows count may be less than this value for special MergeTree storages.
 */
UInt64 estimateResultPartRowsCount(const PartsRange & parts);

};

}
