#pragma once

#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <string_view>

#include <absl/functional/function_ref.h>
#include <base/types.h>
#include <Common/PaddedSpan.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/TemporaryDataOnDisk.h>

namespace DB
{

class PartitionedRecordBuffer;

struct SpilledGroupStream
{
    ReadBuffer & in;
    size_t size;
};

/// Each nonempty partition has one stream for the staged rows and table groups of all producers.
/// The producers append under the partition's lock until the finish barrier. The merge then reads
/// each partition sequentially, twice if it ranks the groups by count first.
class AdaptiveSpillStreams
{
public:
    /// What a block of the stream of a partition holds.
    enum class BlockKind : UInt8
    {
        /// The staged records of a producer, in the format of `visitStagedRecordFormat`.
        StagedRecords,
        /// The groups of a producer's table, in the format of `SpilledGroupRecord`.
        Groups,
        /// The group of the NULL key that a producer's table keeps in a slot of its own (see
        /// `keeps_null_key_slot`). The key has no hash, so every table writes it to partition 0. The block has
        /// one record, which is the states of the group alone (see `SpilledGroupStatesField`).
        NullGroup,
    };

    class Writer;

    /// A sequence of blocks, each containing a kind, a byte count and the records.
    class PartitionStream
    {
    public:
        /// Reads the stream back in the order in which it was written and calls `callback` with the
        /// records of each block in a padded buffer like a chunk's. Every block comes in the same buffer, which the
        /// next block overwrites, so the records are valid only during the call. Stops and returns false if
        /// `callback` returns false. The stream stays, so a merge unit that passes over its records twice can
        /// read it again. Only the task that merges the partition calls this and releases the stream.
        /// For a streamed group, the records hold its key and rank and the last argument reads its states.
        /// The callback may skip them, for example while counting groups.
        [[nodiscard]] bool readBack(
            absl::FunctionRef<bool(BlockKind, PaddedSpan<const char>, SpilledGroupStream *)> callback, ThreadPool * read_ahead);

        /// The records of the stream, which the merge counts before it reads them back.
        [[nodiscard]] size_t recordCount() const { return record_count; }

        /// The bytes of large states available to deserialize on the pool.
        [[nodiscard]] size_t largeStateBytes() const { return large_state_bytes; }

        /// Removes the stream, read back or not.
        void release() { stream.reset(); }

    private:
        friend class Writer;

        /// Serializes the producers' appends and the creation of the stream.
        std::mutex mutex;
        std::unique_ptr<TemporaryDataBuffer> stream;
        /// A failed write cancels the stream and may leave a partial block in it.
        std::exception_ptr write_failure;
        size_t record_count = 0;
        size_t large_state_bytes = 0;
        /// A producer learns the length only after writing the group. One entry per group over 1 MiB
        /// lets the reader budget its batch without seeking back to a length field in the file.
        VectorWithMemoryTracking<size_t> streamed_sizes;
    };

    /// One write to disk: of the staged records of a buffer, or of a table. On a temporary volume every append
    /// goes to a disk that has room for the rest of the write and keeps `min_free_disk_space` bytes free, as the
    /// file of an ordinary spill does. A stream that the write creates goes to a disk with that room, and an
    /// append to an existing stream checks the disk of its file. The write checks each disk once, because the
    /// first check covers the later appends to the disk. An append throws `NOT_ENOUGH_SPACE` when there is no
    /// room.
    class Writer
    {
    public:
        /// `bytes` is the size of what the write puts on disk, or a bound of it.
        Writer(AdaptiveSpillStreams & streams_, size_t bytes, size_t min_free_disk_space_);

        /// Appends the chunks of `partition` as one block and returns the number of bytes in its records.
        /// Producers may append concurrently. After a failed write, further appends to the same stream
        /// rethrow that failure.
        size_t appendStagedRecords(size_t partition, const PartitionedRecordBuffer & records);

        /// Appends one contiguous block of table groups and returns the number of bytes in its records.
        /// `large_state_bytes` counts the serialized bytes of the states marked for parallel deserialization.
        size_t appendGroups(size_t partition, BlockKind kind, std::string_view records, size_t groups, size_t large_state_bytes);

        /// A group that outgrows the writer's buffer occupies a block of its own. The writer holds
        /// the partition lock from the header through the last byte of the states.
        WriteBuffer & startStreamedGroup(size_t partition, BlockKind kind, std::string_view header);
        size_t finishStreamedGroup();
        void failStreamedGroup();

    private:
        size_t appendBlock(
            size_t partition, BlockKind kind, UInt64 bytes, size_t count, size_t large_state_bytes,
            absl::FunctionRef<void(WriteBuffer &)> write_records);

        TemporaryDataBuffer & open(PartitionStream & partition);

        AdaptiveSpillStreams & streams;
        const size_t min_free_disk_space;

        /// The bytes that the write has still to put on disk. What it wrote before already took its space.
        size_t unwritten_bytes;
        TemporaryAppendSpaceCheck space_check;

        std::unique_lock<std::mutex> group_lock;
        PartitionStream * streamed = nullptr;
        size_t group_begin = 0;
        size_t header_size = 0;
    };

    /// Without `tmp_data` the aggregation cannot write to disk, and a `Writer` throws.
    AdaptiveSpillStreams(
        size_t partitions, const TemporaryDataOnDiskScopePtr & tmp_data, size_t max_bytes_before_external_group_by);

    /// Whether some producer has started to write.
    [[nodiscard]] bool hasSpilled() const { return has_spilled.load(std::memory_order_relaxed); }

    PartitionStream & ofPartition(size_t partition) { return partition_streams[partition]; }

    /// The bytes of the large states of all the partitions.
    [[nodiscard]] size_t largeStateBytes() const;

private:
    const TemporaryDataOnDiskScopePtr partition_scope;

    /// One per partition of the layout.
    VectorWithMemoryTracking<PartitionStream> partition_streams;

    std::atomic<bool> has_spilled = false;
};

}
