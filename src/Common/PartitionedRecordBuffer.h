#pragma once

#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <string_view>
#include <vector>

#include <base/defines.h>
#include <base/types.h>
#include <Common/CacheLine.h>

namespace DB
{

/// Owns variable-length records in one chain of chunks per partition. One thread appends records; after
/// `finishAppending`, consumers may read and release distinct partitions concurrently. The caller chooses
/// the record format and partition for each append.
///
/// A partition's chunks double in size from a first chunk up to a cap, both of which the caller chooses: most
/// partitions of a producer stay small, and the first chunks of all partitions form the minimum allocation for their
/// records, while doubling keeps the unused end of a large partition's last chunk proportional to its records.
///
/// The chunks are carved from blocks rather than allocated one by one: chunks past the allocator's small size
/// classes would each take its arena path, whose locks and extent bookkeeping cost more than the records the chunk
/// holds, while a block is one allocation for many chunks. Consecutive partitions share blocks in groups of
/// `partitions_per_group`, chosen by the caller to match the consumption order. A block is freed once all its
/// chunks are released, allowing consumers to reclaim memory without waiting for unrelated groups. A record of more
/// than half the chunk cap is the exception: it gets a chunk of its own size, allocated apart from the blocks, since
/// a capped chunk would hold that record alone and leave up to half of itself unused, which for a partition of such
/// records doubles their memory.
///
/// A group's blocks grow too. Its first block takes the first chunks of its partitions, so those stay the
/// minimum allocation, and each later block is as large as the group's earlier blocks together, up to a cap.
/// The group's total doubles up to the cap and then grows by the cap, so for the same records a group takes
/// no more than blocks of the cap would. `clear` starts every group over from its first block, so a buffer
/// emptied and refilled in rounds holds no more than each round's records need.
class PartitionedRecordBuffer
{
public:
    /// The size of a combining line (see `startCombining`).
    static constexpr size_t combine_line_bytes = 64;
    /// The range of a partition's first chunk. The largest keeps the appends of a dense partition to few chunks, and
    /// the smallest holds a small record or two besides the chunk's header and tail padding.
    static constexpr size_t max_first_chunk_bytes = 2 << 10;
    static constexpr size_t min_first_chunk_bytes = 128;
    /// Padding after the last record permits bounded reads and writes past a record
    /// by vectorized comparison and copy routines.
    static constexpr size_t tail_padding_bytes = 64;
    static_assert(combine_line_bytes <= tail_padding_bytes, "A combining line is copied whole past its records");
    /// The cap that the chunks of a partition double up to, unless the caller chooses another.
    static constexpr size_t default_max_chunk_bytes = 8 << 10;

    /// Both counts must be positive. A final allocation group may contain fewer partitions. The first chunk is
    /// between `min_first_chunk_bytes` and `max_first_chunk_bytes`, and the chunk cap is at least the first chunk.
    PartitionedRecordBuffer(
        size_t num_partitions_,
        size_t partitions_per_group_,
        size_t first_chunk_bytes_ = max_first_chunk_bytes,
        size_t max_chunk_bytes_ = default_max_chunk_bytes);
    ~PartitionedRecordBuffer();

    PartitionedRecordBuffer(const PartitionedRecordBuffer &) = delete;
    PartitionedRecordBuffer & operator=(const PartitionedRecordBuffer &) = delete;

    /// Appends one record of positive `bytes` and returns its storage. A record never straddles two chunks, and
    /// `tail_padding_bytes` of the chunk follow it. A chunk keeps its size in 32 bits, so a record too large for one
    /// throws an exception and leaves the buffer unchanged.
    ALWAYS_INLINE char * append(size_t partition, size_t bytes)
    {
        chassert(bytes > 0);
        Cursor & cursor = cursors[partition];
        if (cursor.remaining < bytes) [[unlikely]]
            startChunk(partition, bytes);
        char * at = cursor.pos;
        cursor.pos += bytes;
        cursor.remaining -= bytes;
        ++cursor.records;
        return at;
    }

    /// Gives back the last record of the partition, of `bytes` bytes, so the next append to the partition
    /// reuses its storage. The caller guarantees that the record is the partition's last and that neither
    /// `finishAppending` nor `clear` came after its append. A record never straddles two chunks, so it lies
    /// in the partition's current chunk, which the rollback can leave empty.
    ALWAYS_INLINE void rollback(size_t partition, size_t bytes);

    /// Prefetches the storage of a later record, whose append can target any partition.
    ALWAYS_INLINE void prefetchAppend(size_t partition) const { __builtin_prefetch(cursors[partition].pos, 1); }

    /// Write-combining of appends of records of one size. With thousands of partitions, consecutive appends write to
    /// thousands of chunks on as many pages, so each append can miss the TLB and the cache, and its store waits for
    /// both. Combined appends write their records to one cache line per partition, in a contiguous array that stays in
    /// the cache, and a full line goes to the partition's chunk with one append of all its records, copied as a whole
    /// line. A record still never straddles two chunks, and `finishAppending` writes the lines that are not full into
    /// the room reserved when they started. `record_bytes` is the size of every record, and `written_bytes` the most
    /// bytes that writing a record stores from its start: the bytes past a record stay in its line. Returns false, and
    /// leaves combining off, where a line would hold fewer than two records. Plain appends that follow combined ones
    /// come after `stopCombining` (or a `startCombining` that changes the record size), so a line's reserved room stays
    /// its own and `finishAppending` allocates nothing; the records of a partition then keep their append order.
    bool startCombining(size_t record_bytes, size_t written_bytes);

    /// Writes the records of the combining lines to their chunks and leaves combining off until the next `startCombining`.
    void stopCombining();

    /// Prefetches the chunk position that the partition's line goes to. The line copied there spans two cache lines.
    /// The position is null while the partition has no chunk, so the addresses are computed as integers: a prefetch of
    /// any address is harmless, but an offset from a null pointer is undefined.
    ALWAYS_INLINE void prefetchCombinedFlush(size_t partition) const
    {
        const uintptr_t to = reinterpret_cast<uintptr_t>(cursors[partition].pos);
        __builtin_prefetch(reinterpret_cast<const char *>(to), 1);
        __builtin_prefetch(reinterpret_cast<const char *>(to + combine_line_bytes - 1), 1);
    }

    /// Combined appends for a loop that keeps their state in locals: the records are written through `char *`, which
    /// may alias any memory whose address escaped, so the members of the buffer would be reloaded after every store.
    /// A line that becomes full prefetches its chunk position, which the next record of the partition copies it to,
    /// typically a round over all the partitions later.
    struct CombiningAppender
    {
        PartitionedRecordBuffer * buffer;
        UInt8 * fill;
        char * lines;
        size_t record_bytes;
        UInt32 records_per_line;

        /// The same with the record size and the records per line of `startCombining` given by a caller that may know
        /// them at compile time.
        [[nodiscard]] ALWAYS_INLINE char * append(size_t partition, size_t record_bytes_, UInt32 records_per_line_) const
        {
            chassert(record_bytes_ == record_bytes && records_per_line_ == records_per_line);
            UInt32 records = fill[partition];
            if (records >= records_per_line_) [[unlikely]]
            {
                buffer->startCombinedLine(partition);
                records = 0;
            }
            fill[partition] = static_cast<UInt8>(records + 1);
            if (records + 1 == records_per_line_)
                buffer->prefetchCombinedFlush(partition);
            return lines + partition * combine_line_bytes + records * record_bytes_;
        }
    };

    /// The records per line of `startCombining` for records of `record_bytes` that write `written_bytes` each.
    static constexpr size_t combinedRecordsPerLine(size_t record_bytes, size_t written_bytes)
    {
        return (combine_line_bytes - written_bytes) / record_bytes + 1;
    }

    /// Requires a successful `startCombining`.
    CombiningAppender combiningAppender()
    {
        return {this, combine_fill.get(), combine_lines, combine_record_bytes, combine_records_per_line};
    }

    /// Records the fill of every partition's last chunk and ends the claims on the blocks being carved, so a block
    /// is freed with its last chunk. Appends may resume after consumers have finished; released partitions
    /// start new chunks, while retained partitions continue from their current positions.
    void finishAppending();

    /// Calls `callback(std::string_view records)` for each chunk of the partition, in append order.
    template <typename Callback>
    void forEachChunk(size_t partition, Callback && callback) const;

    [[nodiscard]] UInt64 recordsOf(size_t partition) const
    {
        UInt64 records = chains[partition].closed_chunk_records + cursors[partition].records;
        if (combine_records_per_line && combine_fill[partition] != combine_line_unreserved)
            records += combine_fill[partition];
        return records;
    }

    /// Releases the partition's chunks and resets its cursor. Consumers may release distinct partitions
    /// concurrently, after `finishAppending`.
    void releasePartition(size_t partition) { releasePartitions(partition, 1); }

    /// Releases the chunks of the `count` consecutive partitions from `first_partition` on, and resets their cursors.
    /// The chunks of consecutive partitions often share blocks, and the chunks of one block give their references back
    /// with one decrement of its counter. Consumers may release distinct partitions concurrently, after
    /// `finishAppending`.
    void releasePartitions(size_t first_partition, size_t count);

    /// Prefetches what `releasePartitions` reads first for the same partitions, for a caller that releases the same
    /// partitions of many buffers in a row.
    ALWAYS_INLINE void prefetchRelease(size_t first_partition, size_t count) const
    {
        const char * chain = reinterpret_cast<const char *>(&chains[first_partition]);
        for (size_t offset = 0; offset < count * sizeof(Chain); offset += CH_CACHE_LINE_SIZE)
            __builtin_prefetch(chain + offset, /*rw=*/1);
        const char * cursor = reinterpret_cast<const char *>(&cursors[first_partition]);
        for (size_t offset = 0; offset < count * sizeof(Cursor); offset += CH_CACHE_LINE_SIZE)
            __builtin_prefetch(cursor + offset, /*rw=*/1);
    }

    /// The total capacity of chunks allocated since construction or `clear`. This counts chunk headers and
    /// padding, excludes unused block capacity, and is not reduced by concurrent partition releases.
    [[nodiscard]] size_t allocatedChunkBytes() const { return allocated_chunk_bytes; }

    /// Releases all records and blocks and resets allocation accounting. Requires exclusive access.
    void clear();

private:
    static constexpr size_t max_block_bytes = 256 << 10;
    /// The blocks whose counters `releasePartitions` prefetches before it decrements them.
    static constexpr size_t release_batch_blocks = 16;
    /// How many partitions ahead `releasePartitions` prefetches the header of a partition's first chunk.
    static constexpr size_t release_prefetch_partitions = 8;
    /// The fill of a line that holds no records and whose partition has no room reserved for one. It exceeds every
    /// records-per-line count.
    static constexpr UInt8 combine_line_unreserved = std::numeric_limits<UInt8>::max();

    struct Block;
    struct ChunkHeader;

    /// The fields updated by every append share a compact header. Each chunk's capacity and record count
    /// fit in 32 bits, so they fit beside the append pointer. The chain holds the count of earlier chunks.
    struct Cursor
    {
        char * pos = nullptr;
        UInt32 remaining = 0;
        UInt32 records = 0;
    };

    /// The cold side of a partition: its chunks, linked through their headers.
    struct Chain
    {
        ChunkHeader * first = nullptr;
        ChunkHeader * last = nullptr;
        UInt64 closed_chunk_records = 0;
    };

    /// The position and remaining capacity in one allocation group's current block, and the total size of
    /// the group's blocks since construction or `clear`.
    struct Carver
    {
        char * pos = nullptr;
        size_t remaining = 0;
        Block * block = nullptr;
        size_t allocated_block_bytes = 0;
    };

    /// The cold path of `append`: closes the partition's current chunk and starts one that holds `bytes`.
    NO_INLINE void startChunk(size_t partition, size_t bytes);

    /// Appends the records of the partition's combining line to its chunk. The chunk holds `tail_padding_bytes` past
    /// them, so the line is copied whole.
    ALWAYS_INLINE void flushCombined(size_t partition)
    {
        const UInt32 fill = combine_fill[partition];
        chassert(fill > 0 && fill <= combine_records_per_line);
        char * to = append(partition, fill * combine_record_bytes);
        memcpy(to, combine_lines + partition * combine_line_bytes, combine_line_bytes);
        cursors[partition].records += fill - 1;
        combine_fill[partition] = combine_line_unreserved;
    }

    /// Writes every line that holds records to its chunk.
    void flushAllCombined();

    /// Writes the partition's full line to its chunk, if it holds one, and makes room in the chunk for the next line.
    NO_INLINE void startCombinedLine(size_t partition);

    /// Gives back `references` references to `block`: that of its carver, or those of chunks carved from it. The block
    /// is freed with its last reference, and then leaves `live_allocations`.
    void releaseBlock(Block * block, UInt32 references = 1);

    /// Ends the claims on the blocks being carved, so each block is freed with its last chunk. The groups
    /// keep their totals: appends resumed after `finishAppending` continue the growth of their blocks.
    void releaseCurrentBlocks();

    /// The size of the group's next block: the first takes the first chunks of the group's partitions, and
    /// each later one is as large as the group's blocks together, up to the cap.
    [[nodiscard]] size_t nextBlockBytes(size_t group) const;

    const size_t num_partitions;
    const size_t partitions_per_group;
    const size_t first_chunk_bytes;
    const size_t max_chunk_bytes;
    std::unique_ptr<Cursor[]> cursors;
    std::unique_ptr<Chain[]> chains;
    std::vector<Carver> carvers;
    size_t allocated_chunk_bytes = 0;
    /// The combining lines (see `startCombining`): `combine_lines` is aligned to a cache line within `combine_storage`,
    /// and `combine_fill` counts the records in each partition's line.
    size_t combine_record_bytes = 0;
    UInt8 combine_records_per_line = 0;
    std::unique_ptr<UInt8[]> combine_fill;
    std::unique_ptr<char[]> combine_storage;
    char * combine_lines = nullptr;
    /// The blocks and the chunks allocated on their own that are not freed yet. The appending thread counts each one
    /// where it allocates it, and whoever frees one counts it out: a consumer does for a block when it releases the
    /// last chunk of the block, which happens once per block rather than once per partition. `clear` skips its walk
    /// over the partitions when none is left.
    std::atomic<size_t> live_allocations{0};
};

/// The head of every chunk: the next chunk of the partition, the block it was carved from (null for a chunk
/// allocated on its own), and how many of its bytes hold records. The records follow it.
struct PartitionedRecordBuffer::ChunkHeader
{
    ChunkHeader * next;
    Block * block;
    UInt32 used;
    UInt32 capacity;

    char * records() { return reinterpret_cast<char *>(this) + sizeof(ChunkHeader); }
    [[nodiscard]] const char * records() const { return reinterpret_cast<const char *>(this) + sizeof(ChunkHeader); }
};

inline void PartitionedRecordBuffer::rollback(size_t partition, size_t bytes)
{
    Cursor & cursor = cursors[partition];
    chassert(cursor.records > 0 && bytes <= static_cast<size_t>(cursor.pos - chains[partition].last->records()));
    cursor.pos -= bytes;
    cursor.remaining += static_cast<UInt32>(bytes);
    --cursor.records;
}

template <typename Callback>
void PartitionedRecordBuffer::forEachChunk(size_t partition, Callback && callback) const
{
    for (const ChunkHeader * chunk = chains[partition].first; chunk; chunk = chunk->next)
        callback(std::string_view(chunk->records(), chunk->used));
}

}
