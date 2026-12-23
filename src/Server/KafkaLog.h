#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Server/KafkaTable.h>

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <semaphore>

namespace DB
{
class KafkaBlocks;
class Session;

/// The ordered view of the table on this replica, shared by all connections of a listener.
///
/// All blocks here are positions in a bucket, see `KafkaPartitionId`.
///
/// It rests on one number per bucket, the safe block: each block up to it is stored on this replica or can never appear.
/// It comes from the same promotion of cursors as `STREAM` queries. A single follower reads each newly safe block once
/// and encodes it into a bounded buffer. Older offsets are read with ordinary SQL below the same block.
///
/// A replica can still lose a part that it had, so each read pins the parts that it reads and proves that they are complete.
///
/// The state is disposable. After any error it is rebuilt from the table without reading history, and until then consumers
/// wait or get a retriable error.
class KafkaLog
{
public:
    using Clock = std::chrono::steady_clock;

    struct Bounds
    {
        Int64 first = 0;
        Int64 end = 0; /// Exclusive.
    };

    struct Slice
    {
        /// The offset is below the first block or above the last one of all replicas.
        bool out_of_range = false;
        Bounds bounds;
        StringWithMemoryTracking records;
    };

    struct Position
    {
        KafkaKey key;
        Int64 offset;
        size_t budget;
    };

    /// Older records of several partitions, for the calls of `read` that follow.
    class History;

    /// Learns about records of the given keys that appear after its creation.
    class Waiter
    {
    public:
        Waiter(KafkaLog & log_, VectorWithMemoryTracking<KafkaKey> keys_);
        ~Waiter();
        /// Returns false on timeout.
        bool wait(Clock::time_point deadline);

    private:
        friend class KafkaLog;
        KafkaLog & log;
        const VectorWithMemoryTracking<KafkaKey> keys;
        std::condition_variable changed;
        bool signaled = false;
    };

    KafkaLog(ContextPtr global_context_, const KafkaEndpoint & endpoint_);
    ~KafkaLog();

    /// Starts to follow the table on the first call.
    void start();

    /// Stops following and wakes everyone who waits. Only one thread at a time may call it.
    void stop();

    String bucketOf(const KafkaKey & key);

    /// Exact bounds. Reads the history of the partition on the first call.
    Bounds bounds(Session & session, const KafkaKey & key, Clock::time_point since);
    /// After this the end of the bounds covers everything that any server has confirmed before `since`. Throws if this replica is too far behind.
    void waitForConfirmed(Session & session, const KafkaKey & key, Clock::time_point since);
    /// Whole record batches from the one that contains `offset`. The first one may exceed the budget if `allow_oversized`.
    /// The end of the bounds is an upper estimate until the first record appears.
    /// If it finds the partition in `history`, it does not run a query. It returns nothing if only others have records there, then ask again.
    Slice read(
        Session & session, const KafkaKey & key, Int64 offset, size_t budget, bool allow_oversized, Clock::time_point since, History * history = nullptr);
    /// Reads all positions that are not in the buffer together, about `budget` bytes. Either there are records, or no position has any.
    std::shared_ptr<History> readHistory(Session & session, const VectorWithMemoryTracking<Position> & positions, size_t budget);

private:
    struct Batch
    {
        Int64 base;
        Int64 last;
        std::shared_ptr<const String> bytes;
    };

    struct Bucket
    {
        /// There was never anything before.
        Int64 beginning = 0;
        /// Earlier blocks were removed, or never existed.
        Int64 first = 0;
        /// The part that has it.
        String first_part;
        Clock::time_point start_checked;
        /// Later blocks go through the buffer.
        Int64 start = -1;
        Int64 done = -1;
    };

    struct Partition
    {
        String bucket;
        /// The batches have every record from here on, so a consumer at this position or a later one has not missed any.
        Int64 history_end = 0;
        DequeWithMemoryTracking<Batch> batches;
        /// How much of the bucket to read for one fetch of history. Adapts to the share of this partition in it.
        size_t history_window = min_history_window;
        /// There are no records from this offset up to this block, exclusive. A later search goes on from there.
        std::pair<Int64, Int64> searched{-1, -1};
        /// Of the records that went through the buffer.
        std::optional<Bounds> followed;
        /// Of the records in blocks up to `Bucket::start`. An empty range if there are none.
        std::optional<Bounds> stored;
        VectorWithMemoryTracking<Waiter *> waiters;
    };

    static constexpr size_t min_history_window = 1 << 20;
    static constexpr size_t max_history_window = 64 << 20;

    using KeyedBatches = VectorWithMemoryTracking<std::pair<KafkaKey, Batch>>;

    static constexpr size_t max_buffer_bytes = 64 << 20;
    static constexpr size_t max_read_bytes = 64 << 20;
    static constexpr size_t max_history_rows = 16384;
    static constexpr std::ptrdiff_t max_history_reads = 16;

    void run();
    void follow();
    /// Returns the last block that does not go through the buffer.
    Int64 addBucket(const String & name, Int64 beginning, const BlockRanges & gaps, Int64 safe_block);
    /// Where the next record of an empty bucket goes at the earliest. Requires the mutex.
    Int64 nextBlock(const String & bucket) const;
    void append(const String & bucket, Int64 done, KeyedBatches batches);
    void reset();
    void wakeAll();
    Partition & getPartition(const KafkaKey & key, const String & bucket);
    /// Returns the generation of the state.
    UInt64 checkReadable(Session & session);
    /// Throws if the state was reset since `checkReadable`. Call it after each lock, before using the state.
    void checkGeneration(UInt64 expected) const;
    /// `block` is not here. If it was removed for good, remembers that in the gaps. Returns false if it can appear again.
    bool closeHole(KafkaBlocks & updates, const String & bucket, Int64 block, Int64 last);
    /// The same for a reader. Throws if the block can appear again.
    void resolveHole(UInt64 expected, const String & bucket, Int64 block);
    /// Notices that the oldest records were removed.
    void advanceStart(UInt64 expected, const String & bucket);
    /// Requires the mutex.
    void setStart(Bucket & position, const String & bucket, Int64 block);
    /// Whether records from `offset` on were removed, as far as it is known.
    static bool isRemoved(const Partition & partition, const Bucket & position, Int64 offset);
    /// All blocks that can never appear. Requires the mutex.
    BlockRanges gapsOf(const String & bucket) const;
    /// All parts were removed. Block numbers continue when there are new ones.
    void removeBucket(const String & name);
    /// Of any replica, -1 if there are none. The answer is not older than `since`.
    Int64 highestBlock(const String & bucket, Clock::time_point since);
    /// Batches in offset order within a partition.
    /// Reads the pinned blocks from `first_block` on.
    KeyedBatches readBatches(
        ContextMutablePtr query_context, const KafkaPin & pin, Int64 first_block, const String & condition, size_t limit, bool limit_by_key = false) const;
    struct Search;
    void searchBucket(UInt64 expected, const String & bucket, const BlockRanges & gaps, VectorWithMemoryTracking<Search *> searches, size_t budget);

    const ContextPtr global_context;
    const KafkaEndpoint & endpoint;

    std::mutex mutex;
    /// The state became ready, or the listener stops.
    std::condition_variable state_changed;
    bool stopped = false;
    /// Counts the calls of `reset`.
    UInt64 generation = 0;
    UUID table_uuid;
    /// The highest blocks seen in this table. Kept by `reset`, because block numbers continue after a `TRUNCATE`.
    MapWithMemoryTracking<String, Int64> seen_blocks;
    /// Empty while there is no state.
    std::shared_ptr<KafkaBlocks> subscription;
    MapWithMemoryTracking<String, Int64> highest_blocks;
    Clock::time_point highest_blocks_time;
    MapWithMemoryTracking<String, Bucket> buckets;
    MapWithMemoryTracking<KafkaKey, String> bucket_names;
    MapWithMemoryTracking<KafkaKey, Partition> partitions;
    /// Partitions of the buffered batches, oldest first.
    DequeWithMemoryTracking<KafkaKey> eviction_order;
    size_t buffer_bytes = 0;

    /// Replay of history must not crowd out inserts and ordinary queries.
    void acquireHistoryRead();
    std::counting_semaphore<> history_reads{max_history_reads};

    ThreadFromGlobalPool follower;
};
}
