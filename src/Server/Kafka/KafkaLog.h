#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Server/Kafka/KafkaTable.h>

#include <boost/noncopyable.hpp>

#include <atomic>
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
        /// There is nothing from the offset on. A `Waiter` learns about the next record.
        bool at_end = false;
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

    /// Learns about records of its keys that appear after it got them.
    class Waiter : boost::noncopyable
    {
    public:
        explicit Waiter(KafkaLog & log_) : log(log_) { }
        ~Waiter();
        void add(const VectorWithMemoryTracking<KafkaKey> & added);
        void remove(const KafkaKey & key);
        /// Returns false on timeout.
        bool wait(Clock::time_point deadline);
        /// The keys with new records since the last call, some of them repeatedly. Nothing if it can be any key.
        std::optional<VectorWithMemoryTracking<KafkaKey>> takeChanged();

    private:
        friend class KafkaLog;
        /// Requires the mutex.
        void signal(const KafkaKey * key);

        KafkaLog & log;
        SetWithMemoryTracking<KafkaKey> keys;
        std::condition_variable condition;
        bool signaled = false;
        bool any_changed = false;
        VectorWithMemoryTracking<KafkaKey> changed;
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
    /// A position before all records that were not removed before `since`. Not the exact one of this partition, but it takes no query.
    Int64 currentStart(Session & session, const KafkaKey & key, Clock::time_point since);
    /// A position after all records that this replica has, and before all later ones. Does not read the history, so it can be higher
    /// than the end of the bounds.
    Int64 currentEnd(Session & session, const KafkaKey & key, Clock::time_point since);
    /// After this the end of the bounds covers everything that any server has confirmed before `since`. Throws if this replica is too far behind.
    void waitForConfirmed(Session & session, const KafkaKey & key, Clock::time_point since);
    /// Whole record batches from the one that contains `offset`. The first one may exceed the budget if `allow_oversized`.
    /// The end of the bounds is an upper estimate until the first record appears.
    /// If it finds the partition in `history`, it does not run a query. It returns nothing if only others have records there, then ask again.
    Slice read(
        Session & session, const KafkaKey & key, Int64 offset, size_t budget, bool allow_oversized, Clock::time_point since, History * history = nullptr);
    /// Reads all positions that are not in the buffer together, about `budget` bytes. Either there are records, or no position has any.
    std::shared_ptr<History> readHistory(Session & session, const VectorWithMemoryTracking<Position> & positions, size_t budget, Clock::time_point since);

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
        /// `first` is not older than that.
        Clock::time_point start_checked;
        /// Not to look too often while consumers read from the buffer.
        Clock::time_point last_start_check;
        Int64 done = -1;
        /// The buffer has all records from this offset on. So a partition without any batches there has no records after it.
        Int64 buffered_from = 0;
    };

    /// The state of partitions that nobody waits for and that have nothing in the buffer can be forgotten at any time.
    struct Partition
    {
        String bucket;
        /// All records up to this block were in the table when this was created.
        Int64 start = -1;
        /// The batches have every record from here on, so a consumer at this position or a later one has not missed any.
        Int64 history_end = 0;
        DequeWithMemoryTracking<Batch> batches;
        /// How much of the bucket to read for one fetch of history. Adapts to the share of this partition in it.
        size_t history_window = min_history_window;
        /// There are no records from this offset up to this block, exclusive. A later search goes on from there.
        std::pair<Int64, Int64> searched{-1, -1};
        /// Of the records that went through the buffer.
        std::optional<Bounds> followed;
        /// Of the records in blocks up to `start`. An empty range if there are none.
        std::optional<Bounds> stored;
        VectorWithMemoryTracking<Waiter *> waiters;
    };

    static constexpr size_t min_history_window = 1 << 20;
    static constexpr size_t max_history_window = 64 << 20;

    using KeyedBatches = VectorWithMemoryTracking<std::pair<KafkaKey, Batch>>;

    static constexpr size_t max_buffer_bytes = 64 << 20;
    /// Of partitions that can be forgotten. A table can have many more partitions, almost all of them idle.
    static constexpr size_t max_idle_partitions = 1 << 18;
    static constexpr size_t max_read_bytes = 64 << 20;
    static constexpr size_t max_history_rows = 16384;
    /// A query has a condition for each topic, or a common one for all if there are more.
    static constexpr size_t max_history_topics = 16;
    static constexpr std::ptrdiff_t max_history_reads = 16;

    void run();
    void follow();
    /// Returns the last block that does not go through the buffer.
    Int64 addBucket(const String & name, Int64 beginning, const BlockRanges & gaps, Int64 safe_block);
    /// Where the next record of an empty bucket goes at the earliest. Requires the mutex.
    Int64 nextBlock(const String & bucket) const;
    /// Requires the mutex. Looks at a limited number of partitions.
    void forgetIdlePartitions();
    void append(const String & bucket, Int64 done, KeyedBatches batches);
    void reset();
    void wakeAll();
    /// The reference is valid until the next call.
    Partition & getPartition(const KafkaKey & key, const String & bucket);
    /// Returns the generation of the state.
    UInt64 checkReadable(Session & session, Clock::time_point since);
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

    /// The table is only partitioned by day, so all partitions have the same bucket.
    std::atomic<bool> has_single_bucket = false;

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
    /// Where `forgetIdlePartitions` goes on.
    KafkaKey next_to_forget;
    /// Partitions of the buffered batches, oldest first.
    DequeWithMemoryTracking<KafkaKey> eviction_order;
    size_t buffer_bytes = 0;

    /// Replay of history must not crowd out inserts and ordinary queries.
    void acquireHistoryRead();
    std::counting_semaphore<> history_reads{max_history_reads};

    ThreadFromGlobalPool follower;
};
}
