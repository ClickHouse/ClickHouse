#pragma once

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <base/unaligned.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <span>

/// The build of a hash join whose tables have a build slot per bucket, see `BuildSlots`.
///
/// A record is the key and the row reference of a right row. A partition is the records whose keys belong to one bucket
/// of the table of one `ON` clause. The workers of a round take the waiting blocks one at a time. A worker copies the
/// records of its block into one buffer per partition, and appends the buffers to the queues of the partitions. Between
/// blocks, and while the queued records are at their memory limit, a worker takes a partition that has queued records
/// and no writer, and inserts those records into the bucket. So a bucket has one writer at a time, and no worker waits
/// for a bucket while another partition has records to insert. A block gives up its key columns once it is scattered,
/// unless its records point into them, as the records of string keys and of `ASOF` do.
namespace DB::JoinPartitionedBuild
{

struct BuildTask;
struct SharedBuild;

/// What a record tells about the row of its key. A set needs only the block number, and only when the join keeps the
/// blocks that brought new keys.
enum class Locator : uint8_t
{
    Row,
    Block,
    None,
};

template <typename Maps, typename Func>
decltype(auto) withLocator(bool keeps_set_blocks, Func && f)
{
    if constexpr (std::is_same_v<Maps, HashJoin::MapsSet>)
        return keeps_set_blocks ? f.template operator()<Locator::Block>() : f.template operator()<Locator::None>();
    else
        return f.template operator()<Locator::Row>();
}

/// One row in a buffer. The buffers hold the records unaligned, `bytes` apart, with only the fields that the map needs.
template <typename Key, bool asof, Locator locator>
struct KeyAndRowRef
{
    static constexpr bool string_key = std::is_same_v<Key, std::string_view>;
    static constexpr size_t row_bytes = locator == Locator::Row ? 2 * sizeof(UInt32) : locator == Locator::None ? 0 : sizeof(UInt32);
    static constexpr size_t hash_offset = sizeof(Key) + row_bytes;
    static constexpr size_t asof_offset = hash_offset + (string_key ? sizeof(size_t) : 0);
    static constexpr size_t bytes = asof_offset + (asof ? sizeof(const IColumn *) : 0);

    Key key;
    UInt32 block_no = 0;
    UInt32 row_no = 0;
    /// The hash of a string key, which the first pass over the block has computed to find the bucket.
    size_t hash = 0;
    const IColumn * asof_column = nullptr;

    ALWAYS_INLINE void write(char * dst) const
    {
        unalignedStore<Key>(dst, key);
        if constexpr (locator != Locator::None)
            unalignedStore<UInt32>(dst + sizeof(Key), block_no);
        if constexpr (locator == Locator::Row)
            unalignedStore<UInt32>(dst + sizeof(Key) + sizeof(UInt32), row_no);
        if constexpr (string_key)
            unalignedStore<size_t>(dst + hash_offset, hash);
        if constexpr (asof)
            unalignedStore<const IColumn *>(dst + asof_offset, asof_column);
    }

    static ALWAYS_INLINE KeyAndRowRef read(const char * src)
    {
        KeyAndRowRef record{.key = unalignedLoad<Key>(src)};
        if constexpr (locator != Locator::None)
            record.block_no = unalignedLoad<UInt32>(src + sizeof(Key));
        if constexpr (locator == Locator::Row)
            record.row_no = unalignedLoad<UInt32>(src + sizeof(Key) + sizeof(UInt32));
        if constexpr (string_key)
            record.hash = unalignedLoad<size_t>(src + hash_offset);
        if constexpr (asof)
            record.asof_column = unalignedLoad<const IColumn *>(src + asof_offset);
        return record;
    }
};

/// The records that one block gave to one partition. The records follow the header.
struct Buffer
{
    Buffer * next;
    UInt32 row_count;

    char * data() noexcept { return reinterpret_cast<char *>(this + 1); }
};

struct Layout
{
    /// The partitions of one clause: the buckets of a table.
    size_t partition_count;
    size_t record_bytes;

    [[nodiscard]] size_t bufferBytes(size_t rows) const { return sizeof(Buffer) + rows * record_bytes; }
    /// The most that the buffers of a block of `rows` rows take for one clause.
    [[nodiscard]] size_t maxOutputBytes(size_t rows) const
    {
        return rows * record_bytes + std::min(rows, partition_count) * sizeof(Buffer);
    }
};

/// `keeps_set_blocks`: whether a join with set maps keeps the blocks that brought new keys.
Layout layoutOf(const HashJoinTable & table, bool keeps_set_blocks);

/// A waiting block of the round, with the clauses of its `HashJoin::WaitingBlock`.
struct InputBlock
{
    std::span<const JoinOnKeyColumns> clauses;
    UInt32 block_no;
};

/// Where the workers of a round wait for records to insert or for room to queue more. The join owns it, so that a
/// cancellation can wake the workers before it waits for them to leave.
struct Wakeup
{
    std::atomic<unsigned> waiting_workers{0};
    std::mutex mutex;
    std::condition_variable work_or_space_available;

    /// Call after a sequentially consistent write to an atomic that the waiting workers check.
    void notify();
    /// Call after any other change that the waiting workers check, such as a stop flag written with a relaxed order.
    void notifyAfterAnyChange();
};

/// The records of a partition that their writer has taken from the queue. The writer frees the buffers after it has
/// inserted every record. If it leaves them, the insert has failed, and the destructor stops the build.
struct PartitionToInsert
{
    SharedBuild & build;
    /// The queue: `clause * partition_count + bucket`.
    size_t index;
    Buffer * first;
    size_t rows;

    PartitionToInsert(SharedBuild & build_, size_t index_, Buffer * first_, size_t rows_) noexcept
        : build(build_)
        , index(index_)
        , first(first_)
        , rows(rows_)
    {
    }
    PartitionToInsert(const PartitionToInsert &) = delete;
    ~PartitionToInsert();
};

/// The workers append to a queue while its writer inserts the records it took before.
struct PartitionQueue
{
    Buffer * first{};
    Buffer * last{};
    size_t rows{};
    bool has_writer{};

    void append(Buffer * buffer) noexcept;
};

/// Guards the queues of a group of partitions. Each worker looks for a partition in its own group first.
struct alignas(64) QueueLock
{
    std::mutex mutex;
};

/// What the workers of a round share.
struct SharedBuild
{
    /// `output_capacity` bounds the bytes of the buffers that are queued or being filled. It must cover the buffers of
    /// any one block. `tracks_referenced_blocks`: whether the writers mark the blocks that the maps refer to.
    SharedBuild(
        const Layout & layout_,
        size_t workers,
        size_t clauses,
        VectorWithMemoryTracking<InputBlock> blocks_,
        size_t output_capacity_,
        bool tracks_referenced_blocks,
        const std::atomic<bool> & cancelled_,
        Wakeup & wakeup_);
    ~SharedBuild();

    const Layout layout;
    /// The number of queue locks. More workers than that may run.
    const size_t worker_count;
    const size_t output_capacity;
    /// One queue per partition, the queues of a clause together.
    VectorWithMemoryTracking<PartitionQueue> queues;
    VectorWithMemoryTracking<QueueLock> queue_locks;
    /// Whether a queue of the group has records and no writer.
    VectorWithMemoryTracking<std::atomic<bool>> queue_ready;

    const VectorWithMemoryTracking<InputBlock> blocks;
    UInt32 first_block_no = 0;
    /// A flag per block number from `first_block_no` on. Empty when the writers do not mark the blocks.
    VectorWithMemoryTracking<UInt8> referenced_blocks;
    std::atomic<size_t> next_block{0};
    /// The blocks whose buffers are not all in the queues yet.
    std::atomic<size_t> unpublished_blocks;
    std::atomic<size_t> available_output_bytes;
    std::atomic<bool> stop_requested{false};
    const std::atomic<bool> & cancelled;
    Wakeup & wakeup;

    [[nodiscard]] bool stopped() const noexcept { return stop_requested.load() || cancelled.load(std::memory_order_relaxed); }
    /// Makes every worker leave without finishing. A writer calls it before it frees records that it has not inserted.
    void stop() noexcept;
    /// Whether every record of every block is inserted. A worker may finish the blocks if it then sees `!stopped`.
    [[nodiscard]] bool finished() const noexcept;
    /// Whether the maps may refer to the block. Call it when `finished`.
    [[nodiscard]] bool isReferenced(UInt32 block_no) const;

    [[nodiscard]] size_t outputBytes(const InputBlock & block) const;
    bool tryReserveOutput(size_t bytes) noexcept;
    void releaseOutput(size_t bytes) noexcept;
    void freeBuffers(Buffer *& first) noexcept;
    void publishBlock();
    [[nodiscard]] bool hasReadyPartition() const;
    /// Waits for a partition to take. False when there will be none: the build is `finished` or `stopped`.
    bool waitForMorePartitions();
    [[nodiscard]] size_t lockFor(size_t queue) const noexcept { return queue % layout.partition_count % worker_count; }
    void markReadyAndUnlock(size_t lock_index, std::unique_lock<std::mutex> lock);
};

enum class Result : uint8_t
{
    /// Every record of every block is inserted, and no worker inserts any more.
    Complete,
    /// A bucket refused to grow, the round has no room for an arena chunk, or the spill budget ran out.
    Refused,
    /// Another worker has stopped the build, or the query is cancelled.
    Stopped,
};

struct BuildWorker
{
    BuildWorker(SharedBuild & build_, size_t worker_index);
    ~BuildWorker();

    SharedBuild & build;
    /// The group of queues where this worker looks for a partition first.
    size_t home_lock;
    size_t start_search_at;
    /// What is left of the output bytes reserved for the block being scattered.
    size_t reserved_output_bytes = 0;

    /// Per partition of one clause of the block being scattered.
    VectorWithMemoryTracking<UInt32> rows_per_partition;
    VectorWithMemoryTracking<char *> cursors;
    VectorWithMemoryTracking<Buffer *> destinations;
    /// Per queue lock: whether `destinations` has a buffer for its group.
    VectorWithMemoryTracking<UInt8> has_destinations;

    struct Operations
    {
        virtual ~Operations() = default;
        /// Copies the records of every clause of the block into buffers and publishes them.
        virtual void scatter(BuildWorker & worker, const InputBlock & block) = 0;
        /// False when the round refuses the growth of the bucket or of the arena.
        virtual bool insert(const PartitionToInsert & partition) = 0;
    };

    Result run(const BuildTask & task, Operations & operations);
    /// Allocates a buffer for each partition with a nonzero `rows_per_partition`, out of the reserved output bytes.
    void allocateDestinations();
    /// Appends the buffers to the queues of `clause`.
    void publishDestinations(size_t clause);

private:
    const InputBlock * claimInput();
    [[nodiscard]] std::optional<size_t> chooseQueueLock() const;
    std::optional<PartitionToInsert> takeReadyPartition();
    void waitForSpaceOrPartition(size_t bytes_needed);
};

struct InsertSettings
{
    bool any_take_last_row;
    bool enable_software_prefetch;
    std::optional<TypeIndex> asof_type;
    ASOFJoinInequality asof_inequality;
};

/// One worker of a round.
struct BuildTask
{
    BuildTask(HashJoin & join_, HashJoin::BuildRound & round_, size_t worker);

    HashJoin & join;
    HashJoin::BuildRound & round;
    SharedBuild & build;
    /// The arena of the worker. The tables of all the clauses share it.
    HashJoinTable::WorkerMemory memory;
    InsertSettings settings;
    size_t worker_index;
    bool all_values_unique = true;

    /// Scatters blocks and inserts records until the build is over.
    Result run();

    /// Checks the time limit of the query.
    void checkBeforeInsert() const;
    /// Drops the key columns of a scattered block and gives their memory back to the join.
    void releaseKeyColumns(const InputBlock & input) const;
    /// Whether a checked round has used up the spill budget.
    [[nodiscard]] bool exhausted() const;

private:
    [[nodiscard]] HashJoinTable & table(size_t clause) const;

    template <typename Maps>
    Result runWithMaps();

    template <HashJoin::Type type, typename Maps, Locator locator>
    Result runTyped();
};

}
