#pragma once

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <base/unaligned.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <optional>
#include <span>

namespace DB::JoinPartitionedBuild
{

struct BuildTask;
struct SharedBuild;

/// Scattered string views borrow the input columns until all partitions finish inserting.
struct InputBlock
{
    const UnorderedMapWithMemoryTracking<String, ColumnPtr> & key_columns;
    const VectorWithMemoryTracking<JoinCommon::JoinMask> & join_masks;
    const ScatteredBlock::Selector & selector;
    UInt32 block_no;
    bool skipped_null_key = false;
};

/// Both scatter passes cover the same whole blocks.
struct InputBatch
{
    std::span<InputBlock> blocks;
    size_t rows{};
    size_t source_rows{};
    size_t reserved_output_bytes{};
};

/// `keys`, `partitions` and `hashes` point into arrays shared by the blocks of this batch.
template <typename KeyGetter, typename Key>
struct BlockKeys
{
    static constexpr bool prepared = PreparedKeyGetter<KeyGetter> || DB::detail::PacksKeysIntoBlob<KeyGetter>;
    std::conditional_t<prepared, std::monostate, std::optional<KeyGetter>> getter;
    Key * keys{};
    UInt16 * partitions{};
    size_t * hashes{};
    const IColumn * asof_column{};
    bool all_rows{};

    ALWAYS_INLINE Key keyAt(size_t row, Arena & arena)
    {
        if constexpr (prepared)
            return keys[row];
        else
        {
            auto holder = getter->getKeyHolder(row, arena);
            return keyHolderGetKey(holder);
        }
    }
};

/// A set needs only the block number, and only when it may keep a block for replay.
enum class Locator
{
    Row,
    Block,
    None,
};

template <typename Maps, typename Func>
decltype(auto) withLocator(bool keep_blocks, Func && f)
{
    if constexpr (std::is_same_v<Maps, HashJoin::MapsSet>)
        return keep_blocks ? f.template operator()<Locator::Block>() : f.template operator()<Locator::None>();
    else
        return f.template operator()<Locator::Row>();
}

/// Scatter buffers use `bytes` as the record stride. The C++ object can include padding and unused fields.
template <typename Key, bool asof, Locator locator>
struct KeyAndRowRef
{
    static constexpr bool string_key = std::is_same_v<Key, std::string_view>;
    static constexpr size_t row_bytes = locator == Locator::Row ? sizeof(RowRef) : locator == Locator::None ? 0 : sizeof(UInt32);
    static constexpr size_t hash_offset = sizeof(Key) + row_bytes;
    static constexpr size_t time_offset = hash_offset + (string_key ? sizeof(size_t) : 0);
    static constexpr size_t bytes = time_offset + (asof ? sizeof(const IColumn *) : 0);

    Key key;
    RowRef row;
    size_t hash = 0;
    const IColumn * asof_column = nullptr;

    ALWAYS_INLINE void write(char * dst) const
    {
        unalignedStore<Key>(dst, key);
        if constexpr (locator == Locator::Row)
            unalignedStore<RowRef>(dst + sizeof(Key), row);
        else if constexpr (locator == Locator::Block)
            unalignedStore<UInt32>(dst + sizeof(Key), row.blockNo());

        if constexpr (string_key)
            unalignedStore<size_t>(dst + hash_offset, hash);
        if constexpr (asof)
            unalignedStore<const IColumn *>(dst + time_offset, asof_column);
    }

    static ALWAYS_INLINE KeyAndRowRef read(const char * src)
    {
        KeyAndRowRef record{.key = unalignedLoad<Key>(src), .row = {}};
        if constexpr (locator == Locator::Row)
            record.row = unalignedLoad<RowRef>(src + sizeof(Key));
        else if constexpr (locator == Locator::Block)
            record.row = RowRef(unalignedLoad<UInt32>(src + sizeof(Key)), 0);

        if constexpr (string_key)
            record.hash = unalignedLoad<size_t>(src + hash_offset);
        if constexpr (asof)
            record.asof_column = unalignedLoad<const IColumn *>(src + time_offset);
        return record;
    }
};

/// One allocation per nonempty partition in a batch. The records follow the header.
struct Buffer
{
    Buffer * next;
    UInt32 row_count;

    char * data() noexcept { return reinterpret_cast<char *>(this + 1); }
};

/// Keys and partition IDs outlive the histogram. Only one block at a time needs hashing scratch space.
struct Layout
{
    size_t partition_count;
    size_t record_bytes;
    size_t saved_hash_bytes;
    size_t prepared_key_bytes;
    size_t key_columns;
    size_t block_bytes;
    bool needs_skip_map;
    size_t hash_scratch_bytes = 0;
    [[nodiscard]] size_t temporaryBytes(size_t source_rows) const;
    [[nodiscard]] size_t retainedBytes(size_t rows, size_t source_rows) const;
    [[nodiscard]] size_t maxOutputBytes(size_t rows) const;
    [[nodiscard]] size_t bufferBytes(size_t rows) const;
};

struct Plan
{
    Plan(const HashJoinTable & table, size_t workers, size_t block_count, size_t key_columns, bool keep_blocks);
    void addBlock(UInt32 block_no, size_t rows, size_t source_rows);
    [[nodiscard]] size_t referencedBlockCount() const { return track_referenced_blocks ? last_block_no - first_block_no + 1 : 0; }
    [[nodiscard]] size_t fixedBytes(size_t workers, size_t retained_per_worker) const;
    [[nodiscard]] size_t minimumBytes() const;
    [[nodiscard]] size_t bytes() const;
    [[nodiscard]] size_t extendForBatching(size_t available, size_t cell_bytes);

    Layout layout;
    size_t worker_count;
    size_t block_count;
    size_t max_blocks_per_batch = 1;
    size_t output_capacity = 0;
    size_t largest_output_bytes = 0;
    size_t total_output_bytes = 0;
    size_t retained_bytes_per_worker = 0;
    size_t total_retained_bytes = 0;
    size_t temporary_bytes_per_worker = 0;
    bool track_referenced_blocks;
    bool can_batch = true;
    UInt32 first_block_no = std::numeric_limits<UInt32>::max();
    UInt32 last_block_no = 0;
};

/// Owned by the join, so cancellation can wake workers before taking the exclusive build lock.
struct Wakeup
{
    std::atomic<unsigned> waiting_workers{0};
    std::mutex mutex;
    std::condition_variable work_or_space_available;
    void notify();
};

/// If the writer leaves `first` non-null, insertion failed and the build must stop.
struct PartitionToInsert
{
    SharedBuild & build;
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

/// Workers may append to a queue while its writer inserts the previous list.
struct PartitionQueue
{
    Buffer * first{};
    Buffer * last{};
    size_t rows{};
    bool has_writer{};

    void append(Buffer * buffer) noexcept;
};

/// Each worker prefers one group of partitions, all protected by the same lock.
struct alignas(64) QueueLock
{
    std::mutex mutex;
};

struct SharedBuild
{
    SharedBuild(const Plan & plan, const std::atomic<bool> & cancelled_, Wakeup & wakeup_);
    ~SharedBuild();

    const Layout layout;
    const size_t worker_count;
    const size_t max_blocks_per_batch;
    const size_t retained_bytes_per_worker;
    const size_t output_capacity;
    VectorWithMemoryTracking<PartitionQueue> queues;
    VectorWithMemoryTracking<QueueLock> queue_locks;
    VectorWithMemoryTracking<std::atomic<bool>> queue_ready;

    VectorWithMemoryTracking<InputBlock> blocks;
    const UInt32 first_block_no;
    VectorWithMemoryTracking<UInt8> referenced_blocks;
    size_t first_block = 0;
    size_t blocks_per_step = 0;
    std::atomic<size_t> next_block{0};
    std::atomic<size_t> unpublished_blocks{0};
    std::atomic<size_t> available_output_bytes;
    std::atomic<bool> stop_requested{false};
    const std::atomic<bool> & cancelled;
    Wakeup & wakeup;

    [[nodiscard]] size_t endBlock() const { return std::min(first_block + blocks_per_step, blocks.size()); }
    void startStep();
    [[nodiscard]] bool stopped() const noexcept { return stop_requested.load() || cancelled.load(); }
    void stop() noexcept;
    bool tryReserveOutput(size_t bytes) noexcept;
    void releaseOutput(size_t bytes) noexcept;
    void freeBuffers(Buffer *& first) noexcept;
    void publishBlocks(size_t count);
    [[nodiscard]] bool hasReadyPartition() const;
    bool waitForMorePartitions();
    [[nodiscard]] size_t lockFor(size_t partition) const noexcept { return partition % worker_count; }
    void markReadyAndUnlock(size_t lock_index, std::unique_lock<std::mutex> lock);
};

struct BuildResult
{
    bool all_values_unique = true;
    /// A bucket refused growth, the spill budget ran out or an arena reservation failed.
    bool capacity_limit_reached = false;
};

struct BuildWorker
{
    BuildWorker(SharedBuild & build_, size_t worker_index_);
    ~BuildWorker();

    SharedBuild & build;
    size_t worker_index;
    size_t start_search_at;

    VectorWithMemoryTracking<UInt32> rows_per_partition;
    VectorWithMemoryTracking<char *> cursors;
    VectorWithMemoryTracking<Buffer *> destinations;
    VectorWithMemoryTracking<UInt8> has_destinations;

    struct Operations
    {
        virtual ~Operations() = default;
        virtual void scatter(BuildWorker & worker, InputBatch & batch) = 0;
        virtual bool insert(const PartitionToInsert & partition) = 0;
    };

    BuildResult run(const BuildTask & task, Operations & operations);
    void allocateDestinations(InputBatch & batch);
    void publishDestinations();

private:
    std::optional<InputBatch> claimInputBatch();
    [[nodiscard]] std::optional<size_t> chooseQueueLock() const;
    std::optional<PartitionToInsert> takeReadyPartition();
    void waitForSpaceOrPartition(size_t bytes_needed);
};

struct InsertSettings
{
    bool any_take_last_row;
    bool enable_software_prefetch;
    bool must_keep_right_blocks;
    bool check_spill_budget;
    std::optional<TypeIndex> asof_type;
    ASOFJoinInequality asof_inequality;
};

struct BuildTask
{
    BuildTask(HashJoin & join_, HashJoin::BuildRound & round_, size_t worker_);

    HashJoin & join;
    HashJoin::BuildRound & round;
    HashJoinTable & table;
    SharedBuild & build;
    size_t worker;
    size_t clause;
    const Names & key_names;
    InsertSettings settings;
    size_t arena_slice_limit;

    void checkBeforeInsert() const;
    void addBucketBytes(size_t bytes);
    bool reserveArena(size_t bytes);
    [[nodiscard]] bool exhausted() const;

    template <typename Maps>
    BuildResult run();

private:
    size_t arena_reservation = 0;

    void settleArenaBytes(size_t grown);

    template <HashJoin::Type type, typename Maps, Locator locator>
    BuildResult runTyped();
};

}
