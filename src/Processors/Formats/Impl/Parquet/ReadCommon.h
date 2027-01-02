#pragma once

#include <Access/Common/AccessType.h>
#include <Core/UUID.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Formats/FormatSettings.h>

#include <atomic>
#include <mutex>

namespace DB
{
struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;
struct FormatFilterInfo;
using FormatFilterInfoPtr = std::shared_ptr<FormatFilterInfo>;
class ColumnsCache;
struct ColumnsCacheEntry;
struct ColumnsCacheWriteBudget;
}

namespace DB::Parquet
{

/// How a reader uses the columns cache (`use_columns_cache`). Set only for a file whose content is
/// identified by a strong version token (an ETag, the identity of an immutable file recorded by its
/// table, or the version token of a local file that has settled), see `Reader::initColumnsCache`.
struct ColumnsCacheOptions
{
    std::shared_ptr<ColumnsCache> cache;

    /// Shown as the `part` of the entries in `system.columns_cache`.
    String file_path;

    /// The table the file is read by: `system.columns_cache` shows the entries only to a user who
    /// may see the table. The nil UUID for a table function, see `source`.
    UUID table_uuid = UUIDHelpers::Nil;

    /// For a table function: the source whose `READ` grant is required to see the entries in
    /// `system.columns_cache`.
    AccessTypeObjects::Source source = AccessTypeObjects::Source::FILE;

    /// A hash of what identifies the content of the file - the path among all storages, its version token
    /// and the size - and of the format settings that change the values decoded
    /// from it. Part of the key of every entry of the file.
    UInt64 file_identity = 0;

    bool enable_reads = false;
    bool enable_writes = false;

    /// `columns_cache_max_bytes_to_write_to_cache` and `columns_cache_max_estimated_bytes_to_write_to_cache`,
    /// 0 means half of the current size limit of the cache.
    size_t max_bytes_to_write = 0;
    size_t max_estimated_bytes_to_write = 0;

    /// Shared by all readers of the query, so that the budgets above apply to the query as a whole.
    std::shared_ptr<ColumnsCacheWriteBudget> write_budget;
};

struct ReadOptions
{
    FormatSettings format;

    bool schema_inference_force_nullable = false;
    bool schema_inference_force_not_nullable = false;

    /// Use dictionary filter if the dictionary page is at most this size (the maximum is inclusive)
    /// and all values in the column chunk are dictionary-encoded. Applied only to the row groups that
    /// the bloom filters did not rule out. 0 to disable.
    size_t dictionary_filter_limit_bytes = 0;

    size_t min_bytes_for_seek = 64 << 10;
    size_t bytes_per_read_task = 4 << 20;

    /// Don't use bloom filter for `x IN (...)` if the set `(...)` is has more than this many
    /// elements. There's no point using bloom filter for big sets because false positive
    /// probability becomes very high. E.g. if bloom filter has 1% false positive probability,
    /// searching for 100 elements would have 63% false positive probability.
    size_t bloom_filter_max_set_size = 100;

    /// The file is read from object storage or a URL.
    bool is_remote_fs = false;

    /// Null if the columns cache is not used.
    std::shared_ptr<const ColumnsCacheOptions> columns_cache;

    NameSet map_columns_read_by_keys;
    NameSet map_columns_read_by_values;

    /// See `IInputFormat::setBytesPerRowAddedAfterReading`.
    size_t bytes_per_row_added_after_reading = 0;
};

/// What one more request to the remote storage costs: the minimal time to first byte (slowly forgotten, since queueing
/// only adds to it) times the average transfer rate is the number of bytes that take as long to read as a request to start.
class RemoteReadCostModel
{
public:
    void addRead(size_t bytes, double total_seconds, double first_byte_seconds);

    /// 0 while unknown.
    size_t breakEvenGap() const { return break_even_gap.load(std::memory_order_relaxed); }

private:
    std::mutex mutex;
    double latency = 0;
    /// The minimal time to first byte of the reads that give a transfer rate.
    double large_read_latency = 0;
    double bandwidth = 0;
    /// The moving average of 1 / bytes of the same reads as `bandwidth`.
    double inverse_bytes = 0;
    size_t latency_samples = 0;
    size_t large_read_latency_samples = 0;
    size_t bandwidth_samples = 0;
    std::atomic<size_t> break_even_gap {0};
};

struct SharedResourcesExt
{
    size_t total_memory_low_watermark = 0;
    size_t total_memory_high_watermark = 0;

    RemoteReadCostModel remote_read_cost_model;

    struct Limits
    {
        size_t memory_low_watermark;
        size_t memory_high_watermark;
        size_t parsing_threads;
    };

    static Limits getLimitsPerReader(const FormatParserSharedResources & parser_shared_resources, double fraction);
    static double getMemoryFractionPerReader(const FormatParserSharedResources & parser_shared_resources, double fraction);
};


/// Each column chunk goes through some subsequence of these stages, in order.
///
/// The scheduling of all this work (in ReadManager) is pretty complicated.
/// Some of the tasks apply to column chunk (e.g. reading bloom filter), some apply to part of
/// a column chunk ("column subchunk" we call it). Some stages need some per-row-group work after
/// finishing all per-column tasks (e.g. apply KeyCondition after reading bloom filters for all
/// columns).
///
/// Here's a slightly simplified dependency graph:
/// https://github.com/ClickHouse/ClickHouse/pull/82789#discussion_r2292203372
/// (if you need to edit this diagram, load this into excalidraw:
///  https://pastila.nl/?cafebabe/5f32c6546f4797c537707535c515f2c3#Fp02Ps7p2hRahC0B5cK+TQ== )
///
/// An important role of this enum is to separately control parallelism of different stages.
/// E.g. typically column index is small, and we can read it in lots of columns and row groups
/// in parallel (especially useful if we're reading over network and are latency-bound).
/// But main data is often big enough that we can't afford enough memory to read many row groups in
/// parallel. We'd like the parallelism to automatically scale based on memory usage.
/// But also we don't want to get into a situation where e.g. most of the memory budget is used by
/// column indexes and there's not enough left to read main data for a few row groups in parallel.
/// To solve these two problems at once, we do memory accounting separately for each stage, with
/// separate memory budget for each stage (see ReadManager::Stage).
/// Memory is attributed to the stage that allocated it. E.g. ReadManager::read() (Deliver stage)
/// may release a column that was allocated by PrewhereData stage, reducing PrewhereData's memory
/// usage and potentially kicking off more PrewhereData read tasks.
enum class ReadStage
{
    NotStarted = 0,

    BloomFilterHeader,
    BloomFilterBlocks,
    Dictionary,
    ColumnIndexAndOffsetIndex,

    OffsetIndex,
    ColumnData,

    Deliver,

    Deallocated,
};


/// We track approximate current memory usage per ReadStage that allocated the memory (*).
/// This struct aggregates how much memory was allocated by some operation.
/// ReadManager then uses it to update per-stage memory usage std::atomic counters.
/// (We do this instead of updating the std::atomics directly to reduce contention on the atomics.
///  I haven't checked whether this makes a difference.)
///
/// (*) This is to have a separate memory limit on each stage to automatically get higher parallelism
/// for stages that use little memory (e.g. prefetch small bloom filters and indexes for lots of row
/// groups in parallel, but read large column data for few row groups to not run out of memory).
/// TODO [parquet]: Try using thread-locals instead of manually error-pronely passing this everywhere.
struct MemoryUsageDiff
{
    ReadStage cur_stage;
    std::array<ssize_t, size_t(ReadStage::Deallocated)> by_stage {};
    /// Bit mask saying which ReadStage-s may have new tasks that can be scheduled to thread pool.
    UInt64 stages_to_schedule = 0;
    bool finalized = false;

    explicit MemoryUsageDiff(ReadStage cur_stage_) : cur_stage(cur_stage_) {}
    MemoryUsageDiff() = delete;
    MemoryUsageDiff(const MemoryUsageDiff &) = delete;
    MemoryUsageDiff & operator=(const MemoryUsageDiff &) = delete;

    ~MemoryUsageDiff()
    {
        chassert(finalized || std::uncaught_exceptions() > 0);
    }

    void allocated(size_t amount)
    {
        chassert(cur_stage > ReadStage::NotStarted);
        chassert(cur_stage < ReadStage::Deliver);
        chassert(!finalized);
        by_stage.at(size_t(cur_stage)) += ssize_t(amount);
    }
    void deallocated(size_t amount, ReadStage stage)
    {
        chassert(!finalized);
        by_stage.at(size_t(stage)) -= ssize_t(amount);
    }

    void scheduleAllStages()
    {
        stages_to_schedule = ~0ul;
    }
    void scheduleStage(ReadStage stage)
    {
        stages_to_schedule |= 1ul << size_t(stage);
    }
};

/// Remembers the ReadStage and size of a memory allocation.
/// Not RAII, you have to call reset to update the stat.
class MemoryUsageToken
{
public:
    MemoryUsageToken() = default;
    MemoryUsageToken(size_t val_, MemoryUsageDiff * diff)
        : alloc_stage(diff->cur_stage), val(val_)
    {
        diff->allocated(val);
    }
    MemoryUsageToken(MemoryUsageToken && rhs) noexcept
    {
        *this = std::move(rhs);
    }
    MemoryUsageToken & operator=(MemoryUsageToken && rhs) noexcept
    {
        chassert(!val);
        alloc_stage = std::exchange(rhs.alloc_stage, ReadStage::Deallocated);
        val = std::exchange(rhs.val, 0);
        return *this;
    }

    explicit operator bool() const { return alloc_stage != ReadStage::Deallocated; }

    void reset(MemoryUsageDiff * diff)
    {
        if (val)
            diff->deallocated(val, alloc_stage);
        val = 0;
        alloc_stage = ReadStage::Deallocated;
    }
    void add(size_t amount, MemoryUsageDiff * diff)
    {
        chassert(diff->cur_stage == alloc_stage);
        diff->allocated(amount);
        val += amount;
    }

private:
    ReadStage alloc_stage = ReadStage::Deallocated;
    size_t val = 0;
};


/// Live, cross-thread reservation of the memory used by dictionary-filter pruning. Both the decoded
/// dictionaries (`Reader::decodeDictionaryPage` on the pruning path, held until `clearColumnChunk`) and
/// the value sets built while evaluating the row-group filter (`Reader::hashDictionaryValues`, held for
/// the lifetime of the lookup) are charged to the `Dictionary` stage counter through this handle.
/// Unlike a `MemoryUsageToken` - which records its allocation in a per-batch
/// `MemoryUsageDiff` that is only flushed to the stage counter when the batch finishes - charging the
/// shared atomic directly makes the allocation visible to every row group pruning in parallel the moment
/// it is taken, not only after the batch flushes. That matters because pruning runs many row groups
/// concurrently in the `Dictionary` stage: with per-batch accounting two worker threads could each
/// decode a near-full-budget dictionary (and then reserve value sets) before either
/// batch flushed, overshooting the watermark. A live reservation keeps every decoded dictionary and
/// value set visible to all threads for as long as it is alive, so their combined footprint - across
/// several dictionary-filtered columns in one row group and across several row groups on different
/// worker threads - stays within the pruning stage's share of `input_format_parquet_memory_high_watermark`.
/// A reservation is taken before the memory is allocated, so real memory never exceeds it; if it would push
/// the total past the watermark the allocation is not made and the row group is scanned in full (fail-open,
/// never a wrong result). A default-constructed reservation (or watermark 0) is unbounded and charges
/// nothing. The `watermark` is the same per-stage / per-reader budget the scheduler uses
/// (`SharedResourcesExt::getLimitsPerReader(..., stage.memory_target_fraction)`), not the full query-global
/// setting, so a single stage - or one of several files read in parallel - cannot reserve the whole limit
/// (see `ReadManager::pruningMemoryReservation`).
struct PruningMemoryReservation
{
    /// The `Dictionary` stage's live memory counter (nullptr == unbounded).
    std::atomic<size_t> * stage_memory = nullptr;
    /// The pruning stage's per-reader memory budget: the query-global
    /// `input_format_parquet_memory_high_watermark` scaled by the stage's `memory_target_fraction` and split
    /// across `num_streams` (0 == unbounded).
    size_t watermark = 0;
    /// This batch's pruning memory charged to its `MemoryUsageDiff` but not yet flushed to `stage_memory`
    /// (e.g. bloom-filter prefetches of the row group being pruned on this thread), so the reservation
    /// accounts for them even though other threads cannot see them yet.
    size_t in_flight = 0;

    /// An additional budget that the same bytes are charged to, if not nullptr: the decoded dictionaries of a row group
    /// decoded early only to bound the size of its strings, see `ColumnChunk::decode_dictionary_early`.
    std::atomic<size_t> * extra_memory = nullptr;
    size_t extra_limit = 0;

    [[nodiscard]] bool isBounded() const { return (stage_memory != nullptr && watermark != 0) || extra_memory != nullptr; }

    /// Reserve `bytes` against the shared budget. Returns true and charges the counter if it fits;
    /// otherwise charges nothing and returns false (skip pruning). Unbounded reservations always fit.
    [[nodiscard]] bool tryReserve(size_t bytes) const
    {
        if (!tryReserveStage(bytes))
            return false;
        if (extra_memory != nullptr)
        {
            const size_t before = extra_memory->fetch_add(bytes, std::memory_order_relaxed);
            if (bytes > extra_limit || before > extra_limit - bytes)
            {
                extra_memory->fetch_sub(bytes, std::memory_order_relaxed);
                releaseStage(bytes);
                return false;
            }
        }
        return true;
    }

    void release(size_t bytes) const
    {
        releaseStage(bytes);
        if (extra_memory != nullptr && bytes != 0)
            extra_memory->fetch_sub(bytes, std::memory_order_relaxed);
    }

private:
    [[nodiscard]] bool tryReserveStage(size_t bytes) const
    {
        if (stage_memory == nullptr || watermark == 0)
            return true;
        /// `bytes` (plus this batch's not-yet-flushed pruning memory) already exceeds the budget: it can
        /// never fit whatever other threads hold. Checked up front so the comparison below cannot
        /// overflow even for a deliberately huge `bytes` - e.g. the `SIZE_MAX` upper bound reported for a
        /// dictionary page whose decoded size the header cannot bound (see decodedFootprintUpperBound).
        if (in_flight >= watermark || bytes > watermark - in_flight)
            return false;
        size_t max_before = watermark - in_flight - bytes;
        size_t before = stage_memory->fetch_add(bytes, std::memory_order_relaxed);
        if (before > max_before)
        {
            stage_memory->fetch_sub(bytes, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    void releaseStage(size_t bytes) const
    {
        if (stage_memory != nullptr && watermark != 0 && bytes != 0)
            stage_memory->fetch_sub(bytes, std::memory_order_relaxed);
    }
};


#ifdef OS_LINUX

class CompletionNotification
{
private:
    enum State : UInt32
    {
        EMPTY,
        WAITING,
        NOTIFIED,
    };

    std::atomic<UInt32> val {0};

public:
    bool check() const;
    void wait();
    void notify();
};

#else

class CompletionNotification
{
private:
    std::promise<void> promise;
    std::future<void> future = promise.get_future();
    std::atomic<bool> notified {false};

public:
    bool check() const;
    void wait();
    void notify();
};

#endif

}
