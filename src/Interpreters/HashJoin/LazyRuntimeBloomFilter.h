#pragma once

#include <Interpreters/JoinOperator.h>
#include <Interpreters/SplitBlockBloomFilter.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <array>
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <variant>


namespace DB
{

class Block;
class HashJoinTable;
class TableJoin;

/// `key_position` indexes the build-side keys of the `ON` clause.
struct DeferredRuntimeBloomFilter
{
    SharedRuntimeFilterDescriptor descriptor;
    size_t key_position = 0;
};

/// Mark eligible filters in the lookup before any build stream reads its first block. A join that decides from the match rate
/// of its own probe rows defers only the filters that check those rows.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter>
deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys, bool decides_from_probed_rows);

/// The Bloom filter of one key column, shared by all its targets.
class RuntimeBloomFilterOfKeyColumn
{
public:
    struct Target
    {
        String filter_key;
        RuntimeFilterConstPtr deferred_filter;
        size_t key_position;
    };

    /// With a multiple of `PARTITIONS` blocks, the top hash bits give each partition a disjoint range of blocks.
    static constexpr size_t PARTITIONS = 256;

    explicit RuntimeBloomFilterOfKeyColumn(RuntimeFilterLookupPtr lookup_) : lookup(std::move(lookup_)) { }

    /// Call after allocation and before `publish`.
    SplitBlockBloomFilter & getFilter() { return *filter; }

    /// `bytes` must be a multiple of the size of `PARTITIONS` blocks.
    void allocate(size_t bytes) { filter.emplace(bytes); }
    void allocateUninitialized(size_t bytes)
    {
        filter.emplace(bytes, SplitBlockBloomFilter::Uninitialized{});
        chassert(filter->getBlockCount() % PARTITIONS == 0);
    }

    /// Replace the registered targets and release the build filter. `keys` is the reported key count.
    void publish(std::span<const Target> targets, size_t keys, HashTableBloomFilter::KeyHashing key_hashing);

private:
    const RuntimeFilterLookupPtr lookup;
    std::optional<SplitBlockBloomFilter> filter;
};

/// Call after the build to find the filters that the streams still leave to the join. Returns those of the one key column
/// whose filter the join builds.
VectorWithMemoryTracking<RuntimeBloomFilterOfKeyColumn::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred);

/// Probe threads use the observed hit rate to decide whether to build the filter from the finished hash table.
/// They can fill one round buffer while inserting from the other. Each group writes whole filter partitions from every slot
/// in its round, so the inserts need no lock.
class LazyRuntimeBloomFilter
{
public:
    using Target = RuntimeBloomFilterOfKeyColumn::Target;

    /// `table` must outlive the object and stay unchanged.
    LazyRuntimeBloomFilter(
        RuntimeFilterLookupPtr lookup_,
        VectorWithMemoryTracking<Target> targets_,
        const HashJoinTable & table_,
        std::optional<UInt64> probe_rows_estimate_,
        size_t max_probe_threads,
        bool build_without_cost_check_);

    /// Called by the probe after each batch while deciding. `found_keys` counts the rows whose key is in the table.
    void onProbedRows(size_t rows, size_t found_keys);
    /// Call after each probed block, including an empty one. A thread with no available task returns to probing.
    void onProbedBlock();
    [[nodiscard]] bool isDeciding() const { return state.load(std::memory_order_relaxed) == State::Deciding; }

private:
    enum class State : UInt8
    {
        Deciding,
        Building,
        Done,
    };

    struct ChunkTask
    {
        size_t round;
        size_t begin;
        size_t end;
        UInt64 * hashes;
        size_t * partition_starts;
        size_t resume_offset = 0;
        /// The task hashes its range here and copies the hashes, grouped by partition, into its slot.
        /// So the round slots hold only grouped hashes and fit more chunks.
        PODArray<UInt64> scratch;
    };

    struct GroupTask
    {
        size_t round;
        size_t first_partition;
        size_t end_partition;
        const UInt64 * hashes;
        const size_t * partition_starts;
        size_t chunks;
        bool clear_blocks;
    };

    using Task = std::variant<ChunkTask, GroupTask>;

    struct Build;
    static constexpr size_t PARTITIONS = RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    /// Target enough hashes per partition to amortize each insert call.
    static constexpr size_t MIN_CHUNK_HASHES = 16 * PARTITIONS;
    /// Budget several slots per probe thread so hashing can overlap insertion.
    static constexpr size_t SLOTS_PER_THREAD = 4;

    /// `rows_so_far` and `found_so_far` are read in the `counters_mutex` section that added the batch, so the decision prices
    /// the probe as it was when the batch reached `next_decision_rows`, however late the decision runs.
    void decide(size_t rows_so_far, size_t found_so_far);
    void startBuild();
    std::optional<Task> claimTask() TSA_REQUIRES(schedule_mutex);
    void runTask(Task & task);
    /// Returns true for the task that must publish the filter.
    bool finishTask(const Task & task) TSA_REQUIRES(schedule_mutex);
    void stopBuild() TSA_REQUIRES(schedule_mutex);
    void publish();

    const VectorWithMemoryTracking<Target> targets;
    const HashJoinTable & table;
    const std::optional<UInt64> probe_rows_estimate;
    RuntimeBloomFilterOfKeyColumn key_column_filter;
    const size_t keys;
    const size_t filter_bytes;
    const double check_cost;
    const double unmatched_probe_cost;

    /// Cap the scratch and its destination slot at a quarter of L2 each so both fit during partitioning.
    /// For a smaller table, a thread's `2 * keys / PARTITIONS` hashes split into its scratch and `SLOTS_PER_THREAD` slots in each
    /// of the two round buffers.
    const size_t chunk_hashes;
    const size_t max_chunk_tasks;
    const size_t round_hash_budget;
    /// Target half of L2 per insert group, with at most one group per partition.
    const size_t min_groups_per_round;
    const bool build_without_cost_check;

    std::atomic<State> state = State::Deciding;
    /// One lock adds the rows and the found keys of a batch, so that a decision counts both from the same batches.
    std::mutex counters_mutex;
    size_t probed_rows TSA_GUARDED_BY(counters_mutex) = 0;
    size_t probed_found_keys TSA_GUARDED_BY(counters_mutex) = 0;
    /// The first nonempty batch makes a decision eligible.
    std::atomic<size_t> next_decision_rows = 1;

    std::mutex decision_mutex;
    size_t rows_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    size_t found_keys_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    bool declined TSA_GUARDED_BY(decision_mutex) = false;

    std::mutex schedule_mutex;
    /// Each active worker keeps the buffers alive if another worker abandons the build.
    std::shared_ptr<Build> build_state TSA_GUARDED_BY(schedule_mutex);
};

/// Collect build keys before `GraceHashJoin` partitions the rows. The first `insert` allocates the filter, so building the
/// pipeline allocates none.
class GraceRuntimeBloomFilter
{
public:
    GraceRuntimeBloomFilter(
        RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred_, size_t max_bytes);

    /// Build threads may call `insert` concurrently.
    void insert(const Block & block);

    /// Call once, after the last `insert`.
    void publish();

private:
    const RuntimeFilterLookupPtr lookup;
    const VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred;
    RuntimeBloomFilterOfKeyColumn key_column_filter;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::array<std::mutex, RuntimeBloomFilterOfKeyColumn::PARTITIONS> partition_mutexes;
    std::atomic<size_t> next_first_partition = 0;
};

}
