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

/// `key_position` is the column's position in the `ON` clause.
struct DeferredRuntimeBloomFilter
{
    SharedRuntimeFilterDescriptor descriptor;
    size_t key_position = 0;
};

/// Mark eligible filters in the lookup before any build stream reads its first block. A join that decides from the match rate
/// of its own probe rows defers only the filters that check those rows.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter>
deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys, bool decides_from_probed_rows);

/// The Bloom filter of one key column, which all its targets share until publication.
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

    /// Call after `allocate`.
    SplitBlockBloomFilter & getFilter() { return *filter; }

    /// Allocate `bytes`, a multiple of `PARTITIONS` blocks.
    void allocate(size_t bytes) { filter.emplace(bytes); }
    /// Like `allocate`, but the caller must clear every block before publication.
    void allocateUnset(size_t bytes)
    {
        filter.emplace(bytes, SplitBlockBloomFilter::Unset{});
        chassert(filter->getBlocks().size() % PARTITIONS == 0);
    }

    /// Each caller supplies its own `sorted` scratch space and can start at a different partition to reduce lock contention.
    void insert(const PaddedPODArray<UInt64> & hashes, PaddedPODArray<UInt64> & sorted, size_t first_partition);

    /// Replace the registered targets and release the build filter. `keys` is the reported key count.
    void publish(std::span<const Target> targets, size_t keys, HashTableBloomFilter::KeyHashing key_hashing);

private:
    const RuntimeFilterLookupPtr lookup;
    std::optional<SplitBlockBloomFilter> filter;
    std::array<std::mutex, PARTITIONS> partition_mutexes;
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
        size_t max_probe_threads);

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
        size_t num_hashes = 0;
        size_t resume_offset = 0;
        /// The task hashes its range here, then copies the hashes grouped by partition into `hashes`, its slot. The round buffers
        /// hold only grouped hashes, so they fit more keys per round.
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
        /// The first insert round clears the blocks of its partitions.
        bool clear_blocks;
    };

    using Task = std::variant<ChunkTask, GroupTask>;

    struct Build;
    static constexpr size_t PARTITIONS = RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    /// Each partition run of a chunk averages at least 16 hashes, so the fixed cost of inserting a run stays small next to its
    /// hashes.
    static constexpr size_t MIN_CHUNK_HASHES = 16 * PARTITIONS;
    /// A chunk larger than `MIN_CHUNK_HASHES` is small enough that each round buffer holds this many slots per thread, so that
    /// every thread finds a slot to fill while the other buffer is inserted.
    static constexpr size_t SLOTS_PER_THREAD = 4;

    void decide();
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

    /// A chunk task hashes at most this many keys into its scratch, and a slot of a round buffer holds as many. For a large table
    /// that is a quarter of L2, so the scratch and the slot stay in cache together while the task copies one into the other.
    /// Otherwise the share of a thread in the round budget, two hashes per key for 1/256 of the keys, splits into one scratch
    /// chunk and `SLOTS_PER_THREAD` slots in each of the two round buffers. A chunk holds at least `MIN_CHUNK_HASHES`, and a
    /// tiny table is one chunk.
    const size_t chunk_hashes;
    /// Each round gets this many hashes, rounded down to whole slots with a one-slot minimum.
    const size_t round_hash_budget;
    /// The fewest groups per round that keep each group's part of the filter within half of L2.
    const size_t min_groups_per_round;

    std::atomic<State> state = State::Deciding;
    /// One lock adds the rows and the found keys of a batch, so that a decision counts both from the same batches.
    std::mutex counters_mutex;
    size_t probed_rows TSA_GUARDED_BY(counters_mutex) = 0;
    size_t probed_found_keys TSA_GUARDED_BY(counters_mutex) = 0;
    /// The first batch with rows decides.
    std::atomic<size_t> next_decision_rows = 1;

    std::mutex decision_mutex;
    size_t rows_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    size_t found_keys_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    bool declined TSA_GUARDED_BY(decision_mutex) = false;

    std::mutex schedule_mutex;
    /// Each active worker keeps the buffers alive if another worker abandons the build.
    std::shared_ptr<Build> build_state TSA_GUARDED_BY(schedule_mutex);
};

/// Collect keys before `GraceHashJoin` splits each right block into buckets. The first block allocates the filter.
/// After the build, fold the filter to a size chosen from its observed occupancy.
class GraceRuntimeBloomFilter
{
public:
    GraceRuntimeBloomFilter(
        RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred_, size_t max_bytes);

    /// Thread-safe.
    void insert(const Block & block);

    /// Call once, after the last `insert`.
    void publish();

private:
    const RuntimeFilterLookupPtr lookup;
    const VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred;
    RuntimeBloomFilterOfKeyColumn key_column_filter;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::atomic<size_t> next_first_partition = 0;
};

}
