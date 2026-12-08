#pragma once

#include <Core/Names.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/SplitBlockBloomFilter.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <array>
#include <atomic>
#include <mutex>
#include <optional>
#include <span>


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

/// Mark eligible filters in the lookup before any build stream reads its first block.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys);

/// Targets for the same build key share a filter until publication.
class RuntimeBloomFiltersOfKeyColumns
{
public:
    struct Target
    {
        String filter_key;
        RuntimeFilterConstPtr deferred_filter;
        size_t key_position;
    };

    /// `insert` takes one mutex per partition, so threads that write different partitions run in parallel. A
    /// `SplitBlockBloomFilter` picks a block by scaling the high 32 bits of the hash to the block count. When the block
    /// count is a multiple of `PARTITIONS`, the top 8 bits of the hash pick a partition with its own range of blocks.
    static constexpr size_t PARTITIONS = 256;

    RuntimeBloomFiltersOfKeyColumns(RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<size_t> key_positions_);

    [[nodiscard]] const VectorWithMemoryTracking<size_t> & keyPositions() const { return key_positions; }
    /// Map a key's position in the `ON` clause to its index in `filters`.
    [[nodiscard]] size_t columnOf(size_t key_position) const;
    VectorWithMemoryTracking<SplitBlockBloomFilter> & getFilters() { return filters; }
    /// A shared filter must satisfy the strictest fill limit among its targets.
    [[nodiscard]] VectorWithMemoryTracking<Float64> maxRatiosOfSetBits(std::span<const Target> targets) const;

    /// Allocate `bytes` per column, a multiple of `PARTITIONS` blocks. A failed allocation leaves the existing filters intact.
    void allocate(size_t bytes);

    /// Each caller supplies its own `sorted` scratch space and can start at a different partition to reduce lock contention.
    void insert(std::span<const PaddedPODArray<UInt64>> hashes, std::span<PaddedPODArray<UInt64>> sorted, size_t first_partition);

    /// Replace the registered targets and release the build filters. `keys` gives the reported key count per column.
    void publish(std::span<const Target> targets, std::span<const size_t> keys, HashTableBloomFilter::KeyHashing key_hashing);

private:
    const RuntimeFilterLookupPtr lookup;
    /// Sorted `ON` clause positions, in filter order.
    const VectorWithMemoryTracking<size_t> key_positions;
    VectorWithMemoryTracking<SplitBlockBloomFilter> filters;
    std::array<std::mutex, PARTITIONS> partition_mutexes;
};

/// The filters of `deferred` that the build streams registered and still leave to the join. Call after the build.
VectorWithMemoryTracking<RuntimeBloomFiltersOfKeyColumns::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred);

/// Probe threads use the observed hit rate to decide whether to build filters from the finished hash table.
/// Once a build starts, they share the table walk and wait for publication or a build exception.
class LazyRuntimeBloomFilter
{
public:
    using Target = RuntimeBloomFiltersOfKeyColumns::Target;

    /// `table` must outlive the object and stay unchanged.
    LazyRuntimeBloomFilter(
        RuntimeFilterLookupPtr lookup_,
        VectorWithMemoryTracking<Target> targets_,
        const HashJoinTable & table_,
        std::optional<UInt64> probe_rows_estimate_);

    /// `found_keys` counts input rows whose key was present in the table.
    void onProbedBlock(size_t rows, size_t found_keys);
    /// Whether the probe should count found keys for `onProbedBlock`.
    [[nodiscard]] bool isDeciding() const { return state.load(std::memory_order_relaxed) == State::Deciding; }

private:
    enum class State : UInt8
    {
        Deciding,
        Building,
        /// The filter is published, or its build threw.
        Done,
    };

    void decide();
    void buildParts();
    void publish();

    const VectorWithMemoryTracking<Target> targets;
    const HashJoinTable & table;
    const std::optional<UInt64> probe_rows_estimate;
    RuntimeBloomFiltersOfKeyColumns filters;
    const size_t keys;
    const double unmatched_probe_ns;
    /// Zero if no filter size satisfies the fill limit.
    const size_t filter_bytes;

    std::atomic<State> state = State::Deciding;
    std::atomic<size_t> probed_rows = 0;
    std::atomic<size_t> probed_found_keys = 0;
    std::atomic<size_t> next_decision_rows;

    std::mutex decision_mutex;
    size_t rows_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    size_t found_keys_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    bool declined TSA_GUARDED_BY(decision_mutex) = false;

    std::atomic<size_t> next_part = 0;
    std::atomic<size_t> parts_done = 0;
};

/// Collect keys before `GraceHashJoin` splits each right block into buckets. The first block allocates the filters.
/// After the build, fold each filter to a size chosen from its observed occupancy.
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
    RuntimeBloomFiltersOfKeyColumns filters;
    Names key_names;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::atomic<size_t> next_first_partition = 0;
};

}
