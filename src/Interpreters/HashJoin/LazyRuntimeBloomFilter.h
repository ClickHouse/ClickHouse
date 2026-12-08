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

/// Mark eligible filters in the lookup before any build stream reads its first block. The join builds the filter of one
/// of their key columns, see `findDeferredFilterTargets`.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys);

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

    /// A block count divisible by `PARTITIONS` gives each mutex a disjoint range of blocks selected by the high byte of the hash.
    static constexpr size_t PARTITIONS = 256;

    explicit RuntimeBloomFilterOfKeyColumn(RuntimeFilterLookupPtr lookup_) : lookup(std::move(lookup_)) { }

    /// Call after `allocate`.
    SplitBlockBloomFilter & getFilter() { return *filter; }

    /// Allocate `bytes`, a multiple of `PARTITIONS` blocks.
    void allocate(size_t bytes) { filter.emplace(bytes); }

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
/// whose filter the join builds: the one with the lowest estimated pass ratio when every such column has an estimate,
/// otherwise the first one.
VectorWithMemoryTracking<RuntimeBloomFilterOfKeyColumn::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred);

/// Probe threads use the observed hit rate to decide whether to build the filter from the finished hash table.
/// Once a build starts, they share the table walk and wait for publication or a build exception.
class LazyRuntimeBloomFilter
{
public:
    using Target = RuntimeBloomFilterOfKeyColumn::Target;

    /// `table` must outlive the object and stay unchanged.
    LazyRuntimeBloomFilter(
        RuntimeFilterLookupPtr lookup_,
        VectorWithMemoryTracking<Target> targets_,
        const HashJoinTable & table_,
        std::optional<UInt64> probe_rows_estimate_);

    /// `found_keys` counts input rows whose key was present in the table.
    void onProbedBlock(size_t rows, size_t found_keys);
    /// Probe threads still call `onProbedBlock` during construction to help build the filter.
    [[nodiscard]] bool isDeciding() const { return state.load(std::memory_order_relaxed) == State::Deciding; }

private:
    enum class State : UInt8
    {
        Deciding,
        Building,
        Done,
    };

    void decide();
    void buildParts();
    void publish();

    const VectorWithMemoryTracking<Target> targets;
    const HashJoinTable & table;
    const std::optional<UInt64> probe_rows_estimate;
    RuntimeBloomFilterOfKeyColumn key_column_filter;
    const size_t keys;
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
    const String key_name;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::atomic<size_t> next_first_partition = 0;
};

}
