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

/// A runtime filter whose Bloom filter the join builds itself (see `join_runtime_bloom_filter_lazy`), and the position of its
/// key column in the `ON` clause.
struct DeferredRuntimeBloomFilter
{
    SharedRuntimeFilterDescriptor descriptor;
    size_t key_position;
};

/// Returns the Bloom filters of `table_join` that the join can build from the values of its right key columns, and tells the
/// build streams to leave them to the join. `right_keys` holds the right key columns, for their types.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys);

/// One Bloom filter for each key column at `key_positions`. Threads insert into the filters in parallel, and `publish` hands
/// them to their targets.
class RuntimeBloomFiltersOfKeyColumns
{
public:
    /// A filter of the lookup to replace: its key, the filter that left its Bloom filter to the join, and the position of its
    /// key column in the `ON` clause.
    struct Target
    {
        String filter_key;
        RuntimeFilterConstPtr deferred_filter;
        size_t key_position;
    };

    RuntimeBloomFiltersOfKeyColumns(RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<size_t> key_positions_);

    const VectorWithMemoryTracking<size_t> & keyPositions() const { return key_positions; }
    /// The index in `keyPositions` of the key column at `key_position` in the `ON` clause.
    size_t columnOf(size_t key_position) const;
    VectorWithMemoryTracking<SplitBlockBloomFilter> & getFilters() { return filters; }
    /// The lowest limit of the share of set bits among the targets of each key column.
    VectorWithMemoryTracking<Float64> maxRatiosOfSetBits(std::span<const Target> targets) const;

    /// Allocates a filter of `bytes` per key column. Allocated before they become the filters, so a refused allocation leaves no
    /// filter behind.
    void allocate(size_t bytes);

    /// Inserts `hashes[i]` into the filter of key column `i`. Thread-safe. `sorted` is room for the hashes of a column, sorted by
    /// partition. `first_partition` is where the insert starts, so that threads do not queue for the same locks.
    void insert(std::span<const PaddedPODArray<UInt64>> hashes, std::span<PaddedPODArray<UInt64>> sorted, size_t first_partition);

    /// Replaces the filter of each of `targets` with the filter of its key column, which holds `keys[i]` keys for column `i`.
    /// Frees the filters.
    void publish(std::span<const Target> targets, std::span<const size_t> keys, HashTableBloomFilter::KeyHashing key_hashing);

private:
    const RuntimeFilterLookupPtr lookup;
    /// The key columns that have a filter, sorted, in the order of `filters`.
    const VectorWithMemoryTracking<size_t> key_positions;
    /// The threads insert into each partition of the filters (see `SplitBlockBloomFilter::PARTITIONS`) under the mutex of the
    /// partition.
    VectorWithMemoryTracking<SplitBlockBloomFilter> filters;
    std::array<std::mutex, SplitBlockBloomFilter::PARTITIONS> partition_mutexes;
};

/// The filters of `deferred` that the build streams registered and still leave to the join. Call after the build.
VectorWithMemoryTracking<RuntimeBloomFiltersOfKeyColumns::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred);

/// Builds the runtime Bloom filters that the build streams of a `HashJoin` left to its hash table (see
/// `join_runtime_bloom_filter_lazy`), one per key column. The table holds every key of the build side, so each filter is
/// sized for their number. The filters are built only if the share of probe rows whose key is in the table says that
/// filtering the rest of the probe side pays off. The probe threads report their blocks, and one of them decides. From then
/// on each probe thread inserts the keys of parts of the table after its block, and waits until the thread that inserts the
/// last part publishes the filters.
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

    /// Called by a probe thread after it joined `rows` left rows, `found_keys` of which have their key in the table.
    void onProbedBlock(size_t rows, size_t found_keys);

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
    /// 0 if every size sets a larger share of the bits than the limit.
    const size_t filter_bytes;

    std::atomic<State> state = State::Deciding;
    std::atomic<size_t> probed_rows = 0;
    std::atomic<size_t> probed_found_keys = 0;
    std::atomic<size_t> next_decision_rows;

    std::mutex decision_mutex;
    /// The probed rows and found keys at the last decision: the next one judges the rows probed since.
    size_t rows_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    size_t found_keys_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    bool declined TSA_GUARDED_BY(decision_mutex) = false;

    std::atomic<size_t> next_part = 0;
    std::atomic<size_t> parts_done = 0;
};

/// Builds the runtime Bloom filters that the build streams of a `GraceHashJoin` left to it, one per key column. No hash table
/// holds every key, so the join inserts the keys of each right block before it splits the block into buckets. The first right
/// block allocates the filters. They are sized for the planner's estimate of the build rows, at most `max_bytes` for all key
/// columns together, but never smaller than the filters of the streams. After the build each filter is halved to the size that
/// suits the number of keys its set bits imply.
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
    /// The names of the key columns of `filters`.
    Names key_names;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::atomic<size_t> next_first_partition = 0;
};

}
