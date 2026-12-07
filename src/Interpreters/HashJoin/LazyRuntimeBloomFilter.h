#pragma once

#include <Interpreters/SplitBlockBloomFilter.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <array>
#include <atomic>
#include <mutex>
#include <optional>


namespace DB
{

class HashJoinTable;

/// Builds the runtime Bloom filters that the build streams of a `HashJoin` left to its hash table (see
/// `join_runtime_bloom_filter_lazy`). The table holds every key of the build side, so the filter is sized for their number.
/// It is built only if the share of probe rows whose key is in the table says that filtering the rest of the probe side
/// pays off. The probe threads report their blocks, and one of them decides. From then on each probe thread inserts the
/// keys of parts of the table after its block, and waits until the thread that inserts the last part publishes the filter.
class LazyRuntimeBloomFilter
{
public:
    /// A filter of the lookup to replace: its key, and the filter that left its Bloom filter to the hash table.
    struct Target
    {
        String filter_key;
        RuntimeFilterConstPtr deferred_filter;
    };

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
    void insertPart(const PaddedPODArray<UInt64> & hashes, PaddedPODArray<UInt64> & sorted, size_t part);
    void publish();

    const RuntimeFilterLookupPtr lookup;
    const VectorWithMemoryTracking<Target> targets;
    const HashJoinTable & table;
    const std::optional<UInt64> probe_rows_estimate;
    const size_t keys;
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

    /// Created before `state` becomes `Building`. The threads insert into each of its partitions (see
    /// `SplitBlockBloomFilter::PARTITIONS`) under the mutex of the partition.
    std::optional<SplitBlockBloomFilter> filter;
    std::array<std::mutex, SplitBlockBloomFilter::PARTITIONS> partition_mutexes;
    std::atomic<size_t> next_part = 0;
    std::atomic<size_t> parts_done = 0;
};

}
