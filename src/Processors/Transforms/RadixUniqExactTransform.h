#pragma once

#include <Common/HashTable/HashMap.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUtils.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/IProcessor.h>
#include <Processors/SpillableAdapter.h>

#include <array>
#include <atomic>
#include <memory>


/// Accounts the allocations of the state to its tracker (see `IRadixUniqExactState::getMemoryTracker`). Only the calls
/// into the state are wrapped: the input chunk was allocated under the tracker of the query, so freeing it here would
/// be charged to the state.
#define RADIX_UNIQ_EXACT_TRACK_MEMORY(state_) \
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher; \
    if ((state_)->useOwnTracker()) \
        memory_tracker_switcher.emplace((state_)->getMemoryTracker())

namespace DB
{

class IDataType;

/// Where the `GROUP BY` key and the argument of `uniqExact` are in their packed pair, in bytes (see `packFixedBatch`).
struct RadixUniqExactPairLayout
{
    size_t group_offset = 0;
    size_t group_size = 0;
    size_t argument_offset = 0;
    size_t argument_size = 0;
};

/// The number of distinct values of each group, by the bytes of the `GROUP BY` key. The groups are split by their hash, so
/// that the counts of different threads are summed in parallel.
struct RadixUniqExactGroupCounts
{
    static constexpr size_t PARTITION_BITS = 5;
    static constexpr size_t NUM_PARTITIONS = 1ULL << PARTITION_BITS;
    using Map = HashMap<UInt64, UInt64, HashCRC32<UInt64>>;

    std::array<Map, NUM_PARTITIONS> partitions;

    ALWAYS_INLINE void increment(UInt64 group)
    {
        /// The map uses the low bits of the 32-bit hash.
        const size_t hash = HashCRC32<UInt64>()(group);
        Map & map = partitions[(hash >> (32 - PARTITION_BITS)) % NUM_PARTITIONS];
        Map::LookupResult it;
        bool inserted = false;
        map.emplace(group, it, inserted, hash);
        if (inserted)
            it->getMapped() = 0;
        ++it->getMapped();
    }
};

/// Computes a single keyless `uniqExact` (and so `count(DISTINCT x)`) without merging per-thread hash sets.
///
/// The keys are buffered in a grid of buffers (lists of blocks of keys). A row of the grid belongs to one stream of the
/// pipeline (the blocks of one output of the previous step, e.g. of one reading thread), and a column to one bucket
/// (all the keys whose hash starts with the same bits). With `S` streams and `P` buckets:
///
///                      bucket 0         bucket 1        ...   bucket P-1
///     stream 0     [ buffer 0,0   ] [ buffer 0,1   ]  ...  [ buffer 0,P-1   ]  <- written by the route transform of stream 0
///     stream 1     [ buffer 1,0   ] [ buffer 1,1   ]  ...  [ buffer 1,P-1   ]  <- written by the route transform of stream 1
///     ...
///     stream S-1   [ buffer S-1,0 ] [ buffer S-1,1 ]  ...  [ buffer S-1,P-1 ]  <- written by the route transform of stream S-1
///                         ^
///                         read by the build thread of bucket 0, into one hash set
///
/// Per-stream state is named `local_*` (`local_set`, `local_buffers`), per-bucket state built once for the pipeline
/// `bucket_*` (`bucket_set`).
///
/// 1. Routing fills the rows. The route transform of stream `s` reads the blocks of the stream, hashes each key, and
///    appends it to buffer `(s, bucket of the hash)`. A stream writes only its own row, so the streams need no locks.
/// 2. Building reads the columns. Once every stream is finished, each build thread takes a bucket `b` that nobody
///    has taken yet, inserts the buffers `(0, b)`, `(1, b)`, ..., `(S-1, b)` and the keys of `b` on disk into one hash set,
///    and adds its size to its count. The buckets are disjoint, so the result is the sum of the counts.
///
/// A bucket holds `1/P` of the distinct keys, so its set stays in the CPU caches while it is built. The per-thread
/// sets of the ordinary aggregation outgrow the caches, and are then merged into one big set on top of that.
///
/// The pipeline is:
///     `RadixUniqExactRouteTransform` x S   (one per stream, fills its row of the grid)
///     -> `RadixUniqExactBarrierTransform`  (finishes its outputs only once all the routing is done)
///     -> `RadixUniqExactBuildTransform` x min(threads, P)  (takes buckets one at a time, builds their sets)
///     -> `RadixUniqExactSumTransform`      (sums the counts into the single result row, records the statistics).
///
/// During the routing, a stream does not append every key to its buffers right away. Each stream also has a hash set of
/// its own (`local_set`), and it is in one of three modes that decide where a key goes:
/// - `BoundedSet`: the key is inserted into `local_set`. Every stream starts here, so low-cardinality inputs never pay
///   for the routing. Once the set outgrows `MAX_LOCAL_SET_BYTES`, its keys are moved into the buffers and the stream
///   switches to `Routing`.
/// - `Routing`: the key is appended to the buffer of its bucket, unless it equals the previous key. When the stream has
///   more buffered keys, over all its buffers, than its budget allows, each of its buffers is deduplicated against
///   itself. The buckets are disjoint, so this leaves exactly the distinct keys of the stream, and the budget grows to
///   `DEDUPLICATION_BUDGET_FACTOR` times that: the buffered keys are bounded by the distinct keys of the stream, not by
///   its rows. If a deduplication finds most keys routed since the previous one repeated, and the distinct keys fit into
///   `MAX_UNBOUNDED_SET_BYTES`, the buffered keys are moved back into `local_set` and the stream switches to
///   `UnboundedSet`.
/// - `UnboundedSet`: the key is inserted into `local_set`, which now grows without a limit.
/// When a stream finishes, the keys of `local_set` are moved into its buffers, so the build does not read the sets.
///
/// The copies of a few frequent keys would pile up in their buffers until the stream exceeds its budget, so such a buffer
/// is deduplicated on its own.
///
/// With `max_bytes_before_external_group_by`, once the query is over the threshold, as in `Aggregator`, a growing stream
/// drops the repeated keys of its buffers and writes them to a file of its own, so that spills take no lock. The build of a bucket reads its frames from the files of all
/// the streams (see `TemporaryFileFrameReader`). A key may be written by several spills.
///
/// Under a workload memory reservation, the scheduler can ask a stream to spill as well: the route transform of the stream
/// exposes it as `ISpillable`, and the executor runs the same spill between the `work` calls of the transform. A finished
/// stream is not spilled, because the builds read its buffers.
///
/// After a query, `RadixUniqExactEntry` keeps in the statistics of hash tables: the result, the medians over the streams
/// of the number of keys and of distinct keys of a stream, and the number of streams. The distinct keys of
/// a stream that ended in `Routing` are estimated: its buffers hold repeated keys, so a sample of buffers is deduplicated and
/// its count is scaled to all of them. A run that spilled keeps nothing, since its streams do not know their distinct keys.
/// When the same query runs again, with up to twice or half as many streams (the numbers of a stream are scaled to them,
/// because the number of streams of a source varies between the runs):
/// - The sizes of the bucket sets follow from the result, and so does the number of buckets, so that each bucket set
///   fits into half of the L2 cache, unless the buffer of a stream would hold less than two pages of keys: with many
///   streams, the build would walk many tiny scattered buffers and miss the TLB.
/// - A stream starts in `UnboundedSet`, allocated for its distinct keys, if each of its keys was routed at least 8 times
///   and the set fits into `MAX_UNBOUNDED_SET_BYTES`. Otherwise it starts in `BoundedSet` if its distinct keys fit there,
///   and in `Routing` if not. A set from the start costs inserts that miss the cache, which pay only for keys repeated
///   many times, and the bound is far from the one of the switch during the routing, so that the estimate of the
///   distinct keys does not move the streams between the modes from run to run.
/// - A stream in `Routing` with at most 16 times as many keys as distinct keys is not deduplicated, because that costs a pass
///   over keys that the build repeats anyway. A stream with more keys starts as without the statistics.
/// The sets allocated from the start and the keys that are not deduplicated may take at most half of the available memory, and
/// at most the spill threshold. Otherwise, the streams start as without the statistics.
///
/// On `hits` with 16 streams, the later runs of `count(DISTINCT WatchID)` are 1.3x faster than without the statistics,
/// `URLHash` 1.7x, and `EventTime` 1.4x.
class IRadixUniqExactState
{
public:
    virtual ~IRadixUniqExactState() = default;

    /// Routes the rows of `column` (and skips those for which `null_map` is set, if any) for the stream `stream`.
    /// Called only by the route transform of the stream.
    virtual void route(size_t stream, const IColumn & column, const UInt8 * null_map) = 0;
    /// Called once per stream after its last chunk, by the route transform of the stream.
    virtual void finishStream(size_t stream) = 0;
    /// Builds the set of the bucket `bucket` and returns the number of distinct keys in it. Called after all the
    /// streams are finished, concurrently for different buckets.
    virtual size_t buildBucket(size_t bucket) = 0;
    /// The same when the keys are packed pairs of a `GROUP BY` key and an argument: also adds the distinct pairs of the bucket
    /// to the counts of their groups.
    virtual size_t buildBucketGroups(size_t bucket, const RadixUniqExactPairLayout & layout, RadixUniqExactGroupCounts & groups) = 0;
    /// Appends the buffered pairs of the stream, including the spilled ones, to the columns, and frees them. They may repeat.
    /// The stream must not be used after it.
    virtual void drainPairs(size_t stream, const RadixUniqExactPairLayout & layout, IColumn & group_column, IColumn & argument_column) = 0;
    /// Called once with the result, after all the buckets are built.
    virtual void recordStatistics(size_t num_distinct) = 0;

    /// Spilling of a stream on the request of the workload scheduler (see `ISpillable`). Called only by the executor of the
    /// route transform of the stream, between its `work` calls.
    virtual bool canSpillOnRequest() const = 0;
    virtual ProcessorMemoryStats getStreamMemoryStats(size_t stream) const = 0;
    /// Returns the number of bytes freed.
    virtual size_t spillStream(size_t stream) = 0;
    virtual const TemporaryDataOnDiskScope * getSpillScope() const = 0;

    virtual size_t numBuckets() const = 0;

    /// Total number of rows that were passed to `route`, including NULLs.
    size_t numRows() const { return rows.load(std::memory_order_relaxed); }

    /// The work of a build transform: takes the buckets that nobody has taken yet one at a time, and returns the sum of the numbers
    /// of keys that `build_bucket` returns for them. Returns nothing if the query is cancelled, because a partial count must not
    /// reach the result.
    template <typename BuildBucket>
    std::optional<size_t> buildRemainingBuckets(const IProcessor & processor, BuildBucket && build_bucket)
    {
        size_t num_keys = 0;
        for (size_t bucket = claimBucket(); bucket < numBuckets(); bucket = claimBucket())
        {
            if (processor.isCancelled())
                return {};
            num_keys += build_bucket(bucket);
        }
        return num_keys;
    }

    /// The memory of the buffers and sets across all threads is accounted to a tracker of the state, as `Aggregator`
    /// does, so that `EXPLAIN ANALYZE` reports it. The transforms switch to it while they work (see `useOwnTracker`).
    MemoryTracker * getMemoryTracker() const { return memory_tracker.get(); }
    bool useOwnTracker() const;
    std::optional<UInt64> getPeakMemoryUsage() const;

protected:
    std::atomic<size_t> rows{0};

private:
    size_t claimBucket() { return next_bucket.fetch_add(1, std::memory_order_relaxed); }

    std::atomic<size_t> next_bucket{0};
    std::unique_ptr<MemoryTracker> memory_tracker = tryCreateMemoryTrackerUnderCurrentQuery();
};

using RadixUniqExactStatePtr = std::shared_ptr<IRadixUniqExactState>;

/// The keys are spilled only if there is a temporary data scope, and either `max_bytes` is set or the workload scheduler can
/// ask the query to spill.
struct RadixUniqExactSpillParams
{
    size_t max_bytes = 0;
    /// The minimum memory of a stream before it spills, as `min_bytes_before_external_group_by` for a thread.
    size_t min_bytes = 0;
    size_t min_free_disk_space = 0;
    TemporaryDataOnDiskScopePtr tmp_data_scope;
    /// The query runs under a workload memory reservation that can ask it to spill.
    bool spill_on_request = false;
};

/// The argument of `uniqExact` may be `Nullable` and `LowCardinality`: NULLs are skipped as `uniqExact` does.
RadixUniqExactStatePtr createRadixUniqExactState(
    const IDataType & argument_type,
    size_t num_streams,
    const StatsCollectingParams & stats_collecting_params,
    const RadixUniqExactSpillParams & spill_params);


/// Whether the pair of a `GROUP BY` key and an argument of these types is packed into one key without losing anything. Both have
/// 1, 2, 4 or 8 bytes. `RadixUniqExactPairLayout` describes it.
std::optional<RadixUniqExactPairLayout> tryGetRadixUniqExactPairLayout(const IDataType & group_type, const IDataType & argument_type);


class RadixUniqExactRouteTransform final : public IProcessor
{
public:
    RadixUniqExactRouteTransform(SharedHeader input_header, SharedHeader output_header, RadixUniqExactStatePtr state_, size_t stream_, size_t key_position_);

    String getName() const override { return "RadixUniqExactRouteTransform"; }
    Status prepare() override;
    void work() override;

    const IRadixUniqExactState & getState() const { return *state; }

    void setRowsBeforeAggregationCounter(RowsBeforeStepCounterPtr counter) override { rows_before_aggregation.swap(counter); }

    std::span<ISpillable * const> getSpillables() override;
    ProcessorMemoryStats getMemoryStats() const { return state->getStreamMemoryStats(stream); }
    size_t spill(size_t at_least_bytes);
    const TemporaryDataOnDiskScope * getSpillScope() const { return state->getSpillScope(); }

private:
    RadixUniqExactStatePtr state;
    const size_t stream;
    SpillableAdapter<RadixUniqExactRouteTransform> spillable{*this};
    ISpillable * const spillable_ptr = &spillable;
    const size_t key_position;
    RowsBeforeStepCounterPtr rows_before_aggregation;
    Chunk current_chunk;
    bool has_chunk = false;
    bool stream_finished = false;
};

class RadixUniqExactBarrierTransform final : public IProcessor
{
public:
    RadixUniqExactBarrierTransform(SharedHeader header, size_t num_inputs, size_t num_outputs);

    String getName() const override { return "RadixUniqExactBarrierTransform"; }
    Status prepare() override;
};

class RadixUniqExactBuildTransform final : public IProcessor
{
public:
    RadixUniqExactBuildTransform(SharedHeader header, RadixUniqExactStatePtr state_);

    String getName() const override { return "RadixUniqExactBuildTransform"; }
    Status prepare() override;
    void work() override;

private:
    RadixUniqExactStatePtr state;
    Chunk result;
    bool built = false;
};

class RadixUniqExactSumTransform final : public IAccumulatingTransform
{
public:
    RadixUniqExactSumTransform(SharedHeader header, RadixUniqExactStatePtr state_, bool empty_result_for_empty_set_);

    String getName() const override { return "RadixUniqExactSumTransform"; }

protected:
    void consume(Chunk chunk) override;
    Chunk generate() override;

private:
    RadixUniqExactStatePtr state;
    const bool empty_result_for_empty_set;
    UInt64 total = 0;
    bool generated = false;
};

}
