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
struct JoinBloomFilterCandidate
{
    SharedRuntimeFilterDescriptor descriptor;
    size_t key_position = 0;
};

/// How a join takes over the Bloom filters of the runtime filters built from its build side, in order:
/// 1. While `JoinStep::updatePipeline` builds the pipeline, `HashJoin::takeOverJoinBloomFilters` and
///    `GraceHashJoin::takeOverJoinBloomFilters` call `leaveBloomFiltersToJoin`, which marks the keys the join takes over in the
///    lookup and returns them as candidates.
/// 2. On its first chunk, `BuildRuntimeFilterTransform::transform` copies the lookup's mark of its key onto the filter it builds.
/// 3. When a marked exact set overflows in its stream, `AdaptiveSetRuntimeFilter::switchToApproximateFilter` drops its keys instead
///    of building a Bloom filter, and a merge passes the drop on. The filter then passes every row until the join replaces it.
/// 4. After the build, the join finds the merged filters of the one key column it builds that wait for it.
/// 5. The join replaces them with one Bloom filter (`JoinBloomFilterOfKeyColumn::publish`). Whatever it does not replace keeps
///    passing every row: the filters of other key columns of a hash join, also after it spills to a grace hash join, and the
///    filters of a table made direct-addressed after the build, of a cost check or a sizing that fails, of a build over its memory
///    limit, of a filter over its fill limit, of an empty build table, or of a probe that ends first.
/// Every mark precedes the first build chunk, because no processor runs before the whole pipeline is built. The build streams
/// register their filters before closing their output, so the join finds them unless it stopped reading its build side early.

/// With `decides_from_probed_rows`, take over only the filters that check the join's probe rows. Without it, the join builds while
/// it reads its build side, so take over only the filters of the key column it will build.
VectorWithMemoryTracking<JoinBloomFilterCandidate>
leaveBloomFiltersToJoin(const TableJoin & table_join, const Block & right_keys, bool decides_from_probed_rows);

/// The memory limit of a join Bloom filter: half of `spill_threshold`, the spill threshold of the join, or `max_bytes_in_join` if
/// the join has no spill threshold.
size_t joinBloomFilterMaxBytes(size_t spill_threshold, size_t max_bytes_in_join);

/// Shared by all targets of its key column.
class JoinBloomFilterOfKeyColumn
{
public:
    struct Target
    {
        String filter_key;
        RuntimeFilterConstPtr registered_filter;
        size_t key_position;
    };

    /// Builders insert each `SplitBlockBloomFilter::partitionOf` partition from one thread at a time.
    static constexpr size_t PARTITIONS = 256;

    explicit JoinBloomFilterOfKeyColumn(RuntimeFilterLookupPtr lookup_) : lookup(std::move(lookup_)) { }

    /// Call after allocation and before `publish`.
    SplitBlockBloomFilter & getFilter() { return *filter; }

    /// `bytes` must be a multiple of the size of `PARTITIONS` blocks.
    void allocate(size_t bytes) { filter.emplace(bytes); }
    void allocateUninitialized(size_t bytes)
    {
        filter.emplace(bytes, SplitBlockBloomFilter::Uninitialized{});
        chassert(filter->getBlockCount() % PARTITIONS == 0);
    }

    /// Replace the registered targets and release the build filter.
    void publish(std::span<const Target> targets, JoinBloomFilter::KeyHashing key_hashing);

private:
    const RuntimeFilterLookupPtr lookup;
    std::optional<SplitBlockBloomFilter> filter;
};

/// Unless `build_without_cost_check` is set, probe threads use the hit rate to decide whether to build the filter from the
/// finished hash table. They can fill one round while inserting the other. Each group has exclusive access to its partitions,
/// so the inserts need no lock.
/// Memory: with `C = chunk_hashes`, `T = max_chunk_tasks` and `S` slots per round, a build holds `filter_bytes` for the filter,
/// two rounds (one if the table splits into one cell range) of `S * 8 * (C + PARTITIONS + 1)` bytes, at most `min(T, 2 * S)`
/// scratch arrays of `8 * C` bytes, one per chunk task running at once, and small lists of ranges and free scratch. `S` is the
/// number of slots whose hashes fit in `max(L2 / 2, 8 * T * (keys / PARTITIONS - C / 2))` bytes, but at most one per range, so
/// the hashes of both rounds and the scratch take at most `max(16 * T * keys / PARTITIONS, L2 + 8 * T * C)` bytes.
/// `create` checks the filter and this bound against the memory limit before anything is allocated.
/// Termination: a walk either finishes its range or fills its scratch and returns one shorter tail, so the range list never
/// outgrows its initial size. Walks fill the oldest round before the other, and only the oldest round inserts, once its walks
/// are done and it is full or no range is left, so no walk adds to an inserting round. The build is complete when a round has
/// inserted, no range is left and the other round holds no chunk. Until then, whenever no task runs, one can be claimed: a
/// worker finds none only while another runs a task, so the build never waits for another probed block. A table of one range
/// returns no tail, which would go to the second round, which has no buffer: `getCellRanges` cuts a range once the bucket sizes
/// add up to more than a scratch holds, and the walk writes one hash per cell that `size` counts.
/// Workers: a worker leaves only between tasks, unless its task throws and stops the build. It holds `keep_alive` while it runs
/// tasks and drops it under the mutex when it finds none, so the worker that completes the build frees the buffers before it
/// publishes. After a stop, a worker still in a task keeps the buffers until the task returns, and the filter stays allocated
/// until this object is destroyed. Only `publish` takes the filter, once the build is complete.
class HashJoinBloomFilter
{
    using Target = JoinBloomFilterOfKeyColumn::Target;

public:
    /// Call after the build. Returns null without a query context, if the streams left no filter to the join, if `table` is
    /// direct-addressed, or if the filter and the hashes of the build can take more than a nonzero `max_bytes` (see
    /// `joinBloomFilterMaxBytes`). `table` must stay unchanged and outlive the object, which reads it during the probe. `HashJoin`
    /// ensures both: `runPostBuildPhase` calls `create` after the last change to the maps and before the probe starts, and the
    /// join, which outlives its probe, keeps the object in a member declared after `data`, which holds `table`. Before a spill
    /// frees the maps, `SpillingHashJoin` moves the candidates to `GraceHashJoin`, whose in-memory joins get none.
    static std::unique_ptr<HashJoinBloomFilter>
    create(const HashJoinTable & table, std::span<const JoinBloomFilterCandidate> candidates, size_t max_bytes);

    HashJoinBloomFilter(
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
        /// `runTask` advances it to the first key that did not fit.
        size_t begin;
        size_t end;
        UInt64 * hashes;
        size_t * partition_starts;
        /// Hashing into per-task scratch lets the round slots hold only grouped hashes, so they fit more chunks.
        PODArray<UInt64> scratch;
    };

    struct GroupTask
    {
        size_t first_partition;
        size_t end_partition;
        const UInt64 * hashes;
        const size_t * partition_starts;
        size_t chunks;
        bool clear_blocks;
    };

    using Task = std::variant<ChunkTask, GroupTask>;

    struct Build;
    static constexpr size_t PARTITIONS = JoinBloomFilterOfKeyColumn::PARTITIONS;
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
    JoinBloomFilterOfKeyColumn key_column_filter;
    const size_t keys;
    const size_t filter_bytes;
    const double check_cost;
    const double unmatched_probe_cost;

    /// Cap the scratch and its destination slot at a quarter of L2 each so both fit during partitioning.
    /// For a smaller table, a thread's `2 * keys / PARTITIONS` hashes split into its scratch and `SLOTS_PER_THREAD` slots in each
    /// of the two round buffers, unless a part would get fewer than `MIN_CHUNK_HASHES`.
    const size_t chunk_hashes;
    const size_t max_chunk_tasks;
    /// Target half of L2 per insert group, with at most one group per partition.
    const size_t min_groups_per_round;
    const bool build_without_cost_check;

    std::atomic<State> state = State::Deciding;
    /// One lock adds the rows and the found keys of a batch, so that a decision counts both from the same batches.
    std::mutex counters_mutex;
    size_t probed_rows TSA_GUARDED_BY(counters_mutex) = 0;
    size_t probed_found_keys TSA_GUARDED_BY(counters_mutex) = 0;
    /// The first nonempty batch makes a decision eligible, even with `build_without_cost_check`: only probe threads run the build
    /// tasks, so an earlier start would not build sooner, and a join with an empty probe side needs no filter.
    std::atomic<size_t> next_decision_rows = 1;

    std::mutex decision_mutex;
    size_t rows_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;
    size_t found_keys_at_last_decision TSA_GUARDED_BY(decision_mutex) = 0;

    std::mutex schedule_mutex;
    std::shared_ptr<Build> build_state TSA_GUARDED_BY(schedule_mutex);
};

/// Collect build keys before `GraceHashJoin` partitions the rows. The first `insert` allocates the filter, so building the
/// pipeline allocates none.
class GraceJoinBloomFilter
{
public:
    GraceJoinBloomFilter(
        RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates_, size_t max_bytes);

    /// Build threads may call `insert` concurrently.
    void insert(const Block & block);

    /// Call once, after the last `insert`.
    void publish();

private:
    const RuntimeFilterLookupPtr lookup;
    const VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates;
    JoinBloomFilterOfKeyColumn key_column_filter;
    size_t filter_bytes = 0;
    std::once_flag allocated;
    std::array<std::mutex, JoinBloomFilterOfKeyColumn::PARTITIONS> partition_mutexes;
    std::atomic<size_t> next_first_partition = 0;
};

}
