#include <Interpreters/HashJoin/LazyRuntimeBloomFilter.h>

#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Common/CurrentThread.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/memory.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>


namespace ProfileEvents
{
    extern const Event RuntimeFilterHashTableBloomFiltersBuilt;
    extern const Event RuntimeFilterHashTableBloomFiltersNotBuilt;
    extern const Event RuntimeFilterHashTableBloomFilterBuildMicroseconds;
}

namespace DB
{

namespace
{

/// The unit of cost is checking one probe row in a filter that fits in L2.
/// Checks and probes overlap their memory reads, so a read from L3 or memory costs a small multiple of the unit, not the latency ratio.
struct ReadCosts
{
    double in_l3;
    double in_memory;
};

constexpr ReadCosts FILTER_COSTS{.in_l3 = 1.5, .in_memory = 4};
constexpr ReadCosts PROBE_COSTS{.in_l3 = 1.75, .in_memory = 2.5};

/// The cost of one random read from `bytes` of data: 1 up to the size of L2, then linear in log2 of the size,
/// `costs.in_l3` at the size of L3 and `costs.in_memory` from 4 times that.
double readCost(size_t bytes, const ReadCosts & costs)
{
    static const auto l2_bytes = static_cast<double>(getL2CacheSize());
    static const auto l3_bytes = std::max(l2_bytes, static_cast<double>(getL3CacheSize()));
    const auto size = static_cast<double>(bytes);
    if (size <= l2_bytes)
        return 1;
    if (size <= l3_bytes)
        return 1 + (costs.in_l3 - 1) * std::log2(size / l2_bytes) / std::log2(l3_bytes / l2_bytes);
    /// Without an L3 larger than L2, the cost rises from L2 straight to memory.
    const double at_l3 = l3_bytes > l2_bytes ? costs.in_l3 : 1;
    return std::min(costs.in_memory, at_l3 + (costs.in_memory - at_l3) * std::log2(size / l3_bytes) / 2);
}

/// An unmatched probe can require full-key comparisons, so the model charges more for wider map keys.
double unmatchedProbeCost(size_t key_bytes, size_t table_bytes)
{
    return (0.6 + std::ceil(static_cast<double>(key_bytes) / 8)) * readCost(table_bytes, PROBE_COSTS);
}

constexpr size_t FILTER_BYTES_GRANULARITY = RuntimeBloomFilterOfKeyColumn::PARTITIONS * sizeof(SplitBlockBloomFilter::Block);

static_assert(std::has_single_bit(RuntimeBloomFilterOfKeyColumn::PARTITIONS));
constexpr int PARTITION_SHIFT = 64 - std::countr_zero(RuntimeBloomFilterOfKeyColumn::PARTITIONS);

size_t partitionOfHash(UInt64 hash)
{
    return hash >> PARTITION_SHIFT;
}

/// Group hashes by partition. `starts` includes the end of the last run.
/// Count locally to avoid false sharing with threads filling neighboring slots.
void partitionHashes(std::span<const UInt64> hashes, UInt64 * grouped, size_t * starts)
{
    constexpr size_t partitions = RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    std::array<size_t, partitions + 1> local_starts{};
    for (UInt64 hash : hashes)
        ++local_starts[partitionOfHash(hash) + 1];
    for (size_t partition = 0; partition < partitions; ++partition)
        local_starts[partition + 1] += local_starts[partition];

    std::array<size_t, partitions> next{};
    std::copy_n(local_starts.begin(), partitions, next.begin());
    for (UInt64 hash : hashes)
        grouped[next[partitionOfHash(hash)]++] = hash;
    std::ranges::copy(local_starts, starts);
}

/// Hashes per round buffer. The two buffers and the scratch of each thread share 16 bytes per key for `threads / PARTITIONS` of the keys.
/// Each buffer holds at least half of L2.
size_t roundHashBudget(size_t keys, size_t chunk_hashes, size_t threads)
{
    const size_t total_bytes = threads * 2 * sizeof(UInt64) * keys / RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    const size_t scratch_bytes = threads * chunk_hashes * sizeof(UInt64);
    const size_t buffer_bytes = total_bytes > scratch_bytes ? (total_bytes - scratch_bytes) / 2 : 0;
    return std::max(buffer_bytes, getL2CacheSize() / 2) / sizeof(UInt64);
}

size_t roundUpToFilterGranularity(size_t bytes)
{
    return std::max(FILTER_BYTES_GRANULARITY, ::Memory::alignUp(bytes, FILTER_BYTES_GRANULARITY));
}

/// Size an empty build as one key so zero still signals an unusable fill limit.
size_t filterBytesForKeys(size_t keys, Float64 max_ratio_of_set_bits)
{
    const UInt64 bytes = joinBloomFilterBytesForKeys(std::max<size_t>(keys, 1), SplitBlockBloomFilter::BITS_PER_KEY, max_ratio_of_set_bits);
    if (!bytes || bytes > std::numeric_limits<size_t>::max() - (FILTER_BYTES_GRANULARITY - 1))
        return 0;
    return roundUpToFilterGranularity(bytes);
}

/// Choose the lowest estimated pass ratio when every candidate has one.
/// Use the earliest `ON` key to break ties or when any estimate is missing.
size_t keyPositionToBuild(std::span<const DeferredRuntimeBloomFilter> deferred)
{
    const bool all_estimated
        = std::ranges::all_of(deferred, [](const auto & filter) { return filter.descriptor.estimated_pass_ratio.has_value(); });
    return std::ranges::min_element(
               deferred,
               {},
               [all_estimated](const auto & filter)
               { return std::pair(all_estimated ? *filter.descriptor.estimated_pass_ratio : 0.0, filter.key_position); })
        ->key_position;
}

/// A `grace_hash` join inserts the keys while it builds, before the streams know which exact sets overflow. So it takes
/// its key column among all eligible ones.
VectorWithMemoryTracking<DeferredRuntimeBloomFilter> keepKeyColumnToBuild(VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred)
{
    std::erase_if(
        deferred, [key_position = keyPositionToBuild(deferred)](const auto & filter) { return filter.key_position != key_position; });
    return deferred;
}

/// A shared filter must satisfy the strictest fill limit among its targets.
Float64 maxRatioOfSetBits(std::span<const RuntimeBloomFilterOfKeyColumn::Target> targets)
{
    Float64 limit = 1;
    for (const auto & target : targets)
        limit = std::min(limit, target.deferred_filter->maxRatioOfSetBitsInBloomFilter());
    return limit;
}

/// Each key sets one bit per 32-bit word in one block. A bit stays clear with probability about `exp(-keys / (32 * blocks))`.
double estimateKeys(size_t set_bits, size_t blocks)
{
    const double bits = static_cast<double>(blocks) * 256;
    return -32 * static_cast<double>(blocks) * std::log1p(-static_cast<double>(set_bits) / bits);
}

}

VectorWithMemoryTracking<DeferredRuntimeBloomFilter>
deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys, bool decides_from_probed_rows)
{
    VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred;
    if (table_join.getSharedRuntimeFilterDescriptors().empty() || !table_join.oneDisjunct()
        || table_join.strictness() == JoinStrictness::Asof)
        return deferred;

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return deferred;
    auto lookup = query_context->getRuntimeFilterLookup();
    if (!lookup)
        return deferred;

    const auto & key_names = table_join.getOnlyClause().key_names_right;

    for (const auto & descriptor : table_join.getSharedRuntimeFilterDescriptors())
    {
        if (!descriptor.stream_bloom_filter_bytes_if_deferred || (decides_from_probed_rows && !descriptor.checks_probed_rows))
            continue;
        const auto key_name = std::ranges::find(key_names, descriptor.build_key_name);
        if (key_name == key_names.end())
            continue;
        const auto key_value_type = removeLowCardinalityAndNullable(right_keys.getByName(*key_name).type);
        /// Build and probe must hash the same representation of each value.
        if (!removeLowCardinalityAndNullable(descriptor.filter_type)->equals(*key_value_type))
            continue;
        if (!AdaptiveSetRuntimeFilter::isDataTypeSupported(descriptor.filter_type)
            || DenseBitsetRuntimeFilter::isDataTypeSupported(descriptor.filter_type))
            continue; /// A dense bitset takes the place of the Bloom filter for these types.

        lookup->deferBloomFilterToJoin(descriptor.filter_key);
        deferred.push_back({.descriptor = descriptor, .key_position = static_cast<size_t>(key_name - key_names.begin())});
    }
    return deferred;
}

void RuntimeBloomFilterOfKeyColumn::publish(std::span<const Target> targets, size_t keys, HashTableBloomFilter::KeyHashing key_hashing)
{
    const auto bloom_filter = std::make_shared<const SplitBlockBloomFilter>(std::move(*filter));
    for (const Target & target : targets)
    {
        auto runtime_filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            target.deferred_filter->getConfig(),
            RuntimeFilter::HashTableBloom(
                target.deferred_filter->getFilterColumnTargetType(),
                key_hashing,
                bloom_filter,
                keys,
                target.deferred_filter->getRecordedKeyRanges()));
        lookup->replace(target.filter_key, std::move(runtime_filter));
    }
    filter.reset();
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFiltersBuilt, targets.size());
}

VectorWithMemoryTracking<RuntimeBloomFilterOfKeyColumn::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred)
{
    VectorWithMemoryTracking<DeferredRuntimeBloomFilter> still_deferred;
    VectorWithMemoryTracking<RuntimeBloomFilterOfKeyColumn::Target> targets;
    for (const auto & filter : deferred)
    {
        auto existing = lookup.find(filter.descriptor.filter_key);
        if (existing && existing->isDeferredToJoin())
        {
            still_deferred.push_back(filter);
            targets.push_back(
                {.filter_key = filter.descriptor.filter_key, .deferred_filter = std::move(existing), .key_position = filter.key_position});
        }
    }
    if (targets.empty())
        return targets;

    /// A key column whose exact set did not overflow needs no Bloom filter, so the choice ignores it.
    std::erase_if(
        targets, [key_position = keyPositionToBuild(still_deferred)](const auto & target) { return target.key_position != key_position; });
    return targets;
}

LazyRuntimeBloomFilter::LazyRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_,
    VectorWithMemoryTracking<Target> targets_,
    const HashJoinTable & table_,
    std::optional<UInt64> probe_rows_estimate_,
    size_t max_probe_threads,
    bool build_without_cost_check_)
    : targets(std::move(targets_))
    , table(table_)
    , probe_rows_estimate(probe_rows_estimate_)
    , key_column_filter(std::move(lookup_))
    , keys(table.keys())
    , filter_bytes(filterBytesForKeys(keys, maxRatioOfSetBits(targets)))
    , check_cost(readCost(filter_bytes, FILTER_COSTS))
    , unmatched_probe_cost(unmatchedProbeCost(table.mapKeySize(), table.bufferBytes()))
    , chunk_hashes(
          std::max<size_t>(
              1,
              std::min(
                  {keys,
                   getL2CacheSize() / (4 * sizeof(UInt64)),
                   std::max(MIN_CHUNK_HASHES, 2 * keys / (PARTITIONS * (2 * SLOTS_PER_THREAD + 1)))})))
    , max_chunk_tasks(std::min(max_probe_threads, PARTITIONS))
    , round_hash_budget(roundHashBudget(keys, chunk_hashes, max_chunk_tasks))
    , min_groups_per_round((filter_bytes + getL2CacheSize() / 2 - 1) / (getL2CacheSize() / 2))
    , build_without_cost_check(build_without_cost_check_)
{
}

void LazyRuntimeBloomFilter::onProbedRows(size_t rows, size_t found_keys)
{
    if (!isDeciding())
        return;
    size_t rows_so_far = 0;
    {
        std::lock_guard lock(counters_mutex);
        probed_rows += rows;
        probed_found_keys += found_keys;
        rows_so_far = probed_rows;
    }
    if (rows_so_far >= next_decision_rows.load(std::memory_order_relaxed))
        decide();
}

struct LazyRuntimeBloomFilter::Build
{
    struct Progress
    {
        size_t chunks = 0;
        size_t walked_chunks = 0;
        size_t groups = 0;
        size_t claimed_groups = 0;
        size_t inserted_groups = 0;
    };

    struct Round
    {
        Progress progress;
        /// Each slot owns `chunk_hashes` hashes grouped by partition and the `PARTITIONS + 1` offsets of their runs.
        PODArray<UInt64> hashes;
        PODArray<size_t> partition_starts;
    };

    explicit Build(const LazyRuntimeBloomFilter & owner)
        /// Leave room for uneven occupancy when a range ends inside a bucket.
        : ranges_to_walk(owner.table.getCellRanges(
              owner.keys <= owner.chunk_hashes ? owner.chunk_hashes : owner.chunk_hashes - owner.chunk_hashes / 8))
        , slots_per_round(std::clamp<size_t>(owner.round_hash_budget / owner.chunk_hashes, 1, ranges_to_walk.size()))
    {
        std::ranges::reverse(ranges_to_walk);
        for (size_t i = 0; i < std::min(ranges_to_walk.size(), rounds.size()); ++i)
        {
            /// `resize` could exceed the hash budget by rounding up to a power of two.
            rounds[i].hashes.resize_exact(slots_per_round * owner.chunk_hashes);
            rounds[i].partition_starts.resize_exact(slots_per_round * (PARTITIONS + 1));
        }
        /// The pool never holds more scratch arrays than chunk tasks ran at once, and each of those held a slot. So returning a
        /// scratch under the scheduling mutex never allocates.
        free_scratch.reserve(std::min(owner.max_chunk_tasks, rounds.size() * slots_per_round));
    }

    VectorWithMemoryTracking<std::pair<size_t, size_t>> ranges_to_walk;
    const size_t slots_per_round;
    std::array<Round, 2> rounds;
    size_t insert_round = 0;
    bool inserted_any_round = false;
    /// Reuse recently returned scratch while it may still be in cache.
    VectorWithMemoryTracking<PODArray<UInt64>> free_scratch;
};

void LazyRuntimeBloomFilter::onProbedBlock()
{
    if (state.load(std::memory_order_acquire) != State::Building)
        return;

    Stopwatch watch;
    std::shared_ptr<Build> keep_alive;
    std::optional<Task> task;
    {
        std::lock_guard lock(schedule_mutex);
        if (!build_state)
            return;
        task = claimTask();
        if (!task)
            return;
        keep_alive = build_state;
    }

    bool complete = false;
    do
    {
        try
        {
            runTask(*task);
        }
        catch (...)
        {
            std::lock_guard lock(schedule_mutex);
            stopBuild();
            throw;
        }

        std::lock_guard lock(schedule_mutex);
        if (auto * chunk = std::get_if<ChunkTask>(&*task))
            keep_alive->free_scratch.push_back(std::move(chunk->scratch));
        if (!build_state)
            break;
        complete = finishTask(*task);
        if (complete)
        {
            stopBuild();
            break;
        }
        task = claimTask();
        /// Let the publisher release the buffers even if this worker is descheduled as it returns to probing.
        if (!task)
            keep_alive.reset();
    } while (task);

    keep_alive.reset();
    if (complete)
        publish();
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

void LazyRuntimeBloomFilter::decide()
{
    /// The rows of this batch are already counted: the thread that holds the lock or a later decision sees them.
    if (!decision_mutex.try_lock())
        return;
    std::lock_guard lock(decision_mutex, std::adopt_lock);
    if (state.load(std::memory_order_relaxed) != State::Deciding)
        return;

    size_t rows_so_far = 0;
    size_t found_so_far = 0;
    {
        std::lock_guard counters_lock(counters_mutex);
        rows_so_far = probed_rows;
        found_so_far = probed_found_keys;
    }
    if (rows_so_far < next_decision_rows.load(std::memory_order_relaxed))
        return;

    const size_t window_rows = rows_so_far - rows_at_last_decision;
    const double hit_rate = static_cast<double>(found_so_far - found_keys_at_last_decision) / static_cast<double>(window_rows);
    /// With no usable estimate, assume the probe is halfway through.
    const size_t rows_left = probe_rows_estimate && *probe_rows_estimate >= rows_so_far ? *probe_rows_estimate - rows_so_far : rows_so_far;

    rows_at_last_decision = rows_so_far;
    found_keys_at_last_decision = found_so_far;
    /// A sorted probe side may match at first and not later, so decide again each time the probed rows double.
    next_decision_rows.store(rows_so_far * 2, std::memory_order_relaxed);

    /// Count each unmatched row as a row the filter drops.
    /// With several key columns this overcounts: the filter checks one column, where an unmatched row's value can be present.
    const double saved_cost = static_cast<double>(rows_left) * ((1 - hit_rate) * unmatched_probe_cost - check_cost);
    /// Price reading a key and inserting it into the filter as one unmatched probe.
    const bool build = filter_bytes && (build_without_cost_check || saved_cost >= static_cast<double>(keys) * unmatched_probe_cost);
    LOG_TRACE(
        getLogger("LazyRuntimeBloomFilter"),
        "{} a Bloom filter of {} bytes for {} keys: {:.3f} of {} probed rows matched, {} rows left",
        build ? "Building" : "Not building",
        filter_bytes,
        keys,
        hit_rate,
        window_rows,
        rows_left);

    if (!build)
    {
        if (!declined)
            ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFiltersNotBuilt, targets.size());
        declined = true;
        return;
    }

    startBuild();
}

void LazyRuntimeBloomFilter::startBuild()
{
    Stopwatch watch;
    try
    {
        /// Zeroing a large filter in this thread would delay every builder, so the first insert round clears it.
        key_column_filter.allocateUninitialized(filter_bytes);
        auto build = std::make_shared<Build>(*this);
        std::lock_guard lock(schedule_mutex);
        build_state = std::move(build);
        state.store(State::Building, std::memory_order_release);
    }
    catch (...)
    {
        state.store(State::Done, std::memory_order_release);
        throw;
    }
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

std::optional<LazyRuntimeBloomFilter::Task> LazyRuntimeBloomFilter::claimTask()
{
    auto & build = *build_state;
    auto & oldest = build.rounds[build.insert_round];
    auto & progress = oldest.progress;
    /// Only the oldest round can insert. A partial round stays open while a walk can still return a tail.
    /// Use at least as many insert tasks as chunk tasks when the partition count permits it.
    if (!progress.groups && progress.chunks && progress.walked_chunks == progress.chunks
        && (progress.chunks == build.slots_per_round || build.ranges_to_walk.empty()))
        progress.groups = std::clamp<size_t>(std::max(progress.chunks, min_groups_per_round), 1, PARTITIONS);

    if (progress.claimed_groups < progress.groups)
    {
        const size_t group = progress.claimed_groups++;
        return GroupTask{
            .round = build.insert_round,
            .first_partition = PARTITIONS * group / progress.groups,
            .end_partition = PARTITIONS * (group + 1) / progress.groups,
            .hashes = oldest.hashes.data(),
            .partition_starts = oldest.partition_starts.data(),
            .chunks = progress.chunks,
            .clear_blocks = !build.inserted_any_round};
    }

    if (build.ranges_to_walk.empty())
        return {};

    const size_t fill_round = progress.chunks < build.slots_per_round ? build.insert_round : 1 - build.insert_round;
    auto & buffer = build.rounds[fill_round];
    if (buffer.progress.chunks == build.slots_per_round)
        return {};

    const auto & first = build.rounds[0].progress;
    const auto & second = build.rounds[1].progress;
    const size_t active_chunks = (first.chunks - first.walked_chunks) + (second.chunks - second.walked_chunks);
    if (active_chunks >= max_chunk_tasks)
        return {};

    const auto [begin, end] = build.ranges_to_walk.back();
    build.ranges_to_walk.pop_back();
    /// With an empty pool, the task allocates its scratch after the mutex is released.
    PODArray<UInt64> scratch;
    if (!build.free_scratch.empty())
    {
        scratch = std::move(build.free_scratch.back());
        build.free_scratch.pop_back();
    }
    const size_t slot = buffer.progress.chunks++;
    return ChunkTask{
        .round = fill_round,
        .begin = begin,
        .end = end,
        .hashes = buffer.hashes.data() + slot * chunk_hashes,
        .partition_starts = buffer.partition_starts.data() + slot * (PARTITIONS + 1),
        .scratch = std::move(scratch)};
}

void LazyRuntimeBloomFilter::runTask(Task & task)
{
    if (auto * chunk = std::get_if<ChunkTask>(&task))
    {
        if (chunk->scratch.empty())
            chunk->scratch.resize_exact(chunk_hashes);
        const auto walked
            = table.writeKeyHashes(chunk->begin, chunk->end, targets.front().key_position, {chunk->scratch.data(), chunk_hashes});
        chunk->resume_offset = walked.resume_offset;
        partitionHashes({chunk->scratch.data(), walked.count}, chunk->hashes, chunk->partition_starts);
        return;
    }

    const auto & group = std::get<GroupTask>(task);
    auto & filter = key_column_filter.getFilter();
    if (group.clear_blocks)
    {
        /// Clear partitions even when this round has no hashes for them.
        const size_t blocks_per_partition = filter.getBlockCount() / PARTITIONS;
        filter.clearBlocks(group.first_partition * blocks_per_partition, group.end_partition * blocks_per_partition);
    }
    for (size_t partition = group.first_partition; partition < group.end_partition; ++partition)
    {
        for (size_t chunk = 0; chunk < group.chunks; ++chunk)
        {
            const UInt64 * grouped = group.hashes + chunk * chunk_hashes;
            const size_t * starts = group.partition_starts + chunk * (PARTITIONS + 1);
            filter.insertHashes(grouped + starts[partition], starts[partition + 1] - starts[partition]);
        }
    }
}

bool LazyRuntimeBloomFilter::finishTask(const Task & task)
{
    auto & build = *build_state;
    if (const auto * chunk = std::get_if<ChunkTask>(&task))
    {
        /// Each claimed range returns at most one tail, so the range stack cannot grow beyond its initial size.
        if (chunk->resume_offset != chunk->end)
            build.ranges_to_walk.emplace_back(chunk->resume_offset, chunk->end);
        auto & progress = build.rounds[chunk->round].progress;
        ++progress.walked_chunks;
        return false;
    }

    const auto & group = std::get<GroupTask>(task);
    chassert(group.round == build.insert_round);
    auto & progress = build.rounds[group.round].progress;
    if (++progress.inserted_groups < progress.groups)
        return false;

    progress = {};
    build.inserted_any_round = true;
    build.insert_round = 1 - build.insert_round;
    return build.rounds[build.insert_round].progress.chunks == 0 && build.ranges_to_walk.empty();
}

void LazyRuntimeBloomFilter::stopBuild()
{
    state.store(State::Done, std::memory_order_release);
    build_state.reset();
}

void LazyRuntimeBloomFilter::publish()
{
    const auto key_hashing = HashJoinTable::isPackedStringType(table.type()) ? HashTableBloomFilter::KeyHashing::PackedString
                                                                             : HashTableBloomFilter::KeyHashing::Bytes;
    /// The distinct tuple count bounds the number of distinct values in the key column.
    key_column_filter.publish(targets, keys, key_hashing);
}

GraceRuntimeBloomFilter::GraceRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred_, size_t max_bytes)
    : lookup(std::move(lookup_))
    , deferred(keepKeyColumnToBuild(std::move(deferred_)))
    , key_column_filter(lookup)
{
    /// Size for half fill until the build streams supply their limits.
    const size_t bytes_for_estimated_rows = filterBytesForKeys(deferred.front().descriptor.build_rows_estimate.value_or(0), 1);
    const size_t aligned_max_bytes = max_bytes / FILTER_BYTES_GRANULARITY * FILTER_BYTES_GRANULARITY;
    size_t bytes = std::min(bytes_for_estimated_rows, aligned_max_bytes);
    for (const auto & filter : deferred)
        bytes = std::max<size_t>(bytes, filter.descriptor.stream_bloom_filter_bytes_if_deferred);
    filter_bytes = roundUpToFilterGranularity(bytes);
}

void GraceRuntimeBloomFilter::insert(const Block & block)
{
    Stopwatch watch;
    PaddedPODArray<UInt64> hashes;
    PaddedPODArray<UInt64> grouped;
    HashTableBloomFilter::appendHashesOfKeys(*block.getByName(deferred.front().descriptor.build_key_name).column, hashes);
    std::call_once(allocated, [&] { key_column_filter.allocate(filter_bytes); });

    constexpr size_t partitions = RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    /// Start each insert at a different partition to reduce lock contention.
    const size_t first_partition = next_first_partition.fetch_add(1, std::memory_order_relaxed);
    std::array<size_t, partitions + 1> starts{};
    grouped.resize(hashes.size());
    partitionHashes(hashes, grouped.data(), starts.data());

    auto & filter = key_column_filter.getFilter();
    for (size_t i = 0; i < partitions; ++i)
    {
        const size_t partition = (first_partition + i) % partitions;
        const size_t count = starts[partition + 1] - starts[partition];
        if (!count)
            continue;
        std::lock_guard lock(partition_mutexes[partition]);
        filter.insertHashes(grouped.data() + starts[partition], count);
    }
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

void GraceRuntimeBloomFilter::publish()
{
    Stopwatch watch;
    const auto targets = findDeferredFilterTargets(*lookup, deferred);
    if (targets.empty())
        return;

    /// A build without rows publishes the smallest filter.
    std::call_once(allocated, [&] { key_column_filter.allocate(FILTER_BYTES_GRANULARITY); });
    auto & bloom_filter = key_column_filter.getFilter();
    const Float64 limit = maxRatioOfSetBits(targets);
    auto ratio_of_set_bits = [](const SplitBlockBloomFilter & filter, size_t set_bits)
    { return static_cast<double>(set_bits) / static_cast<double>(filter.getFilterSizeBytes() * 8); };

    const size_t set_bits = bloom_filter.countSetBits();
    const double ratio = ratio_of_set_bits(bloom_filter, set_bits);
    /// With every bit set, the occupancy estimate is infinite.
    if (ratio > limit || ratio >= 1)
    {
        ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFiltersNotBuilt, targets.size());
        ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
        return;
    }
    const auto keys = static_cast<size_t>(std::llround(estimateKeys(set_bits, bloom_filter.getBlockCount())));

    const size_t wanted_bytes = filterBytesForKeys(keys, limit);
    while (wanted_bytes && bloom_filter.getBlockCount() % 2 == 0 && bloom_filter.getFilterSizeBytes() / 2 >= wanted_bytes)
    {
        auto half = bloom_filter.halved();
        if (ratio_of_set_bits(half, half.countSetBits()) > limit)
            break;
        bloom_filter = std::move(half);
    }

    LOG_TRACE(
        getLogger("GraceRuntimeBloomFilter"),
        "Bloom filter of key column {}: about {} keys, {} bytes",
        deferred.front().descriptor.build_key_name,
        keys,
        bloom_filter.getFilterSizeBytes());

    key_column_filter.publish(targets, keys, HashTableBloomFilter::KeyHashing::Bytes);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

}
