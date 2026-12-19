#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>

#include <Core/Block.h>
#include <Core/Settings.h>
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
    extern const Event RuntimeFilterJoinBloomFiltersBuilt;
    extern const Event RuntimeFilterJoinBloomFiltersNotBuiltForTable;
    extern const Event RuntimeFilterJoinBloomFiltersDeclinedByCost;
    extern const Event RuntimeFilterJoinBloomFiltersDeclinedByFillLimit;
    extern const Event RuntimeFilterJoinBloomFiltersDeclinedByMemory;
    extern const Event RuntimeFilterJoinBloomFilterBuildMicroseconds;
}

namespace DB
{

namespace Setting
{
extern const SettingsMaxThreads max_threads;
}

namespace
{

/// A filter check in L2 costs 1.
/// Overlapping reads keep the relative costs of L3 and memory accesses below their latency ratios.
constexpr double COST_IN_L3 = 2;
constexpr double COST_IN_MEMORY = 3;

/// The cost of one random read from `bytes` of data, interpolated in `log2(bytes)` between cache sizes.
/// It reaches `COST_IN_MEMORY` at four times the larger of the L2 and L3 sizes.
double readCost(size_t bytes)
{
    static const auto l2_bytes = static_cast<double>(getL2CacheSize());
    static const auto l3_bytes = std::max(l2_bytes, static_cast<double>(getL3CacheSize()));
    const auto size = static_cast<double>(bytes);
    if (size <= l2_bytes)
        return 1;
    if (size <= l3_bytes)
        return 1 + (COST_IN_L3 - 1) * std::log2(size / l2_bytes) / std::log2(l3_bytes / l2_bytes);
    /// Without an L3 larger than L2, the cost rises from L2 straight to memory.
    const double at_l3 = l3_bytes > l2_bytes ? COST_IN_L3 : 1;
    return std::min(COST_IN_MEMORY, at_l3 + (COST_IN_MEMORY - at_l3) * std::log2(size / l3_bytes) / 2);
}

/// An unmatched probe can require full-key comparisons, so the model charges more for wider map keys.
double unmatchedProbeCost(size_t key_bytes, size_t table_bytes)
{
    return (0.6 + std::ceil(static_cast<double>(key_bytes) / 8)) * readCost(table_bytes);
}

/// Filter sizes are multiples of 8 KiB, one 32-byte block per partition, so that each partition gets whole blocks.
constexpr size_t FILTER_BYTES_GRANULARITY = JoinBloomFilterOfKeyColumn::PARTITIONS * sizeof(SplitBlockBloomFilter::Block);

static_assert(std::has_single_bit(JoinBloomFilterOfKeyColumn::PARTITIONS));

/// `starts` includes the end of the last run.
/// Count locally to avoid false sharing with threads filling neighboring slots.
void partitionHashes(std::span<const UInt64> hashes, UInt64 * grouped, size_t * starts)
{
    constexpr size_t partitions = JoinBloomFilterOfKeyColumn::PARTITIONS;
    std::array<size_t, partitions + 1> local_starts{};
    for (UInt64 hash : hashes)
        ++local_starts[SplitBlockBloomFilter::partitionOf(hash, partitions) + 1];
    for (size_t partition = 0; partition < partitions; ++partition)
        local_starts[partition + 1] += local_starts[partition];

    std::array<size_t, partitions> next{};
    std::copy_n(local_starts.begin(), partitions, next.begin());
    for (UInt64 hash : hashes)
        grouped[next[SplitBlockBloomFilter::partitionOf(hash, partitions)]++] = hash;
    std::ranges::copy(local_starts, starts);
}

/// Returns hashes per round buffer, see the memory of `HashJoinBloomFilter`.
size_t roundHashBudget(size_t keys, size_t chunk_hashes, size_t threads)
{
    const size_t total_bytes = threads * 2 * sizeof(UInt64) * keys / JoinBloomFilterOfKeyColumn::PARTITIONS;
    const size_t scratch_bytes = threads * chunk_hashes * sizeof(UInt64);
    const size_t buffer_bytes = total_bytes > scratch_bytes ? (total_bytes - scratch_bytes) / 2 : 0;
    return std::max(buffer_bytes, getL2CacheSize() / 2) / sizeof(UInt64);
}

size_t roundUpToFilterGranularity(size_t bytes)
{
    return std::max(FILTER_BYTES_GRANULARITY, ::Memory::alignUp(bytes, FILTER_BYTES_GRANULARITY));
}

/// Treat an empty build as one key so zero still means the filter cannot be sized.
size_t filterBytesForKeys(size_t keys, Float64 max_ratio_of_set_bits)
{
    const UInt64 bytes = joinBloomFilterBytesForKeys(std::max<size_t>(keys, 1), max_ratio_of_set_bits);
    if (!bytes || bytes > std::numeric_limits<size_t>::max() - (FILTER_BYTES_GRANULARITY - 1))
        return 0;
    return roundUpToFilterGranularity(bytes);
}

/// Choose the lowest estimated pass ratio when every candidate has one.
/// Use the earliest `ON` key to break ties or when any estimate is missing.
size_t keyPositionToBuild(std::span<const JoinBloomFilterCandidate> candidates)
{
    const bool all_estimated
        = std::ranges::all_of(candidates, [](const auto & filter) { return filter.descriptor.estimated_pass_ratio.has_value(); });
    return std::ranges::min_element(
               candidates,
               {},
               [all_estimated](const auto & filter)
               { return std::pair(all_estimated ? *filter.descriptor.estimated_pass_ratio : 0.0, filter.key_position); })
        ->key_position;
}

/// `grace_hash` must choose a column before it knows which exact sets will overflow. A hash join that spills hands over the
/// candidates of every key column.
VectorWithMemoryTracking<JoinBloomFilterCandidate> keepKeyColumnToBuild(VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates)
{
    std::erase_if(
        candidates, [key_position = keyPositionToBuild(candidates)](const auto & filter) { return filter.key_position != key_position; });
    return candidates;
}

/// After the build, return the targets still left to the join, for the one key column it builds.
VectorWithMemoryTracking<JoinBloomFilterOfKeyColumn::Target>
findTargetsLeftToJoin(const IRuntimeFilterLookup & lookup, std::span<const JoinBloomFilterCandidate> candidates)
{
    VectorWithMemoryTracking<JoinBloomFilterCandidate> left_to_join;
    VectorWithMemoryTracking<JoinBloomFilterOfKeyColumn::Target> targets;
    for (const auto & filter : candidates)
    {
        auto existing = lookup.find(filter.descriptor.filter_key);
        if (existing && existing->waitsForJoinBloomFilter())
        {
            left_to_join.push_back(filter);
            targets.push_back(
                {.filter_key = filter.descriptor.filter_key,
                 .registered_filter = std::move(existing),
                 .key_position = filter.key_position});
        }
    }
    if (targets.empty())
        return targets;

    /// A key column whose exact set did not overflow needs no Bloom filter, so the choice ignores it.
    std::erase_if(
        targets, [key_position = keyPositionToBuild(left_to_join)](const auto & target) { return target.key_position != key_position; });
    return targets;
}

/// A shared filter must satisfy the strictest fill limit among its targets.
Float64 maxRatioOfSetBits(std::span<const JoinBloomFilterOfKeyColumn::Target> targets)
{
    Float64 limit = 1;
    for (const auto & target : targets)
        limit = std::min(limit, target.registered_filter->maxRatioOfSetBitsInBloomFilter());
    return limit;
}

}

VectorWithMemoryTracking<JoinBloomFilterCandidate>
leaveBloomFiltersToJoin(const TableJoin & table_join, const Block & right_keys, bool decides_from_probed_rows)
{
    VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates;
    if (table_join.getSharedRuntimeFilterDescriptors().empty())
        return candidates;
    const auto log = getLogger("JoinBloomFilter");
    if (!table_join.oneDisjunct() || table_join.strictness() == JoinStrictness::Asof)
    {
        LOG_TRACE(
            log,
            "The join does not take over runtime filters: {}",
            table_join.oneDisjunct() ? "it is an ASOF join" : "its ON clause has several disjuncts");
        return candidates;
    }

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return candidates;
    auto lookup = query_context->getRuntimeFilterLookup();
    if (!lookup)
        return candidates;

    const auto & key_names = table_join.getOnlyClause().key_names_right;

    for (const auto & descriptor : table_join.getSharedRuntimeFilterDescriptors())
    {
        const auto key_name = std::ranges::find(key_names, descriptor.build_key_name);
        const char * skip_reason = nullptr;
        if (!descriptor.stream_bloom_filter_bytes_if_left_to_join)
            skip_reason = "the planner keeps the stream filter";
        else if (decides_from_probed_rows && !descriptor.checks_probed_rows)
            skip_reason = "it does not check the probe input of the join";
        else if (key_name == key_names.end())
            skip_reason = "its build key is not a key of the ON clause";
        /// Build and probe must hash the same representation of each value.
        else if (!removeLowCardinalityAndNullable(descriptor.filter_type)
                      ->equals(*removeLowCardinalityAndNullable(right_keys.getByName(*key_name).type)))
            skip_reason = "its type differs from the type of the build key";
        /// A dense bitset takes the place of the Bloom filter for these types.
        else if (
            !AdaptiveSetRuntimeFilter::isDataTypeSupported(descriptor.filter_type)
            || DenseBitsetRuntimeFilter::isDataTypeSupported(descriptor.filter_type))
            skip_reason = "the stream filter of its type is never a Bloom filter";
        if (skip_reason)
        {
            LOG_TRACE(log, "The join does not take over the runtime filter {}: {}", descriptor.filter_key, skip_reason);
            continue;
        }

        candidates.push_back({.descriptor = descriptor, .key_position = static_cast<size_t>(key_name - key_names.begin())});
    }

    if (!decides_from_probed_rows && !candidates.empty())
        candidates = keepKeyColumnToBuild(std::move(candidates));
    for (const auto & filter : candidates)
        lookup->leaveBloomFilterToJoin(filter.descriptor.filter_key);
    return candidates;
}

size_t joinBloomFilterMaxBytes(size_t spill_threshold, size_t max_bytes_in_join)
{
    return spill_threshold ? spill_threshold / 2 : max_bytes_in_join;
}

void JoinBloomFilterOfKeyColumn::publish(std::span<const Target> targets, JoinBloomFilter::KeyHashing key_hashing)
{
    const auto bloom_filter = std::make_shared<const SplitBlockBloomFilter>(std::move(*filter));
    for (const Target & target : targets)
    {
        auto runtime_filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            target.registered_filter->getConfig(),
            RuntimeFilter::JoinBloom(
                target.registered_filter->getFilterColumnTargetType(),
                key_hashing,
                bloom_filter,
                target.registered_filter->getRecordedKeyRanges()));
        lookup->replace(target.filter_key, std::move(runtime_filter));
    }
    filter.reset();
    ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFiltersBuilt, targets.size());
}

std::unique_ptr<HashJoinBloomFilter>
HashJoinBloomFilter::create(const HashJoinTable & table, std::span<const JoinBloomFilterCandidate> candidates, size_t max_bytes)
{
    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return {};
    auto lookup = query_context->getRuntimeFilterLookup();

    auto targets = findTargetsLeftToJoin(*lookup, candidates);
    if (targets.empty())
        return {};

    /// `HashJoin::takeOverJoinBloomFilters` gives no candidates for a hash-only or direct-addressed table, so this declines a table
    /// that the fixed hash table conversion made direct-addressed after the build. Its lookup is already cheaper than a Bloom filter check.
    if (!HashJoinTable::canWriteRuntimeBloomFilterHashes(table.type()))
    {
        ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFiltersNotBuiltForTable, targets.size());
        return {};
    }

    auto join_bloom_filter = std::make_unique<HashJoinBloomFilter>(
        std::move(lookup),
        std::move(targets),
        table,
        candidates.front().descriptor.probe_rows_estimate,
        query_context->getSettingsRef()[Setting::max_threads],
        candidates.front().descriptor.build_without_cost_check);
    /// `peak_bytes` bounds the filter, the hashes of the rounds and the scratch, see `Memory` in the class comment. A decline here
    /// is final: the join keeps no object, so it neither samples the probe nor decides again. A filter that cannot be sized is
    /// left to the cost decision.
    const size_t tasks = join_bloom_filter->max_chunk_tasks;
    const size_t peak_bytes = join_bloom_filter->filter_bytes
        + std::max(16 * tasks * join_bloom_filter->keys / PARTITIONS, getL2CacheSize() + 8 * tasks * join_bloom_filter->chunk_hashes);
    if (max_bytes && join_bloom_filter->filter_bytes && peak_bytes > max_bytes)
    {
        LOG_TRACE(
            getLogger("HashJoinBloomFilter"),
            "Not building a Bloom filter: its build takes up to {} bytes, over the limit of {}",
            peak_bytes,
            max_bytes);
        ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFiltersDeclinedByMemory, join_bloom_filter->targets.size());
        return {};
    }
    return join_bloom_filter;
}

HashJoinBloomFilter::HashJoinBloomFilter(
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
    , check_cost(readCost(filter_bytes))
    , unmatched_probe_cost(unmatchedProbeCost(table.mapKeySize(), table.bufferBytes()))
    , chunk_hashes(
          std::max<size_t>(
              1,
              std::min(
                  {keys,
                   getL2CacheSize() / (4 * sizeof(UInt64)),
                   std::max(MIN_CHUNK_HASHES, 2 * keys / (PARTITIONS * (2 * SLOTS_PER_THREAD + 1)))})))
    , max_chunk_tasks(std::min(max_probe_threads, PARTITIONS))
    , min_groups_per_round((filter_bytes + getL2CacheSize() / 2 - 1) / (getL2CacheSize() / 2))
    , build_without_cost_check(build_without_cost_check_)
{
}

void HashJoinBloomFilter::onProbedRows(size_t rows, size_t found_keys)
{
    if (!isDeciding())
        return;
    size_t rows_so_far = 0;
    size_t found_so_far = 0;
    {
        std::lock_guard lock(counters_mutex);
        probed_rows += rows;
        probed_found_keys += found_keys;
        rows_so_far = probed_rows;
        found_so_far = probed_found_keys;
    }
    if (rows_so_far >= next_decision_rows.load(std::memory_order_relaxed))
        decide(rows_so_far, found_so_far);
}

struct HashJoinBloomFilter::Build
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

    explicit Build(const HashJoinBloomFilter & owner)
        /// Leave room for uneven occupancy when a range ends inside a bucket.
        : ranges_to_walk(owner.table.getCellRanges(
              owner.keys <= owner.chunk_hashes ? owner.chunk_hashes : owner.chunk_hashes - owner.chunk_hashes / 8))
        , slots_per_round(
              std::clamp<size_t>(
                  roundHashBudget(owner.keys, owner.chunk_hashes, owner.max_chunk_tasks) / owner.chunk_hashes, 1, ranges_to_walk.size()))
    {
        std::ranges::reverse(ranges_to_walk);
        for (size_t i = 0; i < std::min(ranges_to_walk.size(), rounds.size()); ++i)
        {
            /// `resize` could exceed the hash budget by rounding up to a power of two.
            rounds[i].hashes.resize_exact(slots_per_round * owner.chunk_hashes);
            rounds[i].partition_starts.resize_exact(slots_per_round * (PARTITIONS + 1));
        }
        /// Room for every scratch, so that returning one under the lock does not allocate.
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

void HashJoinBloomFilter::onProbedBlock()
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
        if (!task)
            keep_alive.reset();
    } while (task);

    keep_alive.reset();
    if (complete)
        publish();
    ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

void HashJoinBloomFilter::decide(size_t rows_so_far, size_t found_so_far)
{
    /// The rows of this batch are already counted, so a later decision sees them.
    if (!decision_mutex.try_lock())
        return;
    std::lock_guard lock(decision_mutex, std::adopt_lock);
    if (!isDeciding())
        return;
    /// Another decision may have raised `next_decision_rows` since `onProbedRows` checked it.
    if (rows_so_far < next_decision_rows.load(std::memory_order_relaxed))
        return;

    const size_t window_rows = rows_so_far - rows_at_last_decision;
    const double hit_rate = static_cast<double>(found_so_far - found_keys_at_last_decision) / static_cast<double>(window_rows);
    /// With no usable estimate, assume the probe is halfway through.
    const size_t rows_left = probe_rows_estimate && *probe_rows_estimate >= rows_so_far ? *probe_rows_estimate - rows_so_far : rows_so_far;
    const bool first_decision = rows_at_last_decision == 0;

    rows_at_last_decision = rows_so_far;
    found_keys_at_last_decision = found_so_far;
    /// A sorted probe side may match at first and not later, so decide again each time the probed rows double.
    next_decision_rows.store(rows_so_far * 2, std::memory_order_relaxed);

    /// A tuple can miss even when the selected column matches, so this can overestimate the saving.
    const double saved_cost = static_cast<double>(rows_left) * ((1 - hit_rate) * unmatched_probe_cost - check_cost);
    /// Price reading a key and inserting it into the filter as one unmatched probe.
    const bool build = filter_bytes && (build_without_cost_check || saved_cost >= static_cast<double>(keys) * unmatched_probe_cost);
    LOG_TRACE(
        getLogger("HashJoinBloomFilter"),
        "{} a Bloom filter of {} bytes for {} keys: {:.3f} of {} probed rows matched, {} rows left",
        build ? "Building" : "Not building",
        filter_bytes,
        keys,
        hit_rate,
        window_rows,
        rows_left);

    if (!build)
    {
        if (first_decision)
            ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFiltersDeclinedByCost, targets.size());
        return;
    }

    startBuild();
}

void HashJoinBloomFilter::startBuild()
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
    ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

std::optional<HashJoinBloomFilter::Task> HashJoinBloomFilter::claimTask()
{
    auto & build = *build_state;
    auto & oldest = build.rounds[build.insert_round];
    auto & progress = oldest.progress;
    if (!progress.groups && progress.chunks && progress.walked_chunks == progress.chunks
        && (progress.chunks == build.slots_per_round || build.ranges_to_walk.empty()))
        progress.groups = std::min(std::max(progress.chunks, min_groups_per_round), PARTITIONS);

    if (progress.claimed_groups < progress.groups)
    {
        const size_t group = progress.claimed_groups++;
        return GroupTask{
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
    /// With an empty pool, `runTask` allocates the scratch outside the mutex.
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

void HashJoinBloomFilter::runTask(Task & task)
{
    if (auto * chunk = std::get_if<ChunkTask>(&task))
    {
        if (chunk->scratch.empty())
            chunk->scratch.resize_exact(chunk_hashes);
        const auto walked = table.writeRuntimeBloomFilterHashes(
            chunk->begin, chunk->end, targets.front().key_position, {chunk->scratch.data(), chunk_hashes});
        chunk->begin = walked.resume_offset;
        partitionHashes({chunk->scratch.data(), walked.count}, chunk->hashes, chunk->partition_starts);
        return;
    }

    const auto & group = std::get<GroupTask>(task);
    auto & filter = key_column_filter.getFilter();
    if (group.clear_blocks)
    {
        /// Clear partitions even when this round has no hashes for them.
        filter.clearBlocks(
            filter.blockRangeOfPartition(group.first_partition, PARTITIONS).first,
            filter.blockRangeOfPartition(group.end_partition - 1, PARTITIONS).second);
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

bool HashJoinBloomFilter::finishTask(const Task & task)
{
    auto & build = *build_state;
    if (const auto * chunk = std::get_if<ChunkTask>(&task))
    {
        if (chunk->begin != chunk->end)
            build.ranges_to_walk.emplace_back(chunk->begin, chunk->end);
        auto & progress = build.rounds[chunk->round].progress;
        ++progress.walked_chunks;
        return false;
    }

    auto & progress = build.rounds[build.insert_round].progress;
    if (++progress.inserted_groups < progress.groups)
        return false;

    progress = {};
    build.inserted_any_round = true;
    build.insert_round = 1 - build.insert_round;
    return build.rounds[build.insert_round].progress.chunks == 0 && build.ranges_to_walk.empty();
}

void HashJoinBloomFilter::stopBuild()
{
    state.store(State::Done, std::memory_order_release);
    build_state.reset();
}

void HashJoinBloomFilter::publish()
{
    const auto key_hashing = HashJoinTable::isPackedStringType(table.type()) ? JoinBloomFilter::KeyHashing::PackedString
                                                                             : JoinBloomFilter::KeyHashing::Bytes;
    key_column_filter.publish(targets, key_hashing);
}

GraceJoinBloomFilter::GraceJoinBloomFilter(
    RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<JoinBloomFilterCandidate> candidates_, size_t max_bytes)
    : lookup(std::move(lookup_))
    , candidates(keepKeyColumnToBuild(std::move(candidates_)))
    , key_column_filter(lookup)
{
    /// Size for half fill until the build streams supply their limits.
    const size_t bytes_for_estimated_rows = filterBytesForKeys(candidates.front().descriptor.build_rows_estimate.value_or(0), 1);
    const size_t aligned_max_bytes = max_bytes / FILTER_BYTES_GRANULARITY * FILTER_BYTES_GRANULARITY;
    size_t bytes = std::min(bytes_for_estimated_rows, aligned_max_bytes);
    for (const auto & filter : candidates)
        bytes = std::max<size_t>(bytes, filter.descriptor.stream_bloom_filter_bytes_if_left_to_join);
    filter_bytes = roundUpToFilterGranularity(bytes);
}

void GraceJoinBloomFilter::insert(const Block & block)
{
    Stopwatch watch;
    const auto hashes = JoinBloomFilter::hashKeys(*block.getByName(candidates.front().descriptor.build_key_name).column);
    PaddedPODArray<UInt64> grouped;
    std::call_once(allocated, [&] { key_column_filter.allocate(filter_bytes); });

    constexpr size_t partitions = JoinBloomFilterOfKeyColumn::PARTITIONS;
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
    ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

void GraceJoinBloomFilter::publish()
{
    Stopwatch watch;
    const auto targets = findTargetsLeftToJoin(*lookup, candidates);
    if (targets.empty())
        return;

    /// If no block reached `insert`, one filter granule suffices.
    std::call_once(allocated, [&] { key_column_filter.allocate(FILTER_BYTES_GRANULARITY); });
    auto & bloom_filter = key_column_filter.getFilter();
    const Float64 limit = maxRatioOfSetBits(targets);
    const double ratio = bloom_filter.ratioOfSetBits();
    /// With every bit set, the occupancy estimate is infinite.
    if (ratio > limit || ratio >= 1)
    {
        ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFiltersDeclinedByFillLimit, targets.size());
        ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
        return;
    }
    const auto keys = static_cast<size_t>(std::llround(bloom_filter.estimateInsertedKeys(ratio)));

    const size_t wanted_bytes = filterBytesForKeys(keys, limit);
    while (wanted_bytes && bloom_filter.getBlockCount() % 2 == 0 && bloom_filter.getFilterSizeBytes() / 2 >= wanted_bytes)
    {
        auto half = bloom_filter.halved();
        if (half.ratioOfSetBits() > limit)
            break;
        bloom_filter = std::move(half);
    }

    LOG_TRACE(
        getLogger("GraceJoinBloomFilter"),
        "Bloom filter of key column {}: about {} keys, {} bytes",
        candidates.front().descriptor.build_key_name,
        keys,
        bloom_filter.getFilterSizeBytes());

    key_column_filter.publish(targets, JoinBloomFilter::KeyHashing::Bytes);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterJoinBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

}
