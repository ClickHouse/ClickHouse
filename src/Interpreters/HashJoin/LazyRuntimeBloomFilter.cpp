#include <Interpreters/HashJoin/LazyRuntimeBloomFilter.h>

#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/memory.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <bit>
#include <cmath>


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

/// Costs are in units: one unit is the filter check of a probe row while the filter fits in L2. A read from a larger structure
/// costs a few times its cost in L2, not the latency of one read, because the check and the probe keep many reads in flight.
/// Threads share the memory bandwidth, so a read from memory costs more when more of the cores probe.
struct CostsOverL2
{
    double in_l3;
    double in_memory_one_thread;
    double in_memory_all_cores;
};

/// On Graviton4, Sapphire Rapids and Genoa, the check costs 1.0-1.8 times its cost in L2 with the filter in L3, and 1.5-4.6
/// times with it in memory.
constexpr CostsOverL2 FILTER_COSTS{.in_l3 = 1.5, .in_memory_one_thread = 2, .in_memory_all_cores = 3};
/// On the same hosts, the probe of a table in L3 costs about 2.5 times its probe in L2 with one thread, and of a table in
/// memory 2.4-8.1 times.
constexpr CostsOverL2 PROBE_COSTS{.in_l3 = 2.5, .in_memory_one_thread = 2.5, .in_memory_all_cores = 5};

/// The probe of a row whose key is absent, with the table in L2. Measured on Graviton4, where a unit is 3.7 ns.
double unmatchedProbeUnitsInL2(HashJoinTable::Type type)
{
    using enum HashJoinTable::Type;
    switch (type)
    {
        case key32:
        case two_level_key32:
            return 1.7;
        case keys128:
        case two_level_keys128:
            return 2.3;
        case keys256:
        case two_level_keys256:
            return 4.9;
        case key_fixed_string:
        case two_level_key_fixed_string:
            return 2.2;
        case key_packed_string:
        case two_level_key_packed_string:
            return 2.6;
        default:
            /// Use the lowest measured cost (`key64`) for unmeasured layouts.
            return 1.6;
    }
}

constexpr double WALK_UNITS_PER_KEY = 1.4;
constexpr double INSERT_UNITS_PER_KEY = 4.3;

/// How many times a read from a structure of `bytes` costs a read from L2. It rises with log2 of the size: from 1 at the size of
/// L2 to `costs.in_l3` at the size of L3, then to the cost in memory at 4 times the size of L3.
double costOverL2(size_t bytes, const CostsOverL2 & costs, double share_of_cores)
{
    const auto l2_bytes = static_cast<double>(getL2CacheSize());
    const auto l3_bytes = std::max(l2_bytes, static_cast<double>(getL3CacheSize()));
    const auto size = static_cast<double>(bytes);
    if (size <= l2_bytes)
        return 1;
    if (size <= l3_bytes)
        return 1 + (costs.in_l3 - 1) * std::log2(size / l2_bytes) / std::log2(l3_bytes / l2_bytes);
    /// Without an L3 larger than L2, the cost rises from L2 straight to memory.
    const double at_l3 = l3_bytes > l2_bytes ? costs.in_l3 : 1;
    const double in_memory = costs.in_memory_one_thread + (costs.in_memory_all_cores - costs.in_memory_one_thread) * share_of_cores;
    return std::min(in_memory, at_l3 + (in_memory - at_l3) * std::log2(size / l3_bytes) / 2);
}

/// The probe reports a batch of at most 4096 rows, so the first decision waits for at least two batches. With an additional
/// filter in `ON`, the probe reports a whole block at once.
constexpr size_t FIRST_DECISION_ROWS = 8192;

constexpr size_t FILTER_BYTES_GRANULARITY = RuntimeBloomFilterOfKeyColumn::PARTITIONS * sizeof(SplitBlockBloomFilter::Block);

static_assert(std::has_single_bit(RuntimeBloomFilterOfKeyColumn::PARTITIONS));
constexpr int PARTITION_SHIFT = 64 - std::countr_zero(RuntimeBloomFilterOfKeyColumn::PARTITIONS);

size_t partitionOfHash(UInt64 hash)
{
    return hash >> PARTITION_SHIFT;
}

size_t roundUpToFilterGranularity(size_t bytes)
{
    return std::max(FILTER_BYTES_GRANULARITY, ::Memory::alignUp(bytes, FILTER_BYTES_GRANULARITY));
}

/// Size an empty build as one key so zero still signals an unusable fill limit.
size_t filterBytesForKeys(size_t keys, Float64 max_ratio_of_set_bits)
{
    const UInt64 bytes = joinBloomFilterBytesForKeys(std::max<size_t>(keys, 1), SplitBlockBloomFilter::BITS_PER_KEY, max_ratio_of_set_bits);
    return bytes ? roundUpToFilterGranularity(bytes) : 0;
}

/// At the target fill, fewer than 1% of absent keys are expected to pass. On several keys the model credits the filter with
/// every probe row whose key tuple is absent. The filter drops only the rows whose value in its key column is absent.
bool paysOff(size_t keys, size_t bytes, double rows_left, double hit_rate, double unmatched_probe_units, double share_of_cores)
{
    if (!bytes)
        return false;
    const double saved_units_per_row = (1 - hit_rate) * unmatched_probe_units - costOverL2(bytes, FILTER_COSTS, share_of_cores);
    /// A build stream inserts into one partition of the filter at a time.
    const size_t partition_bytes = bytes / RuntimeBloomFilterOfKeyColumn::PARTITIONS;
    const double insert_units = INSERT_UNITS_PER_KEY * costOverL2(partition_bytes, FILTER_COSTS, share_of_cores);
    const double build_units = static_cast<double>(keys) * (WALK_UNITS_PER_KEY + insert_units);
    return rows_left * saved_units_per_row >= build_units;
}

/// Of the key columns of `deferred`, the one with the lowest estimated pass ratio, or the first one when a column has no
/// estimate.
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

void RuntimeBloomFilterOfKeyColumn::insert(const PaddedPODArray<UInt64> & hashes, PaddedPODArray<UInt64> & sorted, size_t first_partition)
{
    std::array<size_t, PARTITIONS + 1> starts{};
    for (UInt64 hash : hashes)
        ++starts[partitionOfHash(hash) + 1];
    for (size_t partition = 0; partition < PARTITIONS; ++partition)
        starts[partition + 1] += starts[partition];

    sorted.resize(hashes.size());
    std::array<size_t, PARTITIONS> positions{};
    std::copy_n(starts.begin(), PARTITIONS, positions.begin());
    for (UInt64 hash : hashes)
        sorted[positions[partitionOfHash(hash)]++] = hash;

    for (size_t i = 0; i < PARTITIONS; ++i)
    {
        const size_t partition = (first_partition + i) % PARTITIONS;
        const size_t count = starts[partition + 1] - starts[partition];
        if (!count)
            continue;
        std::lock_guard lock(partition_mutexes[partition]);
        filter->insertHashes(sorted.data() + starts[partition], count);
    }
}

void RuntimeBloomFilterOfKeyColumn::publish(std::span<const Target> targets, size_t keys, HashTableBloomFilter::KeyHashing key_hashing)
{
    for (const Target & target : targets)
    {
        /// Move the filter into the last target to avoid a full copy.
        SplitBlockBloomFilter bloom_filter = &target != &targets.back() ? *filter : std::move(*filter);
        auto runtime_filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            target.deferred_filter->getConfig(),
            RuntimeFilter::HashTableBloom(
                target.deferred_filter->getFilterColumnTargetType(),
                key_hashing,
                std::move(bloom_filter),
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
    size_t max_probe_threads)
    : targets(std::move(targets_))
    , table(table_)
    , probe_rows_estimate(probe_rows_estimate_)
    , key_column_filter(std::move(lookup_))
    , keys(table.keys())
    , filter_bytes(filterBytesForKeys(keys, maxRatioOfSetBits(targets)))
    , share_of_cores(std::min(1.0, static_cast<double>(max_probe_threads) / getNumberOfCPUCoresToUse()))
    , unmatched_probe_units(unmatchedProbeUnitsInL2(table.type()) * costOverL2(table.bufferBytes(), PROBE_COSTS, share_of_cores))
    , next_decision_rows(FIRST_DECISION_ROWS)
{
}

void LazyRuntimeBloomFilter::onProbedRows(size_t rows, size_t found_keys)
{
    if (!isDeciding())
        return;
    probed_found_keys.fetch_add(found_keys, std::memory_order_relaxed);
    const size_t rows_so_far = probed_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
    if (rows_so_far >= next_decision_rows.load(std::memory_order_relaxed))
        decide();
}

void LazyRuntimeBloomFilter::onProbedBlock()
{
    if (state.load(std::memory_order_acquire) == State::Building)
        buildParts();
}

void LazyRuntimeBloomFilter::decide()
{
    /// Another thread is deciding. It sees the rows of this batch too, or the next decision does.
    if (!decision_mutex.try_lock())
        return;
    std::lock_guard lock(decision_mutex, std::adopt_lock);
    if (state.load(std::memory_order_relaxed) != State::Deciding)
        return;

    const size_t rows_so_far = probed_rows.load(std::memory_order_relaxed);
    if (rows_so_far < next_decision_rows.load(std::memory_order_relaxed))
        return;
    const size_t found_so_far = probed_found_keys.load(std::memory_order_relaxed);

    /// `onProbedRows` adds the found keys of a batch before its rows, so the window may hold more found keys than rows.
    const size_t window_rows = rows_so_far - rows_at_last_decision;
    const size_t window_found = found_so_far - found_keys_at_last_decision;
    const double hit_rate = std::min(1.0, static_cast<double>(window_found) / static_cast<double>(window_rows));
    /// With no usable estimate, assume the probe is halfway through.
    const size_t rows_left = probe_rows_estimate && *probe_rows_estimate >= rows_so_far ? *probe_rows_estimate - rows_so_far : rows_so_far;

    rows_at_last_decision = rows_so_far;
    found_keys_at_last_decision = found_so_far;
    /// A sorted probe side may match at first and not later, so decide again each time the probed rows double.
    next_decision_rows.store(rows_so_far * 2, std::memory_order_relaxed);

    const bool build = paysOff(keys, filter_bytes, static_cast<double>(rows_left), hit_rate, unmatched_probe_units, share_of_cores);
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

    key_column_filter.allocate(filter_bytes);
    state.store(State::Building, std::memory_order_release);
}

void LazyRuntimeBloomFilter::buildParts()
{
    Stopwatch watch;
    bool built_any = false;
    try
    {
        /// Release the hash buffers before waiting for the other builders.
        PaddedPODArray<UInt64> hashes;
        PaddedPODArray<UInt64> sorted;
        for (size_t part = next_part.fetch_add(1); part < NUM_HASH_TABLE_BUCKETS; part = next_part.fetch_add(1))
        {
            hashes.clear();
            table.appendKeyHashes(part, targets.front().key_position, hashes);
            key_column_filter.insert(hashes, sorted, part);
            built_any = true;
            if (parts_done.fetch_add(1) + 1 == NUM_HASH_TABLE_BUCKETS)
                publish();
        }
    }
    catch (...)
    {
        /// A failed part cannot finish the build. Wake every thread waiting for publication.
        state.store(State::Done, std::memory_order_release);
        state.notify_all();
        throw;
    }
    if (built_any)
        ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());

    /// Probing here would use a core on unfiltered rows while other threads finish the build.
    state.wait(State::Building, std::memory_order_acquire);
}

void LazyRuntimeBloomFilter::publish()
{
    const auto key_hashing = HashJoinTable::isPackedStringType(table.type()) ? HashTableBloomFilter::KeyHashing::PackedString
                                                                             : HashTableBloomFilter::KeyHashing::Bytes;
    /// The distinct tuple count bounds the number of distinct values in the key column.
    key_column_filter.publish(targets, keys, key_hashing);
    state.store(State::Done, std::memory_order_release);
    state.notify_all();
}

GraceRuntimeBloomFilter::GraceRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred_, size_t max_bytes)
    : lookup(std::move(lookup_))
    , deferred(keepKeyColumnToBuild(std::move(deferred_)))
    , key_column_filter(lookup)
{
    /// Size for half fill until the build streams supply their limits. Folding can only shrink the filter.
    size_t bytes = 0;
    for (const auto & filter : deferred)
    {
        const size_t bytes_for_estimated_rows = filterBytesForKeys(filter.descriptor.build_rows_estimate.value_or(0), 1);
        bytes = std::max<size_t>(
            {bytes, filter.descriptor.stream_bloom_filter_bytes_if_deferred, std::min<size_t>(bytes_for_estimated_rows, max_bytes)});
    }
    filter_bytes = roundUpToFilterGranularity(bytes);
}

void GraceRuntimeBloomFilter::insert(const Block & block)
{
    Stopwatch watch;
    PaddedPODArray<UInt64> hashes;
    PaddedPODArray<UInt64> sorted;
    HashTableBloomFilter::appendHashesOfKeys(*block.getByName(deferred.front().descriptor.build_key_name).column, hashes);
    std::call_once(allocated, [&] { key_column_filter.allocate(filter_bytes); });
    key_column_filter.insert(hashes, sorted, next_first_partition.fetch_add(1, std::memory_order_relaxed));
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
    const auto keys = static_cast<size_t>(std::llround(estimateKeys(set_bits, bloom_filter.getBlocks().size())));

    const size_t wanted_bytes = filterBytesForKeys(keys, limit);
    while (wanted_bytes && bloom_filter.getBlocks().size() % 2 == 0 && bloom_filter.getFilterSizeBytes() / 2 >= wanted_bytes)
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
