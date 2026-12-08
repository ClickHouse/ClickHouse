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
#include <Common/logger_useful.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <cmath>
#include <ranges>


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

/// The costs in CPU nanoseconds that decide whether a filter pays off, measured on Graviton4.

/// The join's own probe of a left row whose key is not in the table, by the layout of the table. A row that the filter drops
/// saves at least this. It also saves the work done on the row between the read and the join, which the join cannot see.
/// Measured with runtime filters off at a 0 % hit rate: `JoiningTransform` CPU per probe row, the lowest of 1M, 4M and 20M
/// keys with `hash` and `parallel_hash`. The layouts that were not measured take the lowest value of all, that of `key64`.
constexpr double LOWEST_UNMATCHED_PROBE_NS = 15;

double unmatchedProbeNs(HashJoinTable::Type type)
{
    using enum HashJoinTable::Type;
    switch (type)
    {
        case key32:
        case two_level_key32:
        case range8_key32:
        case range16_key32:
        case range17_key32:
        case range18_key32:
            return 16;
        /// Two `UInt64` keys.
        case keys128:
        case two_level_keys128:
            return 22;
        /// Four `UInt64` keys.
        case keys256:
        case two_level_keys256:
            return 46;
        /// `FixedString(16)`.
        case key_fixed_string:
        case two_level_key_fixed_string:
            return 21;
        /// `String` of 12 bytes: 24 ns, of 20 bytes: 29 ns.
        case key_packed_string:
        case two_level_key_packed_string:
            return 24;
        default:
            return LOWEST_UNMATCHED_PROBE_NS;
    }
}

/// Checking a probe row against a filter that fits the L2 cache: hashing the key, reading one block of the filter and
/// filtering the probe block. Measured end to end: `FilterTransform` CPU per probe row with a filter of 512 KiB, 16 threads.
constexpr double CHECK_NS_IN_L2 = 3.7;
/// The check of a larger filter costs more by `CHECK_NS_LINEAR * d + CHECK_NS_QUADRATIC * d^2`, `d` being the number of
/// times its size doubles the L2 cache. Fitted to a micro-benchmark of the check (`findHashes` of keys that are not there,
/// 16 threads, L2 of 2 MiB), which costs 0.5 ns more at 4 MiB, 1.3 at 16 MiB, 3.1 at 64 MiB and 4.4 at 128 MiB than in L2.
constexpr double CHECK_NS_LINEAR = 0.25;
constexpr double CHECK_NS_QUADRATIC = 0.07;

/// Walking the table from one key to the next, done once for all key columns, and hashing and inserting the value of one
/// key column. Measured end to end (`RuntimeFilterHashTableBloomFilterBuildMicroseconds` per key): one `UInt64` key 17-23 ns,
/// one column of two `UInt64` keys 20-22 ns, both columns 35-37 ns.
constexpr double WALK_NS_PER_KEY = 5;
constexpr double INSERT_NS_PER_KEY_COLUMN = 16;
/// Allocating the filter and touching it the first time. Measured in a micro-benchmark: 26 us per MiB for filters larger
/// than the L3 cache, from 3.3 us at 256 KiB to 1.7 ms at 64 MiB.
constexpr double ALLOC_NS_PER_BYTE = 26'000.0 / 1048576;

/// The filter has to save twice what it costs to build, so that it still breaks even when it saves only half of the estimate:
/// when the planner's estimate of the probe rows is twice too high, or the hit rate of the first rows is too low. Chosen, not
/// measured.
constexpr double BUILD_COST_MARGIN = 2;

/// The probed rows at the first decision: no more than a typical block, so the first probed block decides. Until the filter
/// is published, every probe thread joins the blocks it already read unfiltered. Chosen, not measured.
constexpr size_t FIRST_DECISION_ROWS = 8192;

/// On a join on several keys, the hit rate counts the probe rows that match all keys, while the filter of a key column
/// drops only those whose value of that column is not on the build side: at a hit rate of 0, the filters may drop nothing.
/// Building them then made joins with 20M build keys 5-11 % slower at 5 probe rows per build key, less than 3 % at 25.
constexpr size_t MIN_PROBE_ROWS_PER_BUILD_KEY = 6;

constexpr size_t MIN_BITS_PER_KEY = 8;

/// A join on more keys keeps the filters of the build streams: the filters of the join were measured only on joins on one
/// and two keys.
constexpr size_t MAX_KEYS = 2;
constexpr size_t MAX_BITS_PER_KEY = 16;
constexpr size_t FILTER_BYTES_GRANULARITY = SplitBlockBloomFilter::PARTITIONS * sizeof(SplitBlockBloomFilter::Block);

/// A block of 256 bits gets a Poisson number `k` of keys with mean `256 / bits_per_key`. A key sets one bit in each of the
/// 8 words of its block, so a key that is not there passes if its 8 bits are set, each with probability `1 - (31/32)^k`.
double falsePositiveRate(size_t bytes, size_t keys)
{
    const double bits_per_key = static_cast<double>(bytes) * 8 / static_cast<double>(std::max<size_t>(keys, 1));
    const double mean = 256.0 / bits_per_key;
    double probability_of_k = std::exp(-mean);
    double rate = 0;
    for (size_t k = 1; k <= 1024; ++k)
    {
        probability_of_k *= mean / static_cast<double>(k);
        rate += probability_of_k * std::pow(1 - std::pow(31.0 / 32, static_cast<double>(k)), 8);
        if (static_cast<double>(k) > mean && probability_of_k < 1e-12)
            break;
    }
    return rate;
}

double checkNs(size_t filter_bytes)
{
    const auto l2_bytes = static_cast<double>(getL2CacheSize());
    const auto bytes = static_cast<double>(filter_bytes);
    if (bytes <= l2_bytes)
        return CHECK_NS_IN_L2;
    const double doublings = std::log2(bytes / l2_bytes);
    return CHECK_NS_IN_L2 + CHECK_NS_LINEAR * doublings + CHECK_NS_QUADRATIC * doublings * doublings;
}

size_t roundUpToFilterGranularity(size_t bytes)
{
    return std::max<size_t>(
        FILTER_BYTES_GRANULARITY, (bytes + FILTER_BYTES_GRANULARITY - 1) / FILTER_BYTES_GRANULARITY * FILTER_BYTES_GRANULARITY);
}

size_t chooseFilterBytes(size_t keys, Float64 max_ratio_of_set_bits, double unmatched_probe_ns)
{
    size_t best_bytes = 0;
    double best_cost = 0;
    for (size_t bits_per_key = MIN_BITS_PER_KEY; bits_per_key <= MAX_BITS_PER_KEY; ++bits_per_key)
    {
        const size_t bytes = roundUpToFilterGranularity(keys * bits_per_key / 8);
        if (estimateRuntimeBloomFilterSetBitsRatio(static_cast<double>(keys), {bytes, SplitBlockBloomFilter::BITS_PER_KEY})
            > max_ratio_of_set_bits)
            continue;
        /// Per probe row whose key is not in the table: the check, and the probe of the rows that pass by mistake.
        const double cost = checkNs(bytes) + falsePositiveRate(bytes, keys) * unmatched_probe_ns;
        if (best_bytes == 0 || cost < best_cost)
        {
            best_bytes = bytes;
            best_cost = cost;
        }
    }
    return best_bytes;
}

/// The savings are those of the first of `filters`: the others drop few of the rows that it passes. Each filter checks only the
/// rows that the filters before it pass, because the conditions run one after another.
bool paysOff(size_t keys, size_t bytes, size_t filters, double rows_left, double hit_rate, double unmatched_probe_ns)
{
    if (!bytes)
        return false;
    const auto count = static_cast<double>(filters);
    const double false_positive_rate = falsePositiveRate(bytes, keys);
    const double passed_by_first = hit_rate + (1 - hit_rate) * false_positive_rate;
    const double saved_ns_per_row
        = (1 - hit_rate) * (1 - false_positive_rate) * unmatched_probe_ns - (1 + (count - 1) * passed_by_first) * checkNs(bytes);
    const double build_ns = static_cast<double>(keys) * (WALK_NS_PER_KEY + count * INSERT_NS_PER_KEY_COLUMN)
        + count * static_cast<double>(bytes) * ALLOC_NS_PER_BYTE;
    return rows_left * saved_ns_per_row >= BUILD_COST_MARGIN * build_ns;
}

template <typename Range>
VectorWithMemoryTracking<size_t> sortedKeyPositions(const Range & range)
{
    VectorWithMemoryTracking<size_t> positions;
    for (const auto & element : range)
        positions.push_back(element.key_position);
    std::ranges::sort(positions);
    positions.erase(std::ranges::unique(positions).begin(), positions.end());
    return positions;
}

/// The keys of a filter with `set_bits` of its bits set: each key sets one bit in each of the 8 words of 32 bits of one of
/// `blocks` blocks, so a bit stays unset with probability `exp(-keys / (32 * blocks))`.
double estimateKeys(size_t set_bits, size_t blocks)
{
    const double bits = static_cast<double>(blocks) * 256;
    return -32 * static_cast<double>(blocks) * std::log1p(-static_cast<double>(set_bits) / bits);
}

}

VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferRuntimeBloomFilters(const TableJoin & table_join, const Block & right_keys)
{
    VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred;
    if (!table_join.joinRuntimeBloomFilterLazy() || !table_join.oneDisjunct() || table_join.strictness() == JoinStrictness::Asof)
        return deferred;

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return deferred;
    auto lookup = query_context->getRuntimeFilterLookup();
    const auto & key_names = table_join.getOnlyClause().key_names_right;
    if (!lookup || key_names.size() > MAX_KEYS)
        return deferred;

    for (const auto & descriptor : table_join.getSharedRuntimeFilterDescriptors())
    {
        /// The streams keep it: it is ready when the probe starts, while the join builds its filters only after the build.
        if (descriptor.stream_bloom_filter_fits_expected_keys)
            continue;
        const auto key_name = std::ranges::find(key_names, descriptor.build_key_name);
        if (key_name == key_names.end())
            continue;
        const auto key_value_type = removeLowCardinalityAndNullable(right_keys.getByName(*key_name).type);
        /// The probe hashes the bytes of `filter_type` values and the join the bytes of its keys, so the two types must be equal.
        if (!removeLowCardinalityAndNullable(descriptor.filter_type)->equals(*key_value_type))
            continue;
        /// A dense bitset takes the place of the Bloom filter for these types.
        if (!AdaptiveSetRuntimeFilter::isDataTypeSupported(descriptor.filter_type)
            || DenseBitsetRuntimeFilter::isDataTypeSupported(descriptor.filter_type))
            continue;

        lookup->deferApproximateFilterToHashTable(descriptor.filter_key);
        deferred.push_back({.descriptor = descriptor, .key_position = static_cast<size_t>(key_name - key_names.begin())});
    }
    return deferred;
}

RuntimeBloomFiltersOfKeyColumns::RuntimeBloomFiltersOfKeyColumns(
    RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<size_t> key_positions_)
    : lookup(std::move(lookup_))
    , key_positions(std::move(key_positions_))
{
}

size_t RuntimeBloomFiltersOfKeyColumns::columnOf(size_t key_position) const
{
    return std::ranges::lower_bound(key_positions, key_position) - key_positions.begin();
}

VectorWithMemoryTracking<Float64> RuntimeBloomFiltersOfKeyColumns::maxRatiosOfSetBits(std::span<const Target> targets) const
{
    VectorWithMemoryTracking<Float64> limits(key_positions.size(), 1);
    for (const Target & target : targets)
    {
        auto & limit = limits[columnOf(target.key_position)];
        limit = std::min(limit, target.deferred_filter->maxRatioOfSetBitsInBloomFilter());
    }
    return limits;
}

void RuntimeBloomFiltersOfKeyColumns::allocate(size_t bytes)
{
    VectorWithMemoryTracking<SplitBlockBloomFilter> new_filters;
    new_filters.reserve(key_positions.size());
    for (size_t i = 0; i < key_positions.size(); ++i)
        new_filters.emplace_back(bytes);
    filters = std::move(new_filters);
}

void RuntimeBloomFiltersOfKeyColumns::insert(
    std::span<const PaddedPODArray<UInt64>> hashes, std::span<PaddedPODArray<UInt64>> sorted, size_t first_partition)
{
    constexpr size_t partitions = SplitBlockBloomFilter::PARTITIONS;
    VectorWithMemoryTracking<std::array<size_t, partitions + 1>> starts(filters.size());
    for (size_t column = 0; column < filters.size(); ++column)
    {
        auto & column_starts = starts[column];
        column_starts.fill(0);
        for (UInt64 hash : hashes[column])
            ++column_starts[SplitBlockBloomFilter::partitionOfHash(hash) + 1];
        for (size_t partition = 0; partition < partitions; ++partition)
            column_starts[partition + 1] += column_starts[partition];

        sorted[column].resize(hashes[column].size());
        std::array<size_t, partitions> positions;
        std::copy_n(column_starts.begin(), partitions, positions.begin());
        for (UInt64 hash : hashes[column])
            sorted[column][positions[SplitBlockBloomFilter::partitionOfHash(hash)]++] = hash;
    }

    for (size_t i = 0; i < partitions; ++i)
    {
        const size_t partition = (first_partition + i) % partitions;
        auto count = [&](size_t column) { return starts[column][partition + 1] - starts[column][partition]; };
        if (std::ranges::none_of(std::views::iota(size_t{0}, filters.size()), count))
            continue;
        std::lock_guard lock(partition_mutexes[partition]);
        for (size_t column = 0; column < filters.size(); ++column)
            filters[column].insertHashes(sorted[column].data() + starts[column][partition], count(column));
    }
}

void RuntimeBloomFiltersOfKeyColumns::publish(
    std::span<const Target> targets, std::span<const size_t> keys, HashTableBloomFilter::KeyHashing key_hashing)
{
    /// Each target copies the filter of its column, except the last target of the column, which takes it.
    VectorWithMemoryTracking<size_t> targets_left(filters.size());
    for (const Target & target : targets)
        ++targets_left[columnOf(target.key_position)];

    for (const Target & target : targets)
    {
        const size_t column = columnOf(target.key_position);
        SplitBlockBloomFilter bloom_filter = --targets_left[column] ? filters[column] : std::move(filters[column]);
        auto runtime_filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            target.deferred_filter->getConfig(),
            RuntimeFilter::HashTableBloom(
                target.deferred_filter->getFilterColumnTargetType(),
                key_hashing,
                std::move(bloom_filter),
                keys[column],
                target.deferred_filter->getRecordedKeyRanges()));
        lookup->replace(target.filter_key, std::move(runtime_filter));
    }
    filters.clear();
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFiltersBuilt, targets.size());
}

VectorWithMemoryTracking<RuntimeBloomFiltersOfKeyColumns::Target>
findDeferredFilterTargets(const IRuntimeFilterLookup & lookup, std::span<const DeferredRuntimeBloomFilter> deferred)
{
    VectorWithMemoryTracking<RuntimeBloomFiltersOfKeyColumns::Target> targets;
    for (const auto & filter : deferred)
    {
        auto existing = lookup.find(filter.descriptor.filter_key);
        if (existing && existing->isDeferredToHashTable())
            targets.push_back(
                {.filter_key = filter.descriptor.filter_key, .deferred_filter = std::move(existing), .key_position = filter.key_position});
    }
    return targets;
}

LazyRuntimeBloomFilter::LazyRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_,
    VectorWithMemoryTracking<Target> targets_,
    const HashJoinTable & table_,
    std::optional<UInt64> probe_rows_estimate_)
    : targets(std::move(targets_))
    , table(table_)
    , probe_rows_estimate(probe_rows_estimate_)
    , filters(std::move(lookup_), sortedKeyPositions(targets))
    , keys(table.keys())
    , unmatched_probe_ns(unmatchedProbeNs(table.type()))
    /// One filter size serves every key column, so it keeps to the lowest of their limits.
    , filter_bytes(chooseFilterBytes(keys, std::ranges::min(filters.maxRatiosOfSetBits(targets)), unmatched_probe_ns))
    , next_decision_rows(FIRST_DECISION_ROWS)
{
}

void LazyRuntimeBloomFilter::onProbedBlock(size_t rows, size_t found_keys)
{
    State current = state.load(std::memory_order_acquire);
    if (current == State::Done)
        return;

    if (current == State::Deciding)
    {
        probed_found_keys.fetch_add(found_keys, std::memory_order_relaxed);
        const size_t rows_so_far = probed_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
        if (rows_so_far < next_decision_rows.load(std::memory_order_relaxed))
            return;
        decide();
        current = state.load(std::memory_order_acquire);
    }

    if (current == State::Building)
        buildParts();
}

void LazyRuntimeBloomFilter::decide()
{
    /// Another thread is deciding. It sees the rows of this block too, or the next decision does.
    if (!decision_mutex.try_lock())
        return;
    std::lock_guard lock(decision_mutex, std::adopt_lock);
    if (state.load(std::memory_order_relaxed) != State::Deciding)
        return;

    const size_t rows_so_far = probed_rows.load(std::memory_order_relaxed);
    if (rows_so_far < next_decision_rows.load(std::memory_order_relaxed))
        return;
    const size_t found_so_far = probed_found_keys.load(std::memory_order_relaxed);

    /// `onProbedBlock` adds the found keys of a block before its rows, so the window may hold more found keys than rows.
    const size_t window_rows = rows_so_far - rows_at_last_decision;
    const size_t window_found = found_so_far - found_keys_at_last_decision;
    const double hit_rate = std::min(1.0, static_cast<double>(window_found) / static_cast<double>(window_rows));
    /// Without an estimate, or past it, assume that as many rows are left as were probed.
    const size_t rows_left = probe_rows_estimate && *probe_rows_estimate >= rows_so_far ? *probe_rows_estimate - rows_so_far : rows_so_far;

    rows_at_last_decision = rows_so_far;
    found_keys_at_last_decision = found_so_far;
    /// A sorted probe side may match at first and not later, so decide again each time the probed rows double.
    next_decision_rows.store(rows_so_far * 2, std::memory_order_relaxed);

    const size_t columns = filters.keyPositions().size();
    const bool enough_probe_rows
        = table.keySizes().size() == 1 || rows_so_far + rows_left >= MIN_PROBE_ROWS_PER_BUILD_KEY * keys;
    const bool build
        = enough_probe_rows && paysOff(keys, filter_bytes, columns, static_cast<double>(rows_left), hit_rate, unmatched_probe_ns);
    LOG_TRACE(
        getLogger("LazyRuntimeBloomFilter"),
        "{} {} Bloom filters of {} bytes for {} keys: {:.3f} of {} probed rows matched, {} rows left",
        build ? "Building" : "Not building",
        columns,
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

    filters.allocate(filter_bytes);
    state.store(State::Building, std::memory_order_release);
}

void LazyRuntimeBloomFilter::buildParts()
{
    Stopwatch watch;
    bool built_any = false;
    try
    {
        /// Declared here, so that the thread frees them before it waits.
        const auto & key_positions = filters.keyPositions();
        VectorWithMemoryTracking<PaddedPODArray<UInt64>> hashes(key_positions.size());
        VectorWithMemoryTracking<PaddedPODArray<UInt64>> sorted(key_positions.size());
        for (size_t part = next_part.fetch_add(1); part < HashJoinTable::KEY_HASH_PARTS; part = next_part.fetch_add(1))
        {
            for (auto & column_hashes : hashes)
                column_hashes.clear();
            table.appendKeyHashes(part, key_positions, hashes);
            filters.insert(hashes, sorted, part);
            built_any = true;
            if (parts_done.fetch_add(1) + 1 == HashJoinTable::KEY_HASH_PARTS)
                publish();
        }
    }
    catch (...)
    {
        /// The parts this thread took are never inserted: wake the threads that wait for them.
        state.store(State::Done, std::memory_order_release);
        state.notify_all();
        throw;
    }
    if (built_any)
        ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());

    /// A block probed while other threads insert the last parts goes unfiltered and takes a core from the build.
    state.wait(State::Building, std::memory_order_acquire);
}

void LazyRuntimeBloomFilter::publish()
{
    const auto key_hashing = HashJoinTable::isPackedStringType(table.type()) ? HashTableBloomFilter::KeyHashing::PackedString
                                                                             : HashTableBloomFilter::KeyHashing::Bytes;
    /// The table holds distinct tuples: each column has at most as many distinct values.
    const VectorWithMemoryTracking<size_t> keys_per_column(filters.keyPositions().size(), keys);
    filters.publish(targets, keys_per_column, key_hashing);
    state.store(State::Done, std::memory_order_release);
    state.notify_all();
}

GraceRuntimeBloomFilter::GraceRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_, VectorWithMemoryTracking<DeferredRuntimeBloomFilter> deferred_, size_t max_bytes)
    : lookup(std::move(lookup_))
    , deferred(std::move(deferred_))
    , filters(lookup, sortedKeyPositions(deferred))
    , key_names(filters.keyPositions().size())
{
    for (const auto & filter : deferred)
        key_names[filters.columnOf(filter.key_position)] = filter.descriptor.build_key_name;

    /// Halving divides the size by a power of 2, so too large a filter only costs memory until the end of the build, while
    /// too small a one fills up and is dropped. A build row adds at most one key.
    const UInt64 max_bytes_per_column = max_bytes / key_names.size();
    size_t bytes = 0;
    for (const auto & filter : deferred)
    {
        const UInt64 bytes_for_estimated_rows = filter.descriptor.build_rows_estimate.value_or(0) * MIN_BITS_PER_KEY / 8;
        bytes = std::max<size_t>(
            {bytes, filter.descriptor.stream_bloom_filter_bytes, std::min(bytes_for_estimated_rows, max_bytes_per_column)});
    }
    filter_bytes = roundUpToFilterGranularity(bytes);
}

void GraceRuntimeBloomFilter::insert(const Block & block)
{
    Stopwatch watch;
    VectorWithMemoryTracking<PaddedPODArray<UInt64>> hashes(key_names.size());
    VectorWithMemoryTracking<PaddedPODArray<UInt64>> sorted(key_names.size());
    for (size_t column = 0; column < key_names.size(); ++column)
        HashTableBloomFilter::appendHashesOfKeys(*block.getByName(key_names[column]).column, hashes[column]);
    std::call_once(allocated, [&] { filters.allocate(filter_bytes); });
    filters.insert(hashes, sorted, next_first_partition.fetch_add(1, std::memory_order_relaxed));
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

void GraceRuntimeBloomFilter::publish()
{
    Stopwatch watch;
    auto targets = findDeferredFilterTargets(*lookup, deferred);
    auto & bloom_filters = filters.getFilters();
    if (targets.empty())
    {
        bloom_filters.clear();
        return;
    }
    /// Allocates only if no right block came: the filters stay empty, so the smallest size will do.
    std::call_once(allocated, [&] { filters.allocate(FILTER_BYTES_GRANULARITY); });

    const auto limits = filters.maxRatiosOfSetBits(targets);
    auto ratio_of_set_bits = [](const SplitBlockBloomFilter & filter, size_t set_bits)
    { return static_cast<double>(set_bits) / static_cast<double>(filter.getFilterSizeBytes() * 8); };

    VectorWithMemoryTracking<size_t> keys(bloom_filters.size());
    VectorWithMemoryTracking<UInt8> over_limit(bloom_filters.size());
    for (size_t column = 0; column < bloom_filters.size(); ++column)
    {
        auto & bloom_filter = bloom_filters[column];
        const size_t set_bits = bloom_filter.countSetBits();
        const double ratio = ratio_of_set_bits(bloom_filter, set_bits);
        /// A filter with every bit set passes every row, and its set bits give no number of keys.
        if (ratio > limits[column] || ratio >= 1)
        {
            over_limit[column] = true;
            continue;
        }
        keys[column] = static_cast<size_t>(std::llround(estimateKeys(set_bits, bloom_filter.getBlocks().size())));

        /// Halve the filter down to the size that this number of keys would get, if they were known.
        const size_t wanted_bytes = chooseFilterBytes(keys[column], limits[column], LOWEST_UNMATCHED_PROBE_NS);
        while (wanted_bytes && bloom_filter.getBlocks().size() % 2 == 0 && bloom_filter.getFilterSizeBytes() / 2 >= wanted_bytes)
        {
            auto half = bloom_filter.halved();
            if (ratio_of_set_bits(half, half.countSetBits()) > limits[column])
                break;
            bloom_filter = std::move(half);
        }

        LOG_TRACE(
            getLogger("GraceRuntimeBloomFilter"),
            "Bloom filter of key column {}: about {} keys, {} bytes",
            key_names[column],
            keys[column],
            bloom_filter.getFilterSizeBytes());
    }

    const size_t not_built
        = std::erase_if(targets, [&](const auto & target) { return over_limit[filters.columnOf(target.key_position)] != 0; });
    if (not_built)
        ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFiltersNotBuilt, not_built);
    filters.publish(targets, keys, HashTableBloomFilter::KeyHashing::Bytes);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterHashTableBloomFilterBuildMicroseconds, watch.elapsedMicroseconds());
}

}
