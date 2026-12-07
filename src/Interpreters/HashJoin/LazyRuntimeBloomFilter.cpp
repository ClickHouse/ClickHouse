#include <Interpreters/HashJoin/LazyRuntimeBloomFilter.h>

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/getL2CacheSize.h>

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

/// The costs in CPU nanoseconds that decide whether a filter pays off, measured on Graviton4.

/// The join's own probe of a left row whose key is not in the table. A row that the filter drops saves at least this.
/// It also saves the work done on the row between the read and the join, which the join cannot see.
constexpr double UNMATCHED_PROBE_NS = 16;

/// Checking a probe row against a filter that fits the L2 cache: hashing the key, reading one block of the filter and
/// filtering the probe block.
constexpr double CHECK_NS_IN_L2 = 3.7;
/// The check of a larger filter costs more by `CHECK_NS_LINEAR * d + CHECK_NS_QUADRATIC * d^2`, `d` being the number of
/// times its size doubles the L2 cache.
constexpr double CHECK_NS_LINEAR = 0.25;
constexpr double CHECK_NS_QUADRATIC = 0.07;

/// Walking the table, hashing a key and inserting it.
constexpr double INSERT_NS_PER_KEY = 16;
/// Allocating the filter and touching it the first time.
constexpr double ALLOC_NS_PER_BYTE = 26'000.0 / 1048576;

/// The filter has to save twice what it costs to build, so that it still breaks even when it saves only half of the estimate.
constexpr double BUILD_COST_MARGIN = 2;

/// The probed rows at the first decision: no more than a typical block, so the first probed block decides. Until the filter
/// is published, every probe thread joins the blocks it already read unfiltered.
constexpr size_t FIRST_DECISION_ROWS = 8192;

constexpr size_t MIN_BITS_PER_KEY = 8;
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

/// One filter serves every target, so it keeps to the lowest of their limits.
Float64 minMaxRatioOfSetBits(const VectorWithMemoryTracking<LazyRuntimeBloomFilter::Target> & targets)
{
    Float64 limit = 1;
    for (const auto & target : targets)
        limit = std::min(limit, target.deferred_filter->maxRatioOfSetBitsInBloomFilter());
    return limit;
}

size_t chooseFilterBytes(size_t keys, Float64 max_ratio_of_set_bits)
{
    size_t best_bytes = 0;
    double best_cost = 0;
    for (size_t bits_per_key = MIN_BITS_PER_KEY; bits_per_key <= MAX_BITS_PER_KEY; ++bits_per_key)
    {
        const size_t bytes = std::max<size_t>(
            FILTER_BYTES_GRANULARITY, (keys * bits_per_key / 8 + FILTER_BYTES_GRANULARITY - 1) / FILTER_BYTES_GRANULARITY * FILTER_BYTES_GRANULARITY);
        if (estimateRuntimeBloomFilterSetBitsRatio(static_cast<double>(keys), {bytes, SplitBlockBloomFilter::BITS_PER_KEY}) > max_ratio_of_set_bits)
            continue;
        /// Per probe row whose key is not in the table: the check, and the probe of the rows that pass by mistake.
        const double cost = checkNs(bytes) + falsePositiveRate(bytes, keys) * UNMATCHED_PROBE_NS;
        if (best_bytes == 0 || cost < best_cost)
        {
            best_bytes = bytes;
            best_cost = cost;
        }
    }
    return best_bytes;
}

bool paysOff(size_t keys, size_t bytes, double rows_left, double hit_rate)
{
    if (!bytes)
        return false;
    const double saved_ns_per_row = (1 - hit_rate) * (1 - falsePositiveRate(bytes, keys)) * UNMATCHED_PROBE_NS - checkNs(bytes);
    const double build_ns = static_cast<double>(keys) * INSERT_NS_PER_KEY + static_cast<double>(bytes) * ALLOC_NS_PER_BYTE;
    return rows_left * saved_ns_per_row >= BUILD_COST_MARGIN * build_ns;
}

}

LazyRuntimeBloomFilter::LazyRuntimeBloomFilter(
    RuntimeFilterLookupPtr lookup_,
    VectorWithMemoryTracking<Target> targets_,
    const HashJoinTable & table_,
    std::optional<UInt64> probe_rows_estimate_)
    : lookup(std::move(lookup_))
    , targets(std::move(targets_))
    , table(table_)
    , probe_rows_estimate(probe_rows_estimate_)
    , keys(table.keys())
    , filter_bytes(chooseFilterBytes(keys, minMaxRatioOfSetBits(targets)))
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
    const size_t rows_left = probe_rows_estimate && *probe_rows_estimate > rows_so_far ? *probe_rows_estimate - rows_so_far : rows_so_far;

    rows_at_last_decision = rows_so_far;
    found_keys_at_last_decision = found_so_far;
    /// A sorted probe side may match at first and not later, so decide again each time the probed rows double.
    next_decision_rows.store(rows_so_far * 2, std::memory_order_relaxed);

    const bool build = paysOff(keys, filter_bytes, static_cast<double>(rows_left), hit_rate);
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

    filter.emplace(filter_bytes);
    state.store(State::Building, std::memory_order_release);
}

void LazyRuntimeBloomFilter::buildParts()
{
    Stopwatch watch;
    bool built_any = false;
    try
    {
        /// Declared here, so that the thread frees them before it waits.
        PaddedPODArray<UInt64> hashes;
        PaddedPODArray<UInt64> sorted;
        for (size_t part = next_part.fetch_add(1); part < HashJoinTable::KEY_HASH_PARTS; part = next_part.fetch_add(1))
        {
            hashes.clear();
            table.appendKeyHashes(part, hashes);
            insertPart(hashes, sorted, part);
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

void LazyRuntimeBloomFilter::insertPart(const PaddedPODArray<UInt64> & hashes, PaddedPODArray<UInt64> & sorted, size_t part)
{
    constexpr size_t partitions = SplitBlockBloomFilter::PARTITIONS;
    std::array<size_t, partitions + 1> starts{};
    for (UInt64 hash : hashes)
        ++starts[SplitBlockBloomFilter::partitionOfHash(hash) + 1];
    for (size_t partition = 0; partition < partitions; ++partition)
        starts[partition + 1] += starts[partition];

    sorted.resize(hashes.size());
    std::array<size_t, partitions> positions;
    std::copy_n(starts.begin(), partitions, positions.begin());
    for (UInt64 hash : hashes)
        sorted[positions[SplitBlockBloomFilter::partitionOfHash(hash)]++] = hash;

    /// Threads start at different partitions, so that they do not queue for the same locks.
    for (size_t i = 0; i < partitions; ++i)
    {
        const size_t partition = (part + i) % partitions;
        const size_t count = starts[partition + 1] - starts[partition];
        if (count == 0)
            continue;
        std::lock_guard lock(partition_mutexes[partition]);
        filter->insertHashes(sorted.data() + starts[partition], count);
    }
}

void LazyRuntimeBloomFilter::publish()
{
    const auto key_hashing = HashJoinTable::isPackedStringType(table.type()) ? HashTableBloomFilter::KeyHashing::PackedString
                                                                             : HashTableBloomFilter::KeyHashing::Bytes;

    for (size_t i = 0; i < targets.size(); ++i)
    {
        const Target & target = targets[i];
        SplitBlockBloomFilter bloom_filter = i + 1 < targets.size() ? *filter : std::move(*filter);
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
    state.store(State::Done, std::memory_order_release);
    state.notify_all();
}

}
