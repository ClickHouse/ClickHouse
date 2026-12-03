#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>

#include <Columns/ColumnsCommon.h>
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <base/getCPUDataCacheSize.h>
#include <base/getL2CacheSize.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <bit>
#include <exception>
#include <limits>
#include <mutex>
#include <utility>

namespace CurrentMetrics
{
extern const Metric HashJoinBuildThreads;
extern const Metric HashJoinBuildThreadsActive;
extern const Metric HashJoinBuildThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace JoinPartitionedBuild
{

namespace
{

using detail::KeyKind;

template <typename F>
decltype(auto) dispatchMaps(const HashJoinTable & table, F && f)
{
    if (table.holds<HashJoin::MapsOne>())
        return f.template operator()<HashJoin::MapsOne>();
    if (table.holds<HashJoin::MapsAll>())
        return f.template operator()<HashJoin::MapsAll>();
    if (table.holds<HashJoin::MapsAsof>())
        return f.template operator()<HashJoin::MapsAsof>();
    return f.template operator()<HashJoin::MapsSet>();
}

const UInt8 * buildSkip(
    const WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    size_t num_rows,
    PaddedPODArray<UInt8> & skip)
{
    const bool all_listed = selector.isContinuousRange() && selector.getRange() == ScatteredBlock::Selector::Range{0, num_rows};
    if (all_listed)
    {
        const UInt8 * base = buildRowSkipData(clause.null_map, clause.join_mask, skip);
        if (!base || memoryIsZero(base, 0, num_rows))
        {
            PaddedPODArray<UInt8>().swap(skip);
            return nullptr;
        }
        if (base != skip.data())
            skip.assign(base, base + num_rows);
        return skip.data();
    }

    IColumn::Filter buffer;
    const UInt8 * base = buildRowSkipData(clause.null_map, clause.join_mask, buffer);
    skip.assign(num_rows, UInt8(1));
    for (const size_t row : selector)
        skip[row] = base ? base[row] : 0;
    if (memoryIsZero(skip.data(), 0, num_rows))
    {
        PaddedPODArray<UInt8>().swap(skip);
        return nullptr;
    }
    return skip.data();
}

template <typename Row, typename Skipped>
ALWAYS_INLINE void forRows(size_t num_rows, const UInt8 * skip, Row && row, Skipped && skipped)
{
    if (skip)
    {
        for (size_t i = 0; i < num_rows; ++i)
        {
            if (skip[i])
                skipped(i);
            else
                row(i);
        }
    }
    else
    {
        for (size_t i = 0; i < num_rows; ++i)
            row(i);
    }
}

template <HashJoin::Type TYPE, typename Maps, typename Sink, typename Skipped>
void hashRows(
    const HashJoinTable & table,
    const WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    size_t num_rows,
    const UInt8 * skip,
    PaddedPODArray<UInt128> & key128,
    Sink && sink,
    Skipped && skipped)
{
    constexpr KeyKind kind = detail::keyKindOf<TYPE>();
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
    using Map = JoinPartitionMapOf<TYPE, Maps>;

    if constexpr (kind == KeyKind::Number)
    {
        using Key = typename Map::key_type;
        const auto * keys = reinterpret_cast<const Key *>(clause.key_columns.at(0)->getRawData().data());
        const JoinMapHashOf<Map> hash{};
        forRows(num_rows, skip, [&](size_t i) { sink(i, hash(keys[i])); }, skipped);
    }
    else if constexpr (kind == KeyKind::Prepared)
    {
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(clause.key_columns, table.keySizes());
        key128.resize(num_rows);
        const auto [begin, end] = selector.isContinuousRange() ? selector.getRange() : ScatteredBlock::Selector::Range{0, num_rows};
        if (begin < end)
            key_getter.buildKeys(begin, end, key128.data() + begin, key_getter.skipOrAllSelected(skip));
        const UInt128 * keys = key128.data();
        const JoinMapHashOf<Map> hash{};
        forRows(num_rows, skip, [&](size_t i) { sink(i, hash(keys[i])); }, skipped);
    }
    else if constexpr (kind == KeyKind::Packed || kind == KeyKind::String)
    {
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(clause.key_columns, table.keySizes());
        Arena pool;
        const JoinMapHashOf<Map> hash{};
        forRows(
            num_rows,
            skip,
            [&](size_t i)
            {
                auto key_holder = key_getter.getKeyHolder(i, pool);
                sink(i, hash(keyHolderGetKey(key_holder)));
            },
            skipped);
    }
    else
        static_assert(kind != KeyKind::None, "Only a key type built in partitions hashes rows");
}

template <HashJoin::Type TYPE, typename Maps, bool feed_sketch>
void fillTyped(
    const HashJoinTable & table,
    WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch * sketch)
{
    constexpr KeyKind kind = detail::keyKindOf<TYPE>();
    const size_t num_rows = clause.key_columns.at(0)->size();
    const UInt8 * skip = buildSkip(clause, selector, num_rows, clause.skip);

    clause.route.resize(num_rows);
    UInt16 * route = clause.route.data();
    const auto skipped = [&](size_t i) { route[i] = 0; };

    UInt64 * hash64 = nullptr;
    if constexpr (kind == KeyKind::String)
    {
        clause.hash64.resize(num_rows);
        hash64 = clause.hash64.data();
    }
    hashRows<TYPE, Maps>(table, clause, selector, num_rows, skip, clause.key128,
        [&](size_t i, UInt64 h)
        {
            route[i] = static_cast<UInt16>(static_cast<UInt32>(h) >> 16);
            if constexpr (kind == KeyKind::String)
                hash64[i] = h;
            if constexpr (feed_sketch)
                sketch->insert(static_cast<UInt32>(h));
        },
        skipped);
}

template <HashJoin::Type TYPE, typename Maps>
void sketchTyped(
    const HashJoinTable & table,
    const WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch & sketch)
{
    constexpr KeyKind kind = detail::keyKindOf<TYPE>();
    const size_t num_rows = clause.key_columns.at(0)->size();
    PaddedPODArray<UInt8> skip_buffer;
    const UInt8 * skip = buildSkip(clause, selector, num_rows, skip_buffer);
    const auto skipped = [](size_t) {};

    if constexpr (TYPE == HashJoin::Type::low_cardinality_key_string || TYPE == HashJoin::Type::low_cardinality_key_fixed_string)
    {
        /// The `LowCardinality` maps hold the values with the hash of the `String` map.
        const JoinMapHashOf<JoinPartitionMapOf<HashJoin::Type::key_string, Maps>> hash{};
        const IColumn & column = *clause.key_columns.at(0);
        forRows(num_rows, skip, [&](size_t i) { sketch.insert(static_cast<UInt32>(hash(column.getDataAt(i)))); }, skipped);
    }
    else if constexpr (kind == KeyKind::None)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The join key type {} has no key sketch", static_cast<int>(TYPE));
    else
    {
        PaddedPODArray<UInt128> key128;
        hashRows<TYPE, Maps>(table, clause, selector, num_rows, skip, key128,
            [&](size_t, UInt64 h) { sketch.insert(static_cast<UInt32>(h)); }, skipped);
    }
}

template <HashJoin::Type TYPE, typename Maps>
size_t countPartitionKeys(
    const HashJoinTable & table, const HashJoinBuildState & state, size_t clause_idx, size_t partitions, size_t max_threads)
{
    constexpr KeyKind kind = detail::keyKindOf<TYPE>();
    using Map = JoinPartitionMapOf<TYPE, Maps>;
    using Key = typename Map::key_type;
    constexpr bool saved_key = kind == KeyKind::Number || kind == KeyKind::Prepared;
    const auto route_shift = 16 - std::countr_zero(partitions);
    const bool saved_routes = state.partitioned.load(std::memory_order_relaxed);

    VectorWithMemoryTracking<const HashJoinBuildState::Stream *> sources;
    for (const auto & stream : state.streams)
        if (!stream.waiting.empty())
            sources.push_back(&stream);
    const size_t num_workers = std::max<size_t>(1, std::min({state.waitingRows() / MIN_ROWS_PER_OWNER, max_threads, sources.size()}));

    VectorWithMemoryTracking<size_t> total_counts(partitions);
    [[maybe_unused]] UInt64 total_min_key = std::numeric_limits<UInt64>::max();
    [[maybe_unused]] UInt64 total_max_key = 0;
    std::mutex total_mutex;
    std::atomic<bool> stop = false;
    /// Each worker walks a contiguous run of streams with its own `last`, so a key repeated across two runs is counted
    /// in both: the sum stays an upper bound.
    runWorkers(num_workers, stop, [&](size_t worker)
    {
        VectorWithMemoryTracking<size_t> counts(partitions);
        [[maybe_unused]] UInt64 min_key = std::numeric_limits<UInt64>::max();
        [[maybe_unused]] UInt64 max_key = 0;
        VectorWithMemoryTracking<Key> last(saved_key ? partitions : 0);
        PaddedPODArray<UInt8> skip_buffer;
        PaddedPODArray<UInt128> prepared;
        const size_t end = (worker + 1) * sources.size() / num_workers;
        for (size_t s = worker * sources.size() / num_workers; s < end; ++s)
        {
            for (const auto & record : sources[s]->waiting)
            {
                if (stop.load(std::memory_order_relaxed))
                    return;
                const auto & clause = record.clauses[clause_idx];
                const auto & column = *clause.key_columns.front();
                [[maybe_unused]] const Key * numbers = nullptr;
                if constexpr (kind == KeyKind::Number)
                    numbers = reinterpret_cast<const Key *>(column.getRawData().data());
                const auto count = [&](size_t i, size_t p)
                {
                    if constexpr (saved_key)
                    {
                        Key key;
                        if constexpr (kind == KeyKind::Number)
                            key = numbers[i];
                        else
                            key = (saved_routes ? clause.key128 : prepared)[i];
                        if (key == Key{} || last[p] == key)
                            return;
                        last[p] = key;
                        if constexpr (kind == KeyKind::Number)
                        {
                            min_key = std::min(min_key, UInt64{key});
                            max_key = std::max(max_key, UInt64{key});
                        }
                    }
                    ++counts[p];
                };
                if (saved_routes)
                {
                    const UInt8 * skip = clause.skip.empty() ? nullptr : clause.skip.data();
                    forRows(clause.route.size(), skip, [&](size_t i) { count(i, clause.route[i] >> route_shift); }, [](size_t) {});
                }
                else
                {
                    const auto & selector = record.stored->selector;
                    const UInt8 * skip = buildSkip(clause, selector, column.size(), skip_buffer);
                    hashRows<TYPE, Maps>(
                        table, clause, selector, column.size(), skip, prepared,
                        [&](size_t i, UInt64 hash) { count(i, static_cast<UInt32>(hash) >> (route_shift + 16)); }, [](size_t) {});
                }
            }
        }
        std::lock_guard lock(total_mutex);
        for (size_t p = 0; p < partitions; ++p)
            total_counts[p] += counts[p];
        total_min_key = std::min(total_min_key, min_key);
        total_max_key = std::max(total_max_key, max_key);
    });
    if constexpr (kind == KeyKind::Number)
    {
        /// Interleaved repetitions can span many blocks. Distinct integers cannot exceed their nonzero key range.
        const UInt64 span = total_min_key > total_max_key ? 0 : total_max_key - total_min_key + 1;
        for (auto & count : total_counts)
            count = std::min(count, static_cast<size_t>(span));
    }
    if (table.publishedPartitionCapacity())
        table.addPartitionNonzeroCounts(total_counts);
    return *std::ranges::max_element(total_counts);
}

}

void fillClause(
    const HashJoinTable & table,
    WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch * sketch)
{
    dispatchMaps(table, [&]<typename Maps>()
    {
        table.dispatchType([&]<HashJoin::Type TYPE>()
        {
            if constexpr (detail::keyKindOf<TYPE>() == KeyKind::None)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The join key type {} is not built in partitions", static_cast<int>(TYPE));
            else if (sketch)
                fillTyped<TYPE, Maps, true>(table, clause, selector, sketch);
            else
                fillTyped<TYPE, Maps, false>(table, clause, selector, nullptr);
        });
    });
}

void sketchClause(
    const HashJoinTable & table,
    const WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch & sketch)
{
    dispatchMaps(table, [&]<typename Maps>()
    {
        table.dispatchType([&]<HashJoin::Type TYPE>() { sketchTyped<TYPE, Maps>(table, clause, selector, sketch); });
    });
}

size_t maxPartitionKeysAtFinish(
    const HashJoinTable & table, const HashJoinBuildState & state, size_t clause_idx, size_t partitions, size_t max_threads)
{
    return dispatchMaps(table, [&]<typename Maps>()
    {
        return table.dispatchType([&]<HashJoin::Type TYPE>() -> size_t
        {
            if constexpr (detail::keyKindOf<TYPE>() == KeyKind::None)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The join key type {} is not built in partitions", static_cast<int>(TYPE));
            else
                return countPartitionKeys<TYPE, Maps>(table, state, clause_idx, partitions, max_threads);
        });
    });
}

BuildWorkers::BuildWorkers(size_t max_workers_)
    : max_workers(max_workers_)
{
    if (max_workers > 1)
        pool = std::make_unique<ThreadPool>(
            CurrentMetrics::HashJoinBuildThreads,
            CurrentMetrics::HashJoinBuildThreadsActive,
            CurrentMetrics::HashJoinBuildThreadsScheduled,
            max_workers - 1);
}

BuildWorkers::~BuildWorkers() = default;

void BuildWorkers::run(size_t num_workers, std::atomic<bool> & stop, absl::FunctionRef<void(size_t)> work)
{
    if (num_workers <= 1)
    {
        work(0);
        return;
    }
    chassert(num_workers <= max_workers);

    std::mutex exception_mutex;
    std::exception_ptr first_exception;
    auto guarded = [&](size_t worker)
    {
        try
        {
            work(worker);
        }
        catch (...)
        {
            stop.store(true, std::memory_order_relaxed);
            std::lock_guard lock(exception_mutex);
            if (!first_exception)
                first_exception = std::current_exception();
        }
    };

    {
        /// The scheduled jobs use `guarded` by reference, so wait for them also when a later scheduling throws.
        SCOPE_EXIT({ pool->wait(); });
        for (size_t worker = 1; worker < num_workers; ++worker)
            pool->scheduleOrThrowOnError(attachedJob(ThreadName::HASH_JOIN_BUILD, [&guarded, worker] { guarded(worker); }));
        guarded(0);
    }

    if (first_exception)
        std::rethrow_exception(first_exception);
}

void runWorkers(size_t num_workers, std::atomic<bool> & stop, absl::FunctionRef<void(size_t)> work)
{
    BuildWorkers(num_workers).run(num_workers, stop, work);
}

namespace
{

/// The keys to size each partition for in the Robin Hood mode, which starts past 32768 keys.
size_t robinHoodReserve(size_t keys, size_t partitions)
{
    const size_t share = (keys + partitions - 1) / partitions;
    return std::max<size_t>(share + share / 16, 32769);
}

}

size_t cellsForKeys(size_t keys, size_t partitions, bool robin_hood)
{
    keys = std::min(keys, size_t{1} << 32);
    HashJoin::JoinPartitionGrower grower;
    grower.setRobinHoodAllowed(robin_hood);
    grower.set(robin_hood ? robinHoodReserve(keys, partitions) : (keys + partitions - 1) / partitions);
    chassert(grower.isRobinHood() == robin_hood);
    return std::min(grower.bufSize(), (size_t{1} << 32) / partitions);
}
}

namespace
{

size_t maxJoinPartitions()
{
    static const size_t cap = []
    {
        const size_t l1_bytes = std::max<size_t>(getCPUDataCacheSize(1), 32 << 10);
        const size_t partitions = std::bit_floor(l1_bytes / 4 / 16);
        /// Partition ids are `UInt16`, and the scatter gives the rows that are not inserted the id equal to the partition count.
        return std::min<size_t>(partitions, size_t(1) << 15);
    }();
    return cap;
}

}

JoinPartitionPlan choosePartitionPlan(
    size_t estimate,
    size_t waiting_rows,
    size_t num_build_streams,
    size_t parallel_hash_join_threshold,
    bool early,
    bool robin_hood_setting,
    size_t (*buffer_bytes_for_reserve)(size_t keys, bool robin_hood))
{
    const size_t cap = maxJoinPartitions();

    /// Routing and cell indexing share the low 32 bits. A larger estimate cannot increase physical capacity.
    estimate = std::min(estimate, size_t{1} << 32);

    const auto reserve_for = [&](size_t partitions) { return (estimate * 6 + 5 * partitions - 1) / (5 * partitions); };
    const auto sizing_for = [&](size_t partitions) -> std::pair<size_t, bool>
    {
        const size_t reserve = reserve_for(partitions);
        if (robin_hood_setting && reserve > 32768)
            return {JoinPartitionedBuild::robinHoodReserve(estimate, partitions), true};
        return {reserve, false};
    };

    const auto choose_partitions = [&]
    {
        if (early)
            return std::min(std::max<size_t>(256, std::bit_ceil(2 * std::max<size_t>(num_build_streams, 1))), cap);

        const size_t l2_share = std::max<size_t>(getL2CacheSize(), 1 << 20) * 4 / 5;
        size_t bits = 0;
        while (bits < 15)
        {
            const auto [r, robin_hood] = sizing_for(size_t(1) << bits);
            if (buffer_bytes_for_reserve(r, robin_hood) <= l2_share)
                break;
            ++bits;
        }

        const size_t streams = std::bit_ceil(std::max<size_t>(num_build_streams, 1));
        size_t partitions = size_t(1) << bits;
        if (bits > 0)
            partitions = std::max(partitions, streams);
        else if (waiting_rows >= parallel_hash_join_threshold)
            partitions = std::min(streams, std::bit_ceil(std::max<size_t>(estimate, 1)));
        return std::min(std::max<size_t>(partitions, 2), cap);
    };

    const size_t partitions = choose_partitions();
    JoinPartitionPlan plan;
    plan.partition_bits = std::countr_zero(partitions);
    plan.robin_hood = sizing_for(partitions).second;
    plan.cells_per_partition = JoinPartitionedBuild::cellsForKeys(estimate, partitions, plan.robin_hood);
    return plan;
}

}
