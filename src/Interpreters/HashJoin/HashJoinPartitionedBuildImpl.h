#pragma once

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnsScatter.h>
#include <Interpreters/HashJoin/AmacRing.h>
#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/RowRefs.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/getL2CacheSize.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>

namespace ProfileEvents
{
extern const Event HashJoinBuildPartitions;
extern const Event HashJoinPartitionTableResizes;
extern const Event HashJoinBuildScatterMicroseconds;
extern const Event HashJoinBuildInsertMicroseconds;
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace JoinPartitionedBuild::detail
{

using ColumnsScatter::scatterPidChunk;
using ColumnsScatter::ScatterScratch;
using ColumnsScatter::StoreMode;

/// The row locator of the scatter: `(block_no << 16) | row` in 4 bytes when it fits, otherwise the encoded `RowRef`.
struct Locator
{
    UInt32 block_no;
    UInt32 row;
};

template <bool u32_locator>
ALWAYS_INLINE inline Locator readLocator(const char * locators, size_t i)
{
    if constexpr (u32_locator)
    {
        UInt32 word = 0;
        memcpy(&word, locators + i * sizeof(UInt32), sizeof(word));
        return {word >> 16, word & 0xFFFF};
    }
    UInt64 word = 0;
    memcpy(&word, locators + i * sizeof(UInt64), sizeof(word));
    return {refWordBlockNo(word), refWordRowNo(word)};
}

struct FixedPieces
{
    size_t width = 0;
    StoreMode mode = StoreMode::Direct;
    ColumnPtr sample;
    VectorWithMemoryTracking<MutableColumnPtr> columns;
    VectorWithMemoryTracking<char *> data;

    void init(ColumnPtr sample_, size_t fanout)
    {
        sample = std::move(sample_);
        width = sample->sizeOfValueIfFixed();
        columns.resize(fanout);
        data.resize(fanout);
    }

    /// Threads may allocate different pieces at the same time.
    void allocate(size_t p, size_t rows)
    {
        auto [column, bytes] = ColumnsScatter::allocateUninitializedFixed(*sample, rows);
        columns[p] = std::move(column);
        data[p] = bytes.data();
    }

    void release(size_t p)
    {
        columns[p] = nullptr;
        data[p] = nullptr;
    }

    [[nodiscard]] bool empty() const { return width == 0; }
};

/// With fewer rows, filling and draining the insert ring costs more than overlapping their cache misses saves.
constexpr size_t insert_ring_min_rows = 256;

/// Marks block `block_no` in `HashJoinBuildState::referenced`. Takes the data pointer, so that the insert loops keep it in a register.
ALWAYS_INLINE inline void markReferenced(const UInt8 * referenced, UInt32 block_no)
{
    auto ref = std::atomic_ref<UInt8>(const_cast<UInt8 &>(referenced[block_no]));
    if (!ref.load(std::memory_order_relaxed))
        ref.store(1, std::memory_order_relaxed);
}

/// What the rows of one partition add to the counters of its owner.
struct InsertCounts
{
    size_t hashed_keys = 0;
    bool values_unique = true;
};

/// Inserts the rows `[first, first + rows)` of a partition with fixed-size keys through `amacRun`. A slot walks the chain of
/// its key with write prefetches, claims the first empty cell or stops at the key, and then calls `store` like the sequential
/// loop. The caller keeps a run within the headroom below `partitionGrowthThreshold`, so the map does not grow during it.
/// The rows of one key walk the same chain, an earlier row at least one step ahead of a later one: the earliest row claims
/// the cell, and `store` sees the rows of a key in their order.
template <typename Map, typename KeyAt, typename Store>
struct PartitionInsertPolicy
{
    using Cell = typename Map::cell_type;
    static constexpr HashTableNoState no_state{};

    /// A partition has at most 2^31 cells, and a run at most 65536 rows.
    struct Ring
    {
        std::array<UInt32, amac_ring_size> pos{};
        std::array<UInt32, amac_ring_size> row{};
    };

    Map & map;
    Cell * cells;
    size_t mask;
    size_t first;
    KeyAt key_at;
    Store store;

    static ALWAYS_INLINE void prefetchCell(const Cell * cell)
    {
        __builtin_prefetch(cell, 1, 3);
        if constexpr (sizeof(Cell) > 32)
            __builtin_prefetch(reinterpret_cast<const char *>(cell) + sizeof(Cell) - 1, 1, 3);
    }

    ALWAYS_INLINE bool start(Ring & ring, size_t s, size_t r)
    {
        const size_t i = first + r;
        const auto key = key_at(i);
        const size_t hash_value = map.hash(key);
        if (Cell::isZero(key, no_state)) [[unlikely]]
        {
            /// The zero key takes no cell, so its insert does not grow the map.
            typename Map::LookupResult it;
            bool inserted = false;
            map.emplace(key, it, inserted, hash_value);
            store(i, it, inserted);
            return false;
        }
        const size_t pos = hash_value & mask;
        ring.pos[s] = static_cast<UInt32>(pos);
        ring.row[s] = static_cast<UInt32>(r);
        prefetchCell(cells + pos);
        return true;
    }

    ALWAYS_INLINE AmacStepResult step(Ring & ring, size_t s)
    {
        const size_t i = first + ring.row[s];
        Cell * cell = cells + ring.pos[s];
        const auto key = key_at(i);
        if (cell->isZero(no_state))
        {
            JoinPartitionedView<Map>::claimEmptyCell(map, cell, key, map.hash(key));
            store(i, cell, true);
            return AmacStepResult::Done;
        }
        if (cell->keyEquals(key))
        {
            store(i, cell, false);
            return AmacStepResult::Done;
        }
        const size_t pos = (ring.pos[s] + 1) & mask;
        ring.pos[s] = static_cast<UInt32>(pos);
        prefetchCell(cells + pos);
        return AmacStepResult::Advance;
    }
};

/// Inserts the partition rows `[begin, end)` with fixed-size keys into a map without Robin Hood mode, as the sequential loop
/// does: each row through `emplaceInPartition` and `store`, and a cancellation check after each row `i` with
/// `(i & 65535) == 65535`. While the map has the headroom, runs of rows go through the insert ring. Closer to the growth
/// threshold, the rows go one by one with look-ahead prefetch until the map grows.
template <typename Map, typename KeyAt, typename Store, typename Prefetcher>
ALWAYS_INLINE void insertWithRing(
    const JoinPartitionedView<Map> & view,
    Map & map,
    size_t begin,
    size_t end,
    const KeyAt & key_at,
    const Store & store,
    Prefetcher & prefetcher,
    absl::FunctionRef<void()> check_cancelled)
{
    for (size_t i = begin; i < end;)
    {
        const size_t chunk_end = std::min(end, (i | 65535) + 1);
        const size_t cells = map.getBufferSizeInCells();
        const size_t threshold = partitionGrowthThreshold(cells, false);
        const size_t used = map.size() - map.hasZero();
        if (used + insert_ring_min_rows <= threshold)
        {
            /// Each row adds at most one key.
            const size_t n = std::min(threshold - used, chunk_end - i);
            PartitionInsertPolicy<Map, KeyAt, Store> policy{
                .map = map,
                .cells = JoinPartitionedView<Map>::partitionCells(map),
                .mask = cells - 1,
                .first = i,
                .key_at = key_at,
                .store = store};
            [[clang::always_inline]] amacRun(policy, n);
            i += n;
        }
        else
        {
            for (; i < chunk_end && map.getBufferSizeInCells() == cells; ++i)
            {
                prefetcher.prefetchAt(i);
                typename Map::LookupResult it;
                bool inserted = false;
                const auto key = key_at(i);
                view.template emplaceInPartition<false>(map, key, it, inserted, map.hash(key));
                store(i, it, inserted);
            }
        }
        if ((i & 65535) == 0)
            check_cancelled();
    }
}

template <HashJoin::Type TYPE, typename Maps>
BuildResult buildRoundTyped(
    HashJoinTable & table,
    size_t clause_idx,
    std::span<WaitingBlockRecord * const> blocks,
    const RoundSettings & settings,
    const HashJoinBuildState & state,
    absl::FunctionRef<void(size_t)> add_bytes,
    absl::FunctionRef<void()> check_cancelled)
{
    constexpr KeyKind kind = keyKindOf<TYPE>();
    using Map = JoinPartitionMapOf<TYPE, Maps>;
    using Key = typename Map::key_type;
    using Mapped = typename Maps::MappedType;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
    const bool has_locator = Maps::has_mapped || settings.keep_right_blocks;
    constexpr bool fixed_key = kind != KeyKind::String;

    if (settings.plan)
    {
        if (table.isPartitioned())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The first round of a partitioned build found a table with partitions");
        table.usePartitions(settings.plan->partition_bits);
        table.template partitionedView<TYPE, Maps>().configureCommonCapacity(settings.plan->cells_per_partition, settings.plan->robin_hood);
        ProfileEvents::increment(ProfileEvents::HashJoinBuildPartitions, table.numPartitions());
    }
    else if (!table.isPartitioned())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A later round of a partitioned build found a table without partitions");

    const size_t num_partitions = table.numPartitions();
    const size_t partition_bits = std::countr_zero(num_partitions);
    chassert(std::has_single_bit(num_partitions) && partition_bits >= 1 && partition_bits <= 15);
    /// Id `num_partitions` is the extra piece: the rows that are not inserted. No owner reads it.
    const size_t fanout = num_partitions + 1;
    const size_t extra = num_partitions;
    const unsigned shift = static_cast<unsigned>(16 - partition_bits);

    auto clause_of = [&](size_t b) -> WaitingBlockRecord::Clause & { return blocks[b]->clauses[clause_idx]; };

    size_t total_rows = 0;
    bool narrow_locators = true;
    for (size_t b = 0; b < blocks.size(); ++b)
    {
        const size_t rows = clause_of(b).route.size();
        total_rows += rows;
        narrow_locators = narrow_locators && blocks[b]->block_no < (1u << 16) && rows <= (1u << 16);
    }
    const bool u32_locators = has_locator && (!Maps::has_mapped || narrow_locators);

    if (blocks.empty())
        return {};

    std::atomic<bool> stop = false;
    BuildWorkers workers(settings.max_threads);

    const size_t scatter_workers = std::max<size_t>(1, std::min(settings.max_threads, blocks.size()));
    VectorWithMemoryTracking<size_t> stripe_begin{0};
    {
        const size_t target = (total_rows + scatter_workers - 1) / scatter_workers;
        size_t rows = 0;
        for (size_t b = 0; b + 1 < blocks.size(); ++b)
        {
            rows += clause_of(b).route.size();
            if (rows >= target * stripe_begin.size())
                stripe_begin.push_back(b + 1);
        }
        stripe_begin.push_back(blocks.size());
    }
    const size_t num_stripes = stripe_begin.size() - 1;

    Stopwatch scatter_watch;

    VectorWithMemoryTracking<UInt64> hist(num_stripes * fanout, 0);
    {
        std::atomic<size_t> next_stripe = 0;
        workers.run(std::min(scatter_workers, num_stripes), stop, [&](size_t)
        {
            const bool interleave = fanout <= ColumnsScatter::HIST_INTERLEAVE_MAX_FANOUT;
            PODArray<UInt64> lanes(interleave ? 4 * fanout : 0);
            size_t s = 0;
            while (!stop.load(std::memory_order_relaxed) && (s = next_stripe.fetch_add(1)) < num_stripes)
            {
                UInt64 * stripe_hist = hist.data() + s * fanout;
                std::fill(lanes.begin(), lanes.end(), 0);
                for (size_t b = stripe_begin[s]; b < stripe_begin[s + 1]; ++b)
                {
                    auto & clause = clause_of(b);
                    UInt16 * pids = clause.route.data();
                    const size_t rows = clause.route.size();
                    if (!clause.skip.empty())
                    {
                        const UInt8 * skip = clause.skip.data();
                        for (size_t i = 0; i < rows; ++i)
                            pids[i] = skip[i] ? static_cast<UInt16>(extra) : static_cast<UInt16>(pids[i] >> shift);
                    }
                    else
                    {
                        for (size_t i = 0; i < rows; ++i)
                            pids[i] = static_cast<UInt16>(pids[i] >> shift);
                    }
                    ColumnsScatter::histogramPidChunk(pids, rows, stripe_hist, interleave ? lanes.data() : nullptr, fanout);
                    check_cancelled();
                }
                if (interleave)
                    ColumnsScatter::reduceHistogramLanes(stripe_hist, lanes.data(), fanout);
            }
        });
    }

    FixedPieces key_pieces;
    FixedPieces locator_pieces;
    FixedPieces hash_pieces;
    FixedPieces asof_pieces;
    if constexpr (fixed_key)
        key_pieces.init(ColumnVector<Key>::create(), fanout);
    else
        hash_pieces.init(ColumnUInt64::create(), fanout);
    if (has_locator)
    {
        if (u32_locators)
            locator_pieces.init(ColumnUInt32::create(), fanout);
        else
            locator_pieces.init(ColumnUInt64::create(), fanout);
    }
    if constexpr (is_asof_join)
        asof_pieces.init(clause_of(0).key_columns.back()->cloneEmpty(), fanout);
    const std::array<FixedPieces *, 4> all_pieces{&key_pieces, &locator_pieces, &hash_pieces, &asof_pieces};

    VectorWithMemoryTracking<size_t> piece_rows(fanout, 0);
    VectorWithMemoryTracking<size_t> stripe_start(num_stripes * fanout);
    {
        /// A partition's prefix sum and pieces depend on no other partition. Each worker takes at least 16 partitions,
        /// so that a small fanout is not split into jobs that cost more to schedule than to run.
        const size_t alloc_workers = std::clamp<size_t>(fanout / 16, 1, scatter_workers);
        workers.run(alloc_workers, stop, [&](size_t worker)
        {
            const size_t end = (worker + 1) * fanout / alloc_workers;
            for (size_t p = worker * fanout / alloc_workers; p < end && !stop.load(std::memory_order_relaxed); ++p)
            {
                size_t rows = 0;
                for (size_t s = 0; s < num_stripes; ++s)
                {
                    stripe_start[s * fanout + p] = rows;
                    rows += hist[s * fanout + p];
                }
                piece_rows[p] = rows;
                for (FixedPieces * pieces : all_pieces)
                    if (!pieces->empty())
                        pieces->allocate(p, rows);
            }
        });
    }

    const size_t largest_piece = *std::max_element(piece_rows.begin(), piece_rows.begin() + num_partitions);
    const bool allow_combining = largest_piece * num_partitions <= 4 * total_rows;

    for (FixedPieces * pieces : all_pieces)
        if (!pieces->empty())
            pieces->mode = ColumnsScatter::chooseStoreMode(pieces->width, fanout, total_rows, allow_combining);

    VectorWithMemoryTracking<VectorWithMemoryTracking<MutableColumnPtr>> string_pieces(fixed_key ? 0 : num_stripes);

    {
        std::atomic<size_t> next_stripe = 0;
        const size_t batch_rows = ColumnsScatter::scatterBatchRowsTarget(fanout);
        workers.run(std::min(scatter_workers, num_stripes), stop, [&](size_t)
        {
            static constexpr size_t chunk_rows = 32768;
            /// 64 KiB, so that the packed rows stay in cache next to the cursor lines of the pieces.
            static constexpr size_t packed_chunk_rows = (64 << 10) / sizeof(Key);
            PODArray<UInt64> locator_chunk(has_locator ? chunk_rows : 0);
            PODArray<Key> packed_chunk(kind == KeyKind::Packed ? packed_chunk_rows : 0);
            ScatterScratch key_scratch;
            ScatterScratch locator_scratch;
            ScatterScratch hash_scratch;
            ScatterScratch asof_scratch;
            const std::array<std::pair<FixedPieces *, ScatterScratch *>, 4> columns{{
                {&key_pieces, &key_scratch}, {&locator_pieces, &locator_scratch}, {&hash_pieces, &hash_scratch},
                {&asof_pieces, &asof_scratch}}};
            for (auto [pieces, scratch] : columns)
                if (!pieces->empty())
                    scratch->init(fanout, pieces->mode);

            size_t s = 0;
            while (!stop.load(std::memory_order_relaxed) && (s = next_stripe.fetch_add(1)) < num_stripes)
            {
                const UInt64 * stripe_hist = hist.data() + s * fanout;
                for (auto [pieces, scratch] : columns)
                    if (!pieces->empty())
                        for (size_t p = 0; p < fanout; ++p)
                            if (stripe_hist[p])
                                scratch->seed(p, pieces->data[p] + stripe_start[s * fanout + p] * pieces->width);

                if constexpr (!fixed_key)
                {
                    /// The string scatter comes first, because the runs below free the routes.
                    const size_t stripe_blocks = stripe_begin[s + 1] - stripe_begin[s];
                    VectorWithMemoryTracking<const IColumn *> sources;
                    VectorWithMemoryTracking<std::span<const UInt16>> ids;
                    sources.reserve(stripe_blocks);
                    ids.reserve(stripe_blocks);
                    for (size_t b = stripe_begin[s]; b < stripe_begin[s + 1]; ++b)
                    {
                        sources.push_back(clause_of(b).key_columns.at(0));
                        ids.emplace_back(clause_of(b).route.data(), clause_of(b).route.size());
                    }
                    /// `UInt64` is not `size_t` on every platform.
                    const VectorWithMemoryTracking<size_t> counts(stripe_hist, stripe_hist + fanout);
                    string_pieces[s] = ColumnsScatter::scatter<UInt16>(sources, ids, counts, allow_combining);
                    string_pieces[s][extra] = nullptr;
                }

                for (size_t run_begin = stripe_begin[s]; run_begin < stripe_begin[s + 1];)
                {
                    size_t run_end = run_begin;
                    for (size_t rows = 0; run_end < stripe_begin[s + 1] && rows < batch_rows; ++run_end)
                        rows += clause_of(run_end).route.size();

                    /// One column at a time, so the stores of a pass go to one set of pieces.
                    for (size_t b = run_begin; b < run_end; ++b)
                    {
                        auto & clause = clause_of(b);
                        const UInt16 * pids = clause.route.data();
                        const size_t rows = clause.route.size();
                        if constexpr (kind == KeyKind::Number)
                        {
                            const char * keys = clause.key_columns.at(0)->getRawData().data();
                            scatterPidChunk(key_pieces.width, pids, keys, rows, key_scratch);
                        }
                        else if constexpr (kind == KeyKind::Prepared)
                            scatterPidChunk(key_pieces.width, pids, reinterpret_cast<const char *>(clause.key128.data()), rows,
                                            key_scratch);
                        else if constexpr (kind == KeyKind::Packed)
                        {
                            using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
                            KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(clause.key_columns, table.keySizes());
                            if (KeyGetter::usePreparedKeys(key_getter.key_sizes))
                            {
                                /// The getter packed the keys of the whole block when it was built.
                                chassert(key_getter.prepared_keys.size() == rows);
                                scatterPidChunk(key_pieces.width, pids, reinterpret_cast<const char *>(key_getter.prepared_keys.data()),
                                                rows, key_scratch);
                            }
                            else
                            {
                                Arena pool;
                                for (size_t first = 0; first < rows; first += packed_chunk_rows)
                                {
                                    const size_t n = std::min(packed_chunk_rows, rows - first);
                                    for (size_t j = 0; j < n; ++j)
                                    {
                                        auto key_holder = key_getter.getKeyHolder(first + j, pool);
                                        packed_chunk[j] = keyHolderGetKey(key_holder);
                                    }
                                    scatterPidChunk(key_pieces.width, pids + first,
                                                    reinterpret_cast<const char *>(packed_chunk.data()), n, key_scratch);
                                }
                            }
                        }
                        else
                            scatterPidChunk(hash_pieces.width, pids, reinterpret_cast<const char *>(clause.hash64.data()), rows,
                                            hash_scratch);
                    }

                    if constexpr (is_asof_join)
                        for (size_t b = run_begin; b < run_end; ++b)
                        {
                            auto & clause = clause_of(b);
                            const char * asof_values = clause.key_columns.back()->getRawData().data();
                            scatterPidChunk(asof_pieces.width, clause.route.data(), asof_values, clause.route.size(), asof_scratch);
                        }

                    if (has_locator)
                        for (size_t b = run_begin; b < run_end; ++b)
                        {
                            auto & clause = clause_of(b);
                            const UInt32 block_no = blocks[b]->block_no;
                            const size_t rows = clause.route.size();
                            for (size_t first = 0; first < rows; first += chunk_rows)
                            {
                                const size_t n = std::min(chunk_rows, rows - first);
                                if constexpr (!Maps::has_mapped)
                                    std::fill_n(reinterpret_cast<UInt32 *>(locator_chunk.data()), n, block_no);
                                else if (narrow_locators)
                                {
                                    auto * words = reinterpret_cast<UInt32 *>(locator_chunk.data());
                                    for (size_t j = 0; j < n; ++j)
                                        words[j] = (block_no << 16) | static_cast<UInt32>(first + j);
                                }
                                else
                                {
                                    for (size_t j = 0; j < n; ++j)
                                        locator_chunk[j] = RowRef(block_no, first + j).encode();
                                }
                                scatterPidChunk(locator_pieces.width, clause.route.data() + first,
                                                reinterpret_cast<const char *>(locator_chunk.data()), n, locator_scratch);
                            }
                        }

                    for (size_t b = run_begin; b < run_end; ++b)
                    {
                        auto & clause = clause_of(b);
                        PaddedPODArray<UInt16>().swap(clause.route);
                        PaddedPODArray<UInt8>().swap(clause.skip);
                        PaddedPODArray<UInt128>().swap(clause.key128);
                        PaddedPODArray<UInt64>().swap(clause.hash64);
                    }
                    check_cancelled();
                    run_begin = run_end;
                }

                for (auto [pieces, scratch] : columns)
                    if (!pieces->empty())
                        scratch->drain();
            }
        });
    }

    for (FixedPieces * pieces : all_pieces)
        if (!pieces->empty())
            pieces->release(extra);
    ProfileEvents::increment(ProfileEvents::HashJoinBuildScatterMicroseconds, scatter_watch.elapsedMicroseconds());

    Stopwatch insert_watch;
    VectorWithMemoryTracking<size_t> order;
    order.reserve(num_partitions);
    for (size_t p = 0; p < num_partitions; ++p)
        if (piece_rows[p])
            order.push_back(p);
    std::ranges::stable_sort(order, [&](size_t a, size_t b) { return piece_rows[a] > piece_rows[b]; });

    const size_t num_owners
        = std::max<size_t>(1, std::min({settings.max_threads, order.size(), total_rows / MIN_ROWS_PER_OWNER}));
    const size_t l2_share = std::max<size_t>(getL2CacheSize(), 1 << 20) * 4 / 5;
    auto & view = table.template partitionedView<TYPE, Maps>();
    /// The owners resize every partition they insert into to the target, so the other partitions take it after the owners finish.
    std::atomic<size_t> grown_capacity = std::max(view.commonCapacity(), order.empty() ? 0 : settings.target_cells);
    /// Locals for `store` to copy, so that it does not reach them through `settings` and `state`.
    [[maybe_unused]] const bool any_take_last_row = settings.any_take_last_row;
    [[maybe_unused]] const bool drops_blocks = state.drops_blocks;
    [[maybe_unused]] const TypeIndex asof_type = is_asof_join ? *settings.asof_type : TypeIndex{};
    [[maybe_unused]] const ASOFJoinInequality asof_inequality = settings.asof_inequality;
    [[maybe_unused]] const size_t asof_width = asof_pieces.width;

    std::atomic<bool> all_values_unique = true;
    {
        std::atomic<size_t> next_partition = 0;
        workers.run(num_owners, stop, [&](size_t owner)
        {
            Arena & arena = table.arena(owner);
            size_t c = 0;
            while (!stop.load(std::memory_order_relaxed) && (c = next_partition.fetch_add(1)) < order.size())
            {
                const size_t p = order[c];
                const size_t rows = piece_rows[p];

                const bool created = view.createPartition(p);
                Map & map = view.partition(p);

                const size_t map_bytes_before = created ? 0 : map.getBufferSizeInBytes();
                const size_t arena_bytes_before = arena.allocatedBytes();
                /// The size counts every inserted key, the zero key too.
                const size_t keys_before = map.size();
                SCOPE_EXIT({
                    table.addKeys(map.size() - keys_before);
                    add_bytes(map.getBufferSizeInBytes() + arena.allocatedBytes() - map_bytes_before - arena_bytes_before);
                });

                view.ensurePartitionCapacity(map, settings.target_cells);
                const size_t cells_before_insert = map.getBufferSizeInCells();

                const char * keys = fixed_key ? key_pieces.data[p] : nullptr;
                const UInt64 * hashes = fixed_key ? nullptr : reinterpret_cast<const UInt64 *>(hash_pieces.data[p]);
                const char * locators = has_locator ? locator_pieces.data[p] : nullptr;
                const char * asof_values = is_asof_join ? asof_pieces.data[p] : nullptr;

                const auto key_at = [keys](size_t i) __attribute__((always_inline))
                {
                    Key key;
                    memcpy(&key, keys + i * sizeof(Key), sizeof(Key));
                    return key;
                };

                const bool use_prefetch = settings.enable_software_prefetch && map.getBufferSizeInBytes() > l2_share;
                /// The insert ring takes the place of the look-ahead prefetch, which then serves only the rows that go one by one
                /// close to a growth.
                const bool use_ring = use_prefetch && rows >= insert_ring_min_rows;
                auto prefetcher = makeJoinPrefetcher(
                    use_prefetch,
                    rows,
                    [&](size_t i) __attribute__((always_inline))
                    {
                        if constexpr (kind == KeyKind::String)
                            map.prefetchByHash(hashes[i]);
                        else
                            map.prefetchByHash(map.hash(key_at(i)));
                    });

                const auto insert = [&]<bool u32_locator, bool robin_hood>()
                {
                    InsertCounts counts;
                    [[maybe_unused]] InsertCounts * const counted = &counts;
                    [[maybe_unused]] Arena * const pool = &arena;
                    [[maybe_unused]] const UInt8 * const referenced = state.referenced.data();
                    /// `store` holds its state by value and writes through pointers, so that the insert loops keep that state in
                    /// registers. They would reload the variables of the owner loop, which this function reaches through a pointer,
                    /// after every store into a cell.
                    const auto store = [=](size_t i, typename Map::LookupResult it, bool inserted) __attribute__((always_inline))
                    {
                        if constexpr (TYPE == HashJoin::Type::key_packed_string)
                            counted->hashed_keys += (key_at(i).items[1] & PackedStringJoinKey::hashed_flag) != 0;
                        if constexpr (Maps::has_mapped)
                        {
                            const Locator loc = readLocator<u32_locator>(locators, i);
                            if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
                            {
                                if (inserted || any_take_last_row)
                                {
                                    new (&it->getMapped()) Mapped(loc.block_no, loc.row);
                                    if (drops_blocks)
                                        markReferenced(referenced, loc.block_no);
                                }
                            }
                            else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
                            {
                                if (inserted)
                                    new (&it->getMapped()) Mapped(loc.block_no, loc.row);
                                else
                                {
                                    it->getMapped().insert(RowRef(loc.block_no, loc.row).encode(), *pool);
                                    counted->values_unique = false;
                                }
                            }
                            else
                            {
                                static_assert(is_asof_join);
                                Mapped * time_series = &it->getMapped();
                                if (inserted)
                                    time_series = new (time_series) Mapped(createAsofRowRef(asof_type, asof_inequality));
                                (*time_series)->insertValue(asof_values + i * asof_width, loc.block_no, loc.row);
                            }
                        }
                        else if constexpr (u32_locator)
                        {
                            if (inserted)
                            {
                                UInt32 block_no = 0;
                                memcpy(&block_no, locators + i * sizeof(UInt32), sizeof(block_no));
                                markReferenced(referenced, block_no);
                            }
                        }
                    };

                    /// `String` keys keep the look-ahead prefetch: comparing and copying them takes the registers of the ring loop.
                    constexpr bool can_use_ring = kind != KeyKind::String && !robin_hood && !is_asof_join;

                    if constexpr (kind == KeyKind::String)
                    {
                        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
                        /// The owner reads the pieces of the stripes in stripe order, as the fixed columns were written.
                        size_t i = 0;
                        for (size_t s = 0; s < num_stripes; ++s)
                        {
                            auto piece = std::move(string_pieces[s][p]);
                            if (!piece || piece->empty())
                                continue;
                            KeyGetter key_getter(ColumnRawPtrs{piece.get()}, table.keySizes(), nullptr);
                            for (size_t j = 0, n = piece->size(); j < n; ++j, ++i)
                            {
                                prefetcher.prefetchAt(i);
                                typename Map::LookupResult it;
                                bool inserted = false;
                                view.template emplaceInPartition<robin_hood>(
                                    map, key_getter.getKeyHolder(j, arena), it, inserted, hashes[i]);
                                store(i, it, inserted);
                                if ((i & 65535) == 65535)
                                    check_cancelled();
                            }
                        }
                        chassert(i == rows);
                        return counts;
                    }
                    else
                    {
                        if constexpr (can_use_ring)
                        {
                            if (use_ring)
                            {
                                insertWithRing(view, map, 0, rows, key_at, store, prefetcher, check_cancelled);
                                return counts;
                            }
                        }
                        for (size_t i = 0; i < rows; ++i)
                        {
                            prefetcher.prefetchAt(i);
                            typename Map::LookupResult it;
                            bool inserted = false;
                            const Key key = key_at(i);
                            view.template emplaceInPartition<robin_hood>(map, key, it, inserted, map.hash(key));
                            store(i, it, inserted);
                            if ((i & 65535) == 65535)
                                check_cancelled();
                        }
                        return counts;
                    }
                };
                const InsertCounts counts = [&]
                {
                    if (u32_locators)
                        return view.isRobinHood() ? insert.template operator()<true, true>() : insert.template operator()<true, false>();
                    return view.isRobinHood() ? insert.template operator()<false, true>() : insert.template operator()<false, false>();
                }();
                if (!counts.values_unique)
                    all_values_unique.store(false, std::memory_order_relaxed);

                if constexpr (TYPE == HashJoin::Type::key_packed_string)
                {
                    ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, rows - counts.hashed_keys);
                    ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, counts.hashed_keys);
                }
                if (const size_t cells = map.getBufferSizeInCells(); cells > cells_before_insert)
                {
                    ProfileEvents::increment(
                        ProfileEvents::HashJoinPartitionTableResizes, std::countr_zero(cells) - std::countr_zero(cells_before_insert));
                    size_t previous = grown_capacity.load(std::memory_order_relaxed);
                    while (previous < cells && !grown_capacity.compare_exchange_weak(previous, cells, std::memory_order_relaxed))
                    {
                    }
                }

                for (FixedPieces * pieces : all_pieces)
                    if (!pieces->empty())
                        pieces->release(p);
                check_cancelled();
            }
        });
    }
    /// Only the partitions that got rows can have grown or taken the target. No owner can still hold a pointer into a map here.
    if (const size_t cells = grown_capacity.load(std::memory_order_relaxed); cells > view.commonCapacity())
        add_bytes(view.ensureCommonCapacity(cells));
    table.publishPartitionCapacity(view.commonCapacity(), view.getBufferSizeInBytes(), view.isRobinHood());
    ProfileEvents::increment(ProfileEvents::HashJoinBuildInsertMicroseconds, insert_watch.elapsedMicroseconds());

    BuildResult result;
    result.all_values_unique = all_values_unique.load(std::memory_order_relaxed);
    return result;
}

}

}

namespace DB::JoinPartitionedBuild
{

template <typename Maps>
BuildResult buildRound(
    HashJoinTable & table,
    size_t clause_idx,
    std::span<WaitingBlockRecord * const> blocks,
    const RoundSettings & settings,
    const HashJoinBuildState & state,
    absl::FunctionRef<void(size_t)> add_bytes,
    absl::FunctionRef<void()> check_cancelled)
{
    return table.dispatchType([&]<HashJoin::Type TYPE>() -> BuildResult
    {
        if constexpr (detail::keyKindOf<TYPE>() == detail::KeyKind::None)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The join key type {} is not built in partitions", static_cast<int>(TYPE));
        else
            return detail::buildRoundTyped<TYPE, Maps>(table, clause_idx, blocks, settings, state, add_bytes, check_cancelled);
    });
}

}
