#include <Interpreters/HashJoin/FindKeys.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/HashJoinBuildState.h>
#include <Interpreters/HashJoin/HashJoinTable.h>

#include <Columns/replaceNegativeZeros.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/joinDispatch.h>
#include <base/scope_guard.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/logger_useful.h>

#include <bit>
#include <cmath>
#include <shared_mutex>

namespace ProfileEvents
{
extern const Event HashJoinSaveKeysMicroseconds;
extern const Event HashJoinBuildRounds;
extern const Event HashJoinBuildRoundMicroseconds;
extern const Event JoinRobinHoodSwitchesOnMemoryPressure;
}

namespace DB
{

namespace ErrorCodes
{
extern const int FAULT_INJECTED;
extern const int LOGICAL_ERROR;
extern const int SET_SIZE_LIMIT_EXCEEDED;
}

namespace FailPoints
{
extern const char hash_join_throw_before_round_block_insert[];
}

namespace
{

/// A round sizes each bucket so that the keys the sketch counted fill it to at most this, and a miss of the sketch moves the fill
/// only a little. A bucket grows only above `HashJoinTable::round_max_fill_percent`, which an accurate sketch never reaches.
constexpr double round_target_fill = 0.53;
/// The same for a bucket in the Robin Hood mode, which grows only above 0.9.
constexpr double robin_hood_round_target_fill = 0.8;
constexpr size_t row_ref_list_node_bytes = sizeof(RowRefList::Batch);
/// The new-key rate check asks for an early round after two windows in a row in which fewer than 1 row in 16 brought a new key.
/// One window can have few new keys at the end of a build with many streams even on unique keys. The round also needs at least
/// `new_key_rate_check_min_waiting_rows` waiting rows, and as many as the rounds took before.
constexpr size_t new_key_rate_check_min_waiting_rows = 100'000;
constexpr size_t new_key_rate_check_rows_per_new_key = 16;
constexpr size_t new_key_rate_check_low_rate_windows = 2;

/// The bytes that the query can still allocate within the query and workload hard memory limits.
size_t getQueryHardRoom()
{
    size_t room = static_cast<size_t>(getCurrentQueryAvailableMemory().value_or(std::numeric_limits<UInt64>::max()));
    const auto query_context = CurrentThread::tryGetQueryContext();
    const QueryStatusPtr query = query_context ? query_context->getProcessListElement() : nullptr;
    if (const MemoryReservation * reservation = query ? query->getMemoryReservation() : nullptr)
        room = std::min(room, reservation->getHardLimitRoom(query->getMemoryTracker()->get()));
    return room;
}

/// The most that the keys or hashes built for a whole block may take. They are optional, so they and `waiting_bytes`, what the
/// waiting blocks already keep for their inserts, leave the query at least as much memory as they take, besides the
/// `key_copy_bytes` that the inserts may copy into the arenas.
size_t maxSavedKeyBytes(size_t waiting_bytes, size_t key_copy_bytes)
{
    const size_t room = getQueryHardRoom();
    const size_t kept = JoinSpillBudget::add(waiting_bytes, key_copy_bytes);
    return room > kept ? (room - kept) / 2 : 0;
}

enum class SpillAcquireResult : uint8_t
{
    Acquired,
    /// `smallest` does not fit within the query and workload hard memory limits.
    NoMemoryRoom,
    /// `budget` has no room for `bytes` and `bytes_to_keep_free`.
    NoBudgetRoom,
};

/// Acquires `bytes` from `budget` only if `smallest` also fits within the query and workload hard memory limits. Returns
/// which of them refused, if any.
SpillAcquireResult tryAcquireForSpill(JoinSpillBudget & budget, size_t bytes, size_t bytes_to_keep_free, size_t smallest)
{
    if (smallest > getQueryHardRoom())
        return SpillAcquireResult::NoMemoryRoom;
    return budget.tryAcquire(bytes, bytes_to_keep_free) ? SpillAcquireResult::Acquired : SpillAcquireResult::NoBudgetRoom;
}

/// Charges the tables of `round` to the workload before they are allocated. Without the charge, two queries that both find
/// room under its hard limit would both allocate, and the scheduler would kill one of them.
bool reserveRoundGrowth(HashJoinRound & round, size_t bytes)
{
    MemoryReservation * reservation = round.query_status ? round.query_status->getMemoryReservation() : nullptr;
    if (!reservation)
        return true;
    if (!reservation->tryReserveGrowth(round.query_status->getMemoryTracker(), static_cast<ResourceCost>(bytes)))
        return false;
    round.reserved_growth = bytes;
    return true;
}

size_t keyColumnBytes(const ColumnRawPtrs & key_columns)
{
    size_t bytes = 0;
    for (const auto * column : key_columns)
        bytes += column->byteSize();
    return bytes;
}

/// What the inserts of the waiting blocks and of a block with `key_columns` may copy into the arenas.
size_t keyCopyBytes(const HashJoinBuildState & state, const ColumnRawPtrs & key_columns)
{
    if (!state.copies_keys_to_arena)
        return 0;
    return JoinSpillBudget::add(state.waiting_key_bytes.load(std::memory_order_relaxed), keyColumnBytes(key_columns));
}

/// The key columns of a waiting block as its insert reads them, see `WaitingKeySource`.
struct WaitingKeys
{
    WaitingKeys(const HashJoinWaitingBlock & waiting, size_t clause)
    {
        const size_t begin = clause ? waiting.clause_key_ends[clause - 1] : 0;
        const size_t end = waiting.clause_key_ends.empty() ? waiting.key_sources.size() : waiting.clause_key_ends[clause];
        for (size_t i = begin; i < end; ++i)
        {
            const auto & source = waiting.key_sources[i];
            ColumnPtr column = source.converted ? source.converted : waiting.block->columns.at(source.stored_position);
            if (source.replace_negative_zeros)
                column = replaceNegativeZeros(column);
            columns.push_back(column.get());
            holders.push_back(std::move(column));
        }
        if (waiting.null_map_holder)
        {
            null_map_holder = waiting.null_map_holder;
            null_map = &assert_cast<const ColumnUInt8 &>(*null_map_holder).getData();
            for (auto & column : columns)
                if (const auto * nullable = typeid_cast<const ColumnNullable *>(column))
                    column = &nullable->getNestedColumn();
        }
        else
            null_map_holder = extractNestedColumnsAndNullMap(columns, null_map);
    }

    Columns holders;
    ColumnRawPtrs columns;
    ColumnPtr null_map_holder;
    ConstNullMapPtr null_map = nullptr;
};

/// Takes up to `bytes` out of `reserve`, and returns how much it took.
size_t takeReserve(std::atomic<size_t> & reserve, size_t bytes)
{
    size_t cur = reserve.load(std::memory_order_relaxed);
    size_t taken = std::min(cur, bytes);
    while (taken && !reserve.compare_exchange_weak(cur, cur - taken, std::memory_order_relaxed))
        taken = std::min(cur, bytes);
    return taken;
}

void checkNewKeyRate(HashJoinBuildState & state, size_t keys, size_t sketched_rows, size_t waiting_rows)
{
    auto & check = state.new_key_rate_check;
    if (!check.started)
    {
        check = {.started = true, .keys = keys, .rows = sketched_rows};
        return;
    }
    if (sketched_rows <= check.rows)
        return;
    const size_t window_rows = sketched_rows - check.rows;
    const size_t new_keys = keys > check.keys ? keys - check.keys : 0;
    const bool low_rate = new_keys * new_key_rate_check_rows_per_new_key < window_rows;
    check.low_rate_windows = low_rate ? check.low_rate_windows + 1 : 0;
    check.low_rate_rows = low_rate ? check.low_rate_rows + window_rows : 0;
    check.keys = keys;
    check.rows = sketched_rows;
    if (state.streams.size() > 1 && state.finished_streams.load(std::memory_order_relaxed) * 2 >= state.streams.size())
        return;
    const size_t min_waiting_rows = std::max(new_key_rate_check_min_waiting_rows, state.rows_taken.load(std::memory_order_relaxed));
    /// With many streams a refresh takes as long as dozens of blocks, so as many rows in windows with few new keys as the keys
    /// count as well.
    const bool few_new_keys = check.low_rate_windows >= new_key_rate_check_low_rate_windows
        || check.low_rate_rows >= std::max(keys, new_key_rate_check_min_waiting_rows);
    if (few_new_keys && waiting_rows >= min_waiting_rows)
    {
        check.fired = true;
        state.early_round_requested.store(true, std::memory_order_relaxed);
    }
}

}

void HashJoinWaitingBlock::clearMetadata(HashJoin & join)
{
    saved_keys = {};
    key_sources.clear();
    clause_key_ends.clear();
    clause_masks.clear();
    join_mask = JoinCommon::JoinMask{};
    null_map_holder.reset();
    if (const size_t prepared_bytes = std::exchange(bytes, 0))
    {
        join.data->subBytes(join.data->waiting_metadata_size, prepared_bytes);
        join.spill_budget->release(prepared_bytes);
    }
}

void HashJoin::setSpillBudget(JoinSpillBudgetPtr budget, bool limit_stops_each_stream)
{
    if (!budget || data->rows_to_join != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set the spill budget of this HashJoin");

    const size_t initial_map_bytes = data->bucket_bytes.load(std::memory_order_relaxed);
    budget->acquireUnchecked(initial_map_bytes);
    build_state->maps_acquired_bytes.store(initial_map_bytes, std::memory_order_relaxed);
    spill_budget = std::move(budget);
    build_state->spill_budget_unlimited = spill_budget->isUnlimited();
    build_state->limit_stops_each_stream = limit_stops_each_stream;

    /// The chunks that the build streams have started, and fill only later, take at most 1/16 of a limited budget per table,
    /// unless that is below the smallest chunk size that `HashJoinTable::setArenaChunkBytes` allows.
    const size_t chunk_bytes = spill_budget->getLimit() / 16 / std::max<size_t>(1, build_layout.num_build_streams);
    for (auto & table : data->tables)
        table->setArenaChunkBytes(chunk_bytes);
}

void HashJoin::accountInsertedMapBytes(size_t bytes, bool buffers)
{
    if (bytes == 0)
        return;
    bytes -= takeReserve(buffers ? build_state->unconsumed_table_reserve : build_state->unconsumed_arena_reserve, bytes);
    if (bytes == 0)
        return;

    spill_budget->acquireUnchecked(bytes);
    build_state->maps_acquired_bytes.fetch_add(bytes, std::memory_order_relaxed);
}

bool HashJoin::reserveArenaBytes(ArenaReservation & reservation, size_t bytes)
{
    const size_t held = reservation.from_reserve + reservation.acquired;
    if (bytes <= held || !build_state->reserve_arena_before_insert.load(std::memory_order_relaxed))
        return true;
    size_t more = bytes - held;
    const size_t taken = takeReserve(build_state->unconsumed_arena_reserve, more);
    reservation.from_reserve += taken;
    more -= taken;
    if (more == 0)
        return true;
    if (!spill_budget->tryAcquire(more))
        return false;
    reservation.acquired += more;
    build_state->maps_acquired_bytes.fetch_add(more, std::memory_order_relaxed);
    return true;
}

void HashJoin::settleArenaBytes(ArenaReservation & reservation, size_t grown)
{
    /// The growth takes the acquired bytes first, so that the rest of the reserve stays for the later inserts of the round.
    const size_t acquired = std::exchange(reservation.acquired, 0);
    const size_t from_reserve = std::exchange(reservation.from_reserve, 0);
    const size_t used_acquired = std::min(grown, acquired);
    const size_t used_reserve = std::min(grown - used_acquired, from_reserve);
    if (const size_t unused = acquired - used_acquired)
    {
        build_state->maps_acquired_bytes.fetch_sub(unused, std::memory_order_relaxed);
        spill_budget->release(unused);
    }
    if (const size_t unused = from_reserve - used_reserve)
        build_state->unconsumed_arena_reserve.fetch_add(unused, std::memory_order_relaxed);
    accountInsertedMapBytes(grown - used_acquired - used_reserve, /*buffers=*/false);
}

void HashJoin::releaseUnconsumedReserves()
{
    const size_t leftover = build_state->unconsumed_table_reserve.exchange(0, std::memory_order_relaxed)
        + build_state->unconsumed_arena_reserve.exchange(0, std::memory_order_relaxed);
    if (leftover)
    {
        build_state->maps_acquired_bytes.fetch_sub(leftover, std::memory_order_relaxed);
        spill_budget->release(leftover);
    }
}

size_t HashJoin::getJoinBudgetBytes() const
{
    return data->allocated_size.load(std::memory_order_relaxed) + data->waiting_metadata_size.load(std::memory_order_relaxed)
        + build_state->maps_acquired_bytes.load(std::memory_order_relaxed);
}

size_t HashJoin::getKeyCountEstimate() const
{
    const size_t keys = getTotalRowCount();
    if (!build_state->waiting_rows.load(std::memory_order_relaxed))
        return keys;
    return std::max(keys, build_state->estimated_keys.load(std::memory_order_relaxed));
}

size_t HashJoin::getNextRoundBytes() const
{
    if (!build_state->waiting_rows.load(std::memory_order_relaxed))
        return 0;
    return build_state->estimated_next_round_bytes.load(std::memory_order_relaxed);
}

bool HashJoin::hasWaitingBlocks() const
{
    return std::ranges::any_of(build_state->streams, [](const auto & stream) { return !stream.blocks.empty(); });
}

bool HashJoin::hasWaitingRows() const
{
    return build_state->waiting_rows.load(std::memory_order_relaxed) != 0;
}

bool HashJoin::earlyRoundMayFree() const
{
    if (!build_state->can_drop_blocks)
        return false;
    const size_t waiting_rows = build_state->waiting_rows.load(std::memory_order_relaxed);
    const size_t table_keys = data->tables.front()->keys();
    const size_t estimated_keys = build_state->estimated_keys.load(std::memory_order_relaxed);
    const size_t new_keys = estimated_keys > table_keys ? estimated_keys - table_keys : 0;
    /// Not if at most 1 waiting row in 17 repeats a key: the round would keep nearly every block.
    return waiting_rows && new_keys * (new_key_rate_check_rows_per_new_key + 1) < waiting_rows * new_key_rate_check_rows_per_new_key;
}

bool HashJoin::limitReached() const { return build_state->limit_reached.load(std::memory_order_relaxed); }

bool HashJoin::earlyRoundDidNotFit() const { return build_state->early_round_did_not_fit.load(std::memory_order_relaxed); }

size_t HashJoin::getEmptyJoinBytes() const
{
    chassert(data && !data->tables.empty());
    return JoinSpillBudget::add(getRawByteCount(), cellFlagsBytes(data->tables.front()->bufferSizeInCells()));
}

bool HashJoin::checksJoinSizeLimits() const { return build_state->checks_join_size_limits.load(std::memory_order_relaxed); }

bool HashJoin::stopStream(size_t stream)
{
    return build_state->streams[stream].stopped.exchange(true, std::memory_order_relaxed);
}

size_t HashJoin::RoundPlan::bytes() const
{
    return JoinSpillBudget::add(JoinSpillBudget::add(reserved_bytes, transient_bytes), arena_bytes);
}

std::optional<HashJoin::RoundPlan> HashJoin::planWithSmallerBuckets(size_t keys, const RoundPlan & plan) const
{
    const HashJoinTable & table = *data->tables.front();
    const size_t cells = plan.bucket_cells / 2;
    if (!cells)
        return {};
    const size_t buckets = table.roundBuckets();
    const double keys_per_bucket = static_cast<double>(keys) / static_cast<double>(buckets);
    auto max_keys_per_bucket = [&](bool robin_hood)
    { return static_cast<double>(cells) * static_cast<double>(table.roundMaxFillPercent(cells, robin_hood)) / 100; };
    if (keys_per_bucket <= max_keys_per_bucket(/*robin_hood=*/false))
        return planRound(keys, cells);
    /// The Robin Hood mode holds more keys in the same cells, but its lookups can be slower. It is taken only if the fullest
    /// bucket fits, with up to 4 standard deviations over `keys_per_bucket`.
    if (!table.robinHoodOnMemoryPressure()
        || keys_per_bucket + (buckets > 1 ? 4 * std::sqrt(keys_per_bucket) : 0) > max_keys_per_bucket(/*robin_hood=*/true))
        return {};
    RoundPlan smaller = planRound(keys, cells);
    smaller.robin_hood = true;
    return smaller;
}

std::optional<HashJoin::RoundPlan> HashJoin::planWithLargerBuckets(size_t keys, const RoundPlan & plan) const
{
    const HashJoinTable & table = *data->tables.front();
    const size_t buckets = table.roundBuckets();
    if (!buckets || !plan.bucket_cells || plan.robin_hood)
        return {};
    /// `shouldUseJoinPrefetch` treats a table up to this size as cache resident. The lookups in such a table do not wait for
    /// memory, so the longer probe chains of a higher fill make them slower. The lookups in a larger two-level map wait for
    /// memory, and there the smaller tables of `plan` are faster. A one-bucket map takes the sparser table at any size: its
    /// lookups are faster in it out of the cache too, as in a `StorageJoin` table of a million keys.
    if (buckets > 1
        && JoinSpillBudget::mul(JoinSpillBudget::mul(plan.bucket_cells, buckets), table.cellSize()) > getMinBytesForPrefetchInJoin())
        return {};
    /// Each bucket grows by its own keys, so a typical bucket has the share of the keys.
    const size_t cells = table.grownBucketCells((keys + buckets - 1) / buckets);
    if (cells <= plan.bucket_cells)
        return {};
    return planRound(keys, /*bucket_cells_limit=*/0, /*grown=*/false, /*min_bucket_cells=*/cells);
}

HashJoin::RoundPlan HashJoin::planRound(size_t keys, size_t bucket_cells_limit, bool grown, size_t min_bucket_cells) const
{
    RoundPlan plan;
    const HashJoinTable & table = *data->tables.front();
    const size_t current_cells = table.bufferSizeInCells();
    const size_t current_bytes = JoinSpillBudget::mul(current_cells, table.cellSize());
    const size_t buckets = table.roundBuckets();
    size_t cells = current_cells;
    if (buckets)
    {
        const double keys_per_bucket = static_cast<double>(keys) / static_cast<double>(buckets);
        /// The keys of one bucket vary around `keys_per_bucket`. The plan allows for 4 standard deviations over it.
        const double bucket_keys = std::max(
            keys_per_bucket + (buckets > 1 ? 4 * std::sqrt(keys_per_bucket) : 0), static_cast<double>(BuildSlots::min_keys_per_bucket));
        plan.bucket_cells = std::bit_ceil(static_cast<size_t>(std::ceil(bucket_keys / round_target_fill)));
        /// Like `HashTableGrowerWithPrecalculationAndRobinHood::set`, by the size in the plain mode, so the Robin Hood size can be
        /// below `robin_hood_min_buffer_size`.
        if (table.robinHoodBucket(plan.bucket_cells))
        {
            plan.bucket_cells = std::bit_ceil(static_cast<size_t>(std::ceil(bucket_keys / robin_hood_round_target_fill)));
            plan.robin_hood = true;
        }
        plan.bucket_cells = std::max(plan.bucket_cells, min_bucket_cells);
        /// A bucket grows once it is half full, by 4 times while it is small: then it has fewer than 8 cells per key.
        if (grown)
            plan.bucket_cells = std::max(plan.bucket_cells, 2 * std::bit_ceil(static_cast<size_t>(std::ceil(2 * bucket_keys))));
        if (bucket_cells_limit)
            plan.bucket_cells = std::min(plan.bucket_cells, bucket_cells_limit);
        cells = std::max(cells, JoinSpillBudget::mul(plan.bucket_cells, buckets));
        const size_t table_bytes = JoinSpillBudget::mul(cells, table.cellSize());
        const size_t raw_increase = table_bytes > current_bytes ? table_bytes - current_bytes : 0;
        const size_t unconsumed = grown ? 0 : build_state->unconsumed_table_reserve.load(std::memory_order_relaxed);
        plan.table_bytes_increase = raw_increase > unconsumed ? raw_increase - unconsumed : 0;
    }

    const size_t waiting_rows = build_state->waiting_rows.load(std::memory_order_relaxed);
    size_t flags_increase = 0;
    if (needUsedFlagsForPerRightTableRow(table_join))
        flags_increase = waiting_rows;
    else
    {
        plan.total_cell_flags_bytes = cellFlagsBytes(cells);
        const size_t base = grown ? 0 : build_state->cell_flags_reserved_bytes;
        flags_increase = plan.total_cell_flags_bytes > base ? plan.total_cell_flags_bytes - base : 0;
        /// A `RIGHT` or `FULL` join keeps the rows that its `ON` condition filters out.
        if (isRightOrFull(kind) && !build_state->right_condition_column.empty())
            flags_increase = JoinSpillBudget::add(flags_increase, waiting_rows);
    }
    plan.reserved_bytes = JoinSpillBudget::add(plan.table_bytes_increase, flags_increase);

    /// A repeated key of `MapsAll` adds a row-list node. With `grown`, `keys` bounds the rows, and each may repeat a key.
    if (table.holds<MapsAll>())
    {
        const double repeated_key_share = grown ? 1.0 : build_state->repeated_key_share.load(std::memory_order_relaxed);
        plan.arena_bytes = static_cast<size_t>(static_cast<double>(keys) * repeated_key_share) * row_ref_list_node_bytes;
        /// A key of `n` rows takes at most `(n - 1) / RowRefList::Batch::SLOTS` nodes besides its first one.
        if (!grown)
        {
            const size_t new_keys = keys > table.keys() ? keys - table.keys() : 0;
            plan.arena_bytes = JoinSpillBudget::add(
                plan.arena_bytes,
                JoinSpillBudget::mul(
                    (waiting_rows > new_keys ? waiting_rows - new_keys : 0) / RowRefList::Batch::SLOTS, row_ref_list_node_bytes));
        }
    }
    if (build_state->copies_keys_to_arena && waiting_rows)
        plan.arena_bytes = JoinSpillBudget::add(
            plan.arena_bytes,
            static_cast<size_t>(
                static_cast<double>(build_state->waiting_key_bytes.load(std::memory_order_relaxed))
                * std::min(1.0, static_cast<double>(keys) / static_cast<double>(waiting_rows))));
    return plan;
}

void HashJoin::refreshEstimate()
{
    auto & state = *build_state;
    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    /// The rows the merged sketches hold at least: each count is read before its sketch.
    size_t sketched_rows = 0;
    VectorWithMemoryTracking<JoinKeySketch *> sketches;
    for (auto & stream : state.streams)
    {
        auto * sketch = stream.published_sketch.load(std::memory_order_acquire);
        if (!sketch)
            continue;
        sketched_rows += stream.sketched_rows.load(std::memory_order_acquire);
        sketches.push_back(sketch);
    }
    state.merged_sketch.merge(sketches);
    if (data->tables.front()->holds<MapsAll>())
        state.repeated_key_share.store(JoinKeySketch::repeatedKeyShare(sketches), std::memory_order_relaxed);

    /// The keys of all the rounds, in the tables and waiting. A row dropped before it was stored brings no key that the tables lack.
    const size_t keys = std::min(static_cast<size_t>(std::llround(state.merged_sketch.distinct())), sketched_rows);
    const RoundPlan plan = planRound(keys);
    state.estimated_keys.store(keys, std::memory_order_relaxed);
    state.estimated_next_round_bytes.store(plan.bytes(), std::memory_order_relaxed);
    state.estimated_min_next_round_bytes.store(planWithSmallerBuckets(keys, plan).value_or(plan).bytes(), std::memory_order_relaxed);
    state.rows_at_refresh.store(waiting_rows, std::memory_order_relaxed);

    if (state.can_drop_blocks && !state.new_key_rate_check_off)
        checkNewKeyRate(state, keys, sketched_rows, waiting_rows);
    if (canFilterKnownKeys())
        refreshKnownKeyFilter(keys, sketched_rows);
}

size_t HashJoin::findNewKeyRows(
    const ColumnRawPtrs & key_columns,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    PaddedPODArray<UInt64> & words,
    IColumn::Filter * new_key_rows) const
{
    /// The key search of the probe, which writes the match word of each row: 0 if the tables do not hold its key.
    JoinProbe::DisjunctState disjunct{
        .columns = JoinOnKeyColumns(key_columns, null_map, join_mask), .key_getter = nullptr, .skip = {}, .skip_buffer = {}};
    const UInt8 * skip = disjunct.columns.buildRowSkipData(disjunct.skip_buffer);
    disjunct.skip = skip;
    const size_t end = join_mask.getSize();
    chassert(key_columns.empty() || key_columns.front()->size() == end);
    const auto mode = JoinProbe::FindKeysMode::Words;
    const JoinProbe::FindKeysFn find_keys = getMapsKind() == JoinMapsKind::Set
        ? JoinProbe::selectFindKeys<MapsSet, JoinProbe::PrefetchingLookup>(keyType(), mode, /*fast_path=*/!skip)
        : JoinProbe::selectFindKeys<MapsOne, JoinProbe::PrefetchingLookup>(keyType(), mode, /*fast_path=*/!skip);
    /// In batches, so that the match words of a batch stay in the cache until they are read: 64 KiB of them.
    constexpr size_t batch_rows = 8192;
    words.resize(std::min(end, batch_rows));
    size_t new_keys = 0;
    for (size_t batch_first = 0; batch_first < end; batch_first += batch_rows)
    {
        const size_t size = std::min(batch_rows, end - batch_first);
        find_keys(
            JoinProbe::FindKeysArgs{
                .table = *data->tables.front(),
                .disjunct = disjunct,
                .rows = {.first = batch_first, .rows = nullptr, .size = size},
                .enable_prefetch = enableSoftwarePrefetch(),
                .base = batch_first,
                .words = words.data(),
                .key_offsets = nullptr,
                .max_output_rows = 0});

        /// A row with a `NULL` key, or one that the `ON` mask filters out, has no match word either, but the insert does not
        /// take it.
        for (size_t i = 0; i < size; ++i)
        {
            const size_t row = batch_first + i;
            const bool new_key = !words[i] && !(skip && skip[row]);
            new_keys += new_key;
            if (new_key_rows)
                (*new_key_rows)[row] = new_key;
        }
    }
    return new_keys;
}

void HashJoin::countRowsDroppedBeforeStore(size_t rows)
{
    /// A set map references no block, but the rows it joined stay counted, see `releaseStoredBlock`.
    if (getMapsKind() == JoinMapsKind::Set)
        data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    build_state->rows_taken.fetch_add(rows, std::memory_order_relaxed);
    build_state->rows_dropped_before_store.fetch_add(rows, std::memory_order_relaxed);
}

bool HashJoin::canFilterKnownKeys() const
{
    /// The rounds check `max_rows_in_join` and `max_bytes_in_join` after each block, and the byte limit counts the stored rows,
    /// so a join with these limits stores every row of its blocks.
    return build_state->can_drop_blocks && !isRightOrFull(kind) && !table_join->sizeLimits().hasLimits();
}

void HashJoin::setKnownKeyFilter(size_t rows, size_t new_keys, double table_share)
{
    auto & state = *build_state;
    if (!rows)
        return;
    /// Estimate the fraction of repeats already in the tables by `table_share`, their share of the distinct keys.
    const double known_share = (1.0 - std::min(1.0, static_cast<double>(new_keys) / static_cast<double>(rows))) * table_share;
    const bool on = known_share >= 0.5;
    if (on == (state.known_key_filter_period.load(std::memory_order_relaxed) != 0))
        return;
    state.known_key_filter_period.store(on ? ++state.known_key_filter_period_count : 0, std::memory_order_relaxed);
    LOG_TRACE(
        log,
        "{}The known-key filter is {}: {} new keys in {} rows, {:.2f} of the keys in the tables",
        instance_log_id,
        on ? "on" : "off",
        new_keys,
        rows,
        table_share);
}

void HashJoin::refreshKnownKeyFilter(size_t keys, size_t sketched_rows)
{
    auto & state = *build_state;
    auto & last_refresh = state.counts_at_last_refresh;
    const size_t rows = sketched_rows + state.rows_dropped_before_store.load(std::memory_order_relaxed);
    /// The first refresh after a round only starts the window: the estimate before the round may miss the keys of the blocks
    /// added while it waited for its lock.
    if (!last_refresh)
    {
        last_refresh = HashJoinBuildState::KeyAndRowCounts{.keys = keys, .rows = rows};
        return;
    }
    if (rows <= last_refresh->rows)
        return;
    const size_t table_keys = data->tables.front()->keys();
    const double table_share = keys ? std::min(1.0, static_cast<double>(table_keys) / static_cast<double>(keys)) : 0.0;
    setKnownKeyFilter(rows - last_refresh->rows, keys > last_refresh->keys ? keys - last_refresh->keys : 0, table_share);
    last_refresh = HashJoinBuildState::KeyAndRowCounts{.keys = keys, .rows = rows};
}

bool HashJoin::dropRowsOfKnownKeys(Block & block, const Columns & key_columns, size_t stream)
{
    auto & state = *build_state;
    auto & stream_state = state.streams[stream];
    const size_t period = state.known_key_filter_period.load(std::memory_order_relaxed);
    if (!period || stream_state.known_key_filter_skipped_period == period || !block.rows())
        return true;

    ColumnRawPtrs key_column_ptrs = JoinCommon::getRawPointers(key_columns);
    ConstNullMapPtr null_map = nullptr;
    const ColumnPtr null_map_holder = extractNestedColumnsAndNullMap(key_column_ptrs, null_map);
    const auto join_mask = JoinCommon::getColumnAsMask(block, state.right_condition_column);

    /// The streams help a round that wants to start before they wait for its lock.
    if (state.early_round_busy.load(std::memory_order_acquire))
        helpEarlyRound(stream);
    IColumn::Filter new_key_rows(block.rows());
    size_t new_keys = 0;
    {
        std::shared_lock round_lock(state.round_mutex);
        state.throwIfFailed();
        new_keys = findNewKeyRows(key_column_ptrs, null_map, join_mask, stream_state.known_key_words, &new_key_rows);
    }
    /// The lookups cost more than the rows they drop save.
    if (new_keys * 2 > block.rows())
        stream_state.known_key_filter_skipped_period = period;
    if (new_keys == block.rows())
        return true;

    if (!new_keys)
    {
        countRowsDroppedBeforeStore(block.rows());
        return false;
    }
    for (auto & column : block)
        column.column = column.column->filter(new_key_rows, new_keys);
    return true;
}

std::optional<size_t> HashJoin::storedColumnPosition(const String & name) const
{
    const auto position = data->sample_block.findPositionByName(name);
    if (!position)
        return {};
    const auto & access_indexes = data->column_access_indexes;
    if (access_indexes.empty())
        return *position;
    if (access_indexes[*position].type == ColumnAccessIndex::Type::RowStore)
        return {};
    return access_indexes[*position].index;
}

HashJoinPreparedBlock HashJoin::prepareWaitingBlock(
    const StoredBlock & stored,
    const Block & block,
    const Columns & key_columns,
    const VectorWithMemoryTracking<WaitingKeySource> & key_sources,
    size_t stream)
{
    auto & state = *build_state;
    HashJoinPreparedBlock prepared;
    HashJoinWaitingBlock & waiting = prepared.waiting;
    waiting.stream = stream;

    /// With `OR` the rounds are unsized, so a block keeps only the keys and the `ON` mask of each clause.
    if (!table_join->oneDisjunct())
    {
        waiting.key_sources = key_sources;
        size_t keys_end = 0;
        for (const auto & clause : table_join->getClauses())
        {
            keys_end += clause.key_names_right.size();
            waiting.clause_key_ends.push_back(keys_end);
            auto & mask = waiting.clause_masks.emplace_back(JoinCommon::getColumnAsMask(block, clause.condColumnNames().second));
            if (mask.getKind() == JoinCommon::JoinMask::Kind::Unknown)
                waiting.bytes += mask.getSize();
        }
        for (const auto & source : waiting.key_sources)
            if (source.converted)
                waiting.bytes += source.converted->allocatedBytes();
        return prepared;
    }

    prepared.key_columns = JoinCommon::getRawPointers(key_columns);
    waiting.null_map_holder = extractNestedColumnsAndNullMap(prepared.key_columns, prepared.null_map);
    waiting.join_mask = JoinCommon::getColumnAsMask(block, state.right_condition_column);

    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinSaveKeysMicroseconds);
        const HashJoinTable::InsertRows insert_rows{
            prepared.key_columns, stored.selector, 0, prepared.null_map, waiting.join_mask, block.rows()};
        JoinKeySketch & sketch = state.sketchOf(stream);
        /// The insert of an `ASOF` join reads the `ASOF` column too, and that of a block that stores no column takes its rows from
        /// the key columns, so nothing is built ahead for them.
        const size_t max_saved_bytes = strictness == JoinStrictness::Asof || stored.columns.empty()
            ? 0
            : maxSavedKeyBytes(data->waiting_metadata_size.load(std::memory_order_relaxed), keyCopyBytes(state, prepared.key_columns));
        /// Keys are built ahead for the insert only when they replace converted copies of all key columns, or when they are
        /// smaller than the key columns: building them again reads the longer values, a SipHash for a long string. Otherwise they
        /// would only duplicate the key columns that the stored block keeps.
        const bool keep_keys = std::ranges::all_of(key_sources, [](const WaitingKeySource & source) { return source.converted != nullptr; })
            || block.rows() * sizeof(UInt128) < keyColumnBytes(prepared.key_columns);
        dispatchJoinShape(
            kind,
            strictness,
            getMapsKind(),
            [&]<JoinKind, JoinStrictness, typename Maps>()
            { data->tables.front()->saveKeys<Maps>(insert_rows, waiting.saved_keys, sketch, max_saved_bytes, keep_keys); });
    }

    const bool keys_built = !waiting.saved_keys.prebuilt_keys.empty();
    if (!keys_built)
        waiting.key_sources = key_sources;
    bool null_map_is_stored = !waiting.null_map_holder || containsNullMap(stored.columns, waiting.null_map_holder.get());
    if (!keys_built && containsNullMap(key_columns, waiting.null_map_holder.get()))
    {
        waiting.null_map_holder.reset();
        null_map_is_stored = true;
    }

    waiting.bytes = waiting.saved_keys.allocatedBytes();
    for (const auto & source : waiting.key_sources)
        if (source.converted)
            waiting.bytes += source.converted->allocatedBytes();
    if (!null_map_is_stored)
        waiting.bytes += waiting.null_map_holder->allocatedBytes();
    if (waiting.join_mask.getKind() == JoinCommon::JoinMask::Kind::Unknown)
        waiting.bytes += waiting.join_mask.getSize();
    return prepared;
}

bool HashJoin::tryAddWaitingBlock(
    StoredBlocksList & new_block,
    HashJoinPreparedBlock & prepared,
    JoinBuildContext context,
    SpillCheck spill_check,
    bool shrunk,
    size_t dropped_rows)
{
    auto & state = *build_state;
    const size_t stream = context.getStream();
    /// A round reached a `break` limit. A stream that has not stopped joins this block and then stops. A stopped one, or any
    /// stream when they all stop at once, joins no more blocks. A refused block comes again, so the stream stops only once the
    /// block is taken.
    const bool limit_reached = state.limit_reached.load(std::memory_order_relaxed);
    if (limit_reached && (!state.limit_stops_each_stream || state.streams[stream].stopped.load(std::memory_order_relaxed)))
        return true;
    StoredBlock & stored = new_block.back();
    const size_t rows = stored.selector.size();
    HashJoinWaitingBlock & waiting = prepared.waiting;

    const size_t stored_bytes = stored.allocatedBytes();
    const size_t prepared_bytes = waiting.bytes;
    const size_t block_bytes = JoinSpillBudget::add(stored_bytes, prepared_bytes);
    const bool checks_budget = spill_check == SpillCheck::RefuseIfNoRoom && !state.spill_budget_unlimited;
    if (checks_budget)
    {
        const size_t next_round_min = state.estimated_min_next_round_bytes.load(std::memory_order_relaxed);
        if (const auto acquired = tryAcquireForSpill(*spill_budget, block_bytes, next_round_min, next_round_min);
            acquired != SpillAcquireResult::Acquired)
        {
            if (acquired == SpillAcquireResult::NoMemoryRoom)
                LOG_TRACE(
                    log,
                    "{}The hard memory limits have no room for the next round after a block of {} rows: {} bytes for the next round",
                    instance_log_id,
                    rows,
                    next_round_min);
            else
                LOG_TRACE(
                    log,
                    "{}The spill budget has no room for a block of {} rows: {} bytes and {} for the next round, {} used of {}",
                    instance_log_id,
                    rows,
                    block_bytes,
                    next_round_min,
                    spill_budget->getUsed(),
                    spill_budget->getLimit());
            if (state.can_drop_blocks)
            {
                /// An early round inserts the waiting blocks and frees those whose keys the table has. After it, this block may
                /// be dropped too, even if the waiting rows are all new keys.
                if (state.waiting_rows.load(std::memory_order_relaxed))
                    state.early_round_requested.store(true, std::memory_order_relaxed);
                else if (canFilterKnownKeys())
                {
                    PaddedPODArray<UInt64> words;
                    if (!findNewKeyRows(prepared.key_columns, prepared.null_map, waiting.join_mask, words, nullptr))
                    {
                        countRowsDroppedBeforeStore(rows + dropped_rows);
                        return true;
                    }
                }
            }
            return false;
        }
    }
    else
    {
        spill_budget->acquireUnchecked(block_bytes);
    }

    bool committed = false;
    SCOPE_EXIT({
        if (!committed)
            spill_budget->release(block_bytes);
    });

    auto & build_stream = data->build_streams[stream];
    auto & waiting_blocks = state.streams[stream].blocks;
    /// The `push_back` after the splice must not throw. A `reserve` of one more would reallocate at every block.
    if (waiting_blocks.size() == waiting_blocks.capacity())
        waiting_blocks.reserve(2 * waiting_blocks.size() + 1);
    stored.block_no = data->stored_columns_index->add(&stored);
    data->addBytes(data->allocated_size, stored_bytes);
    data->addBytes(data->waiting_metadata_size, waiting.bytes);
    data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    build_stream.columns.splice(build_stream.columns.end(), new_block);
    waiting.block = std::prev(build_stream.columns.end());
    waiting.shrunk = shrunk;
    waiting_blocks.push_back(std::move(waiting));
    committed = true;
    if (dropped_rows)
        countRowsDroppedBeforeStore(dropped_rows);

    if (limit_reached)
        state.streams[stream].stopped.store(true, std::memory_order_relaxed);
    /// A refused block, which may come again, is fed to the sketch but not counted: the count bounds the keys of the sketch.
    state.streams[stream].sketched_rows.fetch_add(rows, std::memory_order_release);

    if (state.copies_keys_to_arena)
        state.waiting_key_bytes.fetch_add(keyColumnBytes(prepared.key_columns), std::memory_order_relaxed);

    /// A waiting block keeps metadata, such as the key columns that the join does not store, until a round inserts it, and the
    /// round may copy as much again into its arenas. Nothing refuses an unchecked block, so a round runs once that and one more
    /// block like this one would not fit in the memory the query has left.
    if (!checks_budget && prepared_bytes
        && JoinSpillBudget::add(data->waiting_metadata_size.load(std::memory_order_relaxed), block_bytes) > getQueryHardRoom())
        state.early_round_requested.store(true, std::memory_order_relaxed);

    const size_t waiting_rows = state.waiting_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
    /// One stream refreshes the estimate each time the waiting rows grow by 1/16. Another one that comes meanwhile goes on.
    const size_t rows_at_refresh = state.rows_at_refresh.load(std::memory_order_relaxed);
    /// Not once an early round is requested: the refresh would keep the round waiting for this block.
    if (waiting_rows > rows_at_refresh + rows_at_refresh / 16 && !state.early_round_requested.load(std::memory_order_relaxed)
        && !state.refreshing.exchange(true, std::memory_order_acquire))
    {
        SCOPE_EXIT({ state.refreshing.store(false, std::memory_order_release); });
        if (!state.early_round_requested.load(std::memory_order_relaxed))
            refreshEstimate();
    }

    /// A round runs before a limit of the join can be crossed: the limits count the keys of all the tables, and each waiting row
    /// may be a new key in each of them.
    if (context.joinChecksLimits())
    {
        state.checks_join_size_limits.store(true, std::memory_order_relaxed);
        /// A waiting block still holds its key columns, so its round shrinks it.
        if (!shrink_blocks.load(std::memory_order_relaxed) && shouldShrinkStoredBlocks(getTotalByteCount()))
            shrink_blocks.store(true, std::memory_order_relaxed);
        const auto & limits = table_join->sizeLimits();
        const size_t keys_bound = JoinSpillBudget::add(getTotalRowCount(), JoinSpillBudget::mul(waiting_rows, data->tables.size()));
        /// The round may leave the tables to grow, see `openRound`.
        auto bytes_bound = [&]
        {
            const RoundPlan plan = planRound(keys_bound, /*bucket_cells_limit=*/0, /*grown=*/true);
            return JoinSpillBudget::add(getTotalByteCount(), plan.bytes());
        };
        if ((limits.max_rows && keys_bound >= limits.max_rows) || (limits.max_bytes && bytes_bound() >= limits.max_bytes))
            state.early_round_requested.store(true, std::memory_order_relaxed);
    }
    return true;
}

void HashJoin::onStreamInputFinished(size_t stream)
{
    auto & state = *build_state;
    state.finished_streams.fetch_add(1, std::memory_order_relaxed);
    if (state.early_round_busy.load(std::memory_order_acquire))
        helpEarlyRound(stream);
}

void HashJoin::helpEarlyRound(size_t stream)
{
    auto & state = *build_state;
    const Round * last_helped = nullptr;
    std::unique_lock early_lock(state.early_mutex);
    while (true)
    {
        if (auto round = state.active_early_round; round && round.get() != last_helped && !round->stop.load(std::memory_order_relaxed))
        {
            last_helped = round.get();
            ++round->helpers;
            early_lock.unlock();
            SCOPE_EXIT({
                early_lock.lock();
                if (--round->helpers == 0)
                    state.early_cv.notify_all();
            });
            insertRoundBlocks(*round, stream);
            continue;
        }
        if (!state.early_round_busy.load(std::memory_order_acquire))
            break;
        state.early_cv.wait(early_lock);
    }
}

bool HashJoin::runOrHelpEarlyRound(size_t stream, SpillCheck spill_check)
{
    auto & state = *build_state;
    bool claimed = false;
    {
        std::lock_guard early_lock(state.early_mutex);
        claimed = !state.early_round_busy.exchange(true, std::memory_order_acq_rel);
    }
    if (!claimed)
    {
        helpEarlyRound(stream);
        std::shared_lock round_lock(state.round_mutex);
        state.throwIfFailed();
        return !state.early_round_did_not_fit;
    }

    std::unique_lock round_lock(state.round_mutex, std::defer_lock);
    SCOPE_EXIT({
        std::lock_guard early_lock(state.early_mutex);
        state.early_round_busy.store(false, std::memory_order_release);
        state.early_cv.notify_all();
    });
    round_lock.lock();

    state.throwIfFailed();
    if (state.early_round_did_not_fit || !state.early_round_requested.load(std::memory_order_relaxed))
        return !state.early_round_did_not_fit;

    RoundResult result = RoundResult::Done;
    std::shared_ptr<Round> round;
    try
    {
        round = openRound(/*last=*/false, spill_check, result);
        if (round)
        {
            if (round->max_workers > 1)
            {
                {
                    std::lock_guard early_lock(state.early_mutex);
                    state.active_early_round = round;
                    state.early_cv.notify_all();
                }
                SCOPE_EXIT({
                    std::unique_lock early_lock(state.early_mutex);
                    state.active_early_round.reset();
                    state.early_cv.notify_all();
                    state.early_cv.wait(early_lock, [&] { return round->helpers == 0; });
                });
                insertRoundBlocks(*round, stream);
            }
            else
            {
                insertRoundBlocks(*round, stream);
            }

            result = closeRound(*round);
        }
    }
    catch (...) /// Ok: `setFailure` saves it for `throwIfFailed`
    {
        if (round)
            releaseGrowthAndRecordRoundEnd(*round);
        state.setFailure();
    }

    state.throwIfFailed();
    const bool fit = result == RoundResult::Done || result == RoundResult::NothingToInsert;
    if (!fit)
        state.early_round_did_not_fit = true;
    return fit;
}

size_t HashJoin::tryFreeByEarlyRound(size_t at_least_bytes)
{
    auto & state = *build_state;
    /// An early round that a build stream runs holds the flag until its end.
    {
        std::unique_lock early_lock(state.early_mutex);
        state.early_cv.wait(early_lock, [&] { return !state.early_round_busy.load(std::memory_order_relaxed); });
        state.early_round_busy.store(true, std::memory_order_release);
    }
    SCOPE_EXIT({
        std::lock_guard early_lock(state.early_mutex);
        state.early_round_busy.store(false, std::memory_order_release);
        state.early_cv.notify_all();
    });
    std::unique_lock round_lock(state.round_mutex);
    state.throwIfFailed();
    if (state.early_round_did_not_fit || !earlyRoundMayFree())
        return 0;

    const size_t before = getJoinBudgetBytes();
    RoundResult result = RoundResult::Done;
    std::shared_ptr<Round> round;
    try
    {
        round = openRound(/*last=*/false, SpillCheck::RefuseIfNoRoom, result);
        if (round)
        {
            insertRoundBlocks(*round, /*stream=*/0);
            result = closeRound(*round);
        }
    }
    catch (...) /// Ok: `setFailure` saves it for `throwIfFailed`
    {
        if (round)
            releaseGrowthAndRecordRoundEnd(*round);
        state.setFailure();
    }

    state.throwIfFailed();
    if (result != RoundResult::Done && result != RoundResult::NothingToInsert)
    {
        state.early_round_did_not_fit = true;
        return 0;
    }

    const size_t after = getJoinBudgetBytes();
    const size_t freed = before > after ? before - after : 0;
    return freed >= at_least_bytes ? freed : 0;
}

bool HashJoin::tryReserveCellFlags(SpillCheck spill_check)
{
    auto & state = *build_state;
    releaseUnconsumedReserves();
    const size_t total_cell_flags_bytes = cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    const size_t flags_increase
        = total_cell_flags_bytes > state.cell_flags_reserved_bytes ? total_cell_flags_bytes - state.cell_flags_reserved_bytes : 0;
    if (flags_increase > 0)
    {
        if (spill_check == SpillCheck::CountOnly || state.spill_budget_unlimited)
            spill_budget->acquireUnchecked(flags_increase);
        else if (
            tryAcquireForSpill(*spill_budget, flags_increase, /*bytes_to_keep_free=*/0, flags_increase) != SpillAcquireResult::Acquired)
            return false;
        state.cell_flags_reserved_bytes = total_cell_flags_bytes;
        state.maps_acquired_bytes.fetch_add(flags_increase, std::memory_order_relaxed);
    }
    return true;
}

HashJoin::OpenLastRoundResult HashJoin::openLastRound(SpillCheck spill_check)
{
    auto & state = *build_state;
    state.throwIfFailed();
    if (state.early_round_did_not_fit)
    {
        if (spill_check == SpillCheck::CountOnly)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot finish an unchecked last round after an early round did not fit");
        return {.status = LastRoundStatus::Refused};
    }

    RoundResult result = RoundResult::Done;
    auto round = openRound(/*last=*/true, spill_check, result);
    if (!round)
    {
        if (result == RoundResult::Refused || !tryReserveCellFlags(spill_check))
            return {.status = LastRoundStatus::Refused};
        return {.status = LastRoundStatus::NothingToInsert};
    }

    {
        std::lock_guard lock(state.last_round_mutex);
        if (state.last_round_stopped)
            round->stop.store(true, std::memory_order_relaxed);
        state.last_round = round;
    }
    return {.status = LastRoundStatus::Opened, .max_workers = round->max_workers};
}

void HashJoin::runBuildStep(size_t stream)
{
    auto & state = *build_state;
    std::shared_ptr<Round> round;
    {
        std::lock_guard lock(state.last_round_mutex);
        if (!state.last_round || state.last_round_stopped)
            return;
        round = state.last_round;
        ++state.last_round_workers;
    }
    SCOPE_EXIT({
        std::lock_guard lock(state.last_round_mutex);
        if (--state.last_round_workers == 0)
            state.last_round_cv.notify_all();
    });

    insertRoundBlocks(*round, stream);
}

void HashJoin::stopLastRound()
{
    auto & state = *build_state;
    std::unique_lock lock(state.last_round_mutex);
    state.last_round_stopped = true;
    if (state.last_round)
        state.last_round->stop.store(true, std::memory_order_relaxed);
    state.last_round_cv.wait(lock, [&] { return state.last_round_workers == 0; });
}

bool HashJoin::closeLastRound()
{
    auto & state = *build_state;
    std::shared_ptr<Round> round;
    bool stopped = false;
    {
        std::unique_lock lock(state.last_round_mutex);
        state.last_round_cv.wait(lock, [&] { return state.last_round_workers == 0; });
        round = std::move(state.last_round);
        stopped = state.last_round_stopped;
    }

    if (!round)
    {
        state.throwIfFailed();
        return !stopped;
    }

    const RoundResult result = closeRound(*round, stopped);
    state.throwIfFailed();
    return result == RoundResult::Done;
}

void HashJoin::insertWaitingBlocks()
{
    if (!hasWaitingBlocks())
        return;
    if (openLastRound(SpillCheck::CountOnly).status == LastRoundStatus::Opened)
    {
        runBuildStep(/*stream=*/0);
        closeLastRound();
    }
}

void HashJoin::insertStorageJoinBlock(const Block & block)
{
    auto & state = *build_state;
    chassert(state.streams.size() == 1);
    auto & stream = state.streams.front();
    /// `StorageJoin` takes every block and ignores the `break` result.
    if (state.limit_reached.load(std::memory_order_relaxed))
    {
        state.limit_reached.store(false, std::memory_order_relaxed);
        stream.stopped.store(false, std::memory_order_relaxed);
        stream.joins_up_to = std::numeric_limits<size_t>::max();
    }

    /// If the insert fails without adding a key to the tables, the sketch goes back to the keys sketched before it, so that the
    /// next insert is not sized for the keys of the failed block. Keys that reached the tables stay in them, so the sketch keeps them.
    auto sketch_before = stream.sketch ? std::make_unique<JoinKeySketch>(*stream.sketch) : nullptr;
    const size_t sketched_rows_before = stream.sketched_rows.load(std::memory_order_relaxed);
    const size_t table_keys_before = getTotalRowCount();
    try
    {
        addBlockToJoin(block, block.rows(), JoinBuildContext::serial());
        insertWaitingBlocks();
    }
    catch (...)
    {
        {
            std::lock_guard lock(state.last_round_mutex);
            state.last_round.reset();
        }
        /// The blocks that still wait have no rows in the tables yet.
        for (auto & waiting : stream.blocks)
        {
            waiting.clearMetadata(*this);
            releaseStoredBlock(*waiting.block, /*joined=*/false);
            data->build_streams.front().columns.erase(waiting.block);
        }
        stream.blocks.clear();
        state.resetWaitingCounters();

        if (getTotalRowCount() == table_keys_before)
        {
            stream.sketch = std::move(sketch_before);
            stream.published_sketch.store(stream.sketch.get(), std::memory_order_release);
            stream.sketched_rows.store(sketched_rows_before, std::memory_order_release);
            /// Rebuilt from the restored sketch at the next refresh: a `StorageJoin` has one stream.
            state.merged_sketch = {};
        }
        state.counts_at_last_refresh.reset();

        std::lock_guard lock(state.failure_mutex);
        state.failure = nullptr;
        state.failed.store(false, std::memory_order_release);
        throw;
    }
}

HashJoinRound::~HashJoinRound()
{
    for (auto & waiting : blocks)
        waiting.clearMetadata(join);
    join.releaseGrowthAndRecordRoundEnd(*this);
}

void HashJoin::releaseGrowthAndRecordRoundEnd(Round & round)
{
    if (std::exchange(round.closed, true))
        return;
    /// A query that released its reservation released the growth with it.
    if (const auto growth = std::exchange(round.reserved_growth, 0))
        if (MemoryReservation * reservation = round.query_status->getMemoryReservation())
            reservation->releaseGrowth(round.query_status->getMemoryTracker(), static_cast<ResourceCost>(growth));
    build_state->rounds_completed.fetch_add(1, std::memory_order_release);
    ProfileEvents::increment(ProfileEvents::HashJoinBuildRoundMicroseconds, round.watch.elapsedMicroseconds());
}

void HashJoin::giveBackBlocks(Round & round, size_t from)
{
    auto & blocks = round.blocks;
    while (blocks.size() > from)
    {
        auto & list = build_state->streams[blocks.back().stream].blocks;
        chassert(list.size() < list.capacity());
        list.push_back(std::move(blocks.back()));
        blocks.pop_back();
    }
}

std::shared_ptr<HashJoin::Round> HashJoin::openRound(bool last, SpillCheck spill_check, RoundResult & result)
{
    auto & state = *build_state;
    result = RoundResult::Done;
    size_t num_blocks = 0;
    for (const auto & stream : state.streams)
        num_blocks += stream.blocks.size();
    if (!num_blocks)
    {
        state.resetWaitingCounters();
        result = RoundResult::NothingToInsert;
        return nullptr;
    }

    releaseUnconsumedReserves();

    ProfileEvents::increment(ProfileEvents::HashJoinBuildRounds);
    auto round = std::make_shared<Round>(*this);
    round->last = last;
    round->spill_check = spill_check;
    round->kept_before.assign(data->build_streams.size(), 0);
    auto & blocks = round->blocks;
    /// Before anything moves out of the streams, so that a throw leaves their blocks waiting.
    blocks.reserve(num_blocks);
    /// Only the `HashJoinWaitingBlock` entries move to the round: the list of the build stream keeps owning each stored block.
    /// Unless the build failed, `closeRound` erases from it the blocks that the round dropped or that the join will not read.
    for (size_t s = 0; s < state.streams.size(); ++s)
    {
        auto & stream = state.streams[s];
        chassert(data->build_streams[s].columns.size() >= stream.blocks.size());
        round->kept_before[s] = data->build_streams[s].columns.size() - stream.blocks.size();
        std::ranges::move(stream.blocks, std::back_inserter(blocks));
        stream.blocks.clear();
    }
    /// With one slot the blocks are inserted in the order they came, so that the same row of a key wins.
    std::ranges::sort(blocks, {}, [](const auto & waiting) { return waiting.block->block_no; });
    /// A throw gives the blocks back to their streams, whose lists still have the capacity for them, and keeps the waiting
    /// counters.
    bool taken = false;
    SCOPE_EXIT({
        if (taken)
            state.resetWaitingCounters();
        else
            giveBackBlocks(*round, 0);
    });

    const HashJoinTable & table = *data->tables.front();
    /// The refresh that fired the new-key rate check has just estimated the keys, and few came since.
    if (!state.new_key_rate_check.fired)
        refreshEstimate();
    const size_t keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t buckets = table.roundBuckets();

    /// A round that could reach a limit checks the limits after each block, in the order the blocks came. Each row may bring a
    /// new key to each table. The stored blocks shrink above half of `max_bytes_in_join`, and only such a round decides to shrink
    /// after each block.
    const auto & limits = table_join->sizeLimits();
    const size_t round_rows = state.waiting_rows.load(std::memory_order_relaxed);
    const size_t round_keys_bound = JoinSpillBudget::add(getTotalRowCount(), JoinSpillBudget::mul(round_rows, data->tables.size()));
    /// `break` stops at the limit itself.
    const bool rows_can_reach = limits.max_rows && round_keys_bound >= limits.max_rows;
    const bool bytes_can_reach = limits.max_bytes
        && JoinSpillBudget::add(getTotalByteCount(), planRound(round_keys_bound, /*bucket_cells_limit=*/0, /*grown=*/true).bytes())
            > limits.max_bytes / 2;
    round->checks_join_size_limits = state.checks_join_size_limits.load(std::memory_order_relaxed) && (rows_can_reach || bytes_can_reach);
    round->max_workers
        = build_layout.num_slots > 1 && !round->checks_join_size_limits ? std::min(data->build_streams.size(), blocks.size()) : 1;

    /// A later round resizes a bucket that holds keys while the worker that does it holds the old buffer too.
    auto with_old_buffers = [&](RoundPlan candidate)
    {
        if (buckets && table.keys() && candidate.bucket_cells * buckets > table.bufferSizeInCells())
            candidate.transient_bytes
                = JoinSpillBudget::add(candidate.transient_bytes, JoinSpillBudget::mul(round->max_workers, table.bufferBytes() / buckets));
        return candidate;
    };
    RoundPlan plan = with_old_buffers(planRound(keys));
    const bool checks_budget = spill_check == SpillCheck::RefuseIfNoRoom && !state.spill_budget_unlimited;
    const bool cannot_spill = state.spill_budget_unlimited && !right_blocks_may_be_taken;
    /// The last round takes the sparser tables if they fit, and a smaller plan only if `plan` does not. A join that cannot spill
    /// takes them as a join with a budget does. Without a budget, a one-bucket map takes them in every round. A one-bucket map of
    /// `keepPlannedTableSize` never takes them.
    std::optional<RoundPlan> sparser;
    const bool takes_sparser = buckets == 1 ? !keeps_planned_table_size && ((last && checks_budget) || state.spill_budget_unlimited)
                                            : last && (checks_budget || cannot_spill);
    if (!round->checks_join_size_limits && takes_sparser)
        if (const auto candidate = planWithLargerBuckets(keys, plan))
            sparser = with_old_buffers(*candidate);
    if (auto query_context = CurrentThread::tryGetQueryContext())
        round->query_status = query_context->getProcessListElement();
    if (checks_budget)
    {
        auto acquire = [&](const RoundPlan & candidate, size_t bytes_to_keep_free = 0)
        {
            const size_t bytes = candidate.bytes();
            if (tryAcquireForSpill(*spill_budget, bytes, bytes_to_keep_free, JoinSpillBudget::add(bytes, bytes_to_keep_free))
                != SpillAcquireResult::Acquired)
                return false;
            bool reserved = false;
            SCOPE_EXIT({
                if (!reserved)
                    spill_budget->release(bytes);
            });
            if (!reserveRoundGrowth(*round, bytes))
                return false;
            reserved = true;
            spill_budget->release(candidate.transient_bytes);
            return true;
        };
        /// The sparser tables only make lookups faster, so they are taken only with room for them twice: the round keeps the
        /// slack that its inserts may need.
        bool acquired = sparser && acquire(*sparser, sparser->bytes());
        if (acquired)
            plan = *sparser;
        else
            acquired = acquire(plan);
        if (!acquired)
        {
            if (const auto smaller = planWithSmallerBuckets(keys, plan))
            {
                plan = with_old_buffers(*smaller);
                acquired = acquire(plan);
            }
        }
        if (!acquired)
        {
            LOG_DEBUG(
                log,
                "{}No room in the spill budget or the memory limits for the tables of {} keys: {} bytes, {} of them in the arenas, "
                "{} used of {}",
                instance_log_id,
                keys,
                plan.bytes(),
                plan.arena_bytes,
                spill_budget->getUsed(),
                spill_budget->getLimit());
            result = RoundResult::Refused;
            taken = true;
            return nullptr;
        }
    }
    else
    {
        /// Without a budget the round takes the sparser tables if the memory limits have room for them twice, as with a budget.
        /// Otherwise it takes the smaller tables, if there are any, when its tables do not fit. The inserts may still fail at
        /// the memory limit.
        if (state.spill_budget_unlimited)
        {
            const size_t room = getQueryHardRoom();
            if (sparser && JoinSpillBudget::add(sparser->bytes(), sparser->bytes()) <= room)
                plan = *sparser;
            else if (plan.bytes() > room)
                if (const auto smaller = planWithSmallerBuckets(keys, plan))
                    plan = with_old_buffers(*smaller);
        }
        /// A round that the budget only counts cannot be refused, but it still reserves its tables in the workload when there is
        /// room, so that another query does not count on the same memory. A join without a spill threshold does not reserve.
        if (!state.spill_budget_unlimited)
            reserveRoundGrowth(*round, plan.bytes());
        spill_budget->acquireUnchecked(plan.reserved_bytes);
    }

    /// Each worker scatters the block it inserts by slot, and may hold an old bucket buffer, see `with_old_buffers`. Fewer
    /// workers run if that does not fit in the memory that the query has left besides the tables and arenas.
    if (round->max_workers > 1)
    {
        size_t worker_bytes = 0;
        for (const auto & waiting : blocks)
        {
            const size_t rows = waiting.block->selector.size();
            const size_t block_rows = std::max(rows, waiting.block->blockRows());
            for (const auto & clause_table : data->tables)
                worker_bytes = std::max(
                    worker_bytes, clause_table->scatterBytes(rows, block_rows, !waiting.saved_keys.prebuilt_keys.empty()));
        }
        if (worker_bytes)
        {
            worker_bytes = JoinSpillBudget::add(worker_bytes, plan.transient_bytes / round->max_workers);
            const size_t room = getQueryHardRoom();
            const size_t tables_bytes = JoinSpillBudget::add(plan.reserved_bytes, plan.arena_bytes);
            round->max_workers
                = std::clamp<size_t>(room > tables_bytes ? (room - tables_bytes) / worker_bytes : 0, 1, round->max_workers);
        }
    }
    /// The inserts of an unchecked round count their arenas after they grow.
    if (!checks_budget)
        plan.arena_bytes = 0;

    state.reserve_arena_before_insert.store(checks_budget, std::memory_order_relaxed);
    state.maps_acquired_bytes.fetch_add(JoinSpillBudget::add(plan.reserved_bytes, plan.arena_bytes), std::memory_order_relaxed);
    state.unconsumed_table_reserve.store(plan.table_bytes_increase, std::memory_order_relaxed);
    state.unconsumed_arena_reserve.store(plan.arena_bytes, std::memory_order_relaxed);
    state.cell_flags_reserved_bytes = std::max(state.cell_flags_reserved_bytes, plan.total_cell_flags_bytes);

    /// Of the limits, only `max_bytes_in_join` counts the tables, and it must count only the tables of the keys inserted so far:
    /// a round that can reach it leaves the tables to grow as the keys come. So does a round with `OR`, which sketches no
    /// keys. A round with no budget to stay in, unchecked or unlimited, sizes its buckets but lets them grow.
    const bool grows_with_keys = (round->checks_join_size_limits && bytes_can_reach) || !table_join->oneDisjunct();
    if (grows_with_keys)
    {
        for (auto & clause_table : data->tables)
            clause_table->leaveRoundUnsized();
    }
    else if (plan.bucket_cells)
    {
        data->tables.front()->setRoundBucketSize(plan.bucket_cells, plan.robin_hood, /*may_grow=*/!checks_budget);
        if (plan.robin_hood && table.robinHoodOnMemoryPressure())
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure, buckets);
    }

    LOG_TRACE(
        log,
        "{}{} round of {} blocks for {} keys: {} cells per bucket{}, {} bytes reserved, {} workers",
        instance_log_id,
        last ? "Last" : "Early",
        blocks.size(),
        keys,
        plan.bucket_cells,
        plan.robin_hood ? " in the Robin Hood mode" : "",
        plan.reserved_bytes,
        round->max_workers);

    if (round->checks_join_size_limits)
        for (const auto & waiting : blocks)
            round->not_inserted_bytes += waiting.bytes + waiting.block->allocatedBytes();
    round->shrink_stored_blocks = shrink_blocks.load(std::memory_order_relaxed);
    /// The limits count the blocks of the earlier rounds shrunk.
    if (round->shrink_stored_blocks && round->checks_join_size_limits)
        shrinkEarlierRoundBlocks(*round);
    round->block_states.assign(blocks.size(), Round::BlockState::Waiting);
    taken = true;
    return round;
}

void HashJoin::insertRoundBlocks(Round & round, size_t stream)
{
    /// Bounded by the number of workers, not by stream index: any stream may open a round or help it.
    if (round.workers.fetch_add(1, std::memory_order_relaxed) >= round.max_workers)
        return;

    auto & state = *build_state;
    auto & blocks = round.blocks;
    try
    {
        for (size_t i = round.next_block.fetch_add(1); i < blocks.size() && !round.stop.load(std::memory_order_relaxed);
             i = round.next_block.fetch_add(1))
        {
            if (round.query_status)
                round.query_status->checkTimeLimit();
            fiu_do_on(FailPoints::hash_join_throw_before_round_block_insert, {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before inserting a block in a hash join round");
            });
            auto & waiting = blocks[i];
            auto & stream_state = state.streams[waiting.stream];
            if (waiting.block->block_no > stream_state.joins_up_to)
                continue;
            round.inserts_begun.store(i + 1, std::memory_order_relaxed);
            ClauseInsertResult inserted;
            for (size_t clause = 0; clause < std::max<size_t>(waiting.clause_masks.size(), 1); ++clause)
            {
                const WaitingKeys keys(waiting, clause);
                const auto & mask = waiting.clause_masks.empty() ? waiting.join_mask : waiting.clause_masks[clause];
                const auto clause_inserted = insertClause(
                    clause, *waiting.block, keys.columns, keys.null_map, keys.null_map_holder, mask, stream, waiting.saved_keys);
                inserted.referenced |= clause_inserted.referenced;
                inserted.capacity_limit_reached |= clause_inserted.capacity_limit_reached;
            }
            if (inserted.capacity_limit_reached)
            {
                round.capacity_limit_reached.store(true, std::memory_order_relaxed);
                round.stop.store(true, std::memory_order_relaxed);
                return;
            }
            /// Freed or shrunk right after its own insert. Its list loses it after the inserts, because other workers insert blocks
            /// of the same list.
            const size_t block_bytes = waiting.block->allocatedBytes();
            const size_t prepared_bytes = waiting.bytes;
            waiting.clearMetadata(*this);
            /// Read after the inserts, which add the growth of the tables and arenas past their reserves to `spill_budget`, and
            /// after the metadata is released: the null map that the insert kept is counted in both until then.
            const bool exhausted = round.spill_check == SpillCheck::RefuseIfNoRoom && spill_budget->exhausted();
            if (inserted.referenced)
            {
                round.block_states[i] = Round::BlockState::Kept;
                if (round.shrink_stored_blocks && !waiting.shrunk)
                    shrinkStoredBlock(*waiting.block);
            }
            else
            {
                round.block_states[i] = Round::BlockState::Dropped;
                releaseStoredBlock(*waiting.block, /*joined=*/true);
            }

            if (round.checks_join_size_limits)
            {
                round.not_inserted_bytes -= block_bytes + prepared_bytes;
                const auto inserted_bytes = [&]
                {
                    const size_t held = getTotalByteCount();
                    return held > round.not_inserted_bytes ? held - round.not_inserted_bytes : 0;
                };
                size_t total_bytes = inserted_bytes();
                /// Decided after each block: the blocks inserted so far are shrunk now, the rest of the round at their insert. One
                /// worker inserts in order, so the blocks up to `i` are in.
                if (!round.shrink_stored_blocks && shouldShrinkStoredBlocks(total_bytes))
                {
                    shrink_blocks.store(true, std::memory_order_relaxed);
                    round.shrink_stored_blocks = true;
                    shrinkEarlierRoundBlocks(round);
                    for (size_t j = 0; j <= i; ++j)
                        if (round.block_states[j] == Round::BlockState::Kept && !blocks[j].shrunk)
                            shrinkStoredBlock(*blocks[j].block);
                    total_bytes = inserted_bytes();
                }
                updatePeakBuildBytes(total_bytes);
                if (!table_join->sizeLimits().check(getTotalRowCount(), total_bytes, "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
                {
                    state.limit_reached.store(true, std::memory_order_relaxed);
                    if (state.limit_stops_each_stream)
                        stream_state.stopAt(waiting.block->block_no);
                    else
                        round.stop.store(true, std::memory_order_relaxed);
                }
            }
            if (exhausted)
            {
                round.capacity_limit_reached.store(true, std::memory_order_relaxed);
                round.stop.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }
    catch (...)
    {
        round.stop.store(true, std::memory_order_relaxed);
        state.setFailure();
        /// The blocks that a failed round with one worker did not begin to insert still wait, see `insertStorageJoinBlock`.
        if (round.max_workers == 1)
            giveBackBlocks(round, round.inserts_begun.load(std::memory_order_relaxed));
        throw;
    }
}

void HashJoin::shrinkEarlierRoundBlocks(Round & round)
{
    for (size_t stream = 0; stream < round.kept_before.size(); ++stream)
    {
        auto & build_stream = data->build_streams[stream];
        if (build_stream.shrink_done)
            continue;
        auto it = build_stream.columns.begin();
        for (size_t n = round.kept_before[stream]; n > 0; --n, ++it)
            shrinkStoredBlock(*it);
    }
    round.kept_before.clear();
}

HashJoin::RoundResult HashJoin::closeRound(Round & round, bool stopped_externally)
{
    releaseGrowthAndRecordRoundEnd(round);
    auto & state = *build_state;
    /// A failed share leaves the states of the blocks unknown, so the round ends without handing them over.
    if (state.failed.load(std::memory_order_acquire))
        return RoundResult::Incomplete;
    /// The lookups of `findNewKeyRows` read the cell numbers of a two-level map.
    if (!round.last && canFilterKnownKeys())
        data->tables.front()->computeBucketPrefixes();
    /// A round that stopped early hands its waiting blocks over. After a `break` limit the hand-over must not take the blocks that
    /// the join does not read: each stream that has not stopped joins its first block that waits, as the round would have, and none
    /// after.
    const bool stopped_early = round.capacity_limit_reached.load(std::memory_order_relaxed) || stopped_externally;
    const bool limit_reached = state.limit_reached.load(std::memory_order_relaxed);
    if (stopped_early && limit_reached && state.limit_stops_each_stream)
        for (size_t i = 0; i < round.blocks.size(); ++i)
            if (auto & stream_state = state.streams[round.blocks[i].stream];
                round.block_states[i] == Round::BlockState::Waiting && !stream_state.stopped.load(std::memory_order_relaxed))
                stream_state.stopAt(round.blocks[i].block->block_no);
    /// Dropped blocks were released at their insert: the hand-over or a split must not take them either.
    size_t dropped = 0;
    size_t round_rows = 0;
    for (size_t i = 0; i < round.blocks.size(); ++i)
    {
        auto & waiting = round.blocks[i];
        const size_t rows = waiting.block->selector.size();
        round_rows += rows;
        const bool not_read = round.block_states[i] == Round::BlockState::Waiting
            && (!stopped_early
                || (limit_reached
                    && (!state.limit_stops_each_stream || waiting.block->block_no > state.streams[waiting.stream].joins_up_to)));
        if (not_read)
        {
            waiting.clearMetadata(*this);
            releaseStoredBlock(*waiting.block, /*joined=*/false);
        }
        if (!not_read && round.block_states[i] != Round::BlockState::Dropped)
            continue;
        ++dropped;
        data->build_streams[waiting.stream].columns.erase(waiting.block);
    }
    if (stopped_early)
    {
        releaseUnconsumedReserves();
        if (!stopped_externally && limit_reached && !state.limit_stops_each_stream)
            return RoundResult::Done;
        LOG_DEBUG(log, "{}The keys outgrew the tables of the round, or its inserts outgrew the spill budget", instance_log_id);
        return RoundResult::Incomplete;
    }

    if (round.shrink_stored_blocks)
    {
        shrinkEarlierRoundBlocks(round);
        /// The kept blocks are all shrunk. A block added later is shrunk when it is added, or else at its insert.
        for (auto & build_stream : data->build_streams)
            build_stream.shrink_done = true;
    }
    updatePeakBuildBytes(getTotalByteCount());
    state.rows_taken.fetch_add(round_rows, std::memory_order_relaxed);
    /// An early round that frees nothing means that new keys keep coming in new blocks, or that each block brings some of them.
    if (!round.last && !dropped)
        state.new_key_rate_check_off = true;
    if (!round.last && canFilterKnownKeys())
    {
        /// All the keys seen are in the tables now. The new keys of the rounds since the last one tell how often a key repeats.
        const size_t table_keys = data->tables.front()->keys();
        const size_t rows = state.rows_taken.load(std::memory_order_relaxed);
        auto & last = state.counts_at_last_round;
        setKnownKeyFilter(rows - last.rows, table_keys > last.keys ? table_keys - last.keys : 0, /*table_share=*/1.0);
        last = {.keys = table_keys, .rows = rows};
        state.counts_at_last_refresh.reset();
    }
    releaseUnconsumedReserves();
    return RoundResult::Done;
}

}
