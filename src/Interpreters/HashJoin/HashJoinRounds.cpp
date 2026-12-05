#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/TwoPhaseBuild.h>

#include <Columns/replaceNegativeZeros.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/joinDispatch.h>
#include <base/scope_guard.h>
#include <base/unit.h>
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
extern const Event HashJoinArrivalMicroseconds;
extern const Event HashJoinRounds;
extern const Event HashJoinRoundMicroseconds;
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
extern const char hash_join_throw_in_round_share[];
}

namespace
{

/// A round sizes each bucket so that the keys the sketch counted fill it to at most this, and a miss of the sketch moves the fill
/// only a little. A bucket grows only above `BuildSlots::round_max_fill_percent`, which an accurate sketch never reaches.
constexpr double round_target_fill = 0.53;
/// The same for a bucket in the Robin Hood mode, which grows only above 0.9.
constexpr double robin_hood_round_target_fill = 0.8;
/// The largest tables that `HashJoin::sparserPlan` gives.
constexpr size_t sparser_round_max_table_bytes = 4_MiB;
/// A `RowRefList` node in the arena, which an `ALL` map allocates for a repeated key.
constexpr size_t row_ref_list_node_bytes = sizeof(RowRefList::Batch);
/// The keys-stopped test asks for an early round after two windows in a row in which fewer than 1 row in 16 brought a new key.
/// One window can be quiet at the end of a build with many streams even on unique keys. The round also needs at least
/// `keys_stopped_min_waiting_rows` waiting rows, and as many as the rounds took before.
constexpr size_t keys_stopped_min_waiting_rows = 100'000;
constexpr size_t keys_stopped_rows_per_new_key = 16;
constexpr size_t keys_stopped_quiet_windows = 2;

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

/// The keys or hashes that the arrival of a block may keep for its insert: they only save building them again, so they leave
/// the query at least as much memory as they take.
size_t arrivalMaxKeptBytes()
{
    return getQueryHardRoom() / 2;
}

/// Admits `bytes` into `budget` only if `smallest` also fits within the query and workload hard memory limits.
bool tryAcquireForSpill(JoinSpillBudget & budget, size_t bytes, size_t also_fits, size_t smallest)
{
    return smallest <= getQueryHardRoom() && budget.tryAcquire(bytes, also_fits);
}

/// Charges the tables of `round` to the workload before they are allocated. Without the charge, two queries that both find
/// room under its hard limit would both allocate, and the scheduler would kill one of them.
bool reserveRoundGrowth(HashJoinRound & round, size_t bytes)
{
    MemoryReservation * reservation = round.query_status ? round.query_status->getMemoryReservation() : nullptr;
    /// A zero-byte `tryReserveGrowth` would still set the growth floor, and `endRound` releases only a nonzero growth.
    if (!reservation || bytes == 0)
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

/// The key columns of a waiting block as its insert reads them, see `WaitingKeySource`.
struct WaitingKeys
{
    /// The keys of clause `clause`, or of the only clause.
    explicit WaitingKeys(const HashJoinWaitingBlock & waiting, size_t clause = 0)
    {
        const size_t begin = clause ? waiting.clause_key_ends[clause - 1] : 0;
        const size_t end = waiting.clause_key_ends.empty() ? waiting.key_sources.size() : waiting.clause_key_ends[clause];
        for (size_t i = begin; i < end; ++i)
        {
            const auto & source = waiting.key_sources[i];
            ColumnPtr column = source.kept ? source.kept : waiting.block->columns.at(source.stored_position);
            if (source.replace_negative_zeros)
                column = replaceNegativeZeros(column);
            columns.push_back(column.get());
            holders.push_back(std::move(column));
        }
        if (waiting.null_map_holder)
        {
            null_map_holder = waiting.null_map_holder;
            null_map = waiting.null_map;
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

void runKeysStoppedTest(TwoPhaseBuild & state, size_t keys, size_t sketched_rows, size_t waiting_rows)
{
    auto & test = state.keys_stopped;
    if (!test.started)
    {
        test = {.started = true, .keys = keys, .rows = sketched_rows};
        return;
    }
    if (sketched_rows <= test.rows)
        return;
    const size_t window_rows = sketched_rows - test.rows;
    const size_t new_keys = keys > test.keys ? keys - test.keys : 0;
    const bool quiet = new_keys * keys_stopped_rows_per_new_key < window_rows;
    test.quiet_windows = quiet ? test.quiet_windows + 1 : 0;
    test.quiet_rows = quiet ? test.quiet_rows + window_rows : 0;
    test.keys = keys;
    test.rows = sketched_rows;
    if (state.streams.size() > 1 && state.finished_streams.load(std::memory_order_relaxed) * 2 >= state.streams.size())
        return;
    const size_t min_waiting_rows = std::max(keys_stopped_min_waiting_rows, state.rows_taken.load(std::memory_order_relaxed));
    /// With many streams a refresh takes as long as dozens of blocks, so quiet rows as many as the keys count as well.
    const bool stopped
        = test.quiet_windows >= keys_stopped_quiet_windows || test.quiet_rows >= std::max(keys, keys_stopped_min_waiting_rows);
    if (stopped && waiting_rows >= min_waiting_rows)
    {
        test.fired = true;
        state.round_wanted.store(true, std::memory_order_relaxed);
    }
}

}

void HashJoinWaitingBlock::clearMetadata(HashJoin & join)
{
    if (const size_t prepared_bytes = std::exchange(bytes, 0))
    {
        join.data->subBytes(join.data->waiting_size, prepared_bytes);
        join.spill_budget->release(prepared_bytes);
    }
    arrived = {};
    key_sources.clear();
    clause_key_ends.clear();
    clause_masks.clear();
    null_map_holder.reset();
    null_map = nullptr;
}

void HashJoin::enableTwoPhaseBuild(JoinSpillBudgetPtr budget, bool limit_stops_each_stream)
{
    if (!budget || data->rows_to_join != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Two-phase build cannot be enabled for this HashJoin");

    spill_budget = std::move(budget);
    two_phase = std::make_unique<TwoPhaseBuild>(data->build_streams.size());
    two_phase->unlimited = spill_budget->getLimit() == JoinSpillBudget::unlimited;

    const size_t initial_map_bytes = data->bucket_bytes.load(std::memory_order_relaxed);
    spill_budget->acquireUnchecked(initial_map_bytes);
    two_phase->maps_budget_bytes.store(initial_map_bytes, std::memory_order_relaxed);

    const HashJoinTable & table = *data->tables.front();
    two_phase->drops_blocks = table_join->oneDisjunct() && !needUsedFlagsForPerRightTableRow(table_join)
        && (table.holds<MapsSet>() || (table.holds<MapsOne>() && !any_take_last_row));
    const Type type = keyType();
    two_phase->string_keys
        = arrivalKeepsMapHash(type) || type == Type::low_cardinality_key_string || type == Type::low_cardinality_key_fixed_string;
    if (table_join->oneDisjunct())
        two_phase->right_condition_column = table_join->getOnlyClause().condColumnNames().second;
    two_phase->limits = table_join->sizeLimits();
    two_phase->limit_stops_each_stream = limit_stops_each_stream;
}

void HashJoin::accountInsertedMapBytes(size_t bytes, bool buffers)
{
    if (bytes == 0)
        return;

    if (buffers)
    {
        auto & reserve = two_phase->unconsumed_table_reserve;
        size_t cur = reserve.load(std::memory_order_relaxed);
        size_t consumed = std::min(cur, bytes);
        while (consumed && !reserve.compare_exchange_weak(cur, cur - consumed, std::memory_order_relaxed))
            consumed = std::min(cur, bytes);
        bytes -= consumed;
        if (bytes == 0)
            return;
    }

    spill_budget->acquireUnchecked(bytes);
    two_phase->maps_budget_bytes.fetch_add(bytes, std::memory_order_relaxed);
}

void HashJoin::releaseUnconsumedTableReserve()
{
    if (const size_t leftover = two_phase->unconsumed_table_reserve.exchange(0, std::memory_order_relaxed))
    {
        two_phase->maps_budget_bytes.fetch_sub(leftover, std::memory_order_relaxed);
        spill_budget->release(leftover);
    }
}

size_t HashJoin::getJoinBudgetBytes() const
{
    return data->allocated_size.load(std::memory_order_relaxed) + data->waiting_size.load(std::memory_order_relaxed)
        + two_phase->maps_budget_bytes.load(std::memory_order_relaxed);
}

size_t HashJoin::getKeyCountEstimate() const
{
    const size_t keys = getTotalRowCount();
    if (!two_phase->waiting_rows.load(std::memory_order_relaxed))
        return keys;
    return std::max(keys, two_phase->estimated_keys.load(std::memory_order_relaxed));
}

size_t HashJoin::getNextRoundBytes() const
{
    if (!two_phase->waiting_rows.load(std::memory_order_relaxed))
        return 0;
    return two_phase->next_round_bytes.load(std::memory_order_relaxed);
}

bool HashJoin::hasWaitingBlocks() const
{
    return std::ranges::any_of(two_phase->streams, [](const auto & stream) { return !stream.blocks.empty(); });
}

bool HashJoin::hasWaitingRows() const
{
    return two_phase && two_phase->waiting_rows.load(std::memory_order_relaxed);
}

bool HashJoin::earlyRoundMayFree() const
{
    if (!two_phase->drops_blocks)
        return false;
    const size_t waiting_rows = two_phase->waiting_rows.load(std::memory_order_relaxed);
    const size_t table_keys = data->tables.front()->keys();
    const size_t estimated_keys = two_phase->estimated_keys.load(std::memory_order_relaxed);
    const size_t new_keys = estimated_keys > table_keys ? estimated_keys - table_keys : 0;
    /// Not if at most 1 waiting row in 17 repeats a key: the round would keep nearly every block.
    return waiting_rows && new_keys * (keys_stopped_rows_per_new_key + 1) < waiting_rows * keys_stopped_rows_per_new_key;
}

bool HashJoin::limitReached() const { return two_phase->limit_reached.load(std::memory_order_relaxed); }

bool HashJoin::stopStream(size_t stream)
{
    return two_phase->streams[stream].stopped.exchange(true, std::memory_order_relaxed);
}

size_t HashJoin::RoundPlan::bytes() const { return JoinSpillBudget::add(reserved_bytes, transient_bytes); }

std::optional<HashJoin::RoundPlan> HashJoin::smallerPlan(size_t keys, const RoundPlan & plan) const
{
    const HashJoinTable & table = *data->tables.front();
    const size_t cells = plan.bucket_cells / 2;
    if (!cells)
        return {};
    const size_t buckets = table.roundBuckets();
    const double bucket_share = static_cast<double>(keys) / static_cast<double>(buckets);
    auto room = [&](bool robin_hood)
    { return static_cast<double>(cells) * static_cast<double>(table.roundMaxFillPercent(cells, robin_hood)) / 100; };
    RoundPlan smaller = planRound(keys, cells);
    if (bucket_share <= room(/*robin_hood=*/false))
        return smaller;
    /// The Robin Hood mode holds more keys in the same cells, but its lookups can be slower. It is taken only if the fullest
    /// bucket fits, with up to 4 standard deviations over the share.
    if (!table.robinHoodOnMemoryPressure()
        || bucket_share + (buckets > 1 ? 4 * std::sqrt(bucket_share) : 0) > room(/*robin_hood=*/true))
        return {};
    smaller.robin_hood = true;
    return smaller;
}

std::optional<HashJoin::RoundPlan> HashJoin::sparserPlan(size_t keys, const RoundPlan & plan) const
{
    const HashJoinTable & table = *data->tables.front();
    const size_t cells = 2 * plan.bucket_cells;
    const size_t buckets = table.roundBuckets();
    /// A map of one bucket gets slower lookups once it leaves the L2 cache, whatever its fill.
    if (buckets <= 1 || !plan.bucket_cells || plan.robin_hood || table.robinHoodBucket(cells))
        return {};
    /// Not below the fill of a bucket that grew by 4 times, 1/8.
    if (static_cast<double>(keys) / static_cast<double>(buckets) <= static_cast<double>(plan.bucket_cells) / 4)
        return {};
    if (JoinSpillBudget::mul(JoinSpillBudget::mul(cells, buckets), table.cellSize()) > sparser_round_max_table_bytes)
        return {};
    return planRound(keys, /*bucket_cells_limit=*/0, /*grown=*/false, /*min_bucket_cells=*/cells);
}

HashJoin::RoundPlan HashJoin::planRound(size_t keys, size_t bucket_cells_limit, bool grown, size_t min_bucket_cells) const
{
    RoundPlan plan;
    const HashJoinTable & table = *data->tables.front();
    /// Inserts may resize the buckets meanwhile.
    const size_t current_cells = table.bufferSizeInCellsLocked();
    const size_t current_bytes = JoinSpillBudget::mul(current_cells, table.cellSize());
    const size_t buckets = table.roundBuckets();
    size_t cells = current_cells;
    if (buckets)
    {
        const double bucket_share = static_cast<double>(keys) / static_cast<double>(buckets);
        /// The keys of one bucket vary around the share, by up to 4 standard deviations.
        const double bucket_keys = std::max(
            bucket_share + (buckets > 1 ? 4 * std::sqrt(bucket_share) : 0), static_cast<double>(BuildSlots::min_keys_per_bucket));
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
        const size_t unconsumed = grown ? 0 : two_phase->unconsumed_table_reserve.load(std::memory_order_relaxed);
        plan.table_bytes_increase = raw_increase > unconsumed ? raw_increase - unconsumed : 0;
    }

    const size_t waiting_rows = two_phase->waiting_rows.load(std::memory_order_relaxed);
    size_t flags_increase = 0;
    if (needUsedFlagsForPerRightTableRow(table_join))
        flags_increase = waiting_rows;
    else
    {
        plan.total_cell_flags = cellFlagsBytes(cells);
        const size_t base = grown ? 0 : two_phase->cell_flags_reserved;
        flags_increase = plan.total_cell_flags > base ? plan.total_cell_flags - base : 0;
        /// A `RIGHT` or `FULL` join keeps the rows that its `ON` condition filters out.
        if (isRightOrFull(kind) && !two_phase->right_condition_column.empty())
            flags_increase = JoinSpillBudget::add(flags_increase, waiting_rows);
    }
    plan.reserved_bytes = JoinSpillBudget::add(plan.table_bytes_increase, flags_increase);

    /// A repeated key of `MapsAll` adds a row-list node. With `grown`, `keys` bounds the rows, and each may repeat a key.
    if (table.holds<MapsAll>())
    {
        plan.transient_bytes = static_cast<size_t>(
                                   static_cast<double>(keys) * (grown ? 1.0 : two_phase->repeated_share.load(std::memory_order_relaxed)))
            * row_ref_list_node_bytes;
        /// A key of `n` rows takes at most `(n - 1) / RowRefList::Batch::SLOTS` nodes besides its first one.
        if (!grown)
        {
            const size_t new_keys = keys > table.keys() ? keys - table.keys() : 0;
            plan.overflow_node_bytes = JoinSpillBudget::mul(
                (waiting_rows > new_keys ? waiting_rows - new_keys : 0) / RowRefList::Batch::SLOTS, row_ref_list_node_bytes);
        }
    }
    if (two_phase->string_keys && waiting_rows)
        plan.transient_bytes = JoinSpillBudget::add(
            plan.transient_bytes,
            static_cast<size_t>(
                static_cast<double>(two_phase->waiting_key_bytes.load(std::memory_order_relaxed))
                * std::min(1.0, static_cast<double>(keys) / static_cast<double>(waiting_rows))));
    return plan;
}

void HashJoin::refreshEstimate()
{
    auto & state = *two_phase;
    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    /// The rows the merged sketches hold at least: each count is read before its sketch.
    size_t sketched_rows = 0;
    VectorWithMemoryTracking<JoinKeySketch *> sketches;
    for (auto & stream : state.streams)
    {
        auto * sketch = stream.published.load(std::memory_order_acquire);
        if (!sketch)
            continue;
        sketched_rows += stream.sketched_rows.load(std::memory_order_acquire);
        sketches.push_back(sketch);
    }
    state.sketches.merge(sketches, /*with_repeats=*/data->tables.front()->holds<MapsAll>());
    state.repeated_share.store(state.sketches.repeatedShare(), std::memory_order_relaxed);

    /// The keys of all the rounds, in the tables and waiting, and those that the inserts on arrival added. A key of both kinds
    /// counts twice, so the next round can size the tables one size too large.
    const size_t sketched_keys = std::min(static_cast<size_t>(std::llround(state.sketches.distinct())), sketched_rows);
    const size_t table_keys = data->tables.front()->keys();
    const size_t keys = sketched_keys + state.direct_keys + (table_keys > state.keys_after_round ? table_keys - state.keys_after_round : 0);
    const RoundPlan plan = planRound(keys);
    state.estimated_keys.store(keys, std::memory_order_relaxed);
    state.next_round_bytes.store(plan.bytes(), std::memory_order_relaxed);
    state.next_round_min_bytes.store(smallerPlan(keys, plan).value_or(plan).bytes(), std::memory_order_relaxed);
    state.rows_at_refresh.store(waiting_rows, std::memory_order_relaxed);

    if (state.drops_blocks && !state.keys_stopped_test_off)
        runKeysStoppedTest(state, sketched_keys, sketched_rows, waiting_rows);
}

bool HashJoin::dropBlockWithoutNewKeys(
    const ColumnRawPtrs & key_columns,
    const ScatteredBlock::Selector & selector,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    const ArrivedRows & arrived)
{
    if (isRightOrFull(kind))
        return false;
    const HashJoinTable::InsertRows insert_rows{key_columns, selector, 0, null_map, join_mask, key_columns.at(0)->size()};
    bool has_new_keys = true;
    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [&]<JoinKind, JoinStrictness, typename Maps>() { has_new_keys = data->tables.front()->hasNewKeys<Maps>(insert_rows, arrived); });
    if (has_new_keys)
        return false;
    if (getMapsKind() == JoinMapsKind::Set)
        data->rows_to_join.fetch_add(selector.size(), std::memory_order_relaxed);
    two_phase->rows_taken.fetch_add(selector.size(), std::memory_order_relaxed);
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

HashJoinArrival HashJoin::prepareWaitingBlock(
    const StoredBlock & stored,
    const Block & block,
    const Columns & key_columns,
    const VectorWithMemoryTracking<WaitingKeySource> & key_sources,
    size_t stream)
{
    auto & state = *two_phase;
    HashJoinArrival arrival;
    HashJoinWaitingBlock & waiting = arrival.waiting;
    waiting.stream = stream;

    /// With `OR` the rounds are unsized, so the arrival only keeps the keys and the `ON` mask of each clause.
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
            if (source.kept)
                waiting.bytes += source.kept->allocatedBytes();
        return arrival;
    }

    for (const auto & column : key_columns)
        arrival.key_columns.push_back(column.get());
    arrival.null_map_holder = extractNestedColumnsAndNullMap(arrival.key_columns, arrival.null_map);
    waiting.null_map_holder = arrival.null_map_holder;
    waiting.null_map = arrival.null_map;
    waiting.join_mask = JoinCommon::getColumnAsMask(block, state.right_condition_column);

    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinArrivalMicroseconds);
        const HashJoinTable::InsertRows insert_rows{
            arrival.key_columns, stored.selector, 0, arrival.null_map, waiting.join_mask, block.rows()};
        JoinKeySketch & sketch = state.sketchOf(stream);
        /// The insert of an `ASOF` join reads the `ASOF` column too, and that of a block that stores no column takes its rows from
        /// the key columns, so their arrival builds nothing ahead.
        const size_t max_kept_bytes = strictness == JoinStrictness::Asof || stored.columns.empty() ? 0 : arrivalMaxKeptBytes();
        dispatchJoinShape(
            kind,
            strictness,
            getMapsKind(),
            [&]<JoinKind, JoinStrictness, typename Maps>()
            { data->tables.front()->arrive<Maps>(insert_rows, waiting.arrived, &sketch, max_kept_bytes); });
    }

    const bool keys_built = !waiting.arrived.prebuilt_keys.empty();
    if (!keys_built)
        waiting.key_sources = key_sources;
    auto shares_null_map = [&](const ColumnPtr & column)
    {
        const auto * nullable = typeid_cast<const ColumnNullable *>(column.get());
        return nullable && nullable->getNullMapColumnPtr().get() == waiting.null_map_holder.get();
    };
    bool null_map_is_stored = !waiting.null_map_holder || isStoredNullMap(stored, waiting.null_map_holder.get());
    if (!keys_built && std::ranges::any_of(key_columns, shares_null_map))
    {
        waiting.null_map_holder.reset();
        waiting.null_map = nullptr;
        null_map_is_stored = true;
    }

    waiting.bytes = waiting.arrived.allocatedBytes();
    for (const auto & source : waiting.key_sources)
        if (source.kept)
            waiting.bytes += source.kept->allocatedBytes();
    if (!null_map_is_stored)
        waiting.bytes += waiting.null_map_holder->allocatedBytes();
    if (waiting.join_mask.getKind() == JoinCommon::JoinMask::Kind::Unknown)
        waiting.bytes += waiting.join_mask.getSize();
    return arrival;
}

void HashJoin::addBlockToTwoPhase(
    StoredBlocksList & new_block,
    const Block & block,
    const Columns & key_columns,
    const VectorWithMemoryTracking<WaitingKeySource> & key_sources,
    std::optional<HashJoinArrival> & prepared,
    JoinBuildContext context,
    bool & refused,
    bool checked,
    bool shrunk)
{
    auto & state = *two_phase;
    const size_t rows = new_block.back().selector.size();
    if (checked && !state.limit_reached.load(std::memory_order_relaxed) && state.insert_on_arrival.load(std::memory_order_relaxed))
    {
        const auto & limits = state.limits;
        const bool safely_below_limits = !context.joinChecksLimits()
            || ((limits.max_rows == 0 || JoinSpillBudget::add(getTotalRowCount(), rows) < limits.max_rows)
                && (limits.max_bytes == 0 || JoinSpillBudget::add(getRawByteCount(), block.allocatedBytes()) < limits.max_bytes / 2));
        if (safely_below_limits)
        {
            insertOnArrival(new_block, block, key_columns, key_sources, context, refused);
            return;
        }
        state.insert_on_arrival.store(false, std::memory_order_relaxed);
    }
    if (!prepared)
        prepared.emplace(prepareWaitingBlock(new_block.back(), block, key_columns, key_sources, context.getStream()));
    addWaitingBlock(new_block, *prepared, context, refused, checked, shrunk);
}

void HashJoin::addWaitingBlock(
    StoredBlocksList & new_block, HashJoinArrival & arrival, JoinBuildContext context, bool & refused, bool checked, bool shrunk)
{
    auto & state = *two_phase;
    const size_t stream = context.getStream();
    /// A round reached a `break` limit. A stream that has not stopped joins this block and then stops, as an insert without
    /// rounds that finds the limit reached does. A stopped one, or any stream when they all stop at once, joins no more blocks.
    /// A refused block comes again, so the stream stops only once the block is taken.
    const bool limit_reached = state.limit_reached.load(std::memory_order_relaxed);
    if (limit_reached && (!state.limit_stops_each_stream || state.streams[stream].stopped.load(std::memory_order_relaxed)))
        return;
    StoredBlock & stored = new_block.back();
    const size_t rows = stored.selector.size();
    HashJoinWaitingBlock & waiting = arrival.waiting;

    const size_t stored_bytes = stored.allocatedBytes();
    const size_t block_bytes = JoinSpillBudget::add(stored_bytes, waiting.bytes);
    if (checked && !state.unlimited)
    {
        /// The block needs room for the smallest tables of the next round. The round takes larger ones if they fit then.
        const size_t next_round_min = state.next_round_min_bytes.load(std::memory_order_relaxed);
        if (!tryAcquireForSpill(*spill_budget, block_bytes, next_round_min, next_round_min))
        {
            LOG_TRACE(
                log,
                "{}The spill budget has no room for a block of {} rows: {} bytes and {} for the next round, {} used of {}",
                instance_log_id,
                rows,
                block_bytes,
                next_round_min,
                spill_budget->getUsed(),
                spill_budget->getLimit());
            if (state.drops_blocks)
            {
                /// An early round inserts the waiting blocks and frees those whose keys the table has. After it, this block may
                /// be dropped too, even if the waiting rows are all new keys.
                if (state.waiting_rows.load(std::memory_order_relaxed))
                    state.round_wanted.store(true, std::memory_order_relaxed);
                else if (
                    dropBlockWithoutNewKeys(arrival.key_columns, stored.selector, arrival.null_map, waiting.join_mask, waiting.arrived))
                {
                    if (limit_reached)
                        state.streams[stream].stopped.store(true, std::memory_order_relaxed);
                    return;
                }
            }
            refused = true;
            return;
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
    data->addBytes(data->waiting_size, waiting.bytes);
    data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    {
        std::lock_guard list_lock(state.streams[stream].list_mutex);
        build_stream.columns.splice(build_stream.columns.end(), new_block);
        waiting.block = std::prev(build_stream.columns.end());
    }
    waiting.shrunk = shrunk;
    waiting_blocks.push_back(std::move(waiting));
    committed = true;

    if (limit_reached)
        state.streams[stream].stopped.store(true, std::memory_order_relaxed);
    /// A refused block, which may come again, is fed to the sketch but not counted: the count bounds the keys of the sketch.
    state.streams[stream].sketched_rows.fetch_add(rows, std::memory_order_release);

    if (state.string_keys)
        state.waiting_key_bytes.fetch_add(keyColumnBytes(arrival.key_columns), std::memory_order_relaxed);

    const size_t waiting_rows = state.waiting_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
    /// One stream refreshes the estimate each time the waiting rows grow by 1/16. Another one that comes meanwhile goes on.
    const size_t rows_at_refresh = state.rows_at_refresh.load(std::memory_order_relaxed);
    /// Not once a round is wanted: the refresh would keep the round waiting for this block.
    if (waiting_rows > rows_at_refresh + rows_at_refresh / 16 && !state.round_wanted.load(std::memory_order_relaxed)
        && !state.refreshing.exchange(true, std::memory_order_acquire))
    {
        SCOPE_EXIT({ state.refreshing.store(false, std::memory_order_release); });
        if (!state.round_wanted.load(std::memory_order_relaxed))
            refreshEstimate();
    }

    /// A round runs before a limit of the join can be crossed: the limits count keys, and each waiting row may be a new one.
    if (context.joinChecksLimits())
    {
        state.checks_limits.store(true, std::memory_order_relaxed);
        /// As `shouldShrinkStoredBlocks` decides. A waiting block still holds its key columns, so its round shrinks it.
        if (!shrink_blocks.load(std::memory_order_relaxed) && shouldShrinkStoredBlocks(getTotalByteCount()))
            shrink_blocks.store(true, std::memory_order_relaxed);
        const auto & limits = state.limits;
        const size_t keys_bound = getTotalRowCount() + waiting_rows;
        /// The round may leave the tables to grow, see `openRound`.
        auto bytes_bound = [&]
        {
            const RoundPlan plan = planRound(keys_bound, /*bucket_cells_limit=*/0, /*grown=*/true);
            return JoinSpillBudget::add(getTotalByteCount(), plan.bytes());
        };
        if ((limits.max_rows && keys_bound >= limits.max_rows) || (limits.max_bytes && bytes_bound() >= limits.max_bytes))
        {
            state.insert_on_arrival.store(false, std::memory_order_relaxed);
            state.round_wanted.store(true, std::memory_order_relaxed);
        }
    }
}

void HashJoin::insertOnArrival(
    StoredBlocksList & new_block,
    const Block & block,
    const Columns & key_columns,
    const VectorWithMemoryTracking<WaitingKeySource> & key_sources,
    JoinBuildContext context,
    bool & refused)
{
    auto & state = *two_phase;
    const size_t stream = context.getStream();
    StoredBlock & stored = new_block.back();
    const size_t rows = stored.selector.size();

    ColumnRawPtrs key_column_ptrs;
    for (const auto & column : key_columns)
        key_column_ptrs.push_back(column.get());
    ConstNullMapPtr null_map = nullptr;
    const ColumnPtr null_map_holder = extractNestedColumnsAndNullMap(key_column_ptrs, null_map);
    const auto join_mask = JoinCommon::getColumnAsMask(block, state.right_condition_column);

    /// Not fed to the sketch: the estimate counts the keys of an insert on arrival in the tables, see `TwoPhaseBuild::direct_keys`.
    ArrivedRows arrived;
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinArrivalMicroseconds);
        const HashJoinTable::InsertRows insert_rows{key_column_ptrs, stored.selector, 0, null_map, join_mask, block.rows()};
        dispatchJoinShape(
            kind,
            strictness,
            getMapsKind(),
            [&]<JoinKind, JoinStrictness, typename Maps>()
            { data->tables.front()->arrive<Maps>(insert_rows, arrived, nullptr, arrivalMaxKeptBytes()); });
    }

    /// The tables do not grow below the fill limit of the round, so only the block is checked.
    const size_t stored_bytes = stored.allocatedBytes();
    const size_t arrived_bytes = arrived.allocatedBytes();
    const size_t block_bytes = JoinSpillBudget::add(stored_bytes, arrived_bytes);
    if (!spill_budget->tryAcquire(block_bytes))
    {
        if (!dropBlockWithoutNewKeys(key_column_ptrs, stored.selector, null_map, join_mask, arrived))
            refused = true;
        return;
    }

    bool stored_committed = false;
    SCOPE_EXIT({ spill_budget->release(stored_committed ? arrived_bytes : block_bytes); });

    auto & build_stream = data->build_streams[stream];
    stored.block_no = data->stored_columns_index->add(&stored);
    data->addBytes(data->allocated_size, stored_bytes);
    data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    StoredBlocksList::iterator inserted_it;
    {
        std::lock_guard list_lock(state.streams[stream].list_mutex);
        build_stream.columns.splice(build_stream.columns.end(), new_block);
        inserted_it = std::prev(build_stream.columns.end());
    }
    stored_committed = true;
    StoredBlock & inserted_block = *inserted_it;

    const auto inserted = insertClause(0, inserted_block, key_column_ptrs, null_map, null_map_holder, join_mask, stream, &arrived);
    if (inserted.full)
    {
        /// The tables of the last round are full. This block waits with the blocks after it, and the next round sizes the tables
        /// again and finishes its insert: a map that keeps one row per key takes a key once.
        LOG_DEBUG(log, "{}The keys outgrew the tables of the last round in an insert on arrival, the blocks wait again", instance_log_id);
        state.insert_on_arrival.store(false, std::memory_order_relaxed);
        auto prepared = prepareWaitingBlock(inserted_block, block, key_columns, key_sources, stream);
        auto & waiting = prepared.waiting;
        waiting.block = inserted_it;
        waiting.partly_inserted = true;
        auto & waiting_blocks = state.streams[stream].blocks;
        if (waiting_blocks.size() == waiting_blocks.capacity())
            waiting_blocks.reserve(2 * waiting_blocks.size() + 1);
        spill_budget->acquireUnchecked(waiting.bytes);
        data->addBytes(data->waiting_size, waiting.bytes);
        waiting_blocks.push_back(std::move(waiting));
        state.streams[stream].sketched_rows.fetch_add(rows, std::memory_order_release);
        state.waiting_rows.fetch_add(rows, std::memory_order_relaxed);
        if (state.string_keys)
            state.waiting_key_bytes.fetch_add(keyColumnBytes(prepared.key_columns), std::memory_order_relaxed);
        return;
    }
    if (context.joinChecksLimits())
        updatePeakBuildBytes(getRawByteCount());
    state.rows_taken.fetch_add(rows, std::memory_order_relaxed);
    if (inserted.max_fill_percent > TwoPhaseBuild::insert_on_arrival_max_fill_percent)
        state.insert_on_arrival.store(false, std::memory_order_relaxed);
    if (!inserted.referenced)
    {
        releaseStoredBlock(inserted_block, /*joined=*/true);
        std::lock_guard list_lock(state.streams[stream].list_mutex);
        build_stream.columns.erase(inserted_it);
    }
}

void HashJoin::onStreamInputFinished(size_t stream)
{
    auto & state = *two_phase;
    state.finished_streams.fetch_add(1, std::memory_order_relaxed);
    if (state.early_round_busy.load(std::memory_order_acquire))
        helpEarlyRound(stream, /*wait_for_end=*/true);
}

void HashJoin::helpEarlyRound(size_t stream, bool wait_for_end)
{
    auto & state = *two_phase;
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
            insertRoundShare(*round, stream);
            continue;
        }
        if (!state.early_round_busy.load(std::memory_order_acquire) || (!wait_for_end && state.busy_round_concurrent))
            break;
        state.early_cv.wait(
            early_lock,
            [&]
            {
                return !state.early_round_busy.load(std::memory_order_acquire) || (!wait_for_end && state.busy_round_concurrent)
                    || (state.active_early_round && state.active_early_round.get() != last_helped
                        && !state.active_early_round->stop.load(std::memory_order_relaxed));
            });
    }
}

bool HashJoin::runOrHelpEarlyRound(size_t stream, bool checked, bool wait_for_end)
{
    auto & state = *two_phase;
    bool claimed = false;
    {
        std::lock_guard early_lock(state.early_mutex);
        claimed = !state.early_round_busy.exchange(true, std::memory_order_acq_rel);
    }
    if (!claimed)
    {
        helpEarlyRound(stream, wait_for_end);
        std::shared_lock sync_lock(state.phase_mutex);
        state.throwIfFailed();
        return !state.early_round_overflowed;
    }

    std::unique_lock phase_lock(state.phase_mutex, std::defer_lock);
    std::shared_lock concurrent_lock(state.phase_mutex, std::defer_lock);
    SCOPE_EXIT({
        std::lock_guard early_lock(state.early_mutex);
        state.busy_round_concurrent = false;
        state.early_round_busy.store(false, std::memory_order_release);
        state.early_cv.notify_all();
    });
    phase_lock.lock();

    state.throwIfFailed();
    if (state.early_round_overflowed || !state.round_wanted.load(std::memory_order_relaxed))
        return !state.early_round_overflowed;

    RoundResult result = RoundResult::Done;
    std::shared_ptr<Round> round;
    try
    {
        round = openRound(/*last=*/false, checked, result);
        if (round)
        {
            if (round->concurrent)
            {
                phase_lock.unlock();
                concurrent_lock.lock();
            }
            if (round->max_workers > 1)
            {
                {
                    std::lock_guard early_lock(state.early_mutex);
                    state.active_early_round = round;
                    state.busy_round_concurrent = round->concurrent;
                    state.early_cv.notify_all();
                }
                SCOPE_EXIT({
                    std::unique_lock early_lock(state.early_mutex);
                    state.active_early_round.reset();
                    state.early_cv.notify_all();
                    state.early_cv.wait(early_lock, [&] { return round->helpers == 0; });
                });
                insertRoundShare(*round, stream);
            }
            else
            {
                insertRoundShare(*round, stream);
            }

            result = closeRound(*round);
        }
    }
    catch (...) /// Ok: `latchFailure` saves it for `throwIfFailed`
    {
        if (round)
            endRound(*round);
        state.latchFailure();
    }

    state.throwIfFailed();
    if (result != RoundResult::Done)
        state.early_round_overflowed = true;
    return result == RoundResult::Done;
}

size_t HashJoin::tryFreeByEarlyRound(size_t at_least_bytes)
{
    auto & state = *two_phase;
    /// A concurrent early round inserts under the shared lock, so another round waits for its end.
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
    std::unique_lock phase_lock(state.phase_mutex);
    state.throwIfFailed();
    if (state.early_round_overflowed || !earlyRoundMayFree())
        return 0;

    const size_t before = getJoinBudgetBytes();
    RoundResult result = RoundResult::Done;
    std::shared_ptr<Round> round;
    try
    {
        round = openRound(/*last=*/false, /*checked=*/true, result);
        if (round)
        {
            insertRoundShare(*round, /*stream=*/0);
            result = closeRound(*round);
        }
    }
    catch (...) /// Ok: `latchFailure` saves it for `throwIfFailed`
    {
        if (round)
            endRound(*round);
        state.latchFailure();
    }

    state.throwIfFailed();
    if (result != RoundResult::Done)
    {
        state.early_round_overflowed = true;
        return 0;
    }

    const size_t after = getJoinBudgetBytes();
    const size_t freed = before > after ? before - after : 0;
    return freed >= at_least_bytes ? freed : 0;
}

bool HashJoin::fitsWithoutRound(bool checked)
{
    auto & state = *two_phase;
    releaseUnconsumedTableReserve();
    const size_t total_cell_flags = data ? cellFlagsBytes(data->tables.front()->bufferSizeInCells()) : 0;
    const size_t flags_increase = total_cell_flags > state.cell_flags_reserved ? total_cell_flags - state.cell_flags_reserved : 0;
    if (flags_increase > 0)
    {
        if (!checked)
            spill_budget->acquireUnchecked(flags_increase);
        else if (!tryAcquireForSpill(*spill_budget, flags_increase, /*also_fits=*/0, flags_increase))
            return false;
        state.cell_flags_reserved = total_cell_flags;
        state.maps_budget_bytes.fetch_add(flags_increase, std::memory_order_relaxed);
    }
    return true;
}

size_t HashJoin::openBuildWave(bool checked, bool & fit)
{
    auto & state = *two_phase;
    state.throwIfFailed();
    if (state.early_round_overflowed)
    {
        if (!checked)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot finish an unchecked build wave after an early round overflowed");
        fit = false;
        return 0;
    }

    RoundResult result = RoundResult::Done;
    auto round = openRound(/*last=*/true, checked, result);
    if (!round)
    {
        fit = result != RoundResult::Refused && fitsWithoutRound(checked);
        return 0;
    }

    {
        std::lock_guard lock(state.build_wave_mutex);
        if (state.build_wave_stopped)
            round->stop.store(true, std::memory_order_relaxed);
        state.build_wave = round;
    }
    fit = true;
    return round->max_workers;
}

void HashJoin::runBuildWave(size_t stream)
{
    auto & state = *two_phase;
    std::shared_ptr<Round> round;
    {
        std::lock_guard lock(state.build_wave_mutex);
        if (!state.build_wave || state.build_wave_stopped)
            return;
        round = state.build_wave;
        ++state.build_wave_active_workers;
    }
    SCOPE_EXIT({
        std::lock_guard lock(state.build_wave_mutex);
        if (--state.build_wave_active_workers == 0)
            state.build_wave_cv.notify_all();
    });

    insertRoundShare(*round, stream);
}

void HashJoin::stopBuildWave()
{
    auto & state = *two_phase;
    std::unique_lock lock(state.build_wave_mutex);
    state.build_wave_stopped = true;
    if (state.build_wave)
        state.build_wave->stop.store(true, std::memory_order_relaxed);
    state.build_wave_cv.wait(lock, [&] { return state.build_wave_active_workers == 0; });
}

bool HashJoin::closeBuildWave()
{
    auto & state = *two_phase;
    std::shared_ptr<Round> round;
    bool stopped = false;
    {
        std::unique_lock lock(state.build_wave_mutex);
        state.build_wave_cv.wait(lock, [&] { return state.build_wave_active_workers == 0; });
        round = std::move(state.build_wave);
        stopped = state.build_wave_stopped;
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
    try
    {
        bool fit = true;
        if (openBuildWave(/*checked=*/false, fit))
        {
            runBuildWave(/*stream=*/0);
            closeBuildWave();
        }
    }
    catch (...)
    {
        /// `StorageJoin` goes on with the rows inserted before the throw.
        {
            std::lock_guard lock(two_phase->build_wave_mutex);
            two_phase->build_wave.reset();
        }
        std::lock_guard lock(two_phase->failure_mutex);
        two_phase->failure = nullptr;
        two_phase->failed.store(false, std::memory_order_release);
        throw;
    }
}

HashJoinRound::~HashJoinRound()
{
    for (auto & waiting : blocks)
        waiting.clearMetadata(join);
    join.endRound(*this);
}

void HashJoin::endRound(Round & round)
{
    if (std::exchange(round.closed, true))
        return;
    if (round.reserved_growth)
        round.query_status->getMemoryReservation()->releaseGrowth(
            round.query_status->getMemoryTracker(), static_cast<ResourceCost>(std::exchange(round.reserved_growth, 0)));
    two_phase->rounds_completed.fetch_add(1, std::memory_order_release);
    ProfileEvents::increment(ProfileEvents::HashJoinRoundMicroseconds, round.watch.elapsedMicroseconds());
}

std::shared_ptr<HashJoin::Round> HashJoin::openRound(bool last, bool checked, RoundResult & result)
{
    auto & state = *two_phase;
    result = RoundResult::Done;
    size_t num_blocks = 0;
    for (const auto & stream : state.streams)
        num_blocks += stream.blocks.size();
    if (!num_blocks)
    {
        state.startWaiting();
        return nullptr;
    }

    releaseUnconsumedTableReserve();

    ProfileEvents::increment(ProfileEvents::HashJoinRounds);
    auto round = std::make_shared<Round>(*this);
    round->last = last;
    round->checked = checked;
    round->keys_stopped = state.keys_stopped.fired;
    round->kept_before.assign(data->build_streams.size(), 0);
    auto & blocks = round->blocks;
    /// Before anything moves out of the streams, so that a throw leaves their blocks waiting.
    blocks.reserve(num_blocks);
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
    SCOPE_EXIT({ state.startWaiting(); });

    /// No insert runs now, so the tables hold the keys of the rounds and those the inserts on arrival added since the last one.
    const HashJoinTable & table = *data->tables.front();
    if (table.keys() > state.keys_after_round)
        state.direct_keys += table.keys() - state.keys_after_round;
    state.keys_after_round = table.keys();
    /// The refresh that fired the keys-stopped test has just estimated the keys, and few came since.
    if (!round->keys_stopped)
        refreshEstimate();
    const size_t keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t buckets = table.roundBuckets();

    /// A round that could reach a limit checks the limits after each block, in the order the blocks came. Each row may bring a
    /// new key. The stored blocks shrink above half of `max_bytes_in_join`, and only such a round decides to shrink after each block.
    const auto & limits = state.limits;
    size_t round_rows = 0;
    for (const auto & waiting : blocks)
        round_rows += waiting.block->selector.size();
    const size_t round_keys_bound = getTotalRowCount() + round_rows;
    /// `break` stops at the limit itself.
    const bool rows_can_reach = limits.max_rows && round_keys_bound >= limits.max_rows;
    const bool bytes_can_reach = limits.max_bytes
        && JoinSpillBudget::add(getTotalByteCount(), planRound(round_keys_bound, /*bucket_cells_limit=*/0, /*grown=*/true).bytes())
            > limits.max_bytes / 2;
    round->checks_limits = state.checks_limits.load(std::memory_order_relaxed) && (rows_can_reach || bytes_can_reach);
    round->max_workers = build_layout.num_slots > 1 && !round->checks_limits ? std::min(data->build_streams.size(), blocks.size()) : 1;

    /// A later round resizes a bucket that holds keys while the worker that does it holds the old buffer too.
    auto with_old_buffers = [&](RoundPlan candidate)
    {
        if (buckets && table.keys() && candidate.bucket_cells * buckets > table.bufferSizeInCells())
            candidate.transient_bytes
                = JoinSpillBudget::add(candidate.transient_bytes, JoinSpillBudget::mul(round->max_workers, table.bufferBytes() / buckets));
        return candidate;
    };
    RoundPlan plan = with_old_buffers(planRound(keys));
    /// The last round takes the sparser tables if they fit, and a smaller plan only if `plan` does not.
    std::optional<RoundPlan> sparser;
    if (last && checked && !round->checks_limits)
        if (const auto candidate = sparserPlan(keys, plan))
            sparser = with_old_buffers(*candidate);
    if (auto query_context = CurrentThread::tryGetQueryContext())
        round->query_status = query_context->getProcessListElement();
    if (checked && !state.unlimited)
    {
        auto admit = [&](const RoundPlan & candidate, size_t also_fits = 0)
        {
            const size_t bytes = candidate.bytes();
            /// The spill budget counts the arena after each insert of the round, the hard memory limits only here.
            const size_t hard_limit_bytes = JoinSpillBudget::add(bytes, candidate.overflow_node_bytes);
            if (!tryAcquireForSpill(*spill_budget, bytes, also_fits, JoinSpillBudget::add(hard_limit_bytes, also_fits)))
                return false;
            if (!reserveRoundGrowth(*round, hard_limit_bytes))
            {
                spill_budget->release(bytes);
                return false;
            }
            spill_budget->release(candidate.transient_bytes);
            return true;
        };
        /// The sparser tables only make lookups faster, so they are taken only with room for them twice: the round keeps the
        /// slack that its inserts may need.
        bool admitted = sparser && admit(*sparser, JoinSpillBudget::add(sparser->bytes(), sparser->overflow_node_bytes));
        if (admitted)
            plan = *sparser;
        else
            admitted = admit(plan);
        if (!admitted)
        {
            if (const auto smaller = smallerPlan(keys, plan))
            {
                plan = with_old_buffers(*smaller);
                admitted = admit(plan);
            }
        }
        if (!admitted)
        {
            LOG_DEBUG(
                log,
                "{}No room in the spill budget or the memory limits for the tables of {} keys: {} bytes and {} bytes of row-list nodes, "
                "{} used of {}",
                instance_log_id,
                keys,
                plan.bytes(),
                plan.overflow_node_bytes,
                spill_budget->getUsed(),
                spill_budget->getLimit());
            result = RoundResult::Refused;
            return nullptr;
        }
    }
    else
    {
        /// Without a limit the round takes the smaller tables if only they fit in the memory limits, and the larger ones if
        /// neither does: the inserts then fail at the memory limit, as they would without rounds.
        if (state.unlimited && JoinSpillBudget::add(plan.bytes(), plan.overflow_node_bytes) > getQueryHardRoom())
            if (const auto smaller = smallerPlan(keys, plan))
                plan = with_old_buffers(*smaller);
        spill_budget->acquireUnchecked(plan.reserved_bytes);
    }

    state.maps_budget_bytes.fetch_add(plan.reserved_bytes, std::memory_order_relaxed);
    state.unconsumed_table_reserve.store(plan.table_bytes_increase, std::memory_order_relaxed);
    state.cell_flags_reserved = std::max(state.cell_flags_reserved, plan.total_cell_flags);

    /// Of the limits, only `max_bytes_in_join` counts the tables. It stops the join at the same block as an insert without rounds
    /// only if the tables grow as the keys come: then it counts only the tables of the keys inserted so far. An unchecked round
    /// has no budget to stay in, so its buckets may grow too.
    /// The sketch counts the keys of one clause, so with `OR` the tables grow too.
    const bool grows_with_keys = (round->checks_limits && bytes_can_reach) || !table_join->oneDisjunct();
    if (grows_with_keys)
    {
        for (auto & clause_table : data->tables)
            clause_table->leaveRoundUnsized();
    }
    else if (plan.bucket_cells)
    {
        data->tables.front()->setRoundSize(plan.bucket_cells, plan.robin_hood, /*may_grow=*/!checked || state.unlimited);
        if (plan.robin_hood && table.robinHoodOnMemoryPressure())
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure, buckets);
    }

    LOG_TRACE(
        log,
        "{}{} round of {} blocks for {} keys: {} cells per bucket{}, {} bytes reserved",
        instance_log_id,
        last ? "Last" : "Early",
        blocks.size(),
        keys,
        plan.bucket_cells,
        plan.robin_hood ? " in the Robin Hood mode" : "",
        plan.reserved_bytes);

    if (round->checks_limits)
        for (const auto & waiting : blocks)
            round->not_inserted_bytes += waiting.bytes + waiting.block->allocatedBytes();
    round->shrinks = shrink_blocks.load(std::memory_order_relaxed);
    /// The limits count the blocks of the earlier rounds shrunk, as an insert without rounds that decided to shrink does.
    if (round->shrinks && round->checks_limits)
        shrinkEarlierRoundBlocks(*round);
    round->block_states.assign(blocks.size(), Round::BlockState::Waiting);
    /// The keys stopped: the next blocks go straight into the tables, as they would without a spill threshold, while the round
    /// inserts the blocks that brought the keys.
    round->concurrent = !last && checked && round->keys_stopped && !round->checks_limits && !round->shrinks && round->max_workers > 1
        && state.drops_blocks && !state.limit_reached.load(std::memory_order_relaxed);
    if (round->concurrent)
        state.insert_on_arrival.store(true, std::memory_order_relaxed);
    return round;
}

void HashJoin::insertRoundShare(Round & round, size_t stream)
{
    /// Bounded by the number of workers, not by stream index: any stream may open a round or help it.
    if (round.workers.fetch_add(1, std::memory_order_relaxed) >= round.max_workers)
        return;

    auto & state = *two_phase;
    auto & blocks = round.blocks;
    try
    {
        for (size_t i = round.next_block.fetch_add(1); i < blocks.size() && !round.stop.load(std::memory_order_relaxed);
             i = round.next_block.fetch_add(1))
        {
            if (round.query_status)
                round.query_status->checkTimeLimit();
            fiu_do_on(FailPoints::hash_join_throw_in_round_share, {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in the share of a round");
            });
            auto & waiting = blocks[i];
            auto & stream_state = state.streams[waiting.stream];
            /// The stream stopped at an earlier block, so without rounds it would not have read this one.
            if (waiting.block->block_no > stream_state.joins_up_to)
                continue;
            ClauseInsertResult inserted;
            if (waiting.clause_masks.empty())
            {
                const WaitingKeys keys(waiting);
                inserted = insertClause(
                    0, *waiting.block, keys.columns, keys.null_map, keys.null_map_holder, waiting.join_mask, stream, &waiting.arrived);
            }
            else
            {
                for (size_t clause = 0; clause < waiting.clause_masks.size(); ++clause)
                {
                    const WaitingKeys keys(waiting, clause);
                    const auto clause_inserted = insertClause(
                        clause,
                        *waiting.block,
                        keys.columns,
                        keys.null_map,
                        keys.null_map_holder,
                        waiting.clause_masks[clause],
                        stream,
                        &waiting.arrived);
                    inserted.referenced |= clause_inserted.referenced;
                }
            }
            if (inserted.full)
            {
                round.full.store(true, std::memory_order_relaxed);
                round.stop.store(true, std::memory_order_relaxed);
                return;
            }
            /// Freed or shrunk right after its own insert, as an insert on arrival would do. Its list loses it after the inserts,
            /// because other workers insert blocks of the same list.
            const size_t block_bytes = waiting.block->allocatedBytes();
            const size_t prepared_bytes = waiting.bytes;
            waiting.clearMetadata(*this);
            /// The arena grows during the inserts, and `accountInsertedMapBytes` adds it to `spill_budget`. Read after the metadata
            /// is released: the null map that the insert kept is counted in both until then.
            const bool exhausted = round.checked && spill_budget->exhausted();
            if (inserted.referenced || waiting.partly_inserted)
            {
                round.block_states[i] = Round::BlockState::Kept;
                if (round.shrinks && !waiting.shrunk && !data->build_streams[waiting.stream].shrink_done)
                    shrinkStoredBlock(*waiting.block);
            }
            else
            {
                round.block_states[i] = Round::BlockState::Dropped;
                releaseStoredBlock(*waiting.block, /*joined=*/true);
            }

            if (round.checks_limits)
            {
                round.not_inserted_bytes -= block_bytes + prepared_bytes;
                const auto inserted_bytes = [&]
                {
                    const size_t held = getTotalByteCount();
                    return held > round.not_inserted_bytes ? held - round.not_inserted_bytes : 0;
                };
                size_t total_bytes = inserted_bytes();
                /// Decided after each block, by `shouldShrinkStoredBlocks`: the blocks inserted so far are
                /// shrunk now, the rest of the round at their insert. One worker inserts in order, so the blocks up to `i` are in.
                if (!round.shrinks && shouldShrinkStoredBlocks(total_bytes))
                {
                    shrink_blocks.store(true, std::memory_order_relaxed);
                    round.shrinks = true;
                    shrinkEarlierRoundBlocks(round);
                    for (size_t j = 0; j <= i; ++j)
                        if (round.block_states[j] == Round::BlockState::Kept && !blocks[j].shrunk)
                            shrinkStoredBlock(*blocks[j].block);
                    total_bytes = inserted_bytes();
                }
                updatePeakBuildBytes(total_bytes);
                if (!state.limits.check(getTotalRowCount(), total_bytes, "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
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
                round.full.store(true, std::memory_order_relaxed);
                round.stop.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }
    catch (...)
    {
        round.stop.store(true, std::memory_order_relaxed);
        state.latchFailure();
        throw;
    }
}

void HashJoin::shrinkEarlierRoundBlocks(Round & round)
{
    if (std::exchange(round.earlier_blocks_shrunk, true))
        return;
    for (size_t stream = 0; stream < data->build_streams.size(); ++stream)
    {
        auto & build_stream = data->build_streams[stream];
        if (build_stream.shrink_done)
            continue;
        auto it = build_stream.columns.begin();
        for (size_t n = round.kept_before[stream]; n > 0; --n, ++it)
            shrinkStoredBlock(*it);
    }
}

HashJoin::RoundResult HashJoin::closeRound(Round & round, bool stopped_externally)
{
    endRound(round);
    auto & state = *two_phase;
    /// A failed share leaves the states of the blocks unknown, so the round ends without handing them over.
    if (state.failed.load(std::memory_order_acquire))
        return RoundResult::Full;
    /// A full round hands its waiting blocks over. After a `break` limit the hand-over must not take the blocks that the join
    /// does not read: each stream that has not stopped joins its first block that waits, as the round would have, and none after.
    const bool full = round.full.load(std::memory_order_relaxed) || stopped_externally;
    const bool limit_reached = state.limit_reached.load(std::memory_order_relaxed);
    if (full && limit_reached && state.limit_stops_each_stream)
        for (size_t i = 0; i < round.blocks.size(); ++i)
            if (auto & stream_state = state.streams[round.blocks[i].stream];
                round.block_states[i] == Round::BlockState::Waiting && !stream_state.stopped.load(std::memory_order_relaxed))
                stream_state.stopAt(round.blocks[i].block->block_no);
    /// Dropped blocks were released at their insert: the hand-over or a split must not take them either.
    size_t dropped = 0;
    size_t round_rows = 0;
    size_t dropped_rows = 0;
    for (size_t i = 0; i < round.blocks.size(); ++i)
    {
        auto & waiting = round.blocks[i];
        const size_t rows = waiting.block->selector.size();
        round_rows += rows;
        const bool not_read = round.block_states[i] == Round::BlockState::Waiting
            && (!full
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
        dropped_rows += rows;
        std::lock_guard list_lock(state.streams[waiting.stream].list_mutex);
        data->build_streams[waiting.stream].columns.erase(waiting.block);
    }
    if (full)
    {
        releaseUnconsumedTableReserve();
        if (!stopped_externally && limit_reached && !state.limit_stops_each_stream)
            return RoundResult::Done;
        LOG_DEBUG(log, "{}The keys outgrew the tables of the round, or its inserts outgrew the spill budget", instance_log_id);
        return RoundResult::Full;
    }

    if (round.shrinks)
    {
        shrinkEarlierRoundBlocks(round);
        /// The blocks that arrive from now on are shrunk as they arrive.
        for (auto & build_stream : data->build_streams)
            build_stream.shrink_done = true;
    }
    updatePeakBuildBytes(getTotalByteCount());
    state.keys_after_round = data->tables.front()->keys();
    state.rows_taken.fetch_add(round_rows, std::memory_order_relaxed);
    /// An early round that frees nothing means that the keys keep arriving in new blocks, or that each block brings some of them.
    if (!round.last && !dropped)
        state.keys_stopped_test_off = true;
    /// A round that the keys-stopped test asked for holds the blocks that brought the keys, so it need not drop them.
    const bool enable_insert_on_arrival = !round.last && round.checked && !round.checks_limits
        && !state.limit_reached.load(std::memory_order_relaxed) && state.drops_blocks
        && (round.keys_stopped || dropped_rows * keys_stopped_rows_per_new_key >= round_rows * (keys_stopped_rows_per_new_key - 1));
    /// A concurrent round turned them on at its open, and an insert on arrival may have turned them off since.
    if (!enable_insert_on_arrival)
        releaseUnconsumedTableReserve();
    else if (!round.concurrent)
        state.insert_on_arrival.store(true, std::memory_order_relaxed);
    return RoundResult::Done;
}

}
