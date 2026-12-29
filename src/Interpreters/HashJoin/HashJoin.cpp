#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>
#include <Columns/ColumnIndex.h>
#include <Columns/ColumnsCommon.h>
#include <Core/Block.h>

#include <base/getL2CacheSize.h>
#include <base/scope_guard.h>
#include <base/sanitizer_defs.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/StackTrace.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>


#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/hasNullable.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Interpreters/JoinUtils.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/joinDispatch.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/formatReadable.h>
#include <Common/typeid_cast.h>
#include <Common/iota.h>
#include <Interpreters/IJoin.h>

#include <Interpreters/HashJoin/FindKeys.h>
#include <Interpreters/HashJoin/HashJoinMethods.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/LeftBlockState.h>
#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>
#include <Interpreters/ProcessList.h>

#include <numeric>

#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

namespace ProfileEvents
{
    extern const Event HashJoinSketchKeysMicroseconds;
    extern const Event HashJoinBuildRounds;
    extern const Event HashJoinBuildRoundMicroseconds;
    extern const Event HashJoinBuiltWithParallelLayout;
    extern const Event HashJoinBuiltWithSerialLayout;
    extern const Event JoinRobinHoodSwitchesOnMemoryPressure;
}

namespace CurrentMetrics
{
extern const Metric HashJoinDestroyThreads;
extern const Metric HashJoinDestroyThreadsActive;
extern const Metric HashJoinDestroyThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int NO_SUCH_COLUMN_IN_TABLE;
extern const int INCOMPATIBLE_TYPE_OF_JOIN;
extern const int LOGICAL_ERROR;
extern const int SET_SIZE_LIMIT_EXCEEDED;
extern const int TYPE_MISMATCH;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int INVALID_JOIN_ON_EXPRESSION;
extern const int FAULT_INJECTED;
}

namespace FailPoints
{
extern const char hash_join_throw_after_data_release[];
extern const char hash_join_throw_before_round_block_insert[];
}

size_t getMinBytesForPrefetchInJoin()
{
    /// Enable prefetch once the hash table no longer fits in L2; below that it
    /// is cache resident and prefetching is pure overhead. Cached after first call.
    static const size_t result = getL2CacheSize();
    return result;
}

namespace
{

/// With zero-copy approach we won't copy the source columns, but will store them as they are.
/// This is not beneficial when the whole set of columns is e.g. a single small column.
/// The threshold is the size of one selector index. `ConcurrentHashJoin` chose it because its zero-copy approach stored an index per row.
bool useZeroCopyApproach(const Block & from_block)
{
    constexpr auto threshold = sizeof(IColumn::Selector::value_type);
    const auto & data_types = from_block.getDataTypes();
    return std::accumulate(
              data_types.begin(),
              data_types.end(),
              0u,
              [](size_t sum, const DataTypePtr & type)
              { return sum + (type->haveMaximumSizeOfValue() ? type->getMaximumSizeOfValueInMemory() : threshold + 1); })
        > threshold;
}

/// A round that checks the spill budget sizes each bucket so that the keys the sketch counted fill it to at most this, and a miss
/// of the sketch moves the fill only a little. Preallocated buckets stop above
/// `HashJoinTable::round_max_fill_percent`, which an accurate sketch never reaches.
constexpr double round_target_fill = 0.53;
/// The same for a bucket in the Robin Hood mode, whose limit is 0.9.
constexpr double robin_hood_round_target_fill = 0.8;

/// The keys that a plan counts in each bucket of `table` for `keys` keys. The keys of one bucket vary around their share of
/// `keys`, so the plan allows for 4 standard deviations over it. Only for a map whose buckets a round sizes, see
/// `HashJoinTable::roundBuckets`.
double planBucketKeys(const HashJoinTable & table, size_t keys)
{
    const size_t buckets = table.roundBuckets();
    const double keys_per_bucket = static_cast<double>(keys) / static_cast<double>(buckets);
    return std::max(
        keys_per_bucket + (buckets > 1 ? 4 * std::sqrt(keys_per_bucket) : 0), static_cast<double>(BuildSlots::min_keys_per_bucket));
}

/// The cells of each bucket that a round plans for `keys` keys in `table`, and whether the buckets take the Robin Hood mode for
/// their size, see `planBucketKeys`.
std::pair<size_t, bool> planBucketCells(const HashJoinTable & table, size_t keys)
{
    const double bucket_keys = planBucketKeys(table, keys);
    const size_t cells = std::bit_ceil(static_cast<size_t>(std::ceil(bucket_keys / round_target_fill)));
    /// Like `HashTableGrowerWithPrecalculationAndRobinHood::set`, by the size in the plain mode, so the Robin Hood size can be
    /// below `robin_hood_min_buffer_size`.
    if (table.robinHoodBucket(cells))
        return {std::bit_ceil(static_cast<size_t>(std::ceil(bucket_keys / robin_hood_round_target_fill))), true};
    return {cells, false};
}

/// The cells that each bucket of `table` grows to in a round that leaves it unsized, while the keys of `planBucketKeys` come,
/// see `HashJoinTable::grownBucketCells`. A bucket that ends in the Robin Hood mode gets the size of `planBucketCells`.
size_t planGrownBucketCells(const HashJoinTable & table, size_t keys)
{
    if (const size_t cells = table.grownBucketCells(static_cast<size_t>(std::ceil(planBucketKeys(table, keys)))))
        return cells;
    return planBucketCells(table, keys).first;
}

/// `tryFreeByEarlyRound` skips a scheduler request if too few rows repeat.
constexpr size_t new_key_rate_check_rows_per_new_key = 16;

QueryStatusPtr currentQueryStatus()
{
    auto context = CurrentThread::tryGetQueryContext();
    return context ? context->getProcessListElement() : nullptr;
}

/// Only nonempty string contents are copied. Offsets and the `ASOF` time stay in the block.
size_t keyColumnBytes(const IColumn & key)
{
    if (const auto * strings = typeid_cast<const ColumnString *>(&key))
        return strings->getChars().size();
    return key.byteSize();
}

RobinHoodMode robinHoodMode(const TableJoin & table_join)
{
    if (table_join.enableRobinHoodHashForJoins())
        return RobinHoodMode::Always;
    return table_join.enableRobinHoodHashUnderMemoryPressure() ? RobinHoodMode::OnMemoryPressure : RobinHoodMode::Never;
}

Block filterColumnsPresentInSampleBlock(const Block & block, const Block & sample_block)
{
    Block filtered_block;
    for (const auto & sample_column : sample_block.getColumnsWithTypeAndName())
        filtered_block.insert(block.getByName(sample_column.name));
    return filtered_block;
}

std::pair<Columns, Columns> extractRowStoreColumns(const Block & block, const ColumnAccessIndexes & access_indexes)
{
    Columns row_store_columns;
    Columns remaining_columns;
    for (size_t i = 0; i < block.columns(); ++i)
    {
        const auto & column = block.getByPosition(i);
        if (access_indexes[i].type == ColumnAccessIndex::Type::RowStore)
            row_store_columns.push_back(column.column);
        else
            remaining_columns.push_back(column.column);
    }

    return {row_store_columns, remaining_columns};
}

Columns materializeStoredBlock(StoredBlock & stored_block, const ColumnAccessIndexes & access_indexes)
{
    if (access_indexes.empty())
        return std::move(stored_block.columns);

    MutableColumns row_store_columns;
    if (stored_block.hasRowStore())
        row_store_columns = stored_block.row_store->scatterRows(0, stored_block.blockRows());

    Columns result(access_indexes.size());
    for (size_t i = 0; i < access_indexes.size(); ++i)
    {
        const auto & access_index = access_indexes[i];
        if (access_index.type == ColumnAccessIndex::Type::RowStore)
            result[i] = std::move(row_store_columns[access_index.index]);
        else
            result[i] = std::move(stored_block.columns[access_index.index]);
    }
    return result;
}

}

/// The workload limit here accounts only for this query. The scheduler admits concurrent reservations.
size_t HashJoin::getQueryRoom()
{
    size_t room = static_cast<size_t>(getCurrentQueryAvailableMemory().value_or(std::numeric_limits<UInt64>::max()));
    const auto query = currentQueryStatus();
    if (const MemoryReservation * reservation = query ? query->getMemoryReservation() : nullptr)
        room = std::min(room, reservation->getHardLimitRoom(query->getMemoryTracker()->get()));
    return room;
}

static HashJoin::Type chooseMethod(const ColumnRawPtrs & key_columns, Sizes & key_sizes);
static std::optional<HashJoin::Type> tryGetLowCardinalityMethod(const ColumnPtr & column);

/// A multi-disjunct (OR) join shares a single key type across all disjuncts. When the disjuncts
/// pick different packed fixed-key maps (e.g. keys32 for a (UInt16, UInt16) clause and keys64 for a
/// (UInt32, UInt32) clause), use the widest packed map that can hold all of them instead of
/// downgrading the whole join to the generic `hashed` map: a narrower packing always fits into a
/// wider fixed-key map. Only genuinely different key kinds fall back to `hashed`.
static HashJoin::Type mergeJoinMethods(HashJoin::Type lhs, HashJoin::Type rhs)
{
    using Type = HashJoin::Type;

    /// Rank within a packing family (single-level and two-level are ranked separately); 0 = not a
    /// packed fixed-key map. Within one join all disjuncts are the same level, so two packed types
    /// being merged always belong to the same family.
    auto packed_rank = [](Type type) -> int
    {
        switch (type)
        {
            case Type::keys32: case Type::two_level_keys32:   return 1;
            case Type::keys64: case Type::two_level_keys64:   return 2;
            case Type::keys128: case Type::two_level_keys128: return 3;
            case Type::keys256: case Type::two_level_keys256: return 4;
            default:                                          return 0;
        }
    };

    const int lhs_rank = packed_rank(lhs);
    const int rhs_rank = packed_rank(rhs);
    if (lhs_rank != 0 && rhs_rank != 0)
        return lhs_rank >= rhs_rank ? lhs : rhs;

    return Type::hashed;
}

/// The right columns a join with several disjuncts adds to the result. Every right key is read to build
/// the maps, but only the keys the query asks for belong in the result; `requiredRightKeys` says which
/// those are - the planner fills it in `setUsedColumns`, `TreeRewriter` in `addJoinedColumn`.
static Block rightColumnsToAddWithSeveralDisjuncts(const TableJoin & table_join, const Block & right_columns)
{
    NameSet key_names;
    for (const auto & clause : table_join.getClauses())
        key_names.insert(clause.key_names_right.begin(), clause.key_names_right.end());

    const NameSet required_keys = table_join.requiredRightKeys();

    Block columns_to_add;
    for (const auto & column : right_columns)
    {
        if (!key_names.contains(column.name) || required_keys.contains(column.name))
            columns_to_add.insert(column);
    }
    return columns_to_add;
}

/// The queue owns the keys. The stored block survives until neither the maps nor replay need it.
struct HashJoin::WaitingBlock
{
    StoredBlocksList::iterator stored;
    VectorWithMemoryTracking<JoinOnKeyColumns> clauses;
    UInt32 input_stream;
    /// A partial insert can leave a reference even when the block must still be replayed.
    bool referenced = false;
    /// A block shrunk at store or insert needs no second copy at close.
    bool shrunk = false;
    /// What the key columns and masks hold beyond the stored columns.
    size_t bytes = 0;

    [[nodiscard]] size_t bytesBeyondStoredBlock() const
    {
        size_t res = 0;
        UnorderedSetWithMemoryTracking<const IColumn *> seen;
        const bool one_key = clauses.size() == 1 && clauses.front().key_columns.size() == 1
            && !clauses.front().join_mask_column.getColumn();
        const auto count = [&](const ColumnPtr & column)
        {
            if (column && !std::ranges::contains(stored->columns, column) && (one_key || seen.insert(column.get()).second))
                res += column->allocatedBytes();
        };
        for (const auto & keys : clauses)
        {
            for (const auto & column : keys.materialized_keys_holder)
                count(column);
            /// A single nullable column already pays for its map. Combining several maps allocates a new one.
            if (keys.null_map_holder && !containsNullMap(keys.materialized_keys_holder, keys.null_map_holder.get()))
                count(keys.null_map_holder);
            /// A `Nullable(UInt8)` with no nulls can lend its nested column to the mask.
            const auto & mask = keys.join_mask_column.getColumn();
            const auto nested = [](const ColumnPtr & value) { return removeNullable(value); };
            if (mask && !std::ranges::contains(stored->columns, mask, nested)
                && !std::ranges::contains(keys.materialized_keys_holder, mask, nested))
                count(mask);
        }
        return res;
    }
};

/// A round borrows the frozen queue. The owner changes phase under the exclusive lock. Workers hold it shared.
struct HashJoin::BuildRound
{
    explicit BuildRound(RightTableData & data_) : data(data_) {}

    RightTableData & data;
    const size_t before = data.tableBytes();
    /// Tables and arenas share a single charge until the workers leave.
    size_t reserved_bytes = 0;
    std::atomic<size_t> next_block = 0;
    std::atomic<size_t> workers = 0;
    size_t max_workers = 1;
    bool checked = false;
    /// For the time limit of the query, checked before each block, and for the workload of `reserved_growth`.
    QueryStatusPtr query_status = currentQueryStatus();
    /// Outstanding workload reservation. Workers return the bytes the query tracker has taken over.
    size_t reserved_growth = 0;
    bool check_room = false;
    std::mutex arena_mutex;
    size_t arena_left = 0;
    /// Query memory left after accounting for all planned tables, flags and temporary buffers.
    size_t spare = 0;
    /// The timer covers planning and insertion, including a refused round.
    std::optional<ProfileEventTimeIncrement<Microseconds>> timer;

    /// Charge the join first. A workload refusal or exception gives that charge back.
    bool tryReserve(size_t bytes, size_t peak, size_t keep_free = 0)
    {
        if (data.budget->isUnlimited())
            return true;
        if (!checked)
            data.budget->acquireUnchecked(bytes);
        else if (!data.budget->tryAcquire(bytes, keep_free))
            return false;

        bool accepted = false;
        SCOPE_EXIT({
            if (!accepted)
                data.budget->release(bytes);
        });
        if (auto * reservation = peak && query_status ? query_status->getMemoryReservation() : nullptr)
        {
            if (reservation->tryReserveGrowth(query_status->getMemoryTracker(), static_cast<ResourceCost>(peak)))
                reserved_growth += peak;
            else if (check_room)
                return false;
        }
        accepted = true;
        return true;
    }

    bool tryAcquireArena(size_t bytes)
    {
        if (check_room)
        {
            CurrentThread::flushUntrackedMemory();
            const size_t room = getQueryRoom();
            if (bytes > room - std::min(room, data.flag_bytes))
                return false;
        }
        std::lock_guard lock(arena_mutex);
        /// Only the part beyond the forecast needs a new reservation.
        const size_t covered = std::min(bytes, arena_left);
        if (const size_t extra = bytes - covered)
        {
            if ((check_room && extra > spare) || !tryReserve(extra, check_room ? extra : 0))
                return false;
            if (check_room)
                spare -= extra;
            reserved_bytes += extra;
        }
        arena_left -= covered;
        return true;
    }

    ~BuildRound()
    {
        /// Even a partial insert into a persistent `Join` can leave a larger table.
        const size_t growth = data.tableBytes() - before;
        chassert(!checked || growth <= reserved_bytes);
        data.total_bytes.fetch_add(growth, std::memory_order_relaxed);
        data.budget->settle(reserved_bytes, growth);
        /// A query that has already released its reservation released the growth with it.
        if (reserved_growth)
            if (MemoryReservation * reservation = query_status->getMemoryReservation())
                reservation->releaseGrowth(query_status->getMemoryTracker(), static_cast<ResourceCost>(reserved_growth));
    }
};

struct HashJoin::DelayedBuild
{
    enum class Stage : uint32_t
    {
        Storing,
        Opening,
        EarlyRound,
        LastRound,
        Done,
    };

    /// The thresholds for an early round on repeated keys. A round forced by a size limit can run sooner.
    static constexpr size_t min_waiting_rows_for_round = 1 << 20;
    static constexpr size_t min_rows_per_key_for_round = 4;

    explicit DelayedBuild(size_t num_streams) : sketches(num_streams), stopped_streams(num_streams) {}

    /// Stores and lookups share this lock. A single early worker keeps it exclusively.
    /// One stream claims `Opening` before queuing for the exclusive lock. The other streams join as readers.
    SharedMutex mutex;
    /// Serialize registration, saving null maps during insertion and claiming blocks for replay.
    /// Prepare the keys and materialize replay blocks outside this lock.
    std::mutex publish_mutex;
    VectorWithMemoryTracking<WaitingBlock> waiting;
    /// Each stream prepares its own next sketch. A refresh snapshots the pointers and counts together.
    VectorWithMemoryTracking<std::shared_ptr<const JoinKeySketch>> sketches;
    /// A `break` stops the streams whose blocks the round took.
    VectorWithMemoryTracking<std::atomic<bool>> stopped_streams;
    std::atomic<Stage> stage = Stage::Storing;
    /// Set on cancellation or a failed insert. Only a persistent `Join` table can resume after a failed insert.
    std::atomic<bool> stop = false;
    /// A refused or interrupted round leaves the remaining blocks for a split or a switch.
    std::atomic<bool> round_refused = false;
    std::optional<BuildRound> round;

    bool stopped() const
    {
        return stop.load(std::memory_order_relaxed) || round_refused.load(std::memory_order_relaxed);
    }

    /// The waiting counts include all streams until `openRound` finishes planning.
    std::atomic<size_t> finished_streams = 0;
    std::atomic<size_t> waiting_rows = 0;
    std::atomic<size_t> rows_at_refresh = 0;
    /// Written by the refresher under `refresh_mutex`, read by `openRound` under the exclusive lock.
    RoundPlan last_plan;
    /// Count all rows processed, including duplicates discarded before storage.
    std::atomic<size_t> rows_taken = 0;
    /// Estimated nodes through the last completed round.
    size_t list_nodes = 0;
    /// Claimed by the store that refreshes the estimate. The other stores go on meanwhile, up to a bound on the rows they add, see
    /// `tryAddBlockToJoin`.
    std::mutex refresh_mutex;

    std::atomic<size_t> estimated_keys = 0;
    /// Normal round estimate for `max_bytes_in_join`, `JoinSwitcher` and `GraceHashJoin`.
    std::atomic<size_t> estimated_next_round_bytes = 0;
    /// Leave room for the smallest candidate when admitting a block. Charge it once when the round opens.
    std::atomic<size_t> estimated_min_next_round_bytes = 0;
    /// Unpacked string keys are copied to the arena once, on insertion of a new key.
    size_t waiting_key_bytes = 0;
    bool copies_keys_to_arena = false;
    /// A size limit, an admission refusal or pressure from waiting columns can force a round.
    std::atomic<bool> round_requested = false;
    /// Set once a block came with the limits of the join to check.
    std::atomic<bool> checks_join_size_limits = false;
    /// Set by the first round to reach a `break` limit. That round stops its participating streams.
    /// Only `insertStorageJoinBlock` clears it.
    std::atomic<bool> limit_reached = false;
    /// Each absent stream processes its next block and then stops. A `grace_hash` bucket sets this to false to stop all streams together.
    bool limit_stops_each_stream = true;

    /// Once admitted, the blocks are in the current round and must not count towards the next one.
    void resetWaitingCounters()
    {
        rows_taken.fetch_add(waiting_rows.exchange(0, std::memory_order_relaxed), std::memory_order_relaxed);
        rows_at_refresh.store(0, std::memory_order_relaxed);
        estimated_next_round_bytes.store(0, std::memory_order_relaxed);
        estimated_min_next_round_bytes.store(0, std::memory_order_relaxed);
        waiting_key_bytes = 0;
        round_requested.store(false, std::memory_order_relaxed);
    }
};

/// A float key also matches a left key with the other sign of zero, so it is read from the right row. The other keys move
/// with it to keep the key order that `MergeJoin` emits, which `JoinSwitcher` can switch to.
static void moveKeysThatCannotBeRestoredFromLeft(
    const TableJoin & table_join,
    const Block & right_table_keys,
    Block & required_right_keys,
    std::vector<String> & required_right_keys_sources,
    Block & columns_to_add)
{
    const auto & key_names_right = table_join.getOnlyClause().key_names_right;
    const bool is_asof = table_join.strictness() == JoinStrictness::Asof;
    const auto is_asof_key = [&](const String & name) { return is_asof && name == key_names_right.back(); };

    if (!std::ranges::any_of(
            required_right_keys, [&](const auto & key) { return !is_asof_key(key.name) && hasTypeThatCanContainFloat(key.type); }))
        return;

    Block restorable_keys;
    std::vector<String> restorable_keys_sources;
    for (size_t i = 0; i < required_right_keys.columns(); ++i)
    {
        const auto & key = required_right_keys.getByPosition(i);
        if (is_asof_key(key.name))
        {
            restorable_keys.insert(key);
            restorable_keys_sources.push_back(required_right_keys_sources[i]);
        }
        else if (!columns_to_add.has(key.name))
            columns_to_add.insert(right_table_keys.getByName(key.name));
    }

    required_right_keys = std::move(restorable_keys);
    required_right_keys_sources = std::move(restorable_keys_sources);
}
HashJoin::HashJoin(
    std::shared_ptr<TableJoin> table_join_,
    SharedHeader right_sample_block_,
    bool any_take_last_row_,
    const String & instance_id_,
    HashJoinBuildLayout build_layout_,
    const HashJoinStatsCollectingParams & stats_collecting_params_,
    const HashJoinBuildPolicy & policy)
    : table_join(table_join_)
    , kind(table_join->kind())
    , strictness(table_join->strictness())
    , any_take_last_row(any_take_last_row_)
    , instance_id(instance_id_)
    , build_layout(build_layout_)
    , build_owner(policy.owner)
    , asof_inequality(table_join->getAsofInequality())
    , data(std::make_shared<RightTableData>(build_layout, policy.budget))
    , right_sample_block(*right_sample_block_)
    , max_joined_block_rows(table_join->maxJoinedBlockRows())
    , max_joined_block_bytes(table_join->maxJoinedBlockBytes())
    , joined_block_split_single_row(table_join->joinedBlockAllowSplitSingleRow())
    , enable_lazy_columns_replication(table_join->enableColumnsLazyReplication())
    , enable_prefetch(table_join->enableSoftwarePrefetchInJoin())
    , stats_collecting_params(stats_collecting_params_)
    , instance_log_id(!instance_id_.empty() ? "(" + instance_id_ + ") " : "")
    , log(getLogger("HashJoin"))
    , delayed(std::make_unique<DelayedBuild>(data->num_build_streams))
{
    if (isCrossOrComma(kind))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot execute {}", kind);

    if (table_join->getClauses().empty() || table_join->isJoinWithConstant())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot execute JOIN without keys or with constant keys");

    if (joined_block_split_single_row && max_joined_block_rows == 0)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Setting `joined_block_split_single_row` is set to true, but `max_joined_block_size_rows` is 0 (no limit). "
            "Set max_joined_block_size_rows > 0 or use `max_joined_block_size_bytes` with default `max_joined_block_size_rows` (by default equals to block size).");
    }

    for (auto & column : right_sample_block)
    {
        if (!column.column)
            column.column = column.type->createColumn();
    }

    validateAdditionalFilterExpression(table_join->getMixedJoinExpression());

    used_flags = std::make_unique<JoinStuff::JoinUsedFlags>();

    if (table_join->collectAnalyzeStats())
        matched_rows_stats = std::make_unique<MatchedRowsStats>(kind, strictness, table_join->analyzeMode());

    if (table_join->oneDisjunct())
    {
        const auto & key_names_right = table_join->getOnlyClause().key_names_right;
        JoinCommon::splitAdditionalColumns(key_names_right, right_sample_block, right_table_keys, sample_block_with_columns_to_add);
        required_right_keys = table_join->getRequiredRightKeys(right_table_keys, required_right_keys_sources);
        /// The blocks of a `Join` engine table do not keep the keys of an INNER or LEFT join.
        if (!table_join->getStorageJoin())
            moveKeysThatCannotBeRestoredFromLeft(
                *table_join, right_table_keys, required_right_keys, required_right_keys_sources, sample_block_with_columns_to_add);
    }
    else
    {
        /// With several disjuncts a right key can differ from the left key it matched - the match may
        /// have come from another clause - so it cannot be restored from the left column the way
        /// `required_right_keys` does it, and a key the query asks for stays a column the join adds.
        /// The keys nobody asks for are needed to build the maps and for nothing else.
        right_table_keys = materializeBlock(right_sample_block);
        sample_block_with_columns_to_add = rightColumnsToAddWithSeveralDisjuncts(*table_join, right_table_keys);
    }

    /// Detect a single non-nullable LowCardinality key before the keys are materialized below, so it
    /// can use a dictionary-aware map. Restricted to a single disjunct and non-two-level maps for now.
    std::optional<Type> low_cardinality_method;
    if (table_join->oneDisjunct() && !build_layout.two_level && strictness != JoinStrictness::Asof)
    {
        const auto & only_clause_key_names = table_join->getOnlyClause().key_names_right;
        if (only_clause_key_names.size() == 1)
            low_cardinality_method = tryGetLowCardinalityMethod(right_table_keys.getByName(only_clause_key_names[0]).column);
    }

    materializeBlockInplace(right_table_keys);
    initRightBlockStructure(data->sample_block);
    data->sample_block = prepareRightBlock(data->sample_block, data->sample_block);

    if (!table_join->isRowStoreEnabled() || data->sample_block.columns() == 0)
        data->row_store_state = RowStoreState::Disabled;

    JoinCommon::createMissedColumns(sample_block_with_columns_to_add);

    size_t disjuncts_num = table_join->getClauses().size();
    /// Publish the row store layout before any `FillingRightJoinSide` thread can call `addBlockToJoin`.
    initRowStore(data->sample_block);
    std::vector<Sizes> key_sizes;
    key_sizes.reserve(disjuncts_num);

    std::optional<Type> selected_join_method;
    auto set_join_method = [&](Type current_join_method)
    {
        if (!selected_join_method)
            selected_join_method = current_join_method;
        else if (*selected_join_method != current_join_method)
            selected_join_method = mergeJoinMethods(*selected_join_method, current_join_method);
    };

    for (const auto & clause : table_join->getClauses())
    {
        const auto & key_names_right = clause.key_names_right;
        ColumnRawPtrs key_columns = JoinCommon::extractKeysForJoin(right_table_keys, key_names_right);

        if (strictness == JoinStrictness::Asof)
        {
            chassert(disjuncts_num == 1);

            /// @note ASOF JOIN is not INNER. It's better avoid use of 'INNER ASOF' combination in messages.
            /// In fact INNER means 'LEFT SEMI ASOF' while LEFT means 'LEFT OUTER ASOF'.
            if (!isLeft(kind) && !isInner(kind))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Wrong ASOF JOIN type. Only ASOF and LEFT ASOF joins are supported");

            if (key_columns.size() <= 1)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ASOF join with hash algorithm needs at least one equi-join column");

            size_t asof_size = 0;
            asof_type = SortedLookupVectorBase::getTypeSize(*key_columns.back(), asof_size);
            key_columns.pop_back();

            /// The inequality uses the sorted list. Only the equality columns form the hash key.
            selected_join_method = chooseMethod(key_columns, key_sizes.emplace_back());
        }
        else
        {
            /// Choose data structure to use for JOIN.
            auto current_join_method = chooseMethod(key_columns, key_sizes.emplace_back());
            if (low_cardinality_method)
            {
                current_join_method = *low_cardinality_method;
                LOG_TRACE(log, "Using a dictionary-aware hash map for the single LowCardinality join key");
            }
            set_join_method(current_join_method);
        }
    }

    if (!selected_join_method)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot choose JOIN method without keys");

    use_set_maps = canUseSetMaps();
    if (table_join->enablePackedStringKeysInHashJoin() && *selected_join_method == Type::key_string)
    {
        selected_join_method = Type::key_packed_string;
        LOG_TRACE(log, "{}Using packed keys for the single String join key", instance_log_id);
    }

    delayed->limit_stops_each_stream = build_owner != HashJoinBuildPolicy::Owner::Grace || !policy.budget;

    const auto maps_kind = getMapsKind();
    /// Multiple clauses and mixed right-side predicates can match different rows of one cell.
    use_row_flags = !table_join->oneDisjunct() || (table_join->getMixedJoinExpression() && isRightOrFull(kind));
    dispatchJoinShape(kind, strictness, maps_kind, [this]<JoinKind k, JoinStrictness s, typename Maps>()
    {
        used_flags->need_flags = MapGetter<k, s, mapsKindOf<Maps>()>::flagged;
    });
    data->tables.reserve(disjuncts_num);
    for (auto & clause_key_sizes : key_sizes)
    {
        data->tables.push_back(
            std::make_unique<HashJoinTable>(
                *selected_join_method,
                std::move(clause_key_sizes),
                kind,
                strictness,
                maps_kind,
                build_layout,
                robinHoodMode(*table_join),
                data->growth_budget));
    }
    chassert(std::ranges::all_of(data->tables, [&](const auto & table) { return table->type() == keyType(); }));

    LOG_TRACE(log, "{}Join hash table type: {}", instance_log_id, keyType());
    LOG_TEST(
        log,
        "{}Keys: {}, datatype: {}, kind: {}, strictness: {}, right header: {}",
        instance_log_id,
        TableJoin::formatClauses(table_join->getClauses(), true),
        keyType(),
        kind,
        strictness,
        right_sample_block.dumpStructure());

    if (use_set_maps)
        LOG_TRACE(log, "Using key-only hash tables: the join never reads a right row");

    /// Account for the initial buffers of the empty tables.
    data->setTotalBytes(countMapBytes());
    delayed->copies_keys_to_arena = data->tables.front()->dispatchType([]<Type type>()
    {
        return join_map_copies_key<JoinMapOf<type, MapsSet>>;
    });

    if (table_join->getMixedJoinExpression())
    {
        const auto & required_cols = table_join->getMixedJoinExpression()->getRequiredColumnsWithTypes();
        size_t pos = 0;
        for (const auto & input : required_cols)
        {
            if (data->sample_block.has(input.name))
            {
                /// `buildAdditionalFilter` creates the column for this input from `input.type` and fills
                /// it from the stored right blocks, so resolving the input by name alone is not enough:
                /// a same-named column of a different type would be read through a mismatched
                /// `IColumn` interface. Fail here instead, where both types are still known.
                const auto & stored = data->sample_block.getByName(input.name);
                if (!stored.type->equals(*input.type))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Column {} required by the mixed JOIN ON condition has type {}, "
                        "but the stored right column of that name has type {}",
                        input.name,
                        input.type->getName(),
                        stored.type->getName());

                additional_filter_required_rhs_pos.emplace_back(
                    pos,
                    data->sample_block.getPositionByName(input.name));
            }
            ++pos;
        }
    }

    /// The thread passes allocations to the query only past `max_untracked_memory`, so the small allocations of the
    /// tables may not be charged yet. Flush them so the query's limit applies now.
    CurrentThread::flushUntrackedMemory();
    CurrentMemoryTracker::check();
}

static HashJoin::Type chooseMethod(const ColumnRawPtrs & key_columns, Sizes & key_sizes)
{
    using Type = HashJoin::Type;

    size_t keys_size = key_columns.size();

    if (keys_size == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot choose JOIN method without keys");

    bool all_fixed = true;
    size_t keys_bytes = 0;
    key_sizes.resize(keys_size);
    for (size_t j = 0; j < keys_size; ++j)
    {
        if (!key_columns[j]->isFixedAndContiguous())
        {
            all_fixed = false;
            break;
        }
        key_sizes[j] = key_columns[j]->sizeOfValueIfFixed();
        keys_bytes += key_sizes[j];
    }

    /// If there is one numeric key that fits in 64 bits
    if (keys_size == 1 && key_columns[0]->isNumeric())
    {
        size_t size_of_field = key_columns[0]->sizeOfValueIfFixed();
        /// The loop above bails out before assigning `key_sizes` for a `LowCardinality` column.
        key_sizes[0] = size_of_field;
        if (size_of_field == 1)
            return Type::key8;
        if (size_of_field == 2)
            return Type::key16;
        if (size_of_field == 4)
            return Type::key32;
        if (size_of_field == 8)
            return Type::key64;
        if (size_of_field == 16)
            return Type::keys128;
        if (size_of_field == 32)
            return Type::keys256;
        /// The 512-bit numbers have no method of their own.
        if (size_of_field == 64)
            return Type::hashed;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Numeric column has sizeOfField not in 1, 2, 4, 8, 16, 32, 64.");
    }

    /// If the keys fit in N bits, we will use a hash table for N-bit-packed keys
    if (all_fixed && keys_bytes <= 4)
        return Type::keys32;
    if (all_fixed && keys_bytes <= 8)
        return Type::keys64;
    if (all_fixed && keys_bytes <= 16)
        return Type::keys128;
    if (all_fixed && keys_bytes <= HashJoin::max_packed_keys_bytes)
        return Type::keys256;

    /// If there is single string key, use hash table of it's values.
    if (keys_size == 1)
    {
        auto is_string_column = [](const IColumn * column_ptr) -> bool
        {
            if (const auto * lc_column_ptr = typeid_cast<const ColumnLowCardinality *>(column_ptr))
                return typeid_cast<const ColumnString *>(lc_column_ptr->getDictionary().getNestedColumn().get());
            return typeid_cast<const ColumnString *>(column_ptr);
        };

        const auto * key_column = key_columns[0];
        if (is_string_column(key_column)
            || (isColumnConst(*key_column) && is_string_column(assert_cast<const ColumnConst *>(key_column)->getDataColumnPtr().get())))
            return Type::key_string;
    }

    if (keys_size == 1 && typeid_cast<const ColumnFixedString *>(key_columns[0]))
        return Type::key_fixed_string;

    /// Otherwise, will use set of cryptographic hashes of unambiguously serialized values.
    return Type::hashed;
}

/// If the column is a single non-nullable LowCardinality key, return the dictionary-aware map type
/// to use for it. LowCardinality(Nullable(T)) and wide numeric dictionaries fall back to the regular
/// (materialized) path. Mirrors the single-LowCardinality branch of AggregatedDataVariants::chooseMethod.
static std::optional<HashJoin::Type> tryGetLowCardinalityMethod(const ColumnPtr & column)
{
    using Type = HashJoin::Type;

    const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(column.get());
    if (!low_cardinality_column)
        return {};

    if (low_cardinality_column->getDictionary().nestedColumnIsNullable())
        return {};

    const auto * nested = low_cardinality_column->getDictionary().getNestedNotNullableColumn().get();

    /// Numeric keys are intentionally not routed here. A materialized numeric key uses the key* maps,
    /// which (with `enable_join_fixed_hash_table_conversion`) convert a dense small range to a
    /// `range*_key*` FixedHashMap after build and can publish the shared fixed-hash-table runtime
    /// filter; the dictionary-aware map skips both for no measurable gain. The benefit of the
    /// dictionary-aware map is concentrated on variable-length string keys.
    if (typeid_cast<const ColumnString *>(nested))
        return Type::low_cardinality_key_string;
    if (typeid_cast<const ColumnFixedString *>(nested))
        return Type::low_cardinality_key_fixed_string;

    return {};
}

bool HashJoin::preferUseMapsAll() const
{
    /// RIGHT ANTI emits every row of an unmatched key, except for `EXCEPT DISTINCT`, which emits one.
    const bool right_anti_emits_all_rows = kind == JoinKind::Right && strictness == JoinStrictness::Anti
        && table_join->setOperation() != JoinSetOperation::ExceptDistinct;

    return all_join_was_promoted_to_right_any // It means that we built hash tables for ALL strictness, but upon finishing found out that we can switch to RIGHT ANY.
                                              // In this case we still have to use ALL maps.
        || table_join->getMixedJoinExpression() != nullptr
        || right_anti_emits_all_rows;
}

/// A set map answers whether a key is present and nothing else, so it fits exactly those joins whose
/// result can never contain a value taken from a right row.
bool HashJoin::canUseSetMaps() const
{
    if (!table_join->enableJoinKeyOnlyHashTables())
        return false;

    /// A mixed join expression is evaluated against the right rows themselves.
    if (preferUseMapsAll() || table_join->getMixedJoinExpression())
        return false;

    /// `StorageJoin` reads its rows back out of the maps, both to `SELECT` from the table and for
    /// `joinGet`.
    if (table_join->isSpecialStorage())
        return false;

    /// INNER ANY emits one left row per key, so it needs only the keys when no right column is selected. With several
    /// disjuncts two left rows can reach the same right row through different keys, so the join marks the row itself.
    if (kind == JoinKind::Inner && strictness == JoinStrictness::Any)
        return table_join->oneDisjunct() && sample_block_with_columns_to_add.columns() == 0;

    if (kind != JoinKind::Left)
        return false;

    /// LEFT ANTI emits a left row only when its key is missing, and fills the right columns with
    /// defaults, so no right row is ever read whatever is selected from the right side.
    if (strictness == JoinStrictness::Anti)
        return true;

    /// LEFT SEMI emits the matched left row alone, so it qualifies when nothing of the right side
    /// besides the join keys - which are taken from the left row - is selected.
    return strictness == JoinStrictness::Semi && sample_block_with_columns_to_add.columns() == 0;
}

void HashJoin::dropRightBlocksKeptForAnotherAlgorithm()
{
    if (!use_set_maps)
        return;

    chassert(data->nullmaps.empty());
    doDebugAsserts();
    for (auto & stored_columns : data->blocks)
    {
        data->releaseBytes(stored_columns.allocatedBytes());
        /// No cell refers to the block, but null the index entry anyway, so that a stale reference
        /// trips the chassert in `StoredColumnsIndex::at` rather than reading freed memory.
        data->stored_columns_index->clearEntry(stored_columns.block_no);
    }
    data->blocks.clear();
    doDebugAsserts();
}

JoinMapsKind HashJoin::getMapsKind() const
{
    if (preferUseMapsAll())
        return JoinMapsKind::All;
    if (use_set_maps)
        return JoinMapsKind::Set;
    return JoinMapsKind::Default;
}

HashJoin::Type HashJoin::keyType() const
{
    return data->tables.front()->type();
}

bool HashJoin::alwaysReturnsEmptySet() const
{
    return isEmptyForEmptyRightSide(getKind(), getStrictness()) && data->rows_to_join == 0;
}

size_t HashJoin::getTotalRowCount() const
{
    return data->keys();
}

size_t HashJoin::RightTableData::tableBytes() const
{
    size_t bytes = 0;
    for (const auto & table : tables)
        bytes += table->bufferBytes();
    for (const auto & arena : arenas)
        bytes += arena->allocatedBytes();
    return bytes;
}

/// On a switch only the stored blocks go to the next join. Count what we discard.
size_t HashJoin::countMapBytes() const
{
    size_t bytes = data->tableBytes();
    for (const auto & map : data->nullmaps)
        bytes += map.column->allocatedBytes();
    return bytes;
}

size_t HashJoin::countRetainedBytes() const
{
    size_t bytes = countMapBytes() + data->waiting_bytes.load(std::memory_order_relaxed);
    for (const auto & block : data->blocks)
        bytes += block.allocatedBytes();
    return bytes;
}

void HashJoin::doDebugAsserts() const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    if (build_layout.num_build_streams > 1 && !build_phase_finished)
        return;
    const size_t expected = countRetainedBytes();
    if (getTotalByteCount() != expected)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash join accounts for {} bytes but holds {}", getTotalByteCount(), expected);
#endif
}

size_t HashJoin::getTotalByteCount() const
{
    return data->total_bytes.load(std::memory_order_relaxed);
}

size_t HashJoin::bytesAtSwitch() const
{
    /// Shared null maps count once. Flags count only after allocation.
    return getTotalByteCount() - data->shared_nullmap_bytes
        + used_flags->per_offset_flags.size() + used_flags->row_offsets.size() * sizeof(size_t);
}

void HashJoin::setTotals(const Block & block)
{
    if (block.empty())
        return;

    IJoin::setTotals(block);
}

StepAnalysisReport HashJoin::getAnalysisReport() const
{
    StepAnalysisReport report;

    if (matched_rows_stats)
    {
        UInt64 right_rows_total = getRightTableRowCount();
        report = buildMatchedRowsReport({
            .left_rows = matched_rows_stats->getInputLeft(),
            .matched_left = matched_rows_stats->getMatchedLeft(),
            .right_rows = right_rows_total,
            .matched_right = matched_rows_stats->getMatchedRight(right_rows_total)});
    }
    else
    {
        MetricList right_metrics;
        right_metrics.emplace_back(MetricKey::Rows, getRightTableRowCount());
        report.push_back({MetricGroupKey::Right, std::move(right_metrics)});
    }

    MetricList hash_table_metrics;
    hash_table_metrics.emplace_back(MetricKey::UniqueKeys, getTotalRowCount());
    hash_table_metrics.emplace_back(MetricKey::Memory, getPeakBuildBytes());
    report.push_back({MetricGroupKey::HashTable, std::move(hash_table_metrics)});

    return report;
}

bool HashJoin::canRemoveColumnsFromLeftBlock(const TableJoin & table_join)
{
    /// `auto` may switch HashJoin -> MergeJoin (which keeps all left columns), so pruning would
    /// desync block structure; keep `grace_hash` conservative too. A spill threshold alone only
    /// switches HashJoin -> GraceHashJoin (same result path), so it must not disable pruning.
    const bool keep_left_columns = table_join.isEnabledAlgorithm(JoinAlgorithm::AUTO)
        || table_join.isEnabledAlgorithm(JoinAlgorithm::GRACE_HASH);
    return !table_join.hasUsing() && !keep_left_columns && table_join.strictness() != JoinStrictness::RightAny;
}

bool HashJoin::canRemoveColumnsFromLeftBlock() const
{
    return canRemoveColumnsFromLeftBlock(*table_join);
}

void HashJoin::initRightBlockStructure(Block & saved_block_sample)
{
    /// A switch can interleave stored blocks with fresh input. Keep the original order and nullability for both.
    if (build_owner != HashJoinBuildPolicy::Owner::Direct)
    {
        saved_block_sample = materializeBlock(right_sample_block);
        return;
    }

    if (isRightOrFull(kind) || !table_join->oneDisjunct() || table_join->getMixedJoinExpression())
        saved_block_sample = right_table_keys.cloneEmpty();
    else if (strictness == JoinStrictness::Asof)
    {
        /// Save ASOF key
        saved_block_sample.insert(right_table_keys.safeGetByPosition(right_table_keys.columns() - 1));
    }

    /// Save non key columns
    for (auto & column : sample_block_with_columns_to_add)
    {
        if (auto * col = saved_block_sample.findByName(column.name))
            *col = column;
        else
            saved_block_sample.insert(column);
    }
}

void HashJoin::materializeColumnsFromLeftBlock(Block & block) const
{
    /** If you use FULL or RIGHT JOIN, then the columns from the "left" table must be materialized.
      * Because if they are constants, then in the "not joined" rows, they may have different values
      *  - default values, which can differ from the values of these constants.
      */
    if (kind == JoinKind::Right || kind == JoinKind::Full)
    {
        materializeBlockInplace(block);
    }
}

/// A row store is worth building when reading one output row's payload from it takes at least this
/// many fewer cache misses than reading it column by column.
static constexpr size_t MIN_CACHE_MISSES_SAVED_BY_ROW_STORE = 2;

void HashJoin::initRowStore(const Block & block)
{
    /// Skip initializing if it's already initialized or disabled.
    if (data->row_store_state != RowStoreState::Enabled)
        return;

    /// Skip using row store when the right table rerange optimization could get triggered.
    /// TODO: allow row store when right table could get reranged and build the reranged table
    /// based on the row store instead.
    if (isRightTableRerangeEnabled())
    {
        data->row_store_state = RowStoreState::Disabled;
        return;
    }

    /// Extract columns suitable for row store.
    Block block_to_save = filterColumnsPresentInSampleBlock(block, savedBlockSample());
    const auto & columns = block_to_save.getColumns();
    const auto types = block_to_save.getDataTypes();
    const String asof_key_name = strictness == JoinStrictness::Asof ? rightAsofKeyColumn().name : String{};
    ColumnAccessIndexes access_indexes;
    access_indexes.reserve(columns.size());
    Columns row_store_columns;
    DataTypes row_store_types;
    size_t remaining_columns = 0;

    /// A candidate chosen at planning goes to the row store if it arrives as a plain column
    /// and is later reconstructed in the output. A tuple is plain only if every element is.
    auto is_wrapped = [&](const IColumn & column)
    {
        bool has_wrapped_subcolumn = false;
        column.forEachSubcolumnRecursively([&](const IColumn & subcolumn)
        {
            if (typeid_cast<const ColumnReplicated *>(&subcolumn) || subcolumn.isSparse())
                has_wrapped_subcolumn = true;
        });
        return has_wrapped_subcolumn || typeid_cast<const ColumnReplicated *>(&column) || column.isSparse();
    };
    auto can_be_in_row_store = [&](const String & name, const ColumnPtr & column)
    {
        return table_join->getRowStoreCandidateColumns().contains(name) && !is_wrapped(*column)
            && (sample_block_with_columns_to_add.has(name) || name == asof_key_name);
    };

    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (can_be_in_row_store(block_to_save.getByPosition(i).name, columns[i]))
        {
            access_indexes.push_back({ColumnAccessIndex::Type::RowStore, row_store_columns.size()});
            row_store_columns.push_back(columns[i]);
            row_store_types.push_back(types[i]);
        }
        else
        {
            access_indexes.push_back({ColumnAccessIndex::Type::Columns, remaining_columns});
            ++remaining_columns;
        }
    }

    RowDataStore::RowLayoutPtr layout = RowDataStore::computeLayout(row_store_columns, row_store_types);

    if (RowDataStore::cacheMissReduction(*layout) < MIN_CACHE_MISSES_SAVED_BY_ROW_STORE)
    {
        data->row_store_state = RowStoreState::Disabled;
        return;
    }

    data->row_store_state = RowStoreState::Initialized;
    data->row_store_layout = std::move(layout);
    data->column_access_indexes = std::move(access_indexes);

    LOG_DEBUG(log, "{}Initialized Row store with {} columns", instance_log_id, row_store_columns.size());
}

Block HashJoin::prepareRightBlock(const Block & block, const Block & saved_block_sample_)
{
    Block prepared_block = JoinCommon::materializeColumnsFromRightBlock(block, saved_block_sample_);
    return filterColumnsPresentInSampleBlock(prepared_block, saved_block_sample_);
}

/// An early round always has an owner that can drain it alone. Arriving streams may help.
/// Never wait for a stream that the pipeline has yet to schedule, or hold a read lock while waiting for the owner.
std::shared_lock<SharedMutex> HashJoin::lockForStore()
{
    auto & state = *delayed;
    using Stage = DelayedBuild::Stage;
    while (true)
    {
        std::shared_lock lock(state.mutex);
        const auto stage = state.stage.load(std::memory_order_relaxed);
        if (stage != Stage::Opening && stage != Stage::EarlyRound)
            return lock;
        if (stage == Stage::EarlyRound)
            insertRoundBlocks();
        lock.unlock();
        state.stage.wait(stage, std::memory_order_acquire);
    }
}

bool HashJoin::addBlockToJoin(const Block & source_block, size_t /* num_rows */, JoinBuildContext context)
{
    return tryAddBlockToJoin(source_block, context, countOnly) != AddBlockResult::StopReading;
}

StoredBlock HashJoin::makeStoredBlock(const Block & block, bool shrink) const
{
    if (storage_join_lock)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addBlockToJoin called when HashJoin locked to prevent updates");

    Block saved = filterColumnsPresentInSampleBlock(block, savedBlockSample());
    if (shrink)
        saved = saved.shrinkToFit();
    assertBlocksHaveEqualStructureAllowReplicated(data->sample_block, saved, "joined block");

    if (data->row_store_state != RowStoreState::Initialized)
        return {saved.getColumns(), block.rows()};

    auto [row_columns, columns] = extractRowStoreColumns(saved, data->column_access_indexes);
    return {std::move(columns), block.rows(), RowDataStore::create(data->row_store_layout, row_columns)};
}

bool HashJoin::reserveBlock(size_t bytes, SpillCheck spill_check) const
{
    auto & budget = *data->budget;
    if (spill_check == SpillCheck::CountOnly || budget.isUnlimited())
    {
        budget.acquireUnchecked(bytes);
        return true;
    }

    /// The query already owns this block. Keep space for one round across all the streams.
    const size_t next = delayed->estimated_min_next_round_bytes.load(std::memory_order_relaxed);
    const size_t room = getQueryRoom();
    const bool query_full = spill_check != SpillCheck::BudgetOnly && next > room;
    if (!query_full && budget.tryAcquire(bytes, next))
        return true;
    LOG_TRACE(
        log,
        "{}No room in {} for a block of {} bytes and a round of {} bytes, {} used of {}, {} query bytes free",
        instance_log_id, query_full ? "query memory" : "spill budget", bytes, next, budget.getUsed(), budget.getLimit(), room);
    return false;
}

HashJoin::AddBlockResult HashJoin::tryAddBlockToJoin(const Block & source_block, JoinBuildContext context, CheckBlock check_block)
{
    if (context.getNumStreams() > data->num_build_streams)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Too many HashJoin build streams: {}, capacity {}",
            context.getNumStreams(),
            data->num_build_streams);

    const size_t stream = context.getStream();
    chassert(stream < delayed->sketches.size(), "A right block came after the build released its scratch");
    auto & published = delayed->sketches[stream];
    const auto stopped_by_limit = [&]
    {
        return limitReached() && (!delayed->limit_stops_each_stream || isStreamStopped(stream));
    };
    /// A later round marks the streams whose blocks it took in `closeRound`.
    const auto accepted_or_stop = [&](bool accepted_after_limit)
    {
        if (accepted_after_limit && delayed->limit_stops_each_stream)
            stopStream(stream);
        return stopped_by_limit() ? AddBlockResult::StopReading : AddBlockResult::Accepted;
    };

    if (stopped_by_limit())
        return AddBlockResult::StopReading;
    /// `GraceHashJoin` already normalized the block before scattering it.
    Block block = build_owner == HashJoinBuildPolicy::Owner::Grace
        ? source_block
        : JoinCommon::materializeColumnsFromRightBlock(source_block, savedBlockSample());

    if (unlikely(block.rows() > std::numeric_limits<decltype(RowRef::row_no)>::max()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in right table block for HashJoin: {}", block.rows());

    /// Share the prepared keys between lookup, sketch and insert. Filtering changes the columns.
    VectorWithMemoryTracking<JoinOnKeyColumns> clauses;
    clauses.reserve(table_join->getClauses().size());
    const auto prepare_keys = [&]
    {
        clauses.clear();
        /// `splitAdditionalColumns` keeps one column per name, even in `l.a = r.k AND l.b = r.k`.
        const bool may_repeat = !table_join->oneDisjunct() || table_join->getOnlyClause().key_names_right.size() > right_table_keys.columns();
        VectorWithMemoryTracking<ColumnPtr> prepared(may_repeat ? block.columns() : 0);
        for (const auto & clause : table_join->getClauses())
            clauses.emplace_back(block, clause.key_names_right, clause.condColumnNames().second, isLowCardinalityType(keyType()), prepared);
    };
    prepare_keys();

    /// The null map already excludes `ASOF` rows with no time. Keep the original row numbers
    /// for mixed blocks, and skip a block with no eligible time.
    size_t null_times = 0;
    if (strictness == JoinStrictness::Asof)
    {
        const auto * time = typeid_cast<const ColumnNullable *>(clauses.front().materialized_keys_holder.back().get());
        if (auto nulls = time ? time->tryGetNullMapData() : std::nullopt)
            null_times = countBytesInFilter(*nulls);
        if (null_times == block.rows())
            return accepted_or_stop(limitReached());
    }

    /// `RIGHT` and `FULL` return the skipped rows after the probe. Reuse the same mask for both phases.
    if (isRightOrFull(kind) && !use_row_flags)
    {
        auto & keys = clauses.front();
        if (keys.join_mask_column.getKind() != JoinCommon::JoinMask::Kind::AllTrue)
        {
            auto skipped = ColumnUInt8::create();
            keys.buildRowSkipData(skipped->getData());
            keys.null_map = skipped->getData();
            keys.null_map_holder = std::move(skipped);
            keys.join_mask_column = JoinCommon::JoinMask(true, block.rows());
        }
    }

    size_t dropped_rows = 0;
    /// Pin the tables from the known-key check through admission. A join without the check prepares its blocks outside the
    /// lock, so an early round need not wait for them.
    std::shared_lock<SharedMutex> store_lock;
    if (canFilterKnownKeys())
    {
        store_lock = lockForStore();
        if (stopped_by_limit())
            return AddBlockResult::StopReading;
    }
    const bool checked_known_keys = store_lock && delayed->rows_taken.load(std::memory_order_relaxed);
    if (checked_known_keys)
    {
        const size_t rows = block.rows();
        if (!dropRowsOfKnownKeys(block, clauses.front()))
            return accepted_or_stop(limitReached());
        dropped_rows = rows - block.rows();
        /// Preparing the keys again would lose the `RIGHT` or `FULL` null map folded above.
        chassert(!isRightOrFull(kind));
        if (dropped_rows)
            prepare_keys();
    }

    const auto spill_check = check_block(block);

    /// Keep the list node local until the block is accepted. A splice preserves the iterator and the row references.
    const bool shrink = (build_layout.num_slots > 1 && !useZeroCopyApproach(block)) || shrink_blocks.load(std::memory_order_relaxed);
    StoredBlocksList node;
    auto & stored = node.emplace_back(makeStoredBlock(block, shrink));
    stored.rows -= null_times;
    WaitingBlock waiting{.stored = node.begin(), .clauses = std::move(clauses), .input_stream = static_cast<UInt32>(stream), .shrunk = shrink};
    waiting.bytes = waiting.bytesBeyondStoredBlock();
    const size_t stored_bytes = stored.allocatedBytes();
    const size_t block_bytes = stored_bytes + waiting.bytes;
    size_t key_bytes = 0;
    if (delayed->copies_keys_to_arena)
        for (const auto & keys : waiting.clauses)
            key_bytes += keyColumnBytes(*keys.key_columns.front());

    /// A round can open during preparation. Publish the new sketch only if we admit this block.
    std::shared_ptr<JoinKeySketch> sketch;
    if (table_join->oneDisjunct())
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinSketchKeysMicroseconds);
        const auto & keys = waiting.clauses.front();
        sketch = published ? std::make_shared<JoinKeySketch>(*published) : std::make_shared<JoinKeySketch>();
        data->tables.front()->sketchKeys(keys, *sketch);
    }

    if (!store_lock)
        store_lock = lockForStore();
    if (spill_check != SpillCheck::CountOnly && roundRefused())
        return AddBlockResult::Refused;
    if (stopped_by_limit())
        return AddBlockResult::StopReading;

    if (!reserveBlock(block_bytes, spill_check))
    {
        if (!canRunRepeatedRounds())
            return AddBlockResult::Refused;

        /// Inserting the queue can free space, or prove that the table already holds every key in this block.
        bool admitted = false;
        if (hasWaitingRows())
        {
            delayed->round_requested.store(true, std::memory_order_relaxed);
            maybeRunRepeatedRound(check_block, store_lock);
            if (roundRefused())
                return AddBlockResult::Refused;
            if (stopped_by_limit())
                return AddBlockResult::StopReading;
            /// The round may hold keys of this block that the table did not have before.
            if (!checked_known_keys && canFilterKnownKeys() && delayed->rows_taken.load(std::memory_order_relaxed))
            {
                store_lock.unlock();
                return tryAddBlockToJoin(source_block, context, check_block);
            }
            admitted = reserveBlock(block_bytes, spill_check);
        }
        if (!admitted)
        {
            if (hasWaitingRows() || !canFilterKnownKeys()
                || findNewKeyRows(waiting.clauses.front(), nullptr))
                return AddBlockResult::Refused;
            countRowsDroppedBeforeStore(block.rows() + dropped_rows);
            return accepted_or_stop(limitReached());
        }
    }
    const bool accepted_after_limit = limitReached();
    const size_t rows = stored.rows;
    size_t waiting_rows = 0;
    {
        SCOPE_FAIL({ data->budget->release(block_bytes); });
        doDebugAsserts();
        std::lock_guard lock(delayed->publish_mutex);
        delayed->waiting.push_back(std::move(waiting));
        SCOPE_FAIL({ delayed->waiting.pop_back(); });
        stored.block_no = data->stored_columns_index->add(&stored);
        data->blocks.splice(data->blocks.end(), node);
        if (sketch)
            published = std::move(sketch);
        data->total_bytes.fetch_add(block_bytes, std::memory_order_relaxed);
        data->waiting_bytes.fetch_add(block_bytes - stored_bytes, std::memory_order_relaxed);
        data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
        if (dropped_rows)
            countRowsDroppedBeforeStore(dropped_rows);
        delayed->waiting_key_bytes += key_bytes;
        waiting_rows = delayed->waiting_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
    }
    doDebugAsserts();
    updateAfterStore(context, rows, waiting_rows, block_bytes, block_bytes - stored_bytes);
    maybeRunRepeatedRound(check_block, store_lock);
    return accepted_or_stop(accepted_after_limit);
}

void HashJoin::updateAfterStore(JoinBuildContext context, size_t rows, size_t waiting_rows, size_t block_bytes, size_t extra)
{
    /// Even if the spill threshold allows another block, the query may need to free its waiting key columns.
    if (extra
        && JoinSpillBudget::add(data->waiting_bytes.load(std::memory_order_relaxed), block_bytes) > getQueryRoom())
        delayed->round_requested.store(true, std::memory_order_relaxed);

    /// Refresh after 1/16 growth. Wait for another stream's refresh only after 1/8 and a block per stream.
    const size_t rows_at_refresh = delayed->rows_at_refresh.load(std::memory_order_relaxed);
    const bool needs_estimate = build_owner != HashJoinBuildPolicy::Owner::Direct
        || table_join->sizeLimits().max_bytes || canRunRepeatedRounds();
    if (needs_estimate && waiting_rows > rows_at_refresh + rows_at_refresh / 16)
    {
        std::unique_lock lock(delayed->refresh_mutex, std::try_to_lock);
        if (lock)
            refreshEstimate();
        else if (waiting_rows > rows_at_refresh + std::max(rows_at_refresh / 8, rows * context.getNumStreams()))
            lock.lock();
    }

    /// Force a round when the pending rows could reach either limit. `closeRound` checks the actual sizes.
    if (!context.joinChecksLimits())
        return;

    delayed->checks_join_size_limits.store(true, std::memory_order_relaxed);
    updatePeakBuildBytes(getTotalByteCount());
    const size_t bytes_after_next_round = getByteCountEstimate();
    const auto & limits = table_join->sizeLimits();
    /// Let each worker compact its own blocks, including those stored before this point.
    if (limits.max_bytes && bytes_after_next_round > limits.max_bytes / 2)
        shrink_blocks.store(true, std::memory_order_relaxed);
    const size_t keys_bound = JoinSpillBudget::add(getTotalRowCount(), JoinSpillBudget::mul(waiting_rows, data->tables.size()));
    if ((limits.max_rows && keys_bound >= limits.max_rows) || (limits.max_bytes && bytes_after_next_round >= limits.max_bytes))
        delayed->round_requested.store(true, std::memory_order_relaxed);
}

bool HashJoinTable::InsertContext::reserveChunk(size_t growth, size_t table_growth)
{
    reportAllocation(table_growth);
    return round.tryAcquireArena(growth);
}

void HashJoinTable::InsertContext::reportAllocation(size_t table_growth)
{
    if (!round.check_room || !round.query_status || (!table_growth && before == pool.allocatedBytes()))
        return;
    if (auto * reservation = round.query_status->getMemoryReservation())
    {
        /// Hand the new table buffers and arena chunks over to the tracker. The next reservation
        /// must still cover other workers' pending allocations.
        CurrentThread::flushUntrackedMemory();
        const size_t grown = pool.allocatedBytes() - before + table_growth;
        std::lock_guard lock(round.arena_mutex);
        chassert(grown <= round.reserved_growth);
        reservation->releaseGrowth(round.query_status->getMemoryTracker(), static_cast<ResourceCost>(grown));
        round.reserved_growth -= grown;
        before = pool.allocatedBytes();
    }
}

bool HashJoin::insertStoredBlock(WaitingBlock & waiting, Arena & pool, BuildRound & round)
{
    const bool keep_keys = !use_set_maps || build_owner != HashJoinBuildPolicy::Owner::Direct;
    auto & stored = *waiting.stored;
    for (size_t i = 0; i < waiting.clauses.size(); ++i)
    {
        const auto & keys = waiting.clauses[i];
        auto & table = *data->tables[i];
        HashJoinTable::InsertContext context{
            .keys = keys,
            .block_no = stored.block_no,
            .pool = pool,
            .round = round,
            .checked = round.checked,
            .any_take_last_row = anyTakeLastRow(),
            .enable_software_prefetch = enableSoftwarePrefetch(),
            .asof_type = asof_type,
            .asof_inequality = asof_inequality};
        SCOPE_EXIT({
            context.reportAllocation();
            /// An overwrite or a duplicate can add a row reference without adding a key.
            if (keep_keys && context.referenced)
                waiting.referenced = true;
            if (!context.all_values_unique)
                all_values_unique.store(false, std::memory_order_relaxed);
        });
        if (!table.insert(context))
            return false;

        /// A skipped `NULL` still keeps its block for the join size limit.
        const bool save_nulls = !use_row_flags && isRightOrFull(kind);
        if (!use_set_maps && (save_nulls || !context.referenced)
            && keys.null_map && !memoryIsZero(keys.null_map->data(), 0, keys.null_map->size()))
        {
            context.referenced = true;
            if (!save_nulls)
                continue;

            std::lock_guard publish(delayed->publish_mutex);
            const auto & holder = data->nullmaps.emplace_back(stored.block_no, keys.null_map_holder);
            const size_t bytes = holder.column->allocatedBytes();
            /// The spill budget already includes this map. The join size limit counts a shared map twice.
            if (containsNullMap(stored.columns, holder.column.get()))
            {
                data->total_bytes.fetch_add(bytes, std::memory_order_relaxed);
                data->shared_nullmap_bytes += bytes;
            }
            else
            {
                chassert(bytes <= waiting.bytes);
                waiting.bytes -= bytes;
                data->waiting_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            }
        }
    }

    /// Every disjunct has seen the block. A later clause cannot discard an earlier clause's reference.
    if (use_row_flags && !use_set_maps)
        waiting.referenced = true;
    return true;
}

void HashJoin::dropStoredBlock(StoredBlocksList::iterator stored)
{
    const size_t rows = stored->rows;
    doDebugAsserts();
    LOG_TRACE(log, "Skipping inserting block with {} rows", rows);
    data->releaseBytes(stored->allocatedBytes());
    /// A set map references no block at all, so every block is dropped here even though its
    /// rows did take part in the join and must stay counted.
    if (!use_set_maps)
        data->rows_to_join.fetch_sub(rows, std::memory_order_relaxed);
    /// Block numbers are stable. Leave a hole in the index.
    data->stored_columns_index->clearEntry(stored->block_no);
    data->blocks.erase(stored);
    doDebugAsserts();
}

void HashJoin::shrinkStoredBlocksToFit()
{
    /// Only `StorageJoin` calls this explicitly, under its write lock.
    const size_t before = getTotalByteCount();
    for (auto & block : data->blocks)
        shrinkStoredBlock(block);
    LOG_DEBUG(log, "Shrank stored join blocks from {} to {}", ReadableSize(before), ReadableSize(getTotalByteCount()));
}

void HashJoin::shrinkStoredBlock(StoredBlock & block)
{
    const size_t old_size = block.allocatedBytes();
    /// Even if cloning fails part way through, the cache must see the new pointers and the
    /// budget must reflect the replacements. The number of columns is unchanged.
    SCOPE_EXIT({
        block.rebuildReplicatedColumns();
        data->stored_columns_index->invalidateEmitTable();
        data->releaseBytes(old_size - block.allocatedBytes());
    });

    /// Only the last occurrence compacts an aliased column. Replace all its aliases together,
    /// or the copies can turn a shrink into growth after the round reserved its memory.
    auto & columns = block.columns;
    for (auto it = columns.begin(); it != columns.end(); ++it)
    {
        const IColumn * old = it->get();
        const auto is_old = [old](const ColumnPtr & column) { return column.get() == old; };
        if (std::any_of(std::next(it), columns.end(), is_old))
            continue;

        ColumnPtr compact;
        /// A `RIGHT` or `FULL` join can share this map with its unmatched rows.
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(old))
            compact = ColumnNullable::create(
                ColumnPtr(nullable->getNestedColumn().cloneResized(old->size())), nullable->tryGetNullMapColumnPtr());
        else
            compact = old->cloneResized(old->size());
        if (compact->allocatedBytes() < old->allocatedBytes())
            std::replace_if(columns.begin(), std::next(it), is_old, compact);
    }
}

bool HashJoin::containsNullMap(const Columns & columns, const IColumn * null_map)
{
    return std::ranges::any_of(
        columns,
        [&](const ColumnPtr & column)
        {
            const auto * nullable = typeid_cast<const ColumnNullable *>(column.get());
            return nullable && nullable->tryGetNullMapColumn() == null_map;
        });
}

DataTypePtr HashJoin::joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null) const
{
    size_t num_keys = data_types.size();
    if (right_table_keys.columns() != num_keys)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Number of join_keys and number of right table key columns for function joinGet{} don't match: passed {}, should be equal to {}",
            toString(or_null ? "OrNull" : ""),
            toString(num_keys),
            toString(right_table_keys.columns()));

    for (size_t i = 0; i < num_keys; ++i)
    {
        const auto & left_type_origin = data_types[i];
        const auto & [c2, right_type_origin, right_name] = right_table_keys.safeGetByPosition(i);
        auto left_type = removeNullable(recursiveRemoveLowCardinality(left_type_origin));
        auto right_type = removeNullable(recursiveRemoveLowCardinality(right_type_origin));
        if (!left_type->equals(*right_type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch in joinGet key {}: "
                "found type {}, while the needed type is {}",
                i,
                left_type->getName(),
                right_type->getName());
    }

    if (!sample_block_with_columns_to_add.has(column_name))
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "StorageJoin doesn't contain column {}", column_name);

    auto elem = sample_block_with_columns_to_add.getByName(column_name);
    if (or_null && JoinCommon::canBecomeNullable(elem.type))
        elem.type = JoinCommon::convertTypeToNullable(elem.type);
    return elem.type;
}

/// TODO: return multiple columns as named tuple
/// TODO: return array of values when strictness == JoinStrictness::All
ColumnWithTypeAndName HashJoin::joinGet(const Block & block, const Block & block_with_columns_to_add) const
{
    bool is_valid = (strictness == JoinStrictness::Any || strictness == JoinStrictness::RightAny) && kind == JoinKind::Left;
    if (!is_valid)
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "joinGet only supports StorageJoin of type Left Any");
    const auto & key_names_right = table_join->getOnlyClause().key_names_right;

    /// Assemble the key block with correct names.
    Block keys;
    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto key = block.getByPosition(i);
        key.name = key_names_right[i];
        keys.insert(std::move(key));
    }

    static_assert(
        !MapGetter<JoinKind::Left, JoinStrictness::Any, JoinMapsKind::Default>::flagged,
        "joinGet are not protected from hash table changes between block processing");

    JoinProbe::LeftBlockState left_block_state;
    auto res = HashJoinMethods<JoinKind::Left, JoinStrictness::Any, MapsOne>::joinBlockImpl(
        *this, ScatteredBlock{std::move(keys)}, block_with_columns_to_add, left_block_state, /* is_join_get = */ true)->next();
    chassert(res.is_last);
    return res.block.getByPosition(res.block.columns() - 1);
}

void HashJoin::checkTypesOfKeys(const Block & block) const
{
    for (const auto & onexpr : table_join->getClauses())
    {
        JoinCommon::checkTypesOfKeys(block, onexpr.key_names_left, right_table_keys, onexpr.key_names_right);
    }
}

/// Keeps selector-backed probe continuations inside HashJoin so an unprocessed left suffix
/// is not materialized and resubmitted while preserving the joined-block size limit.
/// It owns the `LeftBlockState` that all the probe calls of its left block share.
class HashJoin::ContinuationResult final : public IJoinResult
{
public:
    ContinuationResult(HashJoin & join_, ScatteredBlock block)
        : join(join_)
    {
        current_result = probe(std::move(block));
    }

    JoinResultBlock next() override
    {
        auto result = current_result->next();

        if (result.is_last)
        {
            addMatchedRightRows(matched_right_rows, current_result->getMatchedRightRows());

            if (result.next_block)
                current_result = probe(std::move(*result.next_block));
            else
                current_result.reset();
        }

        return {std::move(result.block), nullptr, !current_result};
    }

    [[nodiscard]] std::optional<size_t> getMatchedRightRows() const override
    {
        return matched_right_rows;
    }

private:
    JoinResultPtr probe(ScatteredBlock block)
    {
        auto * filter = join.join_bloom_filter.get();
        left_block_state.probe_hit_rate_sink = filter && filter->isDeciding() ? filter : nullptr;

        JoinResultPtr res;
        const bool joined = dispatchJoinShape(
            join.kind,
            join.strictness,
            join.getMapsKind(),
            [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
            {
                res = HashJoinMethods<kind_, strictness_, Maps>::joinBlockImpl(
                    join, std::move(block), join.sample_block_with_columns_to_add, left_block_state);
            });

        if (!joined)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong JOIN combination: {} {}", join.strictness, join.kind);

        if (filter)
            filter->onProbedBlock();
        return res;
    }

    HashJoin & join;
    JoinProbe::LeftBlockState left_block_state;
    JoinResultPtr current_result;
    std::optional<size_t> matched_right_rows = 0;
};

JoinResultPtr HashJoin::joinBlock(Block block)
{
    countProbeBlock(block.rows());

    for (const auto & onexpr : table_join->getClauses())
    {
        auto cond_column_name = onexpr.condColumnNames();
        JoinCommon::checkTypesOfKeys(
            block, onexpr.key_names_left, cond_column_name.first, right_sample_block, onexpr.key_names_right, cond_column_name.second);
    }

    materializeColumnsFromLeftBlock(block);

    return std::make_unique<ContinuationResult>(*this, ScatteredBlock(std::move(block)));
}

void HashJoin::countProbeBlock(size_t rows)
{
    if (stats_collecting_params.match.isCollectionAndUseEnabled() && rows != 0)
    {
        probe_rows.fetch_add(rows, std::memory_order_relaxed);
        probe_blocks.fetch_add(1, std::memory_order_relaxed);
    }
}

void HashJoin::onProbePhaseFinish(std::optional<size_t> matched_right_rows)
{
    if (!stats_collecting_params.match.isCollectionAndUseEnabled())
        return;

    /// A hint for the next run must not fail this one.
    try
    {
        getHashTablesStatistics<HashJoinMatchEntry>().update(
            {.matches = matched_right_rows,
             .probe_rows = probe_rows.load(std::memory_order_relaxed),
             .probe_blocks = probe_blocks.load(std::memory_order_relaxed)},
            stats_collecting_params.match);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

HashJoin::~HashJoin()
{
    try
    {
        if (build_phase_finished)
        {
            /// A parallel build of a fixed-key map leaves no entry: the size of such a map does not depend on its rows.
            if (stats_collecting_params.build.isCollectionAndUseEnabled() && keyType() != Type::two_level_key8
                && keyType() != Type::two_level_key16)
            {
                if (const auto ht_size = getTotalRowCount())
                    getHashTablesStatistics<HashJoinEntry>().update(
                        {.ht_size = ht_size, .source_rows = data->rows_to_join}, stats_collecting_params.build);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    LOG_TEST(
        log,
        "{}Join data is being destroyed, {} bytes and {} rows in hash table",
        instance_log_id,
        getTotalByteCount(),
        getTotalRowCount());
}

HashJoin::RightTableData::RightTableData(const HashJoinBuildLayout & layout, const JoinSpillBudgetPtr & budget_)
    : num_build_streams(layout.num_build_streams)
    , budget(budget_ ? budget_ : std::make_shared<JoinSpillBudget>(JoinSpillBudget::unlimited))
{
    /// Target one sixteenth of the budget for the last open chunks. Wide keys may need larger chunks.
    /// The minimum limits recursion when freeing the arena.
    const size_t bytes = budget->getLimit() / 16 / num_build_streams;
    const size_t chunk_size = std::clamp<size_t>(std::bit_floor(bytes), 64 * 1024, 4 * 1024 * 1024);
    const size_t workers = layout.two_level ? num_build_streams : 1;
    arenas.reserve(workers);
    for (size_t i = 0; i < workers; ++i)
        arenas.push_back(budget->isUnlimited() ? std::make_unique<Arena>() : std::make_unique<Arena>(4096, 2, chunk_size));
}

size_t HashJoin::RightTableData::keys() const
{
    size_t res = 0;
    for (const auto & table : tables)
        res += table->keys();
    return res;
}

size_t HashJoin::RightTableData::budgetBytes() const
{
    return total_bytes.load(std::memory_order_relaxed) - shared_nullmap_bytes
        + flag_bytes;
}

HashJoin::RightTableData::~RightTableData()
{
    /// Count allocations that can be freed in parallel. The arenas are released separately.
    static constexpr size_t PARALLEL_DESTROY_THRESHOLD_OBJECTS = 2000;

    budget->release(budgetBytes());

    try
    {
        const size_t num_blocks = blocks.size();
        size_t num_asof_buckets = 0;
        size_t num_asof_keys = 0;
        for (const auto & table : tables)
        {
            const auto work = table->parallelClearWork();
            num_asof_buckets += work.buckets;
            num_asof_keys += work.keys;
        }
        /// Every stored block has the columns of `sample_block`, though a row store keeps several of them in one buffer.
        const size_t num_objects = num_blocks * sample_block.columns() + nullmaps.size() + num_asof_keys;
        /// The planner gives one build stream to a join with the serial layout or with one thread, so its table is freed serially.
        const size_t num_threads = std::min(num_build_streams, num_blocks + num_asof_buckets);
        if (num_threads <= 1 || num_objects < PARALLEL_DESTROY_THRESHOLD_OBJECTS)
            return;

        /// The jobs refer to these containers. The pool comes after them, so its destructor waits for the jobs first.
        VectorWithMemoryTracking<StoredBlocksList> sublists(std::min(num_threads, num_blocks));
        for (size_t block = 0; !blocks.empty(); ++block)
        {
            auto & sublist = sublists[block % sublists.size()];
            sublist.splice(sublist.end(), blocks, blocks.begin());
        }

        ThreadPool pool(
            CurrentMetrics::HashJoinDestroyThreads,
            CurrentMetrics::HashJoinDestroyThreadsActive,
            CurrentMetrics::HashJoinDestroyThreadsScheduled,
            num_threads);

        auto schedule = [&pool](auto job) { pool.scheduleOrThrowOnError(attachedJob(ThreadName::HASH_JOIN_DTOR, std::move(job))); };
        auto schedule_destroy = [&schedule](auto & container) { schedule([&container] { auto destroyed = std::move(container); }); };

        for (auto & sublist : sublists)
            schedule_destroy(sublist);
        if (!nullmaps.empty())
            schedule_destroy(nullmaps);
        for (auto & arena : arenas)
            if (arena->allocatedBytes())
                schedule_destroy(arena);
        for (auto & table : tables)
            table->clearInParallel(num_threads, schedule);
        pool.wait();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

/// Return the unmatched right rows of the buckets assigned to this stream.
class NotJoinedHash final : public NotJoinedBlocks::RightColumnsFiller
{
public:
    NotJoinedHash(const HashJoin & parent_, UInt64 max_block_size_, size_t bucket_idx_, size_t num_buckets_)
        : parent(parent_)
        , max_block_size(max_block_size_)
        , bucket_idx(bucket_idx_)
        , num_buckets(num_buckets_)
        , next_nullmap(bucket_idx_)
        , next_block(parent_.data->blocks.begin())
    {
        const Block & saved_block_sample = parent.savedBlockSample();

        NamesAndTypes type_name;
        type_name.reserve(saved_block_sample.columns());
        for (const auto & column : saved_block_sample)
            type_name.emplace_back(column.name, column.type);

        std::vector<size_t> positions(saved_block_sample.columns());
        iota(positions.data(), positions.size(), size_t{0});
        EmitPlan plan = planJoinEmit(*parent.data, positions, type_name, /*with_gather=*/true);
        emit_gather = std::move(plan.gather);
        emit_row_store_row_length = plan.row_store_row_length;
    }

    Block getEmptyBlock() override { return parent.savedBlockSample().cloneEmpty(); }

    size_t fillColumns(MutableColumns & columns_right) override
    {
        PaddedPODArray<UInt64> words;
        words.reserve(max_block_size);
        if (parent.use_row_flags)
        {
            /// Each worker scans the stored blocks assigned to it, in build order.
            for (; next_block != parent.data->blocks.end() && words.size() < max_block_size; ++next_block)
            {
                const auto block_no = next_block->block_no;
                if (num_buckets > 1 && block_no % num_buckets != bucket_idx)
                    continue;
                for (size_t row = 0; row < next_block->rows; ++row)
                    if (!parent.used_flags->getUsedSafe(block_no, row))
                        words.push_back(RowRef(block_no, row).encode());
            }
        }
        else
        {
            const auto & table = *parent.data->tables.front();
            if (table.holds<HashJoin::MapsAll>())
                table.scanNotJoined<HashJoin::MapsAll>(position, bucket_idx, num_buckets, *parent.used_flags, max_block_size, words);
            else if (table.holds<HashJoin::MapsOne>())
                table.scanNotJoined<HashJoin::MapsOne>(position, bucket_idx, num_buckets, *parent.used_flags, max_block_size, words);
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected map for unmatched right rows");

            /// Append the rows skipped at insert to the same batch as the unmatched cells.
            for (; next_nullmap < parent.data->nullmaps.size() && words.size() < max_block_size; next_nullmap += std::max<size_t>(num_buckets, 1))
            {
                const auto & [block_no, column] = parent.data->nullmaps[next_nullmap];
                const auto & mask = assert_cast<const ColumnUInt8 &>(*column).getData();
                for (size_t row = 0; row < mask.size(); ++row)
                    if (mask[row])
                        words.push_back(RowRef(block_no, row).encode());
            }
        }

        const size_t rows_added = words.size();
        if (rows_added)
        {
            const RefWordSelection selection{
                .begin = words.data(), .end = words.data() + rows_added, .rows = rows_added, .shape = RefWordShape::Flat};
            gatherJoinOutputColumns(columns_right, emit_gather, selection, emit_row_store_row_length);
        }

        if (auto * stats = parent.matched_rows_stats.get())
        {
            stats->collectNonJoined(rows_added);
            /// `IBlocksStream::next` never fills again after an empty fill, so each stream reports its end once
            if (rows_added == 0)
                stats->finishNonJoinedStream(num_buckets);
        }

        return rows_added;
    }

private:
    const HashJoin & parent;
    UInt64 max_block_size;
    size_t bucket_idx;
    size_t num_buckets;

    HashJoinTable::Cursor position;
    size_t next_nullmap;
    HashJoin::StoredBlocksList::const_iterator next_block;
    std::vector<GatherColumn> emit_gather;
    std::optional<size_t> emit_row_store_row_length;
};

IBlocksStreamPtr
HashJoin::getNonJoinedBlocks(const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size) const
{
    return getNonJoinedBlocks(left_sample_block, result_sample_block, max_block_size, 0, 1);
}

bool HashJoin::supportParallelNonJoinedBlocksProcessing() const
{
    /// Without equi keys nothing reaches a map, so no right row is ever marked used and the scan cannot be split by bucket.
    return supportParallelJoin() && table_join->allowParallelNonJoinedRowsProcessing() && JoinCommon::hasNonJoinedBlocks(*table_join)
        && std::ranges::any_of(table_join->getClauses(), [](const auto & clause) { return !clause.key_names_right.empty(); });
}

IBlocksStreamPtr
HashJoin::getNonJoinedBlocks(const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size,
                             size_t bucket_idx, size_t num_buckets) const
{
    if (!JoinCommon::hasNonJoinedBlocks(*table_join) || !isRightOrFull(kind) || data->rows_to_join == 0)
        return {};

    size_t left_columns_count = left_sample_block.columns();
    if (canRemoveColumnsFromLeftBlock())
        left_columns_count = table_join->getOutputColumns(JoinTableSide::Left).size();

    if (!use_row_flags)
    {
        /// With multiple disjuncts, all keys are in sample_block_with_columns_to_add, so invariant is not held
        size_t expected_columns_count = left_columns_count + required_right_keys.columns() + sample_block_with_columns_to_add.columns();
        if (expected_columns_count != result_sample_block.columns())
        {
            Names left_block_names;
            if (canRemoveColumnsFromLeftBlock())
                std::ranges::copy(
                    table_join->getOutputColumns(JoinTableSide::Left) | std::views::transform([](const auto & column) { return column.name; }),
                    std::back_inserter(left_block_names));
            else
                left_block_names = left_sample_block.getNames();

            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Unexpected number of columns in result sample block: {} expected {} ([{}] = [{}] + [{}] + [{}])",
                            result_sample_block.columns(), expected_columns_count,
                            result_sample_block.dumpNames(), fmt::join(left_block_names, ", "),
                            required_right_keys.dumpNames(), sample_block_with_columns_to_add.dumpNames());
        }
    }

    auto non_joined = std::make_unique<NotJoinedHash>(*this, max_block_size, bucket_idx, num_buckets);
    return std::make_unique<NotJoinedBlocks>(std::move(non_joined), result_sample_block, left_columns_count, *table_join);
}

void HashJoin::reuseJoinedData(const HashJoin & join)
{
    data = join.data;
    peak_build_bytes.store(join.peak_build_bytes.load(std::memory_order_relaxed), std::memory_order_relaxed);
    from_storage_join = true;

    if (use_row_flags)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageJoin with ORs is not supported");

    reinitCellFlags();

    doDebugAsserts();
    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->blocks);
}

void HashJoin::releaseJoinMaps()
{
    chassert(build_owner != HashJoinBuildPolicy::Owner::Direct);
    delayed->round.reset();
    const size_t released = countMapBytes();
    for (auto & table : data->tables)
        table->releaseMaps();
    data->arenas.clear();
    *used_flags = {};
    data->budget->release(std::exchange(data->flag_bytes, 0));
    clearWaitingBlocks();
    releaseBuildScratch();
    data->nullmaps.clear();
    data->total_bytes.fetch_sub(released, std::memory_order_relaxed);
    data->budget->release(released - std::exchange(data->shared_nullmap_bytes, 0));

    data->stored_columns_index.reset();
    fiu_do_on(FailPoints::hash_join_throw_after_data_release,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the join maps were released");
    });
}

HashJoin::TakenStoredBlock HashJoin::takeStoredBlock()
{
    std::unique_lock lock(delayed->publish_mutex);
    if (data->blocks.empty())
        return {};

    const size_t bytes = data->blocks.front().allocatedBytes();
    StoredBlocksList taken;
    /// The guard itself can allocate. Create it before detaching the block.
    scope_guard charge = [budget = data->budget, bytes] { budget->release(bytes); };
    taken.splice(taken.end(), data->blocks, data->blocks.begin());
    data->total_bytes.fetch_sub(bytes, std::memory_order_relaxed);
    lock.unlock();

    if (auto query = currentQueryStatus())
        query->checkTimeLimit();
    auto columns = materializeStoredBlock(taken.front(), data->column_access_indexes);
    return {std::move(charge), data->sample_block.cloneWithColumns(columns)};
}

const ColumnWithTypeAndName & HashJoin::rightAsofKeyColumn() const
{
    /// It should be nullable when right side is nullable
    return savedBlockSample().getByName(table_join->getOnlyClause().key_names_right.back());
}

void HashJoin::validateAdditionalFilterExpression(ExpressionActionsPtr additional_filter_expression)
{
    if (!additional_filter_expression)
        return;

    Block expression_sample_block = additional_filter_expression->getSampleBlock();

    if (expression_sample_block.columns() != 1)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unexpected expression in JOIN ON section. Expected single column, got '{}', expression:\n{}",
            expression_sample_block.dumpStructure(),
            additional_filter_expression->dumpActions());
    }

    auto type = removeNullable(expression_sample_block.getByPosition(0).type);
    if (!type->equals(*make_intrusive<DataTypeUInt8>()))
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected expression in JOIN ON section. Expected boolean (UInt8), got '{}'. expression:\n{}",
            expression_sample_block.getByPosition(0).type->getName(),
            additional_filter_expression->dumpActions());
    }

    bool is_supported = ((strictness == JoinStrictness::All) && (isInnerOrLeft(kind) || isRightOrFull(kind)))
        || ((strictness == JoinStrictness::Semi || strictness == JoinStrictness::Any || strictness == JoinStrictness::Anti)
            && (isLeft(kind) || isRight(kind)))
        || (strictness == JoinStrictness::Any && (isInner(kind)));

    if (!is_supported)
    {
        throw Exception(
            ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "Non equi condition '{}' from JOIN ON section is supported only for ALL INNER/LEFT/FULL/RIGHT JOINs",
            expression_sample_block.getByPosition(0).name);
    }

    /// `arrayJoin` changes the number of rows, but `buildAdditionalFilter` evaluates this expression
    /// per probe batch and `JoinProbe::addMatchesWithAdditionalFilter` indexes the result by row position,
    /// so the expression must preserve the number of rows.
    if (additional_filter_expression->hasArrayJoin())
    {
        throw Exception(
            ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "Non equi condition '{}' from JOIN ON section contains 'arrayJoin', which changes the number of rows. "
            "If the expansion depends on one side only, use ARRAY JOIN in a subquery before the JOIN",
            expression_sample_block.getByPosition(0).name);
    }
}

template <JoinKind KIND, typename Maps, JoinStrictness STRICTNESS>
void HashJoin::tryRerangeRightTableDataImpl()
{
    constexpr JoinFeatures<KIND, STRICTNESS, Maps> join_features;
    if constexpr (!join_features.is_all_join || (!join_features.left && !join_features.inner))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only left or inner join table can be reranged.");
    else
    {
        const StoredBlock * const * stored_columns = data->stored_columns_index->blocksData();
        HashJoinTable & table = *data->tables.front();

        auto merge_rows_into_one_block = [&](StoredBlocksList & columns_list, RowRefList & rows_ref)
        {
            auto it = rows_ref.begin();
            if (!it.ok())
                return;

            const StoredBlock * head_block = stored_columns[refWordBlockNo(*it)];

            if (columns_list.empty() || columns_list.back().columns.at(0)->size() >= DEFAULT_BLOCK_SIZE)
            {
                Columns columns;
                columns.reserve(head_block->columns.size());
                for (const auto & col : head_block->columns)
                    columns.push_back(col->cloneEmpty());
                columns_list.emplace_back(std::move(columns), 0);
                columns_list.back().block_no = data->stored_columns_index->add(&columns_list.back());
                /// The index storage might have been reallocated by the append.
                stored_columns = data->stored_columns_index->blocksData();
            }

            auto & merged = columns_list.back();
            size_t start_row = merged.columns.at(0)->size();

            /// Detach all destination columns once (COW-safe: clones only if shared) and append through the
            /// mutable handles, then move them back. This keeps the per-row append loop free of COW plumbing.
            MutableColumns mutable_columns;
            mutable_columns.reserve(merged.columns.size());
            for (auto & column : merged.columns)
                mutable_columns.push_back(IColumn::mutate(std::move(column)));

            for (; it.ok(); ++it)
            {
                const UInt64 ref_word = *it;
                const StoredBlock * src_block = stored_columns[refWordBlockNo(ref_word)];
                const size_t src_row = refWordRowNo(ref_word);
                for (size_t i = 0; i < mutable_columns.size(); ++i)
                {
                    auto & col = *mutable_columns[i];
                    /// Check if we insert into non replicated column from a replicated column.
                    if (!merged.replicated_columns[i] && src_block->replicated_columns[i])
                    {
                        const auto * src_replicated_column = src_block->replicated_columns[i];
                        col.insertFrom(*src_replicated_column->getNestedColumn(), src_replicated_column->getIndexes().getIndexAt(src_row));
                    }
                    else
                    {
                        col.insertFrom(*(src_block->columns[i]), src_row);
                    }
                }
            }

            for (size_t i = 0; i < mutable_columns.size(); ++i)
                merged.columns[i] = std::move(mutable_columns[i]);

            merged.rows = merged.columns.at(0)->size();
            const size_t new_rows = merged.rows;
            if (new_rows > start_row)
            {
                const size_t merged_rows = new_rows - start_row;
                rows_ref.setRange(RowRef(merged.block_no, start_row).encode(), merged_rows, *data->arenas.front());
            }
        };

        StoredBlocksList sorted_columns;
        table.forEachMapped<MapsAll>([&](RowRefList & rows_ref) { merge_rows_into_one_block(sorted_columns, rows_ref); });
        doDebugAsserts();
        data->blocks.swap(sorted_columns);
        /// The replaced blocks are destroyed below; null their index entries so that any stale
        /// ref fails loudly instead of reading freed memory. All live cells were rewritten above.
        for (const auto & old_columns : sorted_columns)
            data->stored_columns_index->clearEntry(old_columns.block_no);
        data->setTotalBytes(countRetainedBytes());

        /// Every stored block was replaced by a merged one with a fresh block_no, so the flags
        /// keyed by the old numbers are stale. Nothing has been marked yet - the probe runs later.
        if (matched_rows_stats && matched_rows_stats->hasRightFlags())
            matched_rows_stats->prepareRightFlags(data->blocks);

        doDebugAsserts();
    }
}

bool HashJoin::isRightTableRerangeEnabled() const
{
    return table_join->allowJoinSorting() && !table_join->getMixedJoinExpression() && isInnerOrLeft(kind)
        && strictness == JoinStrictness::All && !data->sorted && table_join->oneDisjunct();
}

/// We should not rerange the right table on such conditions:
/// 1. The right table is already reranged by key, or it is empty.
/// 2. The join clauses size is greater than 1, for example:
///    `...join on a.key1=b.key1 or a.key2=b.key2`.
///    We cannot rerange the right table on different sets of keys.
/// 3. The number of right table rows exceeds the threshold, which may
///    results in a significant cost for reranging and performance degradation.
/// 4. The keys of the right table are very sparse, which may result in
///    insignificant performance improvement after reranging by key.
bool HashJoin::rightTableCanBeReranged() const
{
    return isRightTableRerangeEnabled() && !data->blocks.empty()
        && data->rows_to_join <= table_join->sortRightMaximumTableRows()
        && data->avgPerKeyRows() >= table_join->sortRightMinimumPerkeyRows();
}

void HashJoin::tryRerangeRightTableData()
{
    if (!rightTableCanBeReranged())
        return;

    /// If the there is no columns to add, means no columns to output, then the rerange would not improve performance by using column's `insertRangeFrom`
    /// to replace column's `insertFrom` to make the output.
    if (sample_block_with_columns_to_add.columns() == 0)
    {
        LOG_DEBUG(
            log,
            "The joined right table total rows :{}, total keys :{}",
            data->rows_to_join.load(std::memory_order_relaxed),
            getTotalRowCount());
        return;
    }
    [[maybe_unused]] bool result = dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>() { tryRerangeRightTableDataImpl<kind_, Maps, strictness_>(); });
    chassert(result);
    data->sorted = true;
}

bool HashJoin::canConvertToFixedHashMap() const
{
    return !conversion_to_fixed_hash_map_attempted && data->rows_to_join && table_join->enableJoinFixedHashTableConversion()
        && (keyType() == Type::key32 || keyType() == Type::key64) && table_join->oneDisjunct() && strictness != JoinStrictness::Asof;
}

/// The build leaves two things unset that probing reads: cell prefix sums, and the min/max
/// bounds a direct-addressed map keeps off while concurrent inserts could race. Call after the last insert.
void HashJoin::freezeMapsForProbing()
{
    for (auto & table : data->tables)
        table->freezeForProbing();
}

void HashJoin::reinitCellFlags()
{
    if (used_flags->need_flags && !use_row_flags)
        used_flags->per_offset_flags = VectorWithMemoryTracking<UInt8>(data->tables.front()->bufferSizeInCells() + 1);
}

void HashJoin::publishSharedRuntimeFilters()
{
    if (shared_runtime_filters_publish_attempted)
        return;
    shared_runtime_filters_publish_attempted = true;

    if (!table_join->joinRuntimeFilterFromFixedHashTable())
        return;

    const auto & descriptors = table_join->getSharedRuntimeFilterDescriptors();
    if (descriptors.empty())
        return;

    if (!table_join->oneDisjunct())
        return;

    if (!HashJoinTable::isDirectAddressed(keyType()))
        return;

    /// For a single distinct build key, the existing `== const` runtime filter specialization
    /// is faster than any hash table probe; leave it active.
    if (getTotalRowCount() <= 1)
        return;

    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        return;
    auto lookup = query_context->getRuntimeFilterLookup();
    if (!lookup)
        return;

    if (right_table_keys.columns() != 1)
        return;
    const String build_key_name = right_table_keys.getByPosition(0).name;
    const auto & filter_column_type = right_table_keys.getByPosition(0).type;

    /// Only integer-backed build types have meaningful min/max for the bounds check.
    /// Float, Decimal and DateTime64 (scale) drop out via isValueRepresentedByInteger.
    const auto build_type = removeNullable(filter_column_type);
    if (!build_type->isValueRepresentedByInteger())
        return;
    const bool build_signed = !build_type->isValueRepresentedByUnsignedInteger();

    auto probe_fn = data->tables.front()->makeSharedRuntimeFilter(build_signed);
    if (!probe_fn)
        return;

    /// Replace any Set/BloomFilter that BuildRuntimeFilterStep installed earlier. The descriptor's
    /// `filter_key` is the rendezvous key (the same key `BuildRuntimeFilterTransform` registered the
    /// filter under and the probe-side `__applyFilter` looks it up by), not the stable display name.
    for (const auto & descriptor : descriptors)
    {
        if (descriptor.build_key_name != build_key_name)
            continue;

        auto existing = lookup->find(descriptor.filter_key);
        if (!existing)
            continue;

        /// When common_type is wide (e.g. Int64 = UInt64 promotes to Int128), per-row wide-integer
        /// arithmetic on the probe side can be slower than the existing BloomFilter; skip.
        const auto target_type = removeNullable(descriptor.common_type);
        WhichDataType target_which(target_type);
        if (!target_type->isValueRepresentedByInteger()
            || target_which.isInt128() || target_which.isUInt128()
            || target_which.isInt256() || target_which.isUInt256()
            || target_which.isInt512() || target_which.isUInt512()
            || target_which.isIPv4()
            || target_which.isLowCardinality())
            continue;

        /// Metadata accessors expose data only after all stream-local filters have merged. If publication races
        /// a late registration, they return no partial metadata; copied metadata is therefore complete or absent.
        auto filter = std::make_unique<RuntimeFilter>(
            /*filters_to_merge_=*/0,
            existing->getConfig(),
            RuntimeFilter::SharedFixedHashTable(
                existing->getFilterColumnTargetType(),
                probe_fn,
                existing->getRecordedKeyRanges(),
                existing->getRecordedKeyValues()));
        /// `replace` keeps the original registration's display name in the lookup, so stats stay legible.
        LOG_TRACE(getLogger("HashJoin"), "Published shared fixed-hash-table runtime filter under key '{}'", descriptor.filter_key);
        lookup->replace(descriptor.filter_key, std::move(filter));
    }
}

void HashJoin::tryConvertToFixedHashMap()
{
    if (!canConvertToFixedHashMap())
        return;

    conversion_to_fixed_hash_map_attempted = true;
    const bool is_signed = !right_table_keys.getByPosition(0).type->isValueRepresentedByUnsignedInteger();
    HashJoinTable & table = *data->tables.front();
    /// Converting just two keys can allocate 65,536 cells. The old table stays live until the copy finishes.
    const size_t old_buffer = table.bufferBytes();
    const auto & budget = *data->budget;
    size_t max_buffer_bytes = std::min(getQueryRoom(), budget.remaining());
    if (const auto limit = table_join->sizeLimits().max_bytes)
    {
        const size_t other_bytes = getTotalByteCount() - old_buffer;
        max_buffer_bytes = std::min(max_buffer_bytes, limit - std::min(limit, other_bytes));
    }
    /// A join with a flag per cell replaces that array too. Each flag takes one byte, plus the zero key.
    if (cellFlagsBytes(0))
        max_buffer_bytes /= 2;
    if (!table.tryConvertToFixedHashMap(is_signed, max_buffer_bytes))
        return;

    LOG_DEBUG(
        log,
        "{}Converted join hash map to fixed hash map (range: {}, keys: {}, type: {})",
        instance_log_id,
        table.keyRange().size,
        table.keys(),
        keyType());

    reinitCellFlags();
    data->setTotalBytes(getTotalByteCount() - old_buffer + table.bufferBytes());
    settleCellFlags();
}

bool HashJoin::recordsRowRefsForStats() const
{
    return table_join->collectExactMatches() && table_join->getMixedJoinExpression() == nullptr;
}

bool HashJoin::roundRefused() const
{
    return delayed->round_refused.load(std::memory_order_relaxed);
}

bool HashJoin::hasWaitingRows() const
{
    return delayed->waiting_rows.load(std::memory_order_relaxed) != 0;
}

bool HashJoin::limitReached() const { return delayed->limit_reached.load(std::memory_order_relaxed); }

bool HashJoin::isStreamStopped(size_t stream) const
{
    return delayed->stopped_streams[stream].load(std::memory_order_relaxed);
}

bool HashJoin::stopStream(size_t stream)
{
    return delayed->stopped_streams[stream].exchange(true, std::memory_order_relaxed);
}

bool HashJoin::checksJoinSizeLimits() const { return delayed->checks_join_size_limits.load(std::memory_order_relaxed); }

size_t HashJoin::getKeyCountEstimate() const
{
    const size_t keys = getTotalRowCount();
    if (!hasWaitingRows())
        return keys;
    return std::max(keys, delayed->estimated_keys.load(std::memory_order_relaxed));
}

size_t HashJoin::getByteCountEstimate() const
{
    const size_t bytes = getTotalByteCount();
    return hasWaitingRows() ? JoinSpillBudget::add(bytes, delayed->estimated_next_round_bytes.load(std::memory_order_relaxed)) : bytes;
}

HashJoin::RoundPlan HashJoin::refreshEstimate()
{
    auto & state = *delayed;
    std::unique_lock lock(state.publish_mutex);
    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    if (waiting_rows && state.rows_at_refresh.load(std::memory_order_relaxed) == waiting_rows)
        return state.last_plan;

    const size_t key_bytes = state.waiting_key_bytes;
    const auto sketches = state.sketches;
    lock.unlock();

    JoinKeySketch merged;
    if (sketches.size() > 1)
        for (const auto & part : sketches)
            if (part)
                merged.merge(*part);
    const auto & sketch = sketches.size() == 1 && sketches.front() ? *sketches.front() : merged;
    const auto & table = *data->tables.front();
    const size_t rows = sketch.eligible_rows;
    const size_t keys = std::min(static_cast<size_t>(std::llround(sketch.estimateDistinct())), rows);
    state.estimated_keys.store(keys, std::memory_order_relaxed);

    RoundPlan plan;
    if (table.roundBuckets())
        std::tie(plan.bucket_cells, plan.robin_hood) = planBucketCells(table, keys);
    if (keys && table.holds<MapsAll>())
    {
        plan.list_nodes = sketch.estimateListNodes(keys);
        const size_t growth = plan.list_nodes - std::min(plan.list_nodes, state.list_nodes);
        plan.arena_bytes = JoinSpillBudget::mul(std::min(waiting_rows, growth), sizeof(RowRefList::Batch));
    }
    if (state.copies_keys_to_arena && waiting_rows)
    {
        /// Only a new key is copied. The sketch includes keys from earlier rounds.
        const size_t new_keys = keys - std::min(keys, table.keys());
        plan.arena_bytes = JoinSpillBudget::add(
            plan.arena_bytes,
            static_cast<size_t>(
                static_cast<double>(key_bytes)
                * std::min(1.0, static_cast<double>(new_keys) / static_cast<double>(waiting_rows))));
    }
    plan = sizeBuckets(plan, plan.bucket_cells);
    if (state.round)
        return plan;

    size_t estimated_bytes = plan.bytes();
    if (!table_join->oneDisjunct())
    {
        /// Each clause has its own table and can copy a key per waiting row.
        estimated_bytes = JoinSpillBudget::add(plan.flag_bytes, key_bytes);
        for (const auto & clause : data->tables)
            if (clause->roundBuckets())
            {
                const size_t count = JoinSpillBudget::add(clause->keys(), waiting_rows);
                const auto cells = planGrownBucketCells(*clause, count);
                estimated_bytes = JoinSpillBudget::add(estimated_bytes, clause->bucketGrowth(cells).extra_bytes);
            }
    }
    state.estimated_next_round_bytes.store(estimated_bytes, std::memory_order_relaxed);
    if (!data->budget->isUnlimited())
        state.estimated_min_next_round_bytes.store(planWithSmallerBuckets(keys, plan).value_or(plan).bytes(), std::memory_order_relaxed);
    state.last_plan = plan;
    state.rows_at_refresh.store(waiting_rows, std::memory_order_relaxed);
    return plan;
}

size_t HashJoin::findNewKeyRows(const JoinOnKeyColumns & keys, UInt8 * keep) const
{
    /// A refused insert can leave the two-level offsets stale. Keep every row for replay.
    const size_t rows = keys.join_mask_column.getSize();
    if (!rows || delayed->stopped())
        return rows;

    const auto & table = *data->tables.front();
    JoinProbe::DisjunctState disjunct{.columns = keys, .key_getter = {}, .skip = {}, .skip_buffer = {}, .ready_keys_buffer = {}};
    const JoinProbe::FindKeysArgs args{.table = table, .disjunct = disjunct, .rows = {.size = rows}, .enable_prefetch = enable_prefetch};
    const UInt8 * skip = JoinProbe::skipBytesOf(args);
    auto count = [&]<typename Maps>()
    {
        return table.dispatchType([&]<Type type>()
        {
            size_t misses = 0;
            JoinProbe::PrefetchingLookup::run<type, Maps, false, false>(args, [&](size_t, size_t row, const auto & result)
            {
                const bool insert = !result.isFound() && !(skip && skip[row]);
                misses += insert;
                if (keep)
                    keep[row] = insert;
                return keep || !insert;
            });
            return misses;
        });
    };
    return use_set_maps ? count.template operator()<MapsSet>() : count.template operator()<MapsOne>();
}

void HashJoin::countRowsDroppedBeforeStore(size_t rows)
{
    /// A set map references no block, but the rows it joined stay counted, see `dropStoredBlock`.
    if (use_set_maps)
        data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    delayed->rows_taken.fetch_add(rows, std::memory_order_relaxed);
}

bool HashJoin::canFilterKnownKeys() const
{
    return canRunRepeatedRounds() && !isRightOrFull(kind);
}

bool HashJoin::dropRowsOfKnownKeys(Block & block, const JoinOnKeyColumns & keys)
{
    auto & state = *delayed;
    /// Probe whole blocks while the table holds at least half the estimated keys. A prefix can miss a run of duplicates.
    const size_t known = data->tables.front()->keys();
    if (!block.rows() || state.estimated_keys.load(std::memory_order_relaxed) > 2 * known)
        return true;
    /// If every earlier row added a key, the extra probe has saved nothing. A byte limit can still need filtering.
    if (build_owner == HashJoinBuildPolicy::Owner::Direct && !table_join->sizeLimits().max_bytes
        && known == state.rows_taken.load(std::memory_order_relaxed))
        return true;

    IColumn::Filter new_key_rows(block.rows());
    const size_t unknown_rows = findNewKeyRows(keys, new_key_rows.data());
    /// When most rows are new, keep the input in place. Copying every column for one known row
    /// can exceed the query limit even when the original columns are already in memory.
    if (unknown_rows == block.rows() || (unknown_rows > block.rows() / 2 && !table_join->sizeLimits().max_bytes))
        return true;

    if (!unknown_rows)
    {
        countRowsDroppedBeforeStore(block.rows());
        return false;
    }
    for (auto & column : block)
        column.column = column.column->filter(new_key_rows, unknown_rows);
    return true;
}

size_t HashJoin::RoundPlan::bytes() const
{
    return JoinSpillBudget::add(JoinSpillBudget::add(table_bytes, flag_bytes), arena_bytes);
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
        return sizeBuckets(plan, cells);
    /// The Robin Hood mode holds more keys in the same cells, but its lookups can be slower. It is taken only if the fullest
    /// bucket fits, with up to 4 standard deviations over `keys_per_bucket`.
    if (!table.robinHoodOnMemoryPressure()
        || keys_per_bucket + (buckets > 1 ? 4 * std::sqrt(keys_per_bucket) : 0) > max_keys_per_bucket(/*robin_hood=*/true))
        return {};
    RoundPlan smaller = sizeBuckets(plan, cells);
    smaller.robin_hood = true;
    return smaller;
}

HashJoin::RoundPlan HashJoin::sizeBuckets(RoundPlan plan, size_t bucket_cells) const
{
    const auto growth = data->tables.front()->bucketGrowth(bucket_cells);
    plan.bucket_cells = bucket_cells;
    plan.table_bytes = growth.extra_bytes;
    plan.old_buffer_bytes = growth.old_buffer_bytes;
    if (use_row_flags)
        plan.flag_bytes = used_flags->need_flags ? delayed->waiting_rows.load(std::memory_order_relaxed) : 0;
    else
    {
        const size_t total = cellFlagsBytes(growth.cells);
        plan.flag_bytes = total - std::min(total, data->flag_bytes);
    }
    return plan;
}

size_t HashJoin::cellFlagsBytes(size_t cells) const
{
    return used_flags->need_flags && !use_row_flags ? JoinSpillBudget::add(cells, 1) : 0;
}

void HashJoin::settleCellFlags()
{
    if (!cellFlagsBytes(0))
        return;
    const size_t flags = cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    data->budget->settle(data->flag_bytes, flags);
    data->flag_bytes = flags;
}

bool HashJoin::canRunRepeatedRounds() const
{
    const auto & table = *data->tables.front();
    /// A set map that must keep the blocks still drops each block that brings no new key, see `HashJoinTable::insert`.
    return !use_row_flags && (use_set_maps || (table.holds<MapsOne>() && !any_take_last_row));
}

void HashJoin::onBuildStreamInputFinished()
{
    delayed->finished_streams.fetch_add(1, std::memory_order_relaxed);
}

bool HashJoin::repeatedRoundDue() const
{
    /// A store can force a round for a limit or to free waiting columns. Otherwise only run
    /// when the maps can drop blocks, and double the number of input rows between rounds.
    /// Compare the key estimate with the rows it was made from, as other streams store while one refreshes it.
    auto & state = *delayed;
    if (state.stopped())
        return false;
    if (state.round_requested.load(std::memory_order_relaxed))
        return true;
    const size_t taken = state.rows_taken.load(std::memory_order_relaxed);
    const size_t waiting = state.waiting_rows.load(std::memory_order_relaxed);
    return waiting >= std::max(DelayedBuild::min_waiting_rows_for_round, taken)
        && taken + state.rows_at_refresh.load(std::memory_order_relaxed)
            >= DelayedBuild::min_rows_per_key_for_round * state.estimated_keys.load(std::memory_order_relaxed)
        && canRunRepeatedRounds()
        /// Once half the readers have finished, the final round can use more workers.
        && state.finished_streams.load(std::memory_order_relaxed) * 2 < build_layout.num_build_streams;
}

void HashJoin::maybeRunRepeatedRound(CheckBlock check_block, std::shared_lock<SharedMutex> & store_lock)
{
    /// Check under the store lock. A round that includes this block must publish the `break` decision
    /// before this stream can ask the pipeline for another block.
    if (!repeatedRoundDue())
        return;

    auto & state = *delayed;
    using Stage = DelayedBuild::Stage;
    auto expected = Stage::Storing;
    const bool owner = state.stage.compare_exchange_strong(expected, Stage::Opening, std::memory_order_relaxed);
    store_lock.unlock();
    if (owner)
    {
        std::unique_lock lock(state.mutex);
        runRepeatedRound(check_block, &lock);
    }
    store_lock = lockForStore();
}

void HashJoin::runRepeatedRound(CheckBlock check_block, std::unique_lock<SharedMutex> * owner)
{
    auto & state = *delayed;
    chassert(
        state.stage.load(std::memory_order_relaxed) == DelayedBuild::Stage::Storing
        || state.stage.load(std::memory_order_relaxed) == DelayedBuild::Stage::Opening);
    SCOPE_EXIT({
        state.round.reset();
        state.stage.store(DelayedBuild::Stage::Storing, std::memory_order_release);
        state.stage.notify_all();
    });
    SCOPE_FAIL({
        state.stop.store(true, std::memory_order_relaxed);
    });

    if (state.stopped())
        return;
    /// The queue grew after the last admission check. A split may now free more than its file buffers cost.
    if (openRound(/*last=*/false, check_block({}), owner ? build_layout.num_build_streams : 1))
    {
        if (state.round->max_workers == 1)
            insertRoundBlocks();
        else
        {
            state.stage.store(DelayedBuild::Stage::EarlyRound, std::memory_order_relaxed);
            owner->unlock();
            state.stage.notify_all();
            SCOPE_EXIT({ owner->lock(); });
            std::shared_lock worker_lock(state.mutex);
            insertRoundBlocks();
        }
        /// A two-level lookup reads cell offsets. Building their index can allocate, so do it before the cleanup guard runs.
        if (!state.stopped() && build_layout.two_level && canFilterKnownKeys())
            data->tables.front()->computeBucketPrefixes();
    }
    closeRound();
}

size_t HashJoin::tryFreeByEarlyRound(size_t at_least_bytes)
{
    auto & state = *delayed;
    /// `SpillingHashJoin::spill` excludes stores and the coordinator. Skip a last round so the
    /// caller can signal cancellation before waiting for its workers to release the lock.
    if (state.stage.load(std::memory_order_relaxed) != DelayedBuild::Stage::Storing)
        return 0;

    std::unique_lock lock(state.mutex);
    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    const size_t table_keys = data->tables.front()->keys();
    const size_t estimated_keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t new_keys = estimated_keys > table_keys ? estimated_keys - table_keys : 0;
    /// Not if at most 1 waiting row in 17 repeats a key: the round would keep nearly every block.
    if (state.stopped() || !canRunRepeatedRounds() || !waiting_rows
        || new_keys * (new_key_rate_check_rows_per_new_key + 1) >= waiting_rows * new_key_rate_check_rows_per_new_key)
        return 0;

    /// What this join holds of the budget, which other joins may share.
    const size_t before = data->budgetBytes();
    runRepeatedRound([](const Block &) { return SpillCheck::RefuseIfNoRoom; });
    if (roundRefused())
        return 0;
    const size_t after = data->budgetBytes();
    const size_t freed = before > after ? before - after : 0;
    return freed >= at_least_bytes ? freed : 0;
}

size_t HashJoin::getEmptyJoinBytes() const
{
    /// The first row offset exists even with no blocks.
    const size_t flags = used_flags->need_flags && use_row_flags ? sizeof(size_t) : cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    return JoinSpillBudget::add(getTotalByteCount(), flags);
}

void HashJoin::insertStorageJoinBlock(const Block & block)
{
    chassert(build_layout.num_build_streams == 1);
    auto & state = *delayed;
    auto & published = state.sketches.front();
    /// `StorageJoin` takes every block and ignores the `break` result.
    state.limit_reached.store(false, std::memory_order_relaxed);

    /// An overwrite or a duplicate can add a row reference without adding a key.
    const size_t blocks_before = data->blocks.size();
    auto sketch_before = published;
    const size_t list_nodes_before = state.list_nodes;
    const size_t keys_before = getTotalRowCount();
    const size_t rows_before = state.rows_taken.load(std::memory_order_relaxed);
    try
    {
        addBlockToJoin(block, block.rows(), JoinBuildContext::serial());
        /// `StorageJoin` holds its write lock throughout this call.
        if (!state.waiting.empty())
            runRepeatedRound(countOnly);
        /// The known-key filter can drop every row of the block, and then no round checks the limits.
        if (!limitReached() && published == sketch_before)
            table_join->sizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
    }
    catch (...)
    {
        /// A duplicate can keep a block alive without adding any of its new keys.
        const bool no_new_keys = !state.waiting.empty() && getTotalRowCount() == keys_before;
        for (const auto & waiting : state.waiting)
            if (!waiting.referenced)
                dropStoredBlock(waiting.stored);
        clearWaitingBlocks();
        state.stop.store(false, std::memory_order_relaxed);

        if (no_new_keys || data->blocks.size() == blocks_before)
        {
            state.rows_taken.store(rows_before, std::memory_order_relaxed);
            published = std::move(sketch_before);
            state.list_nodes = list_nodes_before;
        }
        throw;
    }
}

bool HashJoin::openRound(bool last, SpillCheck spill_check, size_t workers)
{
    auto & state = *delayed;
    auto & round = state.round.emplace(*data);
    const size_t num_blocks = state.waiting.size();
    SCOPE_EXIT({ state.resetWaitingCounters(); });
    HashJoinTable & table = *data->tables.front();
    const bool unlimited = data->budget->isUnlimited();
    bool & checked = round.checked;
    checked = spill_check != SpillCheck::CountOnly && !unlimited;
    /// Only `GraceHashJoin` and `SpillingHashJoin` limit the budget, and both need one disjunct.
    chassert(!checked || table_join->oneDisjunct());
    if (num_blocks)
    {
        ProfileEvents::increment(ProfileEvents::HashJoinBuildRounds);
        round.timer.emplace(ProfileEvents::HashJoinBuildRoundMicroseconds);
    }
    /// An empty last round can still need the used flags of a fixed table.
    RoundPlan plan = num_blocks ? refreshEstimate() : sizeBuckets({}, 0);
    if (!num_blocks && !used_flags->need_flags)
        return false;
    const size_t keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t buckets = table.roundBuckets();
    /// A round whose plan could take the join to `max_bytes_in_join` leaves the tables to grow as the keys come, from the sizes
    /// that the earlier rounds gave them.
    const size_t max_bytes_in_join = table_join->sizeLimits().max_bytes;
    const bool may_reach_max_bytes = num_blocks && max_bytes_in_join && state.checks_join_size_limits.load(std::memory_order_relaxed)
        && JoinSpillBudget::add(getTotalByteCount(), plan.bytes()) >= max_bytes_in_join;
    /// Each worker holds the routing arrays for one block and one old bucket during resize.
    const size_t max_workers = build_layout.num_slots > 1 && num_blocks ? std::min(workers, num_blocks) : 1;
    size_t scatter = 0;
    for (const auto & block : state.waiting)
        for (size_t i = 0; i < block.clauses.size(); ++i)
            scatter = std::max(scatter, data->tables[i]->insertScratchBytes(block.clauses[i]));
    /// Include the last allocations still local to this worker before sizing the tables.
    if (checked)
        CurrentThread::flushUntrackedMemory();
    const size_t room = getQueryRoom();
    const auto admit = [&](RoundPlan candidate, size_t keep_free = 0, bool require_room = true)
    {
        size_t old_buffer = candidate.old_buffer_bytes;
        if (may_reach_max_bytes && candidate.table_bytes)
        {
            size_t cells = candidate.bucket_cells / 2;
            if (table.roundBuckets() == 1)
            {
                /// A serial table can skip a power of two. Count its actual last resize.
                JoinHashTableGrowerSingleLevel grower;
                grower.setBufSize(std::max(2 * BuildSlots::min_keys_per_bucket, table.bufferSizeInCells()));
                while (grower.bufSize() < candidate.bucket_cells)
                {
                    cells = grower.bufSize();
                    grower.increaseSize();
                }
            }
            old_buffer = JoinSpillBudget::mul(cells, table.cellSize());
        }
        const size_t scratch = JoinSpillBudget::add(scatter, old_buffer);
        /// A previous round has already charged its flags to the join. The last round allocates them all.
        if (last && use_row_flags && used_flags->need_flags)
            candidate.flag_bytes += (data->stored_columns_index->size() + 1) * sizeof(size_t);
        const size_t growth = JoinSpillBudget::add(candidate.bytes(), last ? data->flag_bytes : 0);
        const size_t available = room - std::min(room, growth);
        round.max_workers = scratch ? std::clamp<size_t>(available / scratch, 1, max_workers) : max_workers;
        if (checked && old_buffer && round.max_workers > 1)
        {
            const size_t free = data->budget->remaining(JoinSpillBudget::add(candidate.bytes(), keep_free));
            round.max_workers = std::clamp<size_t>(free / old_buffer, 1, round.max_workers);
        }
        const size_t peak = JoinSpillBudget::add(growth, JoinSpillBudget::mul(round.max_workers, scratch));
        if (require_room && (checked || unlimited) && JoinSpillBudget::add(peak, keep_free) > room)
            return false;

        /// Keep the forecast for arena chunks in the same reservation as the tables.
        const size_t tables = JoinSpillBudget::add(candidate.table_bytes, JoinSpillBudget::mul(round.max_workers, old_buffer));
        const size_t reserved = JoinSpillBudget::add(tables, checked ? candidate.arena_bytes : 0);
        const size_t charge = JoinSpillBudget::add(reserved, candidate.flag_bytes);
        round.check_room = checked && require_room;
        if (!round.tryReserve(charge, peak, keep_free))
            return false;
        round.arena_left = candidate.arena_bytes;
        round.spare = round.check_room ? room - peak : 0;
        round.reserved_bytes = reserved;
        data->growth_budget.beginRound(
            table.cellSize(), round.max_workers, checked ? candidate.bucket_cells : 0, JoinSpillBudget::mul(round.max_workers - 1, scatter));
        data->flag_bytes += candidate.flag_bytes;
        plan = candidate;
        return true;
    };

    /// A one-bucket `JoinSwitcher` or `GraceHashJoin` checks for a spill at the planned size.
    using Owner = HashJoinBuildPolicy::Owner;
    const bool prefer_sparse = buckets == 1
        ? (build_owner == Owner::Direct || build_owner == Owner::Spilling) && ((last && checked) || unlimited)
        : last && (checked || (unlimited && build_owner == Owner::Direct))
            && JoinSpillBudget::mul(JoinSpillBudget::mul(plan.bucket_cells, buckets), table.cellSize()) <= getMinBytesForPrefetchInJoin();
    bool admitted = false;
    if (plan.bucket_cells && (may_reach_max_bytes ? checked : prefer_sparse && !plan.robin_hood))
    {
        /// A grower can jump over the planned size. A preallocated table takes the larger size
        /// only for faster lookups and only if it cannot trigger a hard limit.
        const size_t cells = may_reach_max_bytes ? planGrownBucketCells(table, keys) : table.grownBucketCells((keys + buckets - 1) / buckets);
        if (cells > plan.bucket_cells)
        {
            const auto larger = sizeBuckets(plan, cells);
            if (may_reach_max_bytes || !max_bytes_in_join || JoinSpillBudget::add(getTotalByteCount(), larger.bytes()) < max_bytes_in_join)
                admitted = admit(larger, may_reach_max_bytes ? 0 : larger.bytes());
        }
    }
    if (!admitted && !admit(plan))
    {
        if (auto smaller = planWithSmallerBuckets(keys, plan))
        {
            plan = *smaller;
            admitted = admit(plan);
        }
        /// A split that would spend all its savings on file buffers cannot help the query.
        if (!admitted && (unlimited || spill_check == SpillCheck::BudgetOnly))
            admitted = admit(plan, 0, /*require_room=*/false);
        if (!admitted)
        {
            LOG_DEBUG(log, "{}No room for {} keys, estimated {} bytes, {} used of {}",
                instance_log_id, keys, plan.bytes(), data->budget->getUsed(), data->budget->getLimit());
            state.round_refused.store(true, std::memory_order_relaxed);
            return false;
        }
    }
    if (!num_blocks)
        return false;

    state.list_nodes = plan.list_nodes;
    /// Multiple disjuncts have separate tables and no common key count. Grow them on demand. Only a join with one disjunct
    /// can spill, so a checked round has one table.
    if (plan.bucket_cells)
    {
        const bool preallocate = !may_reach_max_bytes && table_join->oneDisjunct();
        for (auto & clause : data->tables)
            clause->setRoundBucketSize(preallocate ? plan.bucket_cells : 0, plan.robin_hood, checked ? plan.bucket_cells : 0);
        if (preallocate && plan.robin_hood && table.robinHoodOnMemoryPressure())
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure, buckets);
    }

    LOG_TRACE(
        log,
        "{}Round of {} blocks for {} keys: {} cells per bucket{}, {} bytes {}, {} workers",
        instance_log_id,
        num_blocks,
        keys,
        plan.bucket_cells,
        plan.robin_hood ? " in the Robin Hood mode" : "",
        plan.bytes(),
        checked ? "reserved" : "planned",
        round.max_workers);
    return true;
}

void HashJoin::insertRoundBlocks()
{
    auto & state = *delayed;
    auto & round = *state.round;
    /// A worker owns this arena until the round closes, even when another stream supplied the block.
    const size_t worker = round.workers.fetch_add(1, std::memory_order_relaxed);
    if (worker >= round.max_workers)
        return;

    SCOPE_FAIL({ state.stop.store(true, std::memory_order_relaxed); });
    while (!state.stopped())
    {
        const size_t index = round.next_block.fetch_add(1, std::memory_order_relaxed);
        if (index >= state.waiting.size())
            return;
        if (round.query_status)
            round.query_status->checkTimeLimit();
        fiu_do_on(FailPoints::hash_join_throw_before_round_block_insert, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before inserting a block in a hash join round");
        });
        auto & block = state.waiting[index];
        if (!insertStoredBlock(block, *data->arenas[worker], round))
        {
            state.round_refused.store(true, std::memory_order_relaxed);
            return;
        }
        block.clauses.clear();
        data->releaseBytes(block.bytes);
        data->waiting_bytes.fetch_sub(block.bytes, std::memory_order_relaxed);
        const bool exhausted = round.checked && data->budget->exhausted();
        if (block.referenced && !block.shrunk && shrink_blocks.load(std::memory_order_relaxed))
        {
            shrinkStoredBlock(*block.stored);
            block.shrunk = true;
        }
        if (exhausted)
        {
            state.round_refused.store(true, std::memory_order_relaxed);
            return;
        }
    }
}

void HashJoin::shrinkKeptBlocks()
{
    /// `closeRound` has erased the unreferenced blocks, so only the `stored` of a referenced entry is valid here.
    const auto & waiting = delayed->waiting;
    const auto first = std::ranges::find(waiting, true, &WaitingBlock::referenced);
    const auto end = first == waiting.end() ? data->blocks.end() : first->stored;
    for (auto it = data->blocks.begin(); it != end; ++it)
        shrinkStoredBlock(*it);
    for (const auto & block : waiting)
        if (block.referenced && !block.shrunk)
            shrinkStoredBlock(*block.stored);
    data->earlier_blocks_shrunk = true;
}

void HashJoin::closeRound()
{
    auto & state = *delayed;
    auto & round = *state.round;
    const bool inserted = round.workers.load(std::memory_order_relaxed) != 0;
    const bool check_growth = inserted && round.checked;
    if (inserted)
        settleCellFlags();
    /// Allocate only when the final maps are ready, before releasing the workload reservation.
    if (state.stage.load(std::memory_order_relaxed) == DelayedBuild::Stage::Done && !state.stopped() && used_flags->need_flags)
    {
        if (use_row_flags)
        {
            /// A discarded block leaves a hole.
            const auto & index = *data->stored_columns_index;
            used_flags->reinitPerRowFlags(std::span(index.blocksData(), index.size())
                | std::views::transform([](const StoredBlock * block) { return block ? block->rows : 0; }));
        }
        else
            reinitCellFlags();
    }
    state.round.reset();
    if (check_growth && data->budget->exhausted())
        state.round_refused.store(true, std::memory_order_relaxed);

    doDebugAsserts();
    updatePeakBuildBytes(getTotalByteCount());
    /// Keep the queue through the limit check so `break` stops exactly the streams that participated.
    SCOPE_EXIT({ clearWaitingBlocks(); });
    const bool stopped = state.stopped();
    for (const auto & block : state.waiting)
    {
        /// A worker releases the clauses after a complete insert. Keep all other blocks for replay.
        if (block.clauses.empty() && !block.referenced)
            dropStoredBlock(block.stored);
        else if (!stopped && !block.clauses.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The hash join round left a block unprocessed");
    }
    if (stopped)
        return;

    /// Compact the old prefix once. From here on even a block that retries admission
    /// across this round gets compacted by the worker that inserts it.
    const size_t max_bytes = table_join->sizeLimits().max_bytes;
    if (checksJoinSizeLimits() && max_bytes && !data->earlier_blocks_shrunk
        && (shrink_blocks.load(std::memory_order_relaxed) || getTotalByteCount() > max_bytes / 2))
    {
        LOG_DEBUG(log, "Shrinking stored blocks, join holds {} bytes of {}", getTotalByteCount(), max_bytes);
        shrinkKeptBlocks();
        shrink_blocks.store(true, std::memory_order_relaxed);
    }

    if (checksJoinSizeLimits() && !limitReached()
        && !table_join->sizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
    {
        state.limit_reached.store(true, std::memory_order_relaxed);
        if (state.limit_stops_each_stream)
            for (const auto & block : state.waiting)
                stopStream(block.input_stream);
    }
}

size_t HashJoin::beginNextBuildStep()
{
    return beginNextBuildStep(SpillCheck::CountOnly);
}

size_t HashJoin::beginNextBuildStep(SpillCheck spill_check)
{
    auto & state = *delayed;
    using Stage = DelayedBuild::Stage;
    std::unique_lock lock(state.mutex);
    const auto stage = state.stage.load(std::memory_order_relaxed);
    if (stage == Stage::Done)
        return 0;

    /// An exception during open or close must never leave a step that the next caller can close twice.
    SCOPE_FAIL({
        state.round.reset();
        state.stage.store(Stage::Done, std::memory_order_relaxed);
    });
    if (stage == Stage::Storing && !state.stopped()
        && openRound(/*last=*/true, spill_check, build_layout.num_build_streams))
    {
        state.stage.store(Stage::LastRound, std::memory_order_relaxed);
        return state.round->max_workers;
    }
    chassert(stage == Stage::LastRound || stage == Stage::Storing);
    state.stage.store(Stage::Done, std::memory_order_relaxed);
    if (state.round)
        closeRound();
    return 0;
}

void HashJoin::runBuildStep(size_t)
{
    std::shared_lock lock(delayed->mutex);
    if (delayed->stage.load(std::memory_order_relaxed) == DelayedBuild::Stage::LastRound)
        insertRoundBlocks();
}

void HashJoin::cancelBuildSteps()
{
    auto & state = *delayed;
    state.stop.store(true, std::memory_order_relaxed);
    /// Wait for running inserts. An early round belongs to its input stream, which closes it.
    std::unique_lock lock(state.mutex);
    if (state.stage.load(std::memory_order_relaxed) == DelayedBuild::Stage::LastRound)
    {
        /// A scheduler spill must replay all blocks even if closing the round throws.
        state.round_refused.store(true, std::memory_order_relaxed);
        state.stage.store(DelayedBuild::Stage::Done, std::memory_order_relaxed);
        closeRound();
    }
}

void HashJoin::clearWaitingBlocks()
{
    delayed->waiting.clear();
    data->releaseBytes(data->waiting_bytes.exchange(0, std::memory_order_relaxed));
    delayed->resetWaitingCounters();
}

void HashJoin::releaseBuildScratch()
{
    /// After input ends the switching join still reads the per-stream stop flags.
    VectorWithMemoryTracking<WaitingBlock>().swap(delayed->waiting);
    delayed->sketches.clear();
}

void HashJoin::onBuildPhaseFinish()
{
    /// Without `JoinBuildCoordinatorTransform` the build steps run here. One step inserts all the blocks of a round.
    while (beginNextBuildStep())
        runBuildStep(/*stream=*/0);

    releaseBuildScratch();
    freezeMapsForProbing();

    if (all_values_unique && strictness == JoinStrictness::All && isInnerOrLeft(kind) && table_join->oneDisjunct())
    {
        strictness = JoinStrictness::RightAny;
        all_join_was_promoted_to_right_any = true;
        LOG_DEBUG(log, "Promoting join strictness to RightAny, because all values in the right table are unique");
    }

    build_phase_finished = true;

    /// The plan prints `HashJoin` for both layouts, so record which one this join built on.
    ProfileEvents::increment(
        build_layout.two_level ? ProfileEvents::HashJoinBuiltWithParallelLayout : ProfileEvents::HashJoinBuiltWithSerialLayout);

    /// In case addBlockToJoin is returning early
    /// we take a peak snapshot
    size_t total_bytes = getTotalByteCount();
    updatePeakBuildBytes(total_bytes);

    doDebugAsserts();
    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->blocks);
    LOG_TRACE(
        log,
        "{}Join data is built, {} and {} rows in hash table",
        instance_log_id,
        ReadableSize(getTotalByteCount()),
        getTotalRowCount());
}

bool HashJoin::hasPostBuildPhase() const
{
    /// key8/key16 are already FixedHashMap, so they don't go through tryConvertToFixedHashMap,
    /// but publishSharedRuntimeFilters still needs to run for them when the feature is on.
    const bool needs_shared_filter_publish =
        data->rows_to_join && table_join->oneDisjunct()
        && (keyType() == Type::key8 || keyType() == Type::key16)
        && table_join->joinRuntimeFilterFromFixedHashTable()
        && !table_join->getSharedRuntimeFilterDescriptors().empty();

    const bool needs_join_bloom_filter = data && data->rows_to_join && !join_bloom_filter_candidates.empty();

    return rightTableCanBeReranged() || canConvertToFixedHashMap() || needs_shared_filter_publish || needs_join_bloom_filter;
}

void HashJoin::runPostBuildPhase()
{
    tryRerangeRightTableData();
    tryConvertToFixedHashMap();
    publishSharedRuntimeFilters();
    if (!join_bloom_filter_candidates.empty() && data && data->rows_to_join)
        join_bloom_filter = HashJoinBloomFilter::create(*data->tables.front(), takeJoinBloomFilterCandidates());
}

void HashJoin::takeOverJoinBloomFilters()
{
    /// For a table that the Bloom filter build cannot read, the build streams keep their filters. A `key32` or `key64` table that
    /// `tryConvertToFixedHashMap` makes direct-addressed after the build is declined in `HashJoinBloomFilter::create`.
    const Type key_type = keyType();
    if (!HashJoinTable::canWriteRuntimeBloomFilterHashes(key_type))
    {
        if (!table_join->getSharedRuntimeFilterDescriptors().empty())
            LOG_TRACE(
                log,
                "{}The join does not take over runtime filters: its hash table {}",
                instance_log_id,
                HashJoinTable::isDirectAddressed(key_type) ? "is direct-addressed" : "keeps only key hashes");
        return;
    }
    join_bloom_filter_candidates = leaveBloomFiltersToJoin(*table_join, right_table_keys, /*decides_from_probed_rows=*/true);
}

VectorWithMemoryTracking<JoinBloomFilterCandidate> HashJoin::takeJoinBloomFilterCandidates()
{
    return std::exchange(join_bloom_filter_candidates, {});
}

namespace JoinProbe
{
void reportProbeHits(HashJoinBloomFilter & sink, size_t rows, size_t found_keys)
{
    sink.onProbedRows(rows, found_keys);
}
}
}
