#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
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
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/JoinParameters.h>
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
#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>
#include <Interpreters/HashJoin/HashJoinResult.h>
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
bool useZeroCopyApproach(const Block & header)
{
    constexpr auto threshold = sizeof(IColumn::Selector::value_type);
    const auto & data_types = header.getDataTypes();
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
/// `JoinHashTableGrower::round_max_fill_percent`, which an accurate sketch never reaches.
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

RobinHoodMode robinHoodMode(const JoinParameters & parameters)
{
    if (parameters.settings.enable_robin_hood_hash_for_joins)
        return RobinHoodMode::Always;
    return parameters.settings.enable_robin_hood_hash_under_memory_pressure ? RobinHoodMode::OnMemoryPressure : RobinHoodMode::Never;
}

Columns selectColumns(const Columns & columns, const VectorWithMemoryTracking<size_t> & positions)
{
    Columns selected_columns;
    selected_columns.reserve(positions.size());
    for (size_t position : positions)
        selected_columns.push_back(columns[position]);
    return selected_columns;
}

std::pair<Columns, Columns> extractRowStoreColumns(const Columns & columns, const ColumnAccessIndexes & access_indexes)
{
    Columns row_store_columns;
    Columns remaining_columns;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (access_indexes[i].type == ColumnAccessIndex::Type::RowStore)
            row_store_columns.push_back(columns[i]);
        else
            remaining_columns.push_back(columns[i]);
    }

    return {row_store_columns, remaining_columns};
}

Chunk materializeStoredBlock(StoredBlock & stored_block, const ColumnAccessIndexes & access_indexes)
{
    const size_t num_rows = stored_block.blockRows();
    if (access_indexes.empty())
        return Chunk(std::move(stored_block.columns), num_rows);

    MutableColumns row_store_columns;
    if (stored_block.hasRowStore())
        row_store_columns = stored_block.row_store->scatterRows(0, num_rows);

    Columns result(access_indexes.size());
    for (size_t i = 0; i < access_indexes.size(); ++i)
    {
        const auto & access_index = access_indexes[i];
        if (access_index.type == ColumnAccessIndex::Type::RowStore)
            result[i] = std::move(row_store_columns[access_index.index]);
        else
            result[i] = std::move(stored_block.columns[access_index.index]);
    }
    return Chunk(std::move(result), num_rows);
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

void HashJoin::syncAndSpillBeforeSeal(ISpillable * spillable)
{
    const auto query = currentQueryStatus();
    if (MemoryReservation * reservation = query ? query->getMemoryReservation() : nullptr)
        reservation->syncAndSpillBeforeSeal(spillable, query->getMemoryTracker());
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

/// The positions of the right columns a join with several disjuncts adds to the result. Every right key is read to build
/// the maps, but only the keys the query asks for belong in the result.
static VectorWithMemoryTracking<size_t> rightColumnsToAddWithSeveralDisjuncts(
    const HashJoinClauses & clauses, const VectorWithMemoryTracking<bool> & is_result_column)
{
    VectorWithMemoryTracking<bool> is_key(is_result_column.size(), false);
    for (const auto & clause : clauses)
        for (size_t position : clause.right_keys)
            is_key[position] = true;

    VectorWithMemoryTracking<size_t> positions;
    for (size_t position = 0; position < is_result_column.size(); ++position)
        if (!is_key[position] || is_result_column[position])
            positions.push_back(position);
    return positions;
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
            if (keys.null_map_holder && !containsNullMap(keys.materialized_keys_holder, keys.null_map_holder.get())
                && !containsNullMap(stored->columns, keys.null_map_holder.get()))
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

/// A round borrows the frozen queue. The owner changes the stage under the exclusive lock. Workers hold it shared.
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
    /// What the workers share when the tables have a build slot per bucket. Null for tables with one slot.
    std::unique_ptr<JoinPartitionedBuild::SharedBuild> partitioned;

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

    /// A worker calls it before it scatters or inserts a block or a partition.
    void checkBeforeInsert() const
    {
        if (query_status)
            query_status->checkTimeLimit();
        fiu_do_on(FailPoints::hash_join_throw_before_round_block_insert, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before inserting a block in a hash join round");
        });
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

    explicit DelayedBuild(size_t num_streams) : sketches(num_streams), stopped_streams(num_streams) {}

    /// Stores, lookups and the workers of a round share this lock.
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
    /// Where the workers of `round->partitioned` wait.
    JoinPartitionedBuild::Wakeup scatter_wakeup;
    std::optional<BuildRound> round;

    bool stopped() const
    {
        return stop.load(std::memory_order_relaxed) || round_refused.load(std::memory_order_relaxed);
    }

    /// The waiting counts include all streams until `openRound` finishes planning.
    std::atomic<size_t> waiting_rows = 0;
    /// What the waiting blocks hold: their stored columns and the key columns beyond them.
    std::atomic<size_t> waiting_block_bytes = 0;
    std::atomic<size_t> rows_at_refresh = 0;
    /// Written by the refresher under `refresh_mutex`, read by `openRound` under the exclusive lock.
    RoundPlan last_plan;
    /// Count all rows processed, including duplicates discarded before storage.
    std::atomic<size_t> rows_taken = 0;
    /// Estimated nodes through the last completed round.
    size_t list_nodes = 0;
    /// Claimed by the store that refreshes the estimate. The other stores go on meanwhile, up to a bound on the rows they add, see
    /// `updateAfterStore`.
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
    /// Only `insertStorageJoinChunk` clears it.
    std::atomic<bool> limit_reached = false;

    /// Once admitted, the blocks are in the current round and must not count towards the next one.
    void resetWaitingCounters()
    {
        rows_taken.fetch_add(waiting_rows.exchange(0, std::memory_order_relaxed), std::memory_order_relaxed);
        waiting_block_bytes.store(0, std::memory_order_relaxed);
        rows_at_refresh.store(0, std::memory_order_relaxed);
        estimated_next_round_bytes.store(0, std::memory_order_relaxed);
        estimated_min_next_round_bytes.store(0, std::memory_order_relaxed);
        waiting_key_bytes = 0;
        round_requested.store(false, std::memory_order_relaxed);
    }
};

/// The columns of an input that the result of the join has. The build of a table of the `Join` engine has no result.
static VectorWithMemoryTracking<bool> getColumnsOfResult(const JoinSpec & spec, JoinTableSide side)
{
    VectorWithMemoryTracking<bool> is_result_column(spec.getHeader(side).columns(), false);
    for (const auto & output : spec.outputs)
        if (output.side == side)
            is_result_column[output.position] = true;
    return is_result_column;
}

static HashJoinClauses getClausesOfSpecification(const JoinSpec & spec)
{
    HashJoinClauses clauses;
    clauses.reserve(spec.clauses.size());
    for (const auto & clause_spec : spec.clauses)
    {
        auto & clause = clauses.emplace_back();
        for (const auto & key : clause_spec.keys)
        {
            clause.left_keys.push_back(key.left);
            clause.right_keys.push_back(key.right);
        }
        clause.left_condition = clause_spec.left_condition;
        clause.right_condition = clause_spec.right_condition;
    }
    return clauses;
}

HashJoin::HashJoin(
    JoinParametersPtr parameters_,
    SharedHeader right_sample_block_,
    bool any_take_last_row_,
    const String & instance_id_,
    HashJoinBuildLayout build_layout_,
    const HashJoinStatsCollectingParams & stats_collecting_params_,
    const HashJoinBuildPolicy & policy)
    : parameters(std::move(parameters_))
    , kind(parameters->spec->kind)
    , strictness(parameters->spec->strictness)
    , clauses(getClausesOfSpecification(*parameters->spec))
    , any_take_last_row(any_take_last_row_)
    , instance_id(instance_id_)
    , build_layout(build_layout_)
    , build_owner(policy.owner)
    , asof_inequality(parameters->spec->asof)
    , data(std::make_shared<RightTableData>(build_layout, policy.budget))
    , right_sample_block(*right_sample_block_)
    , max_joined_block_rows(parameters->settings.max_joined_block_size_rows)
    , max_joined_block_bytes(parameters->settings.max_joined_block_size_bytes)
    , joined_block_split_single_row(parameters->settings.joined_block_split_single_row)
    , enable_lazy_columns_replication(parameters->settings.enable_lazy_columns_replication)
    , enable_prefetch(parameters->settings.enable_software_prefetch_in_join)
    , stats_collecting_params(stats_collecting_params_)
    , instance_log_id(!instance_id_.empty() ? "(" + instance_id_ + ") " : "")
    , log(getLogger("HashJoin"))
    , delayed(std::make_unique<DelayedBuild>(data->num_build_streams))
{
    if (isCrossOrComma(kind))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "HashJoin cannot execute {}", kind);

    if (clauses.empty())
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

    if (parameters->spec->mixed)
        validateAdditionalFilterExpression(parameters->spec->mixed->actions);

    used_flags = std::make_unique<JoinStuff::JoinUsedFlags>();

    if (parameters->collectAnalyzeStats())
        matched_rows_stats = std::make_unique<MatchedRowsStats>(kind, strictness, parameters->settings.join_analyze_mode);

    const auto & join_spec = *parameters->spec;
    if (join_spec.right_header->columns() != right_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The right header [{}] of a hash join does not have the columns of its specification [{}]",
            right_sample_block.dumpNames(), join_spec.right_header->dumpNames());

    is_left_column_of_result = getColumnsOfResult(join_spec, JoinTableSide::Left);
    const auto is_right_column_of_result = getColumnsOfResult(join_spec, JoinTableSide::Right);

    if (clauses.size() == 1)
    {
        JoinCommon::splitAdditionalColumns(
            clauses.front().right_keys, right_sample_block,
            right_table_keys, right_table_keys_positions, columns_to_add_positions);
        initRequiredRightKeys(is_right_column_of_result);
        /// The blocks of a `Join` engine table do not keep the keys of an INNER or LEFT join.
        if (!parameters->storage_join)
            moveKeysThatCannotBeRestoredFromLeft();
    }
    else
    {
        /// With several disjuncts a right key can differ from the left key it matched - the match may
        /// have come from another clause - so it cannot be restored from the left column the way
        /// `required_right_keys` does it, and a key the query asks for stays a column the join adds.
        /// The keys nobody asks for are needed to build the maps and for nothing else.
        right_table_keys = materializeBlock(right_sample_block);
        for (size_t position = 0; position < right_table_keys.columns(); ++position)
            right_table_keys_positions.push_back(position);
        columns_to_add_positions = rightColumnsToAddWithSeveralDisjuncts(clauses, is_right_column_of_result);
    }

    columns_to_add.reserve(columns_to_add_positions.size());
    for (size_t position : columns_to_add_positions)
    {
        const auto & column = right_sample_block.getByPosition(position);
        columns_to_add.emplace_back(column.name, column.type);
    }

    /// For each clause, the positions of its keys in `right_table_keys`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> keys_in_right_table_keys;
    for (const auto & clause : clauses)
    {
        auto & positions = keys_in_right_table_keys.emplace_back();
        for (size_t right_key : clause.right_keys)
            positions.push_back(std::ranges::find(right_table_keys_positions, right_key) - right_table_keys_positions.begin());
    }

    /// Detect a single non-nullable LowCardinality key before the keys are materialized below, so it
    /// can use a dictionary-aware map. Restricted to a single disjunct and non-two-level maps for now.
    std::optional<Type> low_cardinality_method;
    if (clauses.size() == 1 && !build_layout.two_level && strictness != JoinStrictness::Asof)
    {
        const auto & only_clause_keys = keys_in_right_table_keys.front();
        if (only_clause_keys.size() == 1)
            low_cardinality_method = tryGetLowCardinalityMethod(right_table_keys.getByPosition(only_clause_keys[0]).column);
    }

    materializeBlockInplace(right_table_keys);
    initRightBlockStructure(data->sample_block, data->saved_columns_positions);
    /// The sample of the saved columns has their layout already; it gets their representation.
    data->sample_block.setColumns(
        JoinCommon::materializeRightColumns(data->sample_block.getColumns(), data->sample_block, data->sample_block));
    {
        VectorWithMemoryTracking<size_t> own_positions(right_sample_block.columns());
        iota(own_positions.data(), own_positions.size(), size_t(0));
        bindSavedColumns(own_positions);
    }

    if (!parameters->isRowStoreEnabled() || data->sample_block.columns() == 0)
        data->row_store_state = RowStoreState::Disabled;

    size_t disjuncts_num = clauses.size();
    /// Publish the row store layout before any `FillingRightJoinSide` thread can call `addChunk`.
    initRowStore();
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

    const Columns right_key_columns = right_table_keys.getColumns();
    for (const auto & clause_keys : keys_in_right_table_keys)
    {
        ColumnRawPtrs key_columns = JoinCommon::extractKeysForJoin(right_key_columns, clause_keys);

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
    if (parameters->settings.enable_packed_string_keys_in_hash_join && *selected_join_method == Type::key_string)
    {
        selected_join_method = Type::key_packed_string;
        LOG_TRACE(log, "{}Using packed keys for the single String join key", instance_log_id);
    }

    const auto maps_kind = getMapsKind();
    /// Multiple clauses and mixed right-side predicates can match different rows of one cell.
    use_row_flags = !parameters->spec->hasOneClause() || (parameters->spec->mixed && isRightOrFull(kind));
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
                robinHoodMode(*parameters),
                data->growth_budget));
    }
    chassert(std::ranges::all_of(data->tables, [&](const auto & table) { return table->type() == keyType(); }));

    LOG_TRACE(log, "{}Join hash table type: {}", instance_log_id, keyType());
    LOG_TEST(
        log,
        "{}Keys: {}, datatype: {}, kind: {}, strictness: {}, right header: {}",
        instance_log_id,
        join_spec.formatClauses(),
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

    if (join_spec.mixed)
    {
        const auto & predicate = *join_spec.mixed;
        auto & condition = mixed_condition.emplace();
        condition.actions = predicate.actions;

        ActionsDAG::InputPositions identity_positions;
        auto predicate_input = predicate.inputs.begin();
        for (const auto & required_column : predicate.actions->getRequiredColumnsWithTypes())
        {
            JoinColumnSource source = *predicate_input;
            ++predicate_input;

            if (source.side == JoinTableSide::Right)
            {
                source.position = getSavedPosition(source.position);
                /// `buildAdditionalFilter` copies the stored column into a column of the required type,
                /// so a stored column of another type would be read through a mismatched `IColumn` interface.
                const auto & stored = data->sample_block.getByPosition(source.position);
                if (!stored.type->equals(*required_column.type))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Column {} required by the mixed JOIN ON condition has type {}, "
                        "but the stored right column {} has type {}",
                        required_column.name,
                        required_column.type->getName(),
                        stored.name,
                        stored.type->getName());
            }

            condition.sources.push_back(source);
            identity_positions.emplace_back(condition.input_header.columns());
            condition.input_header.insert(ColumnWithTypeAndName(nullptr, required_column.type, required_column.name));
        }
        condition.input_positions = predicate.actions->getInputPositions(condition.input_header, identity_positions);
    }

    checkTypesOfClauseColumns(*join_spec.left_header, /*check_conditions=*/ false);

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
        && parameters->spec->set_operation != JoinSetOperation::ExceptDistinct;

    return all_join_was_promoted_to_right_any // It means that we built hash tables for ALL strictness, but upon finishing found out that we can switch to RIGHT ANY.
                                              // In this case we still have to use ALL maps.
        || parameters->spec->mixed.has_value()
        || right_anti_emits_all_rows;
}

/// A set map answers whether a key is present and nothing else, so it fits exactly those joins whose
/// result can never contain a value taken from a right row.
bool HashJoin::canUseSetMaps() const
{
    if (!parameters->settings.enable_join_key_only_hash_tables)
        return false;

    /// A mixed join expression is evaluated against the right rows themselves.
    if (preferUseMapsAll() || parameters->spec->mixed)
        return false;

    /// `StorageJoin` reads its rows back out of the maps, both to `SELECT` from the table and for
    /// `joinGet`.
    if (parameters->hasPreparedStorage())
        return false;

    /// INNER ANY emits one left row per key, so it needs only the keys when no right column is selected. With several
    /// disjuncts two left rows can reach the same right row through different keys, so the join marks the row itself.
    if (kind == JoinKind::Inner && strictness == JoinStrictness::Any)
        return parameters->spec->hasOneClause() && columns_to_add.empty();

    if (kind != JoinKind::Left)
        return false;

    /// LEFT ANTI emits a left row only when its key is missing, and fills the right columns with
    /// defaults, so no right row is ever read whatever is selected from the right side.
    if (strictness == JoinStrictness::Anti)
        return true;

    /// LEFT SEMI emits the matched left row alone, so it qualifies when nothing of the right side
    /// besides the join keys - which are taken from the left row - is selected.
    return strictness == JoinStrictness::Semi && columns_to_add.empty();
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

bool HashJoin::canRemoveColumnsFromLeftBlock(const JoinParameters & parameters)
{
    return parameters.spec->strictness != JoinStrictness::RightAny;
}

bool HashJoin::canRemoveColumnsFromLeftBlock() const
{
    return canRemoveColumnsFromLeftBlock(*parameters);
}

/// The left columns, the added columns, the right key of an `ASOF` join, and the other required right keys.
VectorWithMemoryTracking<JoinColumnSource> HashJoin::getResultSources() const
{
    VectorWithMemoryTracking<JoinColumnSource> sources;

    const bool removes_left_columns = canRemoveColumnsFromLeftBlock();
    for (size_t position = 0; position < is_left_column_of_result.size(); ++position)
        if (!removes_left_columns || is_left_column_of_result[position])
            sources.push_back({JoinTableSide::Left, position});

    for (size_t position : columns_to_add_positions)
        sources.push_back({JoinTableSide::Right, position});

    const auto asof_key = rightAsofKey();
    if (asof_key)
        sources.push_back({JoinTableSide::Right, *asof_key});

    for (size_t position : required_right_keys_positions)
        if (position != asof_key)
            sources.push_back({JoinTableSide::Right, position});

    return sources;
}

void HashJoin::initRightBlockStructure(Block & saved_block_sample, VectorWithMemoryTracking<size_t> & saved_columns_positions)
{
    /// A switch can interleave stored blocks with fresh input. Keep the original order and nullability for both.
    if (build_owner != HashJoinBuildPolicy::Owner::Direct)
    {
        saved_block_sample = materializeBlock(right_sample_block);
        saved_columns_positions.resize(right_sample_block.columns());
        iota(saved_columns_positions.data(), saved_columns_positions.size(), size_t(0));
        return;
    }

    if (isRightOrFull(kind) || !parameters->spec->hasOneClause() || parameters->spec->mixed)
    {
        saved_block_sample = right_table_keys.cloneEmpty();
        saved_columns_positions = right_table_keys_positions;
    }
    else if (const auto asof_key = rightAsofKey())
    {
        /// Save the ASOF key. It is not the last column of `right_table_keys` when an equality reads it too.
        const size_t key = std::ranges::find(right_table_keys_positions, *asof_key) - right_table_keys_positions.begin();
        saved_block_sample.insert(right_table_keys.safeGetByPosition(key));
        saved_columns_positions.push_back(*asof_key);
    }

    /// Save non key columns
    for (size_t i = 0; i < columns_to_add.size(); ++i)
    {
        if (std::ranges::contains(saved_columns_positions, columns_to_add_positions[i]))
            continue;
        saved_block_sample.insert(ColumnWithTypeAndName(columns_to_add[i].type, columns_to_add[i].name));
        saved_columns_positions.push_back(columns_to_add_positions[i]);
    }
}

void HashJoin::initRequiredRightKeys(const VectorWithMemoryTracking<bool> & is_right_column_of_result)
{
    const auto & join_spec = parameters->spec;
    const auto & clause = clauses.front();
    for (size_t i = 0; i < clause.right_keys.size(); ++i)
    {
        const size_t right_key = clause.right_keys[i];
        if (!is_right_column_of_result[right_key] || std::ranges::contains(required_right_keys_positions, right_key))
            continue;

        auto key = right_sample_block.getByPosition(right_key);
        /// A key of a table of the `Join` engine that `USING` promotes is `Nullable` in the result.
        const auto & result_type = join_spec->right_header->getByPosition(right_key).type;
        if (!key.type->equals(*result_type))
        {
            key.type = result_type;
            key.column = nullptr;
        }

        required_right_keys.insert(std::move(key));
        required_right_keys_positions.push_back(right_key);
        required_right_keys_sources.push_back(clause.left_keys[i]);
    }
}

/// A float key also matches a left key with the other sign of zero, so it is read from the right row. The other keys move
/// with it to keep the key order that `MergeJoin` emits, which `JoinSwitcher` can switch to.
void HashJoin::moveKeysThatCannotBeRestoredFromLeft()
{
    const auto is_asof_key = [&](size_t i) { return required_right_keys_positions[i] == rightAsofKey(); };

    bool has_float_key = false;
    for (size_t i = 0; i < required_right_keys.columns(); ++i)
        has_float_key |= !is_asof_key(i) && hasTypeThatCanContainFloat(required_right_keys.getByPosition(i).type);
    if (!has_float_key)
        return;

    Block restorable_keys;
    VectorWithMemoryTracking<size_t> restorable_keys_positions;
    VectorWithMemoryTracking<size_t> restorable_keys_sources;
    for (size_t i = 0; i < required_right_keys.columns(); ++i)
    {
        const size_t right_key = required_right_keys_positions[i];
        if (is_asof_key(i))
        {
            restorable_keys.insert(required_right_keys.getByPosition(i));
            restorable_keys_positions.push_back(right_key);
            restorable_keys_sources.push_back(required_right_keys_sources[i]);
        }
        else if (!std::ranges::contains(columns_to_add_positions, right_key))
        {
            columns_to_add_positions.push_back(right_key);
        }
    }

    required_right_keys = std::move(restorable_keys);
    required_right_keys_positions = std::move(restorable_keys_positions);
    required_right_keys_sources = std::move(restorable_keys_sources);
}

std::optional<size_t> HashJoin::rightAsofKey() const
{
    if (strictness != JoinStrictness::Asof)
        return {};
    return clauses.front().right_keys.back();
}

std::optional<size_t> HashJoin::requiredAsofKey() const
{
    const auto asof_key = rightAsofKey();
    if (!asof_key)
        return {};
    const auto required = std::ranges::find(required_right_keys_positions, *asof_key);
    if (required == required_right_keys_positions.end())
        return {};
    return required - required_right_keys_positions.begin();
}

void HashJoin::bindSavedColumns(const VectorWithMemoryTracking<size_t> & build_positions)
{
    const auto & positions = data->saved_columns_positions;
    saved_positions.assign(right_sample_block.columns(), std::nullopt);
    for (size_t right_position = 0; right_position < right_sample_block.columns(); ++right_position)
    {
        const auto saved = std::ranges::find(positions, build_positions[right_position]);
        if (saved != positions.end())
            saved_positions[right_position] = saved - positions.begin();
    }

    columns_to_add_saved_positions.clear();
    for (size_t right_position : columns_to_add_positions)
        columns_to_add_saved_positions.push_back(getSavedPosition(right_position));
}

size_t HashJoin::getSavedPosition(size_t right_position) const
{
    const auto & saved = saved_positions[right_position];
    if (!saved)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The join does not save column {} of the right header [{}]", right_position, right_sample_block.dumpNames());
    return *saved;
}

void HashJoin::materializeColumnsFromLeftChunk(Chunk & chunk) const
{
    /** If you use FULL or RIGHT JOIN, then the columns from the "left" table must be materialized.
      * Because if they are constants, then in the "not joined" rows, they may have different values
      *  - default values, which can differ from the values of these constants.
      */
    if (kind == JoinKind::Right || kind == JoinKind::Full)
    {
        materializeChunk(chunk);
    }
}

/// A row store is worth building when reading one output row's payload from it takes at least this
/// many fewer cache misses than reading it column by column.
static constexpr size_t MIN_CACHE_MISSES_SAVED_BY_ROW_STORE = 2;

void HashJoin::initRowStore()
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
    const auto columns = data->sample_block.getColumns();
    const auto types = data->sample_block.getDataTypes();
    const auto & saved_columns_positions = data->saved_columns_positions;
    const std::optional<size_t> asof_key = rightAsofKey();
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
    auto can_be_in_row_store = [&](size_t saved_position)
    {
        const size_t right_position = saved_columns_positions[saved_position];
        return std::ranges::binary_search(parameters->row_store_candidate_columns, right_position)
            && !is_wrapped(*columns[saved_position])
            && (std::ranges::contains(columns_to_add_positions, right_position) || right_position == asof_key);
    };

    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (can_be_in_row_store(i))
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

bool HashJoin::addChunk(Chunk chunk, JoinBuildContext context)
{
    return tryAddChunk(chunk, context, countOnly) != AddChunkResult::StopReading;
}

StoredBlock HashJoin::makeStoredBlock(const Chunk & chunk, bool shrink) const
{
    if (storage_join_lock)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addChunk called when HashJoin locked to prevent updates");

    Columns saved = selectColumns(chunk.getColumns(), data->saved_columns_positions);
    if (shrink)
        for (auto & column : saved)
            column = column->cloneResized(column->size());
    assertBlocksHaveEqualStructureAllowReplicated(data->sample_block, data->sample_block.cloneWithColumns(saved), "joined block");

    if (data->row_store_state != RowStoreState::Initialized)
        return {std::move(saved), chunk.getNumRows()};

    auto [row_columns, columns] = extractRowStoreColumns(saved, data->column_access_indexes);
    return {std::move(columns), chunk.getNumRows(), RowDataStore::create(data->row_store_layout, row_columns)};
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

HashJoin::AddChunkResult HashJoin::tryAddChunk(const Chunk & source_chunk, JoinBuildContext context, CheckChunk check_chunk)
{
    const Block & header = *getJoinSpec().right_header;
    if (source_chunk.getNumColumns() != header.columns())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "A right chunk of a hash join has {} columns for the header [{}]",
            source_chunk.getNumColumns(),
            header.dumpNames());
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
        return limitReached() && (build_owner == HashJoinBuildPolicy::Owner::Grace || isStreamStopped(stream));
    };
    /// A later round marks the streams whose blocks it took in `closeRound`.
    const auto accepted_or_stop = [&](bool accepted_after_limit)
    {
        if (accepted_after_limit)
            stopStream(stream);
        return stopped_by_limit() ? AddChunkResult::StopReading : AddChunkResult::Accepted;
    };

    if (stopped_by_limit())
        return AddChunkResult::StopReading;
    Columns source_columns = source_chunk.getColumns();
    JoinCommon::materializeRightColumns(source_columns, header, data->sample_block, data->saved_columns_positions);
    Chunk chunk(std::move(source_columns), source_chunk.getNumRows());

    if (unlikely(chunk.getNumRows() > std::numeric_limits<decltype(RowRef::row_no)>::max()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in right table block for HashJoin: {}", chunk.getNumRows());

    /// Share the prepared keys between lookup, sketch and insert. Filtering changes the columns.
    VectorWithMemoryTracking<JoinOnKeyColumns> clause_keys;
    clause_keys.reserve(clauses.size());
    const auto prepare_keys = [&]
    {
        clause_keys.clear();
        VectorWithMemoryTracking<ColumnPtr> prepared(chunk.getNumColumns());
        for (const auto & clause : clauses)
            clause_keys.emplace_back(chunk, clause.right_keys, clause.right_condition, isLowCardinalityType(keyType()), prepared);
    };
    prepare_keys();

    /// The null map already excludes `ASOF` rows with no time. Keep the original row numbers
    /// for mixed blocks, and skip a block with no eligible time.
    size_t null_times = 0;
    if (strictness == JoinStrictness::Asof)
    {
        const auto * time = typeid_cast<const ColumnNullable *>(clause_keys.front().materialized_keys_holder.back().get());
        if (auto nulls = time ? time->tryGetNullMapData() : std::nullopt)
            null_times = countBytesInFilter(*nulls);
        if (null_times == chunk.getNumRows())
            return accepted_or_stop(limitReached());
    }

    /// `RIGHT` and `FULL` return the skipped rows after the probe. Reuse the same mask for both phases.
    if (isRightOrFull(kind) && !use_row_flags)
    {
        auto & keys = clause_keys.front();
        if (keys.join_mask_column.getKind() != JoinCommon::JoinMask::Kind::AllTrue)
        {
            auto skipped = ColumnUInt8::create();
            keys.buildRowSkipData(skipped->getData());
            keys.null_map = skipped->getData();
            keys.null_map_holder = std::move(skipped);
            keys.join_mask_column = JoinCommon::JoinMask(true, chunk.getNumRows());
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
            return AddChunkResult::StopReading;
    }
    const bool checked_known_keys = store_lock && delayed->rows_taken.load(std::memory_order_relaxed);
    if (checked_known_keys)
    {
        const size_t rows = chunk.getNumRows();
        if (!dropRowsOfKnownKeys(chunk, clause_keys.front()))
            return accepted_or_stop(limitReached());
        dropped_rows = rows - chunk.getNumRows();
        /// Preparing the keys again would lose the `RIGHT` or `FULL` null map folded above.
        chassert(!isRightOrFull(kind));
        if (dropped_rows)
            prepare_keys();
    }

    const auto spill_check = check_chunk(chunk);

    /// Keep the list node local until the block is accepted. A splice preserves the iterator and the row references.
    const bool shrink = (build_layout.num_slots > 1 && !useZeroCopyApproach(header)) || shrink_blocks.load(std::memory_order_relaxed);
    StoredBlocksList node;
    auto & stored = node.emplace_back(makeStoredBlock(chunk, shrink));
    stored.rows -= null_times;
    WaitingBlock waiting{.stored = node.begin(), .clauses = std::move(clause_keys), .input_stream = static_cast<UInt32>(stream), .shrunk = shrink};
    waiting.bytes = waiting.bytesBeyondStoredBlock();
    const size_t stored_bytes = stored.allocatedBytes();
    const size_t block_bytes = stored_bytes + waiting.bytes;
    size_t key_bytes = 0;
    if (delayed->copies_keys_to_arena)
        for (const auto & keys : waiting.clauses)
            key_bytes += keyColumnBytes(*keys.key_columns.front());

    /// A round can open during preparation. Publish the new sketch only if we admit this block.
    std::shared_ptr<JoinKeySketch> sketch;
    if (parameters->spec->hasOneClause())
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinSketchKeysMicroseconds);
        const auto & keys = waiting.clauses.front();
        sketch = published ? std::make_shared<JoinKeySketch>(*published) : std::make_shared<JoinKeySketch>();
        data->tables.front()->sketchKeys(keys, *sketch);
    }

    if (!store_lock)
        store_lock = lockForStore();
    if (spill_check != SpillCheck::CountOnly && roundRefused())
        return AddChunkResult::Refused;
    if (stopped_by_limit())
        return AddChunkResult::StopReading;

    if (!reserveBlock(block_bytes, spill_check))
    {
        if (!canRunRepeatedRounds())
            return AddChunkResult::Refused;

        /// Inserting the queue can free space, or prove that the table already holds every key in this block.
        bool admitted = false;
        if (hasWaitingRows())
        {
            delayed->round_requested.store(true, std::memory_order_relaxed);
            maybeRunRepeatedRound(check_chunk, store_lock);
            if (roundRefused())
                return AddChunkResult::Refused;
            if (stopped_by_limit())
                return AddChunkResult::StopReading;
            /// The round may hold keys of this block that the table did not have before.
            if (!checked_known_keys && canFilterKnownKeys() && delayed->rows_taken.load(std::memory_order_relaxed))
            {
                store_lock.unlock();
                return tryAddChunk(source_chunk, context, check_chunk);
            }
            admitted = reserveBlock(block_bytes, spill_check);
        }
        if (!admitted)
        {
            IColumn::Filter new_key_rows;
            if (hasWaitingRows() || !canFilterKnownKeys() || findNewKeyRows(waiting.clauses.front(), new_key_rows))
                return AddChunkResult::Refused;
            countRowsDroppedBeforeStore(chunk.getNumRows() + dropped_rows);
            return accepted_or_stop(limitReached());
        }
    }
    const bool accepted_after_limit = limitReached();
    const size_t rows = stored.rows;
    size_t waiting_rows = 0;
    {
        SCOPE_FAIL({ data->budget->release(block_bytes); });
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
        countRowsDroppedBeforeStore(dropped_rows);
        delayed->waiting_key_bytes += key_bytes;
        delayed->waiting_block_bytes.fetch_add(block_bytes, std::memory_order_relaxed);
        waiting_rows = delayed->waiting_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
    }
    doDebugAsserts();
    updateAfterStore(context, rows, waiting_rows, block_bytes, block_bytes - stored_bytes);
    maybeRunRepeatedRound(check_chunk, store_lock);
    return accepted_or_stop(accepted_after_limit);
}

void HashJoin::updateAfterStore(JoinBuildContext context, size_t rows, size_t waiting_rows, size_t block_bytes, size_t extra)
{
    /// Even if the spill threshold allows another block, the query may need to free its waiting key columns.
    if (extra
        && data->waiting_bytes.load(std::memory_order_relaxed) + block_bytes > getQueryRoom())
        delayed->round_requested.store(true, std::memory_order_relaxed);

    /// Refresh after 1/16 growth. Wait for another stream's refresh only after 1/8 and a block per stream.
    const size_t rows_at_refresh = delayed->rows_at_refresh.load(std::memory_order_relaxed);
    const bool needs_estimate = build_owner != HashJoinBuildPolicy::Owner::Direct
        || parameters->getSizeLimits().max_bytes || canRunRepeatedRounds();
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
    const auto & limits = parameters->getSizeLimits();
    /// Let each worker compact its own blocks, including those stored before this point.
    if (limits.max_bytes && bytes_after_next_round > limits.max_bytes / 2)
        shrink_blocks.store(true, std::memory_order_relaxed);
    const size_t keys_bound = getTotalRowCount() + waiting_rows * data->tables.size();
    if ((limits.max_rows && keys_bound >= limits.max_rows) || (limits.max_bytes && bytes_after_next_round >= limits.max_bytes))
        delayed->round_requested.store(true, std::memory_order_relaxed);
}

bool HashJoinTable::WorkerMemory::reserveChunk(size_t growth, size_t table_growth)
{
    reportAllocation(table_growth);
    return round.tryAcquireArena(growth);
}

void HashJoinTable::WorkerMemory::reportAllocation(size_t table_growth)
{
    if (!round.check_room || !round.query_status || (!table_growth && reported_arena_bytes == pool.allocatedBytes()))
        return;
    if (auto * reservation = round.query_status->getMemoryReservation())
    {
        /// Hand the new table buffers and arena chunks over to the tracker. The next reservation
        /// must still cover other workers' pending allocations.
        CurrentThread::flushUntrackedMemory();
        const size_t grown = pool.allocatedBytes() - reported_arena_bytes + table_growth;
        std::lock_guard lock(round.arena_mutex);
        chassert(grown <= round.reserved_growth);
        reservation->releaseGrowth(round.query_status->getMemoryTracker(), static_cast<ResourceCost>(grown));
        round.reserved_growth -= grown;
        reported_arena_bytes = pool.allocatedBytes();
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
            {.pool = pool, .round = round, .checked = round.checked},
            keys,
            stored.block_no,
            anyTakeLastRow(),
            enableSoftwarePrefetch(),
            asof_type,
            asof_inequality};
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
        context.referenced = keepBlockWithSkippedNulls(waiting, keys, context.referenced);
    }

    /// Every disjunct has seen the block. A later clause cannot discard an earlier clause's reference.
    if (use_row_flags && !use_set_maps)
        waiting.referenced = true;
    return true;
}

bool HashJoin::keepBlockWithSkippedNulls(WaitingBlock & waiting, const JoinOnKeyColumns & keys, bool referenced)
{
    /// A skipped `NULL` still keeps its block for the join size limit.
    const bool save_nulls = !use_row_flags && isRightOrFull(kind);
    if (use_set_maps || (!save_nulls && referenced) || !keys.null_map || memoryIsZero(keys.null_map->data(), 0, keys.null_map->size()))
        return referenced;
    if (!save_nulls)
        return true;

    auto & stored = *waiting.stored;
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
    return true;
}

void HashJoin::finishPartitionedBlock(WaitingBlock & waiting, bool referenced)
{
    const bool keep_keys = !use_set_maps || build_owner != HashJoinBuildPolicy::Owner::Direct;
    for (const auto & keys : waiting.clauses)
        if (keepBlockWithSkippedNulls(waiting, keys, referenced) && keep_keys)
            waiting.referenced = true;

    if (use_row_flags && !use_set_maps)
        waiting.referenced = true;
}

JoinPartitionedBuild::BuildTask::BuildTask(HashJoin & join_, HashJoin::BuildRound & round_, size_t worker)
    : join(join_)
    , round(round_)
    , build(*round.partitioned)
    , memory{.pool = *join.data->arenas[worker], .round = round, .checked = round.checked}
    , settings{join.anyTakeLastRow(), join.enableSoftwarePrefetch(), join.asof_type, join.asof_inequality}
    , worker_index(worker)
{
}

JoinPartitionedBuild::Result JoinPartitionedBuild::BuildTask::run()
{
    SCOPE_EXIT({
        if (!all_values_unique)
            join.all_values_unique.store(false, std::memory_order_relaxed);
    });
    return std::visit([&]<typename Maps>(const Maps &) { return runWithMaps<Maps>(); }, table(0).maps);
}

HashJoinTable & JoinPartitionedBuild::BuildTask::table(size_t clause) const
{
    return *join.data->tables[clause];
}

void JoinPartitionedBuild::BuildTask::checkBeforeInsert() const
{
    round.checkBeforeInsert();
}

void JoinPartitionedBuild::BuildTask::releaseKeyColumns(const InputBlock & input) const
{
    /// `build.blocks` lists the waiting blocks in their order.
    auto & block = join.delayed->waiting[&input - build.blocks.data()];
    /// The null map and the mask stay for `finishPartitionedBlock`. The clauses stay too: `closeRound` takes a block
    /// without clauses for a finished one.
    for (auto & keys : block.clauses)
    {
        keys.key_columns.clear();
        keys.materialized_keys_holder.clear();
    }
    const size_t kept = block.bytesBeyondStoredBlock();
    chassert(kept <= block.bytes);
    const size_t released = block.bytes - kept;
    join.data->releaseBytes(released);
    join.data->waiting_bytes.fetch_sub(released, std::memory_order_relaxed);
    block.bytes = kept;
}

bool JoinPartitionedBuild::BuildTask::exhausted() const
{
    return round.checked && join.data->budget->exhausted();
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

size_t HashJoin::getPositionOfColumnToAdd(const String & column_name) const
{
    const auto column = std::ranges::find(columns_to_add, column_name, &NameAndTypePair::name);
    if (column == columns_to_add.end())
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "StorageJoin doesn't contain column {}", column_name);
    return column - columns_to_add.begin();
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

    const auto & type = columns_to_add[getPositionOfColumnToAdd(column_name)].type;
    if (or_null && JoinCommon::canBecomeNullable(type))
        return JoinCommon::convertTypeToNullable(type);
    return type;
}

/// TODO: return multiple columns as named tuple
/// TODO: return array of values when strictness == JoinStrictness::All
ColumnPtr HashJoin::joinGet(Chunk keys, const NameAndTypePair & result_column) const
{
    bool is_valid = (strictness == JoinStrictness::Any || strictness == JoinStrictness::RightAny) && kind == JoinKind::Left;
    if (!is_valid)
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "joinGet only supports StorageJoin of type Left Any");
    if (keys.getNumColumns() != right_table_keys.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "joinGet got {} key arguments for {} keys of the table", keys.getNumColumns(), right_table_keys.columns());

    static_assert(
        !MapGetter<JoinKind::Left, JoinStrictness::Any, JoinMapsKind::Default>::flagged,
        "joinGet are not protected from hash table changes between block processing");

    const VectorWithMemoryTracking<size_t> attribute_saved_position{
        columns_to_add_saved_positions[getPositionOfColumnToAdd(result_column.name)]};

    JoinProbe::LeftBlockState left_block_state;
    auto res = HashJoinMethods<JoinKind::Left, JoinStrictness::Any, MapsOne>::joinBlockImpl(
        *this, ScatteredBlock{std::move(keys)}, NamesAndTypes{result_column}, attribute_saved_position, left_block_state,
        /* is_join_get = */ true)->next();
    chassert(res.is_last);
    return res.chunk.getColumns().back();
}

void HashJoin::checkTypesOfClauseColumns(const Block & left_block, bool check_conditions) const
{
    const auto check_condition = [](const Block & block, std::optional<size_t> position)
    {
        if (!position)
            return;

        const auto & condition = block.safeGetByPosition(*position);
        if (!condition.type->canBeUsedInBooleanContext())
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Expected logical expression in JOIN ON section, got unexpected column '{}' of type '{}'",
                condition.name, condition.type->getName());
    };

    for (const auto & clause : clauses)
    {
        for (size_t i = 0; i < clause.left_keys.size(); ++i)
        {
            const auto & left = left_block.safeGetByPosition(clause.left_keys[i]);
            const auto & right = right_sample_block.safeGetByPosition(clause.right_keys[i]);
            const auto left_type = JoinCommon::getComparisonTypeOfKey(left.type);
            const auto right_type = JoinCommon::getComparisonTypeOfKey(right.type);
            if (!left_type->equals(*right_type))
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Type mismatch of columns to JOIN by: {} :: {} at left, {} :: {} at right",
                    left.name, left_type->getName(), right.name, right_type->getName());
        }

        if (check_conditions)
        {
            check_condition(left_block, clause.left_condition);
            check_condition(right_sample_block, clause.right_condition);
        }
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

    std::optional<Chunk> next() override
    {
        if (!current_result)
            return {};

        auto result = current_result->next();

        if (result.is_last)
        {
            addMatchedRightRows(matched_right_rows, current_result->getMatchedRightRows());

            if (result.next_block)
                current_result = probe(std::move(*result.next_block));
            else
                current_result.reset();
        }

        return std::move(result.chunk);
    }

    [[nodiscard]] std::optional<size_t> getMatchedRightRows() const override
    {
        return matched_right_rows;
    }

private:
    std::unique_ptr<HashJoinResult> probe(ScatteredBlock block)
    {
        auto * filter = join.join_bloom_filter.get();
        left_block_state.probe_hit_rate_sink = filter && filter->isDeciding() ? filter : nullptr;

        std::unique_ptr<HashJoinResult> res;
        const bool joined = dispatchJoinShape(
            join.kind,
            join.strictness,
            join.getMapsKind(),
            [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
            {
                res = HashJoinMethods<kind_, strictness_, Maps>::joinBlockImpl(
                    join, std::move(block), join.columns_to_add, join.columns_to_add_saved_positions, left_block_state);
            });

        if (!joined)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong JOIN combination: {} {}", join.strictness, join.kind);

        if (filter)
            filter->onProbedBlock();
        return res;
    }

    HashJoin & join;
    JoinProbe::LeftBlockState left_block_state;
    std::unique_ptr<HashJoinResult> current_result;
    std::optional<size_t> matched_right_rows = 0;
};

JoinResultPtr HashJoin::joinChunk(Chunk chunk)
{
    const Block & left_header = *getJoinSpec().left_header;
    if (chunk.getNumColumns() != left_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The left chunk of a hash join has {} columns for the header [{}]", chunk.getNumColumns(), left_header.dumpNames());

    countProbeBlock(chunk.getNumRows());

    checkTypesOfClauseColumns(left_header, /*check_conditions=*/ true);

    materializeColumnsFromLeftChunk(chunk);

    return std::make_unique<ContinuationResult>(*this, ScatteredBlock(std::move(chunk)));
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
                        {.ht_size = ht_size, .source_rows = delayed->rows_taken}, stats_collecting_params.build);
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

HashJoin::RightTableData::~RightTableData()
{
    /// Count allocations that can be freed in parallel. The arenas are released separately.
    static constexpr size_t PARALLEL_DESTROY_THRESHOLD_OBJECTS = 2000;

    /// The blocks that `takeStoredBlock` took carry their own charge.
    budget->release(total_bytes.load(std::memory_order_relaxed) - shared_nullmap_bytes + flag_bytes);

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
        const DataTypes types = parent.savedBlockSample().getDataTypes();
        std::vector<size_t> positions(types.size());
        iota(positions.data(), positions.size(), size_t{0});
        EmitPlan plan = planJoinEmit(*parent.data, positions, types, /*with_gather=*/true);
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
            while (next_block != parent.data->blocks.end() && words.size() < max_block_size)
            {
                const auto block_no = next_block->block_no;
                if (num_buckets <= 1 || block_no % num_buckets == bucket_idx)
                {
                    for (; next_row < next_block->rows && words.size() < max_block_size; ++next_row)
                        if (!parent.used_flags->getUsedSafe(block_no, next_row))
                            words.push_back(RowRef(block_no, next_row).encode());
                    if (next_row < next_block->rows)
                        break;
                }
                next_row = 0;
                ++next_block;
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
            /// `IChunksStream::next` never fills again after an empty fill, so each stream reports its end once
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
    size_t next_row = 0;
    std::vector<GatherColumn> emit_gather;
    std::optional<size_t> emit_row_store_row_length;
};

ChunksStreamPtr HashJoin::getNonJoinedChunks(UInt64 max_block_size) const
{
    return getNonJoinedChunks(max_block_size, 0, 1);
}

bool HashJoin::supportParallelNonJoinedBlocksProcessing() const
{
    return supportParallelJoin() && parameters->settings.parallel_non_joined_rows_processing
        && JoinCommon::hasNonJoinedBlocks(kind, strictness);
}

ChunksStreamPtr HashJoin::getNonJoinedChunks(UInt64 max_block_size, size_t bucket_idx, size_t num_buckets) const
{
    if (!JoinCommon::hasNonJoinedBlocks(kind, strictness) || data->rows_to_join == 0)
        return {};

    const Block result_sample_block = getResultHeader();

    size_t left_columns_count = is_left_column_of_result.size();
    if (canRemoveColumnsFromLeftBlock())
        left_columns_count = std::ranges::count(is_left_column_of_result, true);

    size_t expected_columns_count = left_columns_count + required_right_keys.columns() + columns_to_add.size();
    if (expected_columns_count != result_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Unexpected number of columns in result sample block: {} expected {} ([{}] = {} left columns + [{}] + [{}])",
                        result_sample_block.columns(), expected_columns_count,
                        result_sample_block.dumpNames(), left_columns_count,
                        fmt::join(columns_to_add | std::views::transform(&NameAndTypePair::name), ", "), required_right_keys.dumpNames());

    /// The right columns of the result: the columns to add, then the required keys.
    VectorWithMemoryTracking<size_t> right_positions = columns_to_add_saved_positions;
    for (size_t right_key : required_right_keys_positions)
        right_positions.push_back(getSavedPosition(right_key));

    auto non_joined = std::make_unique<NotJoinedHash>(*this, max_block_size, bucket_idx, num_buckets);
    return std::make_unique<NotJoinedBlocks>(std::move(non_joined), result_sample_block, left_columns_count, right_positions);
}

void HashJoin::reuseJoinedData(const HashJoin & join, const VectorWithMemoryTracking<size_t> & build_positions)
{
    data = join.data;
    bindSavedColumns(build_positions);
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
    chassert(build_owner != HashJoinBuildPolicy::Owner::Direct && !delayed->round);
    const size_t released = countMapBytes();
    for (auto & table : data->tables)
        table->releaseMaps();
    data->arenas.clear();
    *used_flags = {};
    data->budget->release(std::exchange(data->flag_bytes, 0));
    clearWaitingBlocks();
    delayed->sketches.clear();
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
    return {std::move(charge), materializeStoredBlock(taken.front(), data->column_access_indexes)};
}

const DataTypePtr & HashJoin::rightAsofKeyType() const
{
    /// It should be nullable when right side is nullable
    return savedBlockSample().getByPosition(rightAsofKeySavedPosition()).type;
}

void HashJoin::validateAdditionalFilterExpression(ExpressionActionsPtr additional_filter_expression)
{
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
    return parameters->settings.allow_experimental_join_right_table_sorting && !parameters->spec->mixed && isInnerOrLeft(kind)
        && strictness == JoinStrictness::All && !data->sorted && parameters->spec->hasOneClause();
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
        && data->rows_to_join <= parameters->settings.join_to_sort_maximum_table_rows
        && data->avgPerKeyRows() >= parameters->settings.join_to_sort_minimum_perkey_rows;
}

void HashJoin::tryRerangeRightTableData()
{
    if (!rightTableCanBeReranged())
        return;

    /// If the there is no columns to add, means no columns to output, then the rerange would not improve performance by using column's `insertRangeFrom`
    /// to replace column's `insertFrom` to make the output.
    if (columns_to_add.empty())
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
    return !conversion_to_fixed_hash_map_attempted && data->rows_to_join && parameters->settings.enable_join_fixed_hash_table_conversion
        && (keyType() == Type::key32 || keyType() == Type::key64) && parameters->spec->hasOneClause() && strictness != JoinStrictness::Asof;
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

    if (!parameters->settings.join_runtime_filter_from_fixed_hash_table)
        return;

    if (parameters->runtime_filters.empty())
        return;

    if (!parameters->spec->hasOneClause())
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
    for (const auto & [descriptor, right_key] : parameters->runtime_filters)
    {
        if (right_key != right_table_keys_positions.front())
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
    if (const size_t limit = parameters->getSizeLimits().max_bytes)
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
    return parameters->collectExactMatches() && !parameters->spec->mixed;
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
    return hasWaitingRows() ? bytes + delayed->estimated_next_round_bytes.load(std::memory_order_relaxed) : bytes;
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

    JoinKeySketch sketch;
    for (const auto & part : sketches)
        if (part)
            sketch.merge(*part);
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
        plan.arena_bytes = std::min(waiting_rows, growth) * sizeof(RowRefList::Batch);
    }
    if (state.copies_keys_to_arena && waiting_rows)
    {
        /// Only a new key is copied. The sketch includes keys from earlier rounds.
        const size_t new_keys = keys - std::min(keys, table.keys());
        plan.arena_bytes += static_cast<size_t>(
            static_cast<double>(key_bytes) * std::min(1.0, static_cast<double>(new_keys) / static_cast<double>(waiting_rows)));
    }
    plan = sizeBuckets(plan, plan.bucket_cells);

    size_t estimated_bytes = plan.bytes();
    if (!parameters->spec->hasOneClause())
    {
        /// Each clause has its own table and can copy a key per waiting row.
        estimated_bytes = plan.flag_bytes + key_bytes;
        for (const auto & clause : data->tables)
            if (clause->roundBuckets())
            {
                const size_t count = clause->keys() + waiting_rows;
                const auto cells = planGrownBucketCells(*clause, count);
                estimated_bytes += clause->bucketGrowth(cells).extra_bytes;
            }
    }
    state.estimated_next_round_bytes.store(estimated_bytes, std::memory_order_relaxed);
    if (!data->budget->isUnlimited())
        state.estimated_min_next_round_bytes.store(planWithSmallerBuckets(keys, plan).value_or(plan).bytes(), std::memory_order_relaxed);
    state.last_plan = plan;
    state.rows_at_refresh.store(waiting_rows, std::memory_order_relaxed);
    return plan;
}

size_t HashJoin::findNewKeyRows(const JoinOnKeyColumns & keys, IColumn::Filter & new_key_rows) const
{
    /// A refused insert can leave the two-level offsets stale. Keep every row for replay.
    const size_t rows = keys.join_mask_column.getSize();
    if (!rows || delayed->stopped())
        return rows;

    JoinProbe::DisjunctState disjunct{.columns = keys, .key_getter = {}, .skip = {}, .skip_buffer = {}, .ready_keys_buffer = {}};
    /// In batches, so that the match words stay in the cache until they are read.
    constexpr size_t batch_rows = 8192;
    PaddedPODArray<UInt64> words(std::min(rows, batch_rows));
    JoinProbe::FindKeysArgs args{
        .table = *data->tables.front(), .disjunct = disjunct, .rows = {}, .enable_prefetch = enable_prefetch, .words = words.data()};
    const UInt8 * const skip = JoinProbe::skipBytesOf(args);
    const auto mode = JoinProbe::FindKeysMode::Words;
    const JoinProbe::FindKeysFn find_keys = use_set_maps
        ? JoinProbe::selectFindKeys<MapsSet, JoinProbe::PrefetchingLookup>(keyType(), mode, /*fast_path=*/!skip)
        : JoinProbe::selectFindKeys<MapsOne, JoinProbe::PrefetchingLookup>(keyType(), mode, /*fast_path=*/!skip);

    new_key_rows.resize(rows);
    size_t new_rows = 0;
    for (size_t first = 0; first < rows; first += batch_rows)
    {
        const size_t size = std::min(batch_rows, rows - first);
        args.rows = {.first = first, .size = size};
        args.base = first;
        find_keys(args);
        for (size_t i = 0; i < size; ++i)
        {
            const size_t row = first + i;
            new_key_rows[row] = !words[i] && !(skip && skip[row]);
            new_rows += new_key_rows[row];
        }
    }
    return new_rows;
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

bool HashJoin::dropRowsOfKnownKeys(Chunk & chunk, const JoinOnKeyColumns & keys)
{
    auto & state = *delayed;
    /// Probe only while the table holds at least half the estimated keys.
    const size_t known = data->tables.front()->keys();
    if (!chunk.hasRows() || state.estimated_keys.load(std::memory_order_relaxed) > 2 * known)
        return true;
    /// If every earlier row added a key, the extra probe has saved nothing. A byte limit can still need filtering.
    if (build_owner == HashJoinBuildPolicy::Owner::Direct && !parameters->getSizeLimits().max_bytes
        && known == state.rows_taken.load(std::memory_order_relaxed))
        return true;

    IColumn::Filter new_key_rows;
    const size_t unknown_rows = findNewKeyRows(keys, new_key_rows);
    /// When most rows are new, keep the input in place. Copying every column for one known row
    /// can exceed the query limit even when the original columns are already in memory.
    if (unknown_rows == chunk.getNumRows() || (unknown_rows > chunk.getNumRows() / 2 && !parameters->getSizeLimits().max_bytes))
        return true;

    if (!unknown_rows)
    {
        countRowsDroppedBeforeStore(chunk.getNumRows());
        return false;
    }
    Columns columns = chunk.detachColumns();
    for (auto & column : columns)
        column = column->filter(new_key_rows, unknown_rows);
    chunk.setColumns(std::move(columns), unknown_rows);
    return true;
}

size_t HashJoin::RoundPlan::bytes() const
{
    return table_bytes + flag_bytes + arena_bytes;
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
    return used_flags->need_flags && !use_row_flags ? cells + 1 : 0;
}

void HashJoin::settleCellFlags()
{
    if (!cellFlagsBytes(0))
        return;
    const size_t flags = cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    data->budget->settle(data->flag_bytes, flags);
    data->flag_bytes = flags;
}

bool HashJoin::canRunAsRightAny() const
{
    return all_values_unique && strictness == JoinStrictness::All && parameters->spec->hasOneClause()
        && (isInnerOrLeft(kind) || (isRightOrFull(kind) && !parameters->spec->mixed));
}

bool HashJoin::tryMarkRowsOfUniqueKeys()
{
    if (!canRunAsRightAny())
        return false;
    const size_t bytes = data->rows_to_join + (data->stored_columns_index->size() + 1) * sizeof(size_t);
    if (bytes > data->flag_bytes)
    {
        /// The round has reserved a flag per cell. A row with a `NULL` key has no cell.
        const size_t extra = bytes - data->flag_bytes;
        if (bytes > getQueryRoom() || extra > data->budget->remaining() || !delayed->round->tryReserve(extra, extra))
            return false;
    }
    else
        data->budget->release(data->flag_bytes - bytes);
    data->flag_bytes = bytes;
    use_row_flags = true;
    return true;
}

bool HashJoin::canRunRepeatedRounds() const
{
    const auto & table = *data->tables.front();
    /// A set map that must keep the blocks still drops each block that brings no new key, see `HashJoinTable::insert`.
    return !use_row_flags && (use_set_maps || (table.holds<MapsOne>() && !any_take_last_row));
}

bool HashJoin::repeatedRoundDue() const
{
    auto & state = *delayed;
    if (state.stopped())
        return false;
    if (state.round_requested.load(std::memory_order_relaxed))
        return true;
    if (!canRunRepeatedRounds())
        return false;
    /// Compare the key estimate with the rows it was made from, as other streams store while one refreshes it.
    const size_t taken = state.rows_taken.load(std::memory_order_relaxed);
    const size_t rows = taken + state.rows_at_refresh.load(std::memory_order_relaxed);
    const size_t keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t waiting_bytes = state.waiting_block_bytes.load(std::memory_order_relaxed);
    /// A `GraceHashJoin` bucket would split at `max_bytes_in_join`. Even a few repeated keys can free a block. The margin covers
    /// the error of the key estimate.
    const size_t split_bytes = parameters->settings.legacy_join_size_limits_trigger_spilling ? parameters->getSizeLimits().max_bytes : 0;
    if (split_bytes && getByteCountEstimate() >= split_bytes)
        return rows > keys + keys / 16;
    if (rows < 4 * keys)
        return false;
    /// A `GraceHashJoin` bucket takes blocks past the spill threshold when no split can help, and right after a split. Then run
    /// the round as soon as the waiting blocks are half of the join.
    if (data->budget->exhausted() && waiting_bytes >= data->budget->getUsed() / 2)
        return true;
    /// Otherwise double the number of input rows between rounds.
    return state.waiting_rows.load(std::memory_order_relaxed) >= std::max<size_t>(1 << 20, taken);
}

void HashJoin::maybeRunRepeatedRound(CheckChunk check_chunk, std::shared_lock<SharedMutex> & store_lock)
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
        runRepeatedRound(check_chunk, lock, build_layout.num_build_streams);
    }
    store_lock = lockForStore();
}

void HashJoin::runRepeatedRound(CheckChunk check_chunk, std::unique_lock<SharedMutex> & lock, size_t max_workers)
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
    if (openRound(/*last=*/false, check_chunk({}), max_workers))
    {
        {
            state.stage.store(DelayedBuild::Stage::EarlyRound, std::memory_order_relaxed);
            lock.unlock();
            state.stage.notify_all();
            SCOPE_EXIT({ lock.lock(); });
            std::shared_lock worker_lock(state.mutex);
            insertRoundBlocks();
        }
        /// A two-level lookup reads cell offsets. Building their index can allocate, so do it before the cleanup guard runs.
        if (!state.stopped() && build_layout.two_level && canFilterKnownKeys())
            data->tables.front()->computeBucketPrefixes();
    }
    closeRound();
}

size_t HashJoin::getEmptyJoinBytes() const
{
    /// The first row offset exists even with no blocks.
    const size_t flags = used_flags->need_flags && use_row_flags ? sizeof(size_t) : cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    return getTotalByteCount() + flags;
}

void HashJoin::insertStorageJoinChunk(Chunk chunk)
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
        addChunk(std::move(chunk), JoinBuildContext::serial());
        if (!state.waiting.empty())
        {
            std::unique_lock lock(state.mutex);
            runRepeatedRound(countOnly, lock, /*max_workers=*/1);
        }
        /// The known-key filter can drop every row of the block, and then no round checks the limits.
        if (!limitReached() && published == sketch_before)
            parameters->getSizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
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
    using Owner = HashJoinBuildPolicy::Owner;
    auto & state = *delayed;
    auto & round = state.round.emplace(*data);
    const size_t num_blocks = state.waiting.size();
    SCOPE_EXIT({ state.resetWaitingCounters(); });
    HashJoinTable & table = *data->tables.front();
    const bool unlimited = data->budget->isUnlimited();
    bool & checked = round.checked;
    checked = spill_check != SpillCheck::CountOnly && !unlimited;
    /// Only `GraceHashJoin` and `SpillingHashJoin` limit the budget, and both need one disjunct.
    chassert(!checked || parameters->spec->hasOneClause());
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
    const size_t max_bytes_in_join = parameters->getSizeLimits().max_bytes;
    const bool may_reach_max_bytes = num_blocks && max_bytes_in_join && state.checks_join_size_limits.load(std::memory_order_relaxed)
        && getTotalByteCount() + plan.bytes() >= max_bytes_in_join;
    /// Each worker holds the scratch memory for one block and one old bucket during resize.
    const size_t max_workers = build_layout.num_slots > 1 && num_blocks ? std::min(workers, num_blocks) : 1;
    size_t scatter = 0;
    for (const auto & block : state.waiting)
        for (size_t i = 0; i < block.clauses.size(); ++i)
            scatter = std::max(scatter, data->tables[i]->insertScratchBytes(block.clauses[i]));
    /// With a build slot per bucket, a worker also queues the records of a block for every clause.
    std::optional<JoinPartitionedBuild::Layout> partitions;
    size_t queued_per_worker = 0;
    if (build_layout.num_slots > 1 && num_blocks)
    {
        partitions = JoinPartitionedBuild::layoutOf(table, build_owner != Owner::Direct);
        for (const auto & block : state.waiting)
            queued_per_worker = std::max(
                queued_per_worker, block.clauses.size() * partitions->maxOutputBytes(block.clauses.front().join_mask_column.getSize()));
        scatter += queued_per_worker;
    }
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
            old_buffer = cells * table.cellSize();
        }
        const size_t scratch = scatter + old_buffer;
        /// A previous round has already charged its flags to the join. The last round allocates them all.
        if (last && use_row_flags && used_flags->need_flags)
            candidate.flag_bytes += (data->stored_columns_index->size() + 1) * sizeof(size_t);
        const size_t growth = candidate.bytes() + (last ? data->flag_bytes : 0);
        const size_t available = room - std::min(room, growth);
        round.max_workers = scratch ? std::clamp<size_t>(available / scratch, 1, max_workers) : max_workers;
        if (checked && old_buffer && round.max_workers > 1)
        {
            const size_t free = data->budget->remaining(candidate.bytes() + keep_free);
            round.max_workers = std::clamp<size_t>(free / old_buffer, 1, round.max_workers);
        }
        const size_t peak = growth + round.max_workers * scratch;
        if (require_room && (checked || unlimited) && peak + keep_free > room)
            return false;

        /// Keep the forecast for arena chunks in the same reservation as the tables.
        const size_t tables = candidate.table_bytes + round.max_workers * old_buffer;
        const size_t reserved = tables + (checked ? candidate.arena_bytes : 0);
        const size_t charge = reserved + candidate.flag_bytes;
        round.check_room = checked && require_room;
        if (!round.tryReserve(charge, peak, keep_free))
            return false;
        round.arena_left = candidate.arena_bytes;
        round.spare = round.check_room ? room - peak : 0;
        round.reserved_bytes = reserved;
        size_t max_cells = checked ? candidate.bucket_cells : 0;
        if (max_cells && may_reach_max_bytes)
        {
            /// A table that grows as the keys come changes to the Robin Hood mode before it takes the join to `max_bytes_in_join`.
            const size_t other_bytes = getTotalByteCount() - table.bufferBytes() + candidate.arena_bytes;
            const size_t max_table_bytes = max_bytes_in_join - std::min(max_bytes_in_join, other_bytes);
            max_cells = std::min(max_cells, std::max<size_t>(1, max_table_bytes / (buckets * table.cellSize())));
        }
        data->growth_budget.beginRound(table.cellSize(), round.max_workers, max_cells, (round.max_workers - 1) * scatter);
        data->flag_bytes += candidate.flag_bytes;
        plan = candidate;
        return true;
    };

    /// A one-bucket `JoinSwitcher` or `GraceHashJoin` checks for a spill at the planned size.
    const bool prefer_sparse = buckets == 1
        ? (build_owner == Owner::Direct || build_owner == Owner::Spilling) && ((last && checked) || unlimited)
        : last && (checked || (unlimited && build_owner == Owner::Direct))
            && plan.bucket_cells * buckets * table.cellSize() <= getMinBytesForPrefetchInJoin();
    bool admitted = false;
    if (plan.bucket_cells && (may_reach_max_bytes ? checked : prefer_sparse && !plan.robin_hood))
    {
        /// A grower can jump over the planned size. A preallocated table takes the larger size
        /// only for faster lookups and only if it cannot trigger a hard limit.
        const size_t cells = may_reach_max_bytes ? planGrownBucketCells(table, keys) : table.grownBucketCells((keys + buckets - 1) / buckets);
        if (cells > plan.bucket_cells)
        {
            const auto larger = sizeBuckets(plan, cells);
            if (may_reach_max_bytes || !max_bytes_in_join || getTotalByteCount() + larger.bytes() < max_bytes_in_join)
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
    /// Several disjuncts have separate tables and no common key count, so their tables grow on demand.
    if (plan.bucket_cells)
    {
        const bool preallocate = !may_reach_max_bytes && parameters->spec->hasOneClause();
        for (auto & clause : data->tables)
            clause->setRoundBucketSize(preallocate ? plan.bucket_cells : 0, plan.robin_hood, checked ? plan.bucket_cells : 0);
        if (preallocate && plan.robin_hood && table.robinHoodOnMemoryPressure())
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure, buckets);
    }

    if (partitions)
    {
        VectorWithMemoryTracking<JoinPartitionedBuild::InputBlock> blocks;
        blocks.reserve(num_blocks);
        for (const auto & block : state.waiting)
            blocks.push_back({block.clauses, block.stored->block_no});
        /// The maps of `ALL` and `ASOF` refer to every block. A set refers to none, but the join may keep the blocks with new keys.
        const bool marks_blocks = table.holds<MapsOne>() || (use_set_maps && build_owner != Owner::Direct);
        round.partitioned = std::make_unique<JoinPartitionedBuild::SharedBuild>(
            *partitions,
            round.max_workers,
            data->tables.size(),
            std::move(blocks),
            round.max_workers * queued_per_worker,
            marks_blocks,
            state.stop,
            state.scatter_wakeup);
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

    SCOPE_FAIL({
        state.stop.store(true, std::memory_order_relaxed);
        if (round.partitioned)
            round.partitioned->stop();
    });
    /// With a build slot per bucket, the workers first insert the keys of all the blocks together. The loop below then
    /// only finishes the blocks: until the last record is inserted, the writers mark the blocks that the maps refer to,
    /// and a record can point into the key columns of its block.
    if (round.partitioned)
    {
        const auto result = JoinPartitionedBuild::BuildTask(*this, round, worker).run();
        /// The worker that was refused has already stopped the others.
        if (result == JoinPartitionedBuild::Result::Refused)
            state.round_refused.store(true, std::memory_order_relaxed);
        if (result != JoinPartitionedBuild::Result::Complete)
            return;
    }
    while (!state.stopped())
    {
        const size_t index = round.next_block.fetch_add(1, std::memory_order_relaxed);
        if (index >= state.waiting.size())
            return;
        auto & block = state.waiting[index];
        if (round.partitioned)
            finishPartitionedBlock(block, round.partitioned->isReferenced(block.stored->block_no));
        else
        {
            round.checkBeforeInsert();
            if (!insertStoredBlock(block, *data->arenas[worker], round))
            {
                state.round_refused.store(true, std::memory_order_relaxed);
                return;
            }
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
        if (use_row_flags || tryMarkRowsOfUniqueKeys())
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
    const size_t max_bytes = parameters->getSizeLimits().max_bytes;
    if (checksJoinSizeLimits() && max_bytes && !data->earlier_blocks_shrunk
        && (shrink_blocks.load(std::memory_order_relaxed) || getTotalByteCount() > max_bytes / 2))
    {
        LOG_DEBUG(log, "Shrinking stored blocks, join holds {} bytes of {}", getTotalByteCount(), max_bytes);
        shrinkKeptBlocks();
        shrink_blocks.store(true, std::memory_order_relaxed);
    }

    if (checksJoinSizeLimits() && !limitReached()
        && !parameters->getSizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
    {
        state.limit_reached.store(true, std::memory_order_relaxed);
        for (const auto & block : state.waiting)
            stopStream(block.input_stream);
    }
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
    state.scatter_wakeup.notifyAfterAnyChange();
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
    VectorWithMemoryTracking<WaitingBlock>().swap(delayed->waiting);
    data->releaseBytes(data->waiting_bytes.exchange(0, std::memory_order_relaxed));
    delayed->resetWaitingCounters();
}

void HashJoin::onBuildPhaseFinish()
{
    /// Without `JoinBuildCoordinatorTransform` the build steps run here. One step inserts all the blocks of a round.
    while (beginNextBuildStep())
        runBuildStep(/*stream=*/0);

    delayed->sketches.clear();
    freezeMapsForProbing();

    if (canRunAsRightAny() && (isInnerOrLeft(kind) || use_row_flags))
    {
        strictness = JoinStrictness::RightAny;
        all_join_was_promoted_to_right_any = true;
        LOG_DEBUG(log, "Promoting join strictness to RightAny, because all values in the right table are unique");
    }

    build_phase_finished = true;

    /// The plan prints `HashJoin` for both layouts, so record which one this join built on.
    ProfileEvents::increment(
        build_layout.two_level ? ProfileEvents::HashJoinBuiltWithParallelLayout : ProfileEvents::HashJoinBuiltWithSerialLayout);

    /// In case addChunk is returning early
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
        data->rows_to_join && parameters->spec->hasOneClause()
        && (keyType() == Type::key8 || keyType() == Type::key16)
        && parameters->settings.join_runtime_filter_from_fixed_hash_table
        && !parameters->runtime_filters.empty();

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
        if (!parameters->runtime_filters.empty())
            LOG_TRACE(
                log,
                "{}The join does not take over runtime filters: its hash table {}",
                instance_log_id,
                HashJoinTable::isDirectAddressed(key_type) ? "is direct-addressed" : "keeps only key hashes");
        return;
    }
    join_bloom_filter_candidates = leaveBloomFiltersToJoin(*parameters, /*decides_from_probed_rows=*/true);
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
