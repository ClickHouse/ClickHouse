#include <cmath>
#include <condition_variable>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>
#include <Columns/ColumnIndex.h>
#include <Core/Block.h>

#include <base/getL2CacheSize.h>
#include <base/scope_guard.h>
#include <base/sanitizer_defs.h>

#include <Columns/ColumnConst.h>
#include <Columns/replaceNegativeZeros.h>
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
#include <Common/UnorderedMapWithMemoryTracking.h>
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
#include <Interpreters/HashJoin/HashJoinResult.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/LeftBlockState.h>
#include <Interpreters/HashJoin/PackedIntegerJoinKeys.h>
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
    extern const Event JoinPackedIntegerKeyTables;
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
/// of the sketch moves the fill only a little. Its buckets never grow, and an insert stops above
/// `HashJoinTable::round_max_fill_percent`, which an accurate sketch never reaches.
constexpr double round_target_fill = 0.53;
/// The same for a bucket in the Robin Hood mode, whose limit is 0.9.
constexpr double robin_hood_round_target_fill = 0.8;
constexpr size_t row_ref_list_node_bytes = sizeof(RowRefList::Batch);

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

/// An early round runs only if more than 1 waiting row in `new_key_rate_check_rows_per_new_key + 1` repeats a key, see
/// `HashJoin::tryFreeByEarlyRound`.
constexpr size_t new_key_rate_check_rows_per_new_key = 16;

/// Takes up to `bytes` out of `pool`, and returns how much it took.
size_t takeFromPool(std::atomic<size_t> & pool, size_t bytes)
{
    size_t cur = pool.load(std::memory_order_relaxed);
    size_t taken = std::min(cur, bytes);
    while (taken && !pool.compare_exchange_weak(cur, cur - taken, std::memory_order_relaxed))
        taken = std::min(cur, bytes);
    return taken;
}

/// The bytes that the query can still allocate before the strictest hard memory limit of the query, the user, the server or
/// the workload.
size_t getQueryRoom()
{
    size_t room = static_cast<size_t>(getCurrentQueryAvailableMemory().value_or(std::numeric_limits<UInt64>::max()));
    const auto query_context = CurrentThread::tryGetQueryContext();
    const QueryStatusPtr query = query_context ? query_context->getProcessListElement() : nullptr;
    if (const MemoryReservation * reservation = query ? query->getMemoryReservation() : nullptr)
        room = std::min(room, reservation->getHardLimitRoom(query->getMemoryTracker()->get()));
    return room;
}

enum class SpillAcquireResult : uint8_t
{
    Acquired,
    /// `smallest` does not fit in `getQueryRoom`.
    NoMemoryRoom,
    /// `budget` has no room for `bytes` and `bytes_to_keep_free`.
    NoBudgetRoom,
};

/// Acquires `bytes` from `budget` only if `smallest` also fits in `getQueryRoom`. Returns which of them refused, if any.
SpillAcquireResult tryAcquireForSpill(JoinSpillBudget & budget, size_t bytes, size_t bytes_to_keep_free, size_t smallest)
{
    if (smallest > getQueryRoom())
        return SpillAcquireResult::NoMemoryRoom;
    return budget.tryAcquire(bytes, bytes_to_keep_free) ? SpillAcquireResult::Acquired : SpillAcquireResult::NoBudgetRoom;
}

size_t keyColumnBytes(const ColumnRawPtrs & key_columns)
{
    size_t bytes = 0;
    for (const auto * column : key_columns)
        bytes += column->byteSize();
    return bytes;
}

RobinHoodMode robinHoodMode(const JoinParameters & parameters)
{
    if (parameters.settings.enable_robin_hood_hash_for_joins)
        return RobinHoodMode::Always;
    return parameters.settings.enable_robin_hood_hash_under_memory_pressure ? RobinHoodMode::OnMemoryPressure : RobinHoodMode::Never;
}

Block selectColumns(const Block & block, const VectorWithMemoryTracking<size_t> & positions)
{
    Block selected_block;
    for (size_t position : positions)
        selected_block.insert(block.getByPosition(position));
    return selected_block;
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
    const auto & stored_columns = stored_block.columns;
    const auto & selector = stored_block.selector;

    MutableColumns row_store_columns;
    if (stored_block.hasRowStore())
    {
        if (selector.isContinuousRange())
        {
            auto [start, end] = selector.getRange();
            row_store_columns = stored_block.row_store->scatterRows(start, end - start);
        }
        else
            row_store_columns = stored_block.row_store->scatterRows(selector.getIndexes().getData());
        stored_block.row_store.reset();
    }

    Columns columnar_columns;
    columnar_columns.reserve(stored_block.columns.size());
    if (selector.size() == stored_block.blockRows())
        columnar_columns = stored_block.columns;
    else if (selector.isContinuousRange())
    {
        auto [start, end] = selector.getRange();
        for (const auto & c : stored_columns)
            columnar_columns.push_back(c->cut(start, end - start));
    }
    else
    {
        const auto & indexes = selector.getIndexes();
        for (const auto & c : stored_columns)
            columnar_columns.push_back(c->index(indexes, /*limit*/ 0));
    }

    if (access_indexes.empty())
        return columnar_columns;

    Columns result(access_indexes.size());
    for (size_t i = 0; i < access_indexes.size(); ++i)
    {
        const auto & access_index = access_indexes[i];
        if (access_index.type == ColumnAccessIndex::Type::RowStore)
            result[i] = std::move(row_store_columns[access_index.index]);
        else
            result[i] = std::move(columnar_columns[access_index.index]);
    }
    return result;
}

ScatteredBlock::Selector copySelector(const ScatteredBlock::Selector & selector)
{
    if (selector.isContinuousRange())
    {
        const auto [first, last] = selector.getRange();
        return {first, last};
    }
    const auto & indexes = selector.getIndexes().getData();
    return ScatteredBlock::Selector(ScatteredBlock::Indexes::create(indexes.begin(), indexes.end()));
}

}

static void correctNullabilityInplace(ColumnWithTypeAndName & column, bool nullable)
{
    if (nullable)
    {
        JoinCommon::convertColumnToNullable(column);
    }
    else
    {
        /// We have to replace values masked by NULLs with defaults.
        if (column.column)
            if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&*column.column); nullable_column && nullable_column->hasNullMap())
                column.column = JoinCommon::filterWithBlanks(column.column, *nullable_column->tryGetNullMapData(), true);

        JoinCommon::removeColumnNullability(column);
    }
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
/// the maps, but only the keys the query asks for belong in the result.
static Block rightColumnsToAddWithSeveralDisjuncts(
    const HashJoinClauses & clauses, const Block & right_columns, const VectorWithMemoryTracking<bool> & is_result_column,
    VectorWithMemoryTracking<size_t> & columns_to_add_positions)
{
    VectorWithMemoryTracking<bool> is_key(right_columns.columns(), false);
    for (const auto & clause : clauses)
        for (size_t position : clause.right_keys)
            is_key[position] = true;

    Block columns_to_add;
    for (size_t position = 0; position < right_columns.columns(); ++position)
    {
        if (!is_key[position] || is_result_column[position])
        {
            columns_to_add.insert(right_columns.getByPosition(position));
            columns_to_add_positions.push_back(position);
        }
    }
    return columns_to_add;
}

/// A stored block whose rows are not in the hash tables yet, and what its insert reads besides the stored columns: the keys and
/// masks of the whole source block, which `selector` indexes.
struct HashJoin::WaitingBlock
{
    StoredBlocksList::iterator stored;
    /// By the position in the right header. Null for a column that is no key.
    Columns key_columns;
    VectorWithMemoryTracking<JoinCommon::JoinMask> join_masks;
    ScatteredBlock::Selector selector;
    /// The stored columns were copied to fit when the block was stored, or by the round that inserted it, so a round that
    /// shrinks does not copy them again.
    bool shrunk = false;
    /// What `key_columns`, `join_masks` and `selector` hold beyond the columns of the stored block, see `bytesBeyondStoredBlock`.
    size_t bytes = 0;
    /// Its part of `DelayedBuild::waiting_key_bytes`.
    size_t key_bytes = 0;

    [[nodiscard]] size_t bytesBeyondStoredBlock() const
    {
        size_t res = 0;
        for (const auto & column : key_columns)
            if (column && !std::ranges::any_of(
                    stored->columns, [&](const ColumnPtr & stored_column) { return stored_column.get() == column.get(); }))
                res += column->allocatedBytes();
        for (const auto & mask : join_masks)
            if (mask.getKind() == JoinCommon::JoinMask::Kind::Unknown)
                res += mask.getSize();
        if (!selector.isContinuousRange())
            res += selector.getIndexes().allocatedBytes();
        return res;
    }
};

struct HashJoin::DelayedBuild
{
    /// `Storing` until the right input ends, `LastRound` while the build steps insert the rest, `Done` from the close of the
    /// last round on, or from the end of the input if the build stopped or a round was refused before the last round opened.
    enum class Stage : uint8_t
    {
        Storing,
        LastRound,
        Done,
    };

    /// A round runs only while this many rows wait, and the rows are at least `min_rows_per_key_for_round` times the keys.
    static constexpr size_t min_waiting_rows_for_round = 1 << 20;
    static constexpr size_t min_rows_per_key_for_round = 4;

    struct alignas(CH_CACHE_LINE_SIZE) Stream
    {
        VectorWithMemoryTracking<WaitingBlock> waiting;
        /// Written only by the stream. Created at its first block, and then published for the refresh.
        std::unique_ptr<JoinKeySketch> sketch;
        std::atomic<JoinKeySketch *> published_sketch = nullptr;
        /// The `known_key_filter_period` in which a block of this stream had more than half of its rows with new keys: the stream
        /// stores its blocks whole until the next period. Only the stream touches it, and the match words of its lookups.
        size_t known_key_filter_skipped_period = 0;
        PaddedPODArray<UInt64> known_key_words;
        /// The ranges of the key columns in the blocks of this stream, if `tracks_key_ranges`. Only the stream writes them.
        VectorWithMemoryTracking<JoinKeyValueRange> key_ranges;
        bool keys_do_not_fit = false;
        /// Whether this stream has taken its last block under a `break` limit.
        std::atomic<bool> stopped{false};
    };

    /// Defined after `BuildRound`, which `last_round` needs complete.
    explicit DelayedBuild(size_t num_streams);

    JoinKeySketch & sketchOf(size_t stream)
    {
        auto & stream_state = streams[stream];
        if (!stream_state.sketch)
        {
            stream_state.sketch = std::make_unique<JoinKeySketch>();
            stream_state.published_sketch.store(stream_state.sketch.get(), std::memory_order_release);
        }
        return *stream_state.sketch;
    }

    /// Shared while a build stream stores a block: taken before its acquire from the spill budget and held until the block is
    /// stored, through the refresh of the estimate and the shrink decision, then released before `maybeRunRepeatedRound`.
    /// Also shared while a build step runs, and for the lookups of `dropRowsOfKnownKeys`. Exclusive while a repeated round runs,
    /// from the take of the waiting blocks to the end of the round, and to open or close the last round. So the estimate, the
    /// lookups and the plan of a round read the tables while no round inserts, and a round sees no store.
    SharedMutex mutex;
    VectorWithMemoryTracking<Stream> streams;
    std::atomic<Stage> stage = Stage::Storing;
    /// Set by `cancelBuildSteps`, never cleared: the rounds of a stopped build stop before their next block.
    std::atomic<bool> stop = false;
    /// Set when a round that checks the spill budget finds no room, never cleared. The tables and the used flags of the round
    /// must fit in the budget and in the memory that the query has left; the growth of its arenas and each block it inserts,
    /// in the budget. No round runs after it, and the blocks that the rounds did not insert stay stored for another algorithm.
    std::atomic<bool> round_refused = false;
    /// Set while a build stream runs a repeated round, or `HashJoin::tryFreeByEarlyRound` runs one from outside any build
    /// stream. Cleared under `round_mutex`.
    std::atomic<bool> round_running = false;
    /// Guards `published_round`, `published_rounds` and `BuildRound::helpers`. The stream that runs a repeated round waits on
    /// `round_cv` for its helpers to leave, and the helpers wait on it for the next round or for the end of the rounds, see
    /// `helpRepeatedRounds`.
    std::mutex round_mutex;
    std::condition_variable round_cv;
    /// The repeated round that the other build streams help, see `maybeRunRepeatedRound`.
    BuildRound * published_round = nullptr;
    /// The repeated rounds published so far, so that a stream helps each of them once.
    size_t published_rounds = 0;
    /// The build streams whose right input has ended, see `onBuildStreamInputFinished`.
    std::atomic<size_t> finished_streams = 0;
    /// From the build step that opens the last round to the one that closes it.
    std::unique_ptr<BuildRound> last_round;
    /// The waiting blocks, their rows, and the count of the rows at the last refresh. A round takes its blocks out of them once
    /// it has its plan, see `resetWaitingCounters`.
    std::atomic<size_t> waiting_blocks = 0;
    std::atomic<size_t> waiting_rows = 0;
    std::atomic<size_t> rows_at_refresh = 0;
    /// The rows of the blocks that rounds took, kept or dropped, and the rows dropped before they were stored. The next
    /// repeated round waits for as many rows.
    std::atomic<size_t> rows_taken = 0;
    /// Selected rows in registered blocks, including rows whose keys the sketch skips.
    std::atomic<size_t> sketched_rows = 0;
    /// Claimed by the store that refreshes the estimate. The other stores go on meanwhile, up to a bound on the rows they add, see
    /// `tryAddBlockToJoin`.
    std::atomic<bool> refreshing = false;

    /// Only the thread that claimed `refreshing`, or `HashJoin::openRound` under the exclusive lock, touches it.
    JoinKeySketch::Union sketch_union;
    std::atomic<size_t> estimated_keys = 0;
    /// Of `MapsAll`, see `JoinKeySketch::repeatedKeyShare`.
    std::atomic<double> repeated_key_share = 0;
    /// Published by the refresh: what the next round would reserve, its arenas included, or with `OR` the growth of every clause
    /// table, for the `max_bytes_in_join` request of the store and the memory checks of `JoinSwitcher` and `GraceHashJoin`.
    std::atomic<size_t> estimated_next_round_bytes = 0;
    /// Published by the refresh: what the smallest tables that the next round would accept take, its arenas included, for the
    /// spill check of each block. An estimate, not a reservation: a block is taken only if this much room stays after it, and
    /// the round acquires its tables when it opens.
    std::atomic<size_t> estimated_min_next_round_bytes = 0;
    /// The cell-indexed used flags that the rounds acquired into `RightTableData::flag_bytes`.
    std::atomic<size_t> cell_flag_bytes = 0;
    /// The bytes of the keys of the waiting rows of maps whose arenas copy each new key, see `copiesKeysToArena`, once for each
    /// clause table.
    std::atomic<size_t> waiting_key_bytes = 0;
    /// Whether the inserts copy each new key into the arena, see `copiesKeysToArena`. Only then do the stores count
    /// `waiting_key_bytes`, and the plans add the copies to the arenas: the plan of a round, except with `OR`, whose rounds plan
    /// for no keys, and the estimate of the next round, see `HashJoin::refreshEstimate`.
    bool copies_keys_to_arena = false;
    /// Whether the stores keep the ranges of the key columns, see `HashJoin::tryPackIntegerKeys`.
    bool tracks_key_ranges = false;
    /// Set by a store when the waiting blocks and one more block like its own would not fit in the memory that the query has
    /// left, by a store that checks the limits of the join, when the next round could reach them, and by a store that a limited
    /// spill budget refuses while blocks wait, if the maps drop blocks, see `HashJoin::canRunRepeatedRounds`. Then a repeated
    /// round inserts the waiting blocks, see `repeatedRoundDue`. Cleared by the round.
    std::atomic<bool> round_requested = false;
    /// The rounds closed so far. A refused block comes again only if a round closed since it was refused.
    std::atomic<size_t> rounds_closed = 0;
    /// Set once a block came with the limits of the join to check.
    std::atomic<bool> checks_join_size_limits = false;
    /// Set by the first round to reach a `break` limit. That round stops its participating streams.
    /// Only `insertStorageJoinBlock` clears it.
    std::atomic<bool> limit_reached = false;
    /// Each absent stream processes its next block and then stops. A `grace_hash` bucket sets this to false to stop all streams together.
    bool limit_stops_each_stream = true;

    /// The known-key filter: while it is on, a build stream drops the rows of a block whose keys the tables hold before it stores
    /// the block, as the next round would drop them. It is on while at least half of the rows still to come are expected to have
    /// such keys. A round decides from the new keys it inserted, and each refresh from the sketch. 0 when it is off, else the
    /// number of the period since it came on, see `Stream::known_key_filter_skipped_period`.
    std::atomic<size_t> known_key_filter_period = 0;
    size_t known_key_filter_period_count = 0;
    /// The rows dropped before they were stored, which `sketched_rows` does not count.
    std::atomic<size_t> rows_dropped_before_store = 0;
    /// The estimated keys and the rows seen, the rows dropped before they were stored included, at the last decision of the
    /// refresh, and the keys of the tables and `rows_taken` at the end of the last round. Only the refresh and the rounds touch them.
    struct KeyAndRowCounts
    {
        size_t keys = 0;
        size_t rows = 0;
    };
    std::optional<KeyAndRowCounts> counts_at_last_refresh;
    KeyAndRowCounts counts_at_last_round;

    /// Called by a round once it has its plan: its blocks wait no more, and the next refresh plans the next round.
    void resetWaitingCounters()
    {
        waiting_blocks.store(0, std::memory_order_relaxed);
        rows_taken.fetch_add(waiting_rows.exchange(0, std::memory_order_relaxed), std::memory_order_relaxed);
        rows_at_refresh.store(0, std::memory_order_relaxed);
        estimated_next_round_bytes.store(0, std::memory_order_relaxed);
        estimated_min_next_round_bytes.store(0, std::memory_order_relaxed);
        waiting_key_bytes.store(0, std::memory_order_relaxed);
        round_requested.store(false, std::memory_order_relaxed);
    }
};

enum class HashJoin::BlockState : uint8_t
{
    Waiting,
    Kept,
    /// The insert left the block with no reference. The end of the round erases it from the list of its stream.
    Unreferenced,
    /// The insert stopped early, see `BuildResult::capacity_limit_reached`, maybe with some of its rows in the tables. The
    /// block stays stored for another algorithm.
    PartlyInserted,
};

/// The blocks that one round inserts: a repeated round, or the last round of the build steps. Several build streams insert
/// them at the same time, see `HashJoin::insertRoundBlocks`.
struct HashJoin::BuildRound
{
    struct RoundBlock
    {
        WaitingBlock waiting;
        /// The build stream that stored the block.
        size_t stream = 0;
        /// Written by the worker that takes the block and read at the end of the round. So is `waiting.shrunk`.
        BlockState state = BlockState::Waiting;
    };

    /// The blocks of the first stream first, the blocks of a stream in the order they came.
    VectorWithMemoryTracking<RoundBlock> blocks;
    std::atomic<size_t> next_block = 0;
    /// The calls of `insertRoundBlocks` so far. Only the first `max_workers` of them insert.
    std::atomic<size_t> workers = 0;
    size_t max_workers = 1;
    /// The streams that help a repeated round, guarded by `DelayedBuild::round_mutex`.
    size_t helpers = 0;
    /// Whether the round acquired its plan from the spill budget, see `HashJoin::openRound`.
    bool checked = false;
    /// The kept blocks of the earlier rounds at the front of the list of each build stream, before the blocks of this round.
    VectorWithMemoryTracking<size_t> kept_before;
    /// Set when the open or an insert of the round throws, so that the other workers stop before their next block and
    /// `closeRound` treats the round as stopped early.
    std::atomic<bool> stop = false;
    /// For the time limit of the query, checked before each block, and for the workload of `reserved_growth`.
    QueryStatusPtr query_status;
    /// What `MemoryReservation::tryReserveGrowth` holds for the tables of the round, until its end.
    size_t reserved_growth = 0;
    /// Times a round that `HashJoinBuildRounds` counts, from its open to the start of `HashJoin::closeRound`, or to its
    /// destruction if the round ends without one.
    std::optional<ProfileEventTimeIncrement<Microseconds>> timer;

    ~BuildRound() { releaseGrowth(); }

    /// Charges the tables of the round to the workload before they are allocated. Without the charge, two queries that both
    /// find room under its hard limit would both allocate, and the scheduler would kill one of them.
    bool reserveGrowth(size_t bytes)
    {
        MemoryReservation * reservation = query_status ? query_status->getMemoryReservation() : nullptr;
        if (!reservation)
            return true;
        if (!reservation->tryReserveGrowth(query_status->getMemoryTracker(), static_cast<ResourceCost>(bytes)))
            return false;
        reserved_growth = bytes;
        return true;
    }

    /// Releases what the round reserved in the workload. Only the first call does it.
    void releaseGrowth()
    {
        /// A query that released its reservation released the growth with it.
        if (const auto growth = std::exchange(reserved_growth, 0))
            if (MemoryReservation * reservation = query_status->getMemoryReservation())
                reservation->releaseGrowth(query_status->getMemoryTracker(), static_cast<ResourceCost>(growth));
    }

    bool stopped(const DelayedBuild & state) const
    {
        return stop.load(std::memory_order_relaxed) || state.stop.load(std::memory_order_relaxed)
            || state.round_refused.load(std::memory_order_relaxed);
    }
};

HashJoin::DelayedBuild::DelayedBuild(size_t num_streams)
    : streams(num_streams)
{
}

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
    const HashJoinStatsCollectingParams & stats_collecting_params_)
    : parameters(std::move(parameters_))
    , kind(parameters->spec->kind)
    , strictness(parameters->spec->strictness)
    , clauses(getClausesOfSpecification(*parameters->spec))
    , any_take_last_row(any_take_last_row_)
    , instance_id(instance_id_)
    , build_layout(build_layout_)
    , asof_inequality(parameters->spec->asof)
    , data(std::make_shared<RightTableData>(build_layout))
    , right_sample_block(*right_sample_block_)
    , max_joined_block_rows(parameters->settings.max_joined_block_size_rows)
    , max_joined_block_bytes(parameters->settings.max_joined_block_size_bytes)
    , joined_block_split_single_row(parameters->settings.joined_block_split_single_row)
    , enable_lazy_columns_replication(parameters->settings.enable_lazy_columns_replication)
    , enable_prefetch(parameters->settings.enable_software_prefetch_in_join)
    , stats_collecting_params(stats_collecting_params_)
    , instance_log_id(!instance_id_.empty() ? "(" + instance_id_ + ") " : "")
    , log(getLogger("HashJoin"))
    , delayed(std::make_unique<DelayedBuild>(data->build_streams.size()))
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
    used_flags->setNumBuildStreams(data->build_streams.size());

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
            right_table_keys, right_table_keys_positions,
            sample_block_with_columns_to_add, columns_to_add_positions);
        initRequiredRightKeys(is_right_column_of_result);
        merges_key_null_maps = mergesKeyNullMaps();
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
        sample_block_with_columns_to_add = rightColumnsToAddWithSeveralDisjuncts(
            clauses, right_table_keys, is_right_column_of_result, columns_to_add_positions);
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
    {
        /// The sample of the saved columns has their layout already; it gets their representation.
        VectorWithMemoryTracking<size_t> identity(data->sample_block.columns());
        iota(identity.data(), identity.size(), size_t(0));
        data->sample_block = prepareRightBlock(data->sample_block, data->sample_block, identity);
    }
    {
        VectorWithMemoryTracking<size_t> own_positions(right_sample_block.columns());
        iota(own_positions.data(), own_positions.size(), size_t(0));
        bindSavedColumns(own_positions);
    }

    if (!parameters->isRowStoreEnabled() || data->sample_block.columns() == 0)
        data->row_store_state = RowStoreState::Disabled;

    JoinCommon::createMissedColumns(sample_block_with_columns_to_add);

    size_t disjuncts_num = clauses.size();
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

    for (const auto & clause_keys : keys_in_right_table_keys)
    {
        ColumnRawPtrs key_columns = JoinCommon::extractKeysForJoin(right_table_keys, clause_keys);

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

            /// this is going to set up the appropriate hash table for the direct lookup part of the join
            /// However, this does not depend on the size of the asof join key (as that goes into the BST)
            /// Therefore, add it back in such that it can be extracted appropriately from the full stored
            /// key_columns and key_sizes
            auto & asof_key_sizes = key_sizes.emplace_back();
            selected_join_method = chooseMethod(key_columns, asof_key_sizes);
            asof_key_sizes.push_back(asof_size);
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
    data->tables.reserve(disjuncts_num);
    for (auto & clause_key_sizes : key_sizes)
    {
        auto & table_budget = data->growth_budget.addTable();
        data->tables.push_back(
            std::make_unique<HashJoinTable>(
                *selected_join_method,
                std::move(clause_key_sizes),
                kind,
                strictness,
                maps_kind,
                build_layout,
                robinHoodMode(*parameters),
                &table_budget));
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

    data->growth_budget.configure(data->total_bytes, data->tables.front()->cellSize(), NUM_HASH_TABLE_BUCKETS, build_layout.num_slots);

    /// `bucket_bytes` only accumulates insert deltas, so seed it with what `create` allocated.
    recomputeBucketBytes();
    delayed->copies_keys_to_arena = copiesKeysToArena(keyType());
    /// The other methods for several keys gain nothing or hold hashes: the cells of up to 64 bits are as small already.
    delayed->tracks_key_ranges = parameters->settings.enable_packed_integer_keys_in_hash_join && join_spec.hasOneClause()
        && strictness != JoinStrictness::Asof && (*selected_join_method == Type::keys128 || *selected_join_method == Type::keys256);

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

size_t HashJoin::NullMapHolder::allocatedBytes() const
{
    if (!column)
        return 0;
    size_t rows = column->size();
    if (rows == 0)
        return 0;
    if (rows < selector_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The column size is smaller than the cached size");
    return column->allocatedBytes() * selector_rows / rows;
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
        return parameters->spec->hasOneClause() && sample_block_with_columns_to_add.columns() == 0;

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

/// A set map holds no reference into a right block, so the blocks it was built from are not needed - but
/// the algorithm wrapping this join may still take them back out with `releaseJoinedBlocks`, and then
/// they have to be there. Only the wrapper knows, and it says so; `join_algorithm` does not, because it
/// lists what may be chosen rather than what was.
bool HashJoin::mustKeepRightBlocks() const
{
    return right_blocks_may_be_taken;
}

/// The blocks a set map keeps only for another algorithm are needed while that algorithm can still
/// take them - which is until the build phase ends: `JoinSwitcher` and `SpillingHashJoin` both take
/// them out of `addBlockToJoin`, and `GraceHashJoin` while it rebuckets one. Once the wrapper has
/// settled on this join, they are dead weight for the whole probe phase, so it says so and they go.
void HashJoin::dropRightBlocksKeptForAnotherAlgorithm()
{
    if (!data || getMapsKind() != JoinMapsKind::Set)
        return;

    /// A nullmap holds a raw pointer into a stored block, and the non-joined stream reads the block
    /// through it. Both nullmaps are only stored for a RIGHT or FULL join, which never gets a set
    /// map, so this holds today - it is here so that the drop stays honest if that ever changes.
    if (!data->build_streams.front().nullmaps.empty())
        return;

    doDebugAsserts();
    for (auto & stored_columns : data->build_streams.front().columns)
    {
        data->subBytes(data->allocated_size, stored_columns.allocatedBytes());
        /// No cell refers to the block, but null the index entry anyway, so that a stale reference
        /// trips the chassert in `StoredColumnsIndex::at` rather than reading freed memory.
        data->stored_columns_index->clearEntry(stored_columns.block_no);
    }
    data->build_streams.front().columns.clear();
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
    if (!data)
        return 0;

    return data->keys();
}

void HashJoin::recomputeBucketBytes()
{
    size_t res = 0;
    for (const auto & table : data->tables)
        res += table->arenaBytes() + table->bufferBytes();

    data->setBytes(data->bucket_bytes, res);
}

void HashJoin::doDebugAsserts() const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Build streams append to their own lists with no shared lock. Walking every
    /// build stream here races with those pushes (TSan) and can disagree with the atomics.
    if (data->build_streams.size() > 1 && !build_phase_finished)
        return;

    size_t debug_allocated_size = 0;
    for (const auto & build_stream : data->build_streams)
        for (const auto & columns : build_stream.columns)
            debug_allocated_size += columns.allocatedBytes();

    if (data->allocated_size != debug_allocated_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "data->allocated_size != debug_allocated_size ({} != {})",
            data->allocated_size.load(std::memory_order_relaxed),
            debug_allocated_size);

    size_t debug_nullmaps_allocated_size = 0;
    for (const auto & build_stream : data->build_streams)
        for (const auto & nullmap : build_stream.nullmaps)
            debug_nullmaps_allocated_size += nullmap.allocatedBytes();

    if (data->nullmaps_allocated_size != debug_nullmaps_allocated_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "data->nullmaps_allocated_size != debug_nullmaps_allocated_size ({} != {})",
            data->nullmaps_allocated_size.load(std::memory_order_relaxed),
            debug_nullmaps_allocated_size);
#endif
}

size_t HashJoin::getTotalByteCount() const
{
    if (!data)
        return 0;

    doDebugAsserts();
    return data->total_bytes.load(std::memory_order_relaxed);
}

size_t HashJoin::getRawByteCount() const
{
    if (!data)
        return 0;
    return data->total_bytes.load(std::memory_order_relaxed);
}

void HashJoin::setTotals(Chunk chunk)
{
    /// The `FillingRightJoinSideTransform`s of a parallel build have no totals port, and each calls this concurrently
    /// with a zero-row chunk.
    std::lock_guard lock(totals_mutex);
    IJoin::setTotals(std::move(chunk));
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

bool HashJoin::isUsedByAnotherAlgorithm() const
{
    return parameters->settings.isAlgorithmEnabled(JoinAlgorithm::AUTO)
        || parameters->settings.isAlgorithmEnabled(JoinAlgorithm::GRACE_HASH)
        || parameters->max_bytes_before_external_join > 0;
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
    bool multiple_disjuncts = !parameters->spec->hasOneClause();
    /// We could remove key columns for LEFT | INNER HashJoin but we should keep them for JoinSwitcher (if any).
    bool save_key_columns = isUsedByAnotherAlgorithm() ||
                            isRightOrFull(kind) ||
                            multiple_disjuncts ||
                            parameters->spec->mixed.has_value();

    if (save_key_columns)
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
    for (size_t i = 0; i < sample_block_with_columns_to_add.columns(); ++i)
    {
        const auto & column = sample_block_with_columns_to_add.getByPosition(i);
        const auto saved = std::ranges::find(saved_columns_positions, columns_to_add_positions[i]);
        if (saved != saved_columns_positions.end())
        {
            saved_block_sample.getByPosition(saved - saved_columns_positions.begin()) = column;
        }
        else
        {
            saved_block_sample.insert(column);
            saved_columns_positions.push_back(columns_to_add_positions[i]);
        }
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
            sample_block_with_columns_to_add.insert(right_sample_block.getByPosition(right_key));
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
    const Block & block_to_save = block;
    const auto & columns = block_to_save.getColumns();
    const auto types = block_to_save.getDataTypes();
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

Block HashJoin::prepareRightBlock(
    const Block & block, const Block & saved_block_sample_, const VectorWithMemoryTracking<size_t> & saved_columns_positions)
{
    Block prepared_block = JoinCommon::materializeColumnsFromRightBlock(block, saved_block_sample_, saved_columns_positions);
    return selectColumns(prepared_block, saved_columns_positions);
}

bool HashJoin::addChunk(Chunk chunk, JoinBuildContext context)
{
    return addBlockToJoin(makeRightBlock(std::move(chunk)), context);
}

bool HashJoin::addBlockToJoin(const Block & source_block, JoinBuildContext context)
{
    return tryAddBlockToJoin(source_block, context, SpillCheck::CountOnly) != AddBlockResult::StopReading;
}

HashJoin::AddBlockResult HashJoin::tryAddBlockToJoin(const Block & source_block, JoinBuildContext context, SpillCheck spill_check)
{
    return addBlockToJoinImpl(source_block, context, spill_check, /*is_saved_block=*/ false);
}

HashJoin::AddBlockResult HashJoin::tryAddSavedBlockToJoin(const Block & saved_block, JoinBuildContext context, SpillCheck spill_check)
{
    return addBlockToJoinImpl(saved_block, context, spill_check, /*is_saved_block=*/ true);
}

void HashJoin::setSpillBudget(JoinSpillBudgetPtr budget, bool limit_stops_each_stream)
{
    if (!budget || data->rows_to_join != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set the spill budget of this HashJoin");

    const size_t bytes = data->total_bytes.load(std::memory_order_relaxed);
    budget->acquireUnchecked(bytes);
    data->budget->release(bytes);
    data->budget = std::move(budget);
    delayed->limit_stops_each_stream = limit_stops_each_stream;

    /// The chunks that the build streams have started, and fill only later, take at most 1/16 of a limited budget per table,
    /// unless that is below the smallest chunk size that `HashJoinTable::setArenaChunkBytes` allows.
    if (!data->budget->isUnlimited())
    {
        const size_t chunk_bytes = data->budget->getLimit() / 16 / std::max<size_t>(1, build_layout.num_build_streams);
        for (auto & table : data->tables)
            table->setArenaChunkBytes(chunk_bytes);
    }
}

HashJoin::AddBlockResult HashJoin::addBlockToJoinImpl(
    const Block & source_block, JoinBuildContext context, SpillCheck spill_check, bool is_saved_block)
{
    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join data was released");

    const auto & saved_columns_positions = data->saved_columns_positions;
    const size_t expected_columns = is_saved_block ? saved_columns_positions.size() : right_sample_block.columns();
    if (source_block.columns() != expected_columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A right block of a hash join has columns [{}], expected {} columns of [{}]",
            source_block.dumpNames(), expected_columns, (is_saved_block ? data->sample_block : right_sample_block).dumpNames());

    /// The position in `source_block` of a column of the right header.
    const auto source_position = [&](size_t right_position)
    {
        return is_saved_block ? getSavedPosition(right_position) : right_position;
    };

    VectorWithMemoryTracking<size_t> saved_columns_in_source;
    saved_columns_in_source.reserve(saved_columns_positions.size());
    for (size_t saved_position = 0; saved_position < saved_columns_positions.size(); ++saved_position)
        saved_columns_in_source.push_back(is_saved_block ? saved_position : saved_columns_positions[saved_position]);


    if (context.getNumStreams() > data->build_streams.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Too many HashJoin build streams: {}, capacity {}",
            context.getNumStreams(),
            data->build_streams.size());

    /// A round reached a `break` limit, see `DelayedBuild::limit_reached`: a stream that stopped stores no more blocks, and with
    /// `limit_stops_each_stream` false neither does any other. A stream that has not stopped processes this block and stops after
    /// it, see the end. Before any work on the block, such as the known-key filter, and again under the lock of the store.
    const auto stopped_by_limit = [&](bool limit_reached)
    {
        return limit_reached && (!delayed->limit_stops_each_stream || isStreamStopped(context.getStream()));
    };
    if (stopped_by_limit(limitReached()))
        return AddBlockResult::StopReading;
    /// A later round marks the streams whose blocks it took in `checkSizeLimitsAfterRound`.
    const auto accepted_or_stop = [&](bool accepted_after_limit)
    {
        if (accepted_after_limit && delayed->limit_stops_each_stream)
            delayed->streams[context.getStream()].stopped.store(true, std::memory_order_relaxed);
        return stopped_by_limit(limitReached()) ? AddBlockResult::StopReading : AddBlockResult::Accepted;
    };

    Block block = JoinCommon::materializeColumnsFromRightBlock(source_block, data->sample_block, saved_columns_in_source);

    /// RowRef::row_no is UInt32 (not size_t) for hash table Cell memory efficiency.
    /// It's possible to split bigger blocks and insert them by parts here. But it would be a dead code.
    if (unlikely(block.rows() > std::numeric_limits<decltype(RowRef::row_no)>::max()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in right table block for HashJoin: {}", block.rows());

    /** We do not allocate memory for stored blocks inside HashJoin, only for hash table.
      * In case when we have all the blocks allocated before the first `addBlockToJoin` call, will already be quite high.
      * In that case memory consumed by stored blocks will be underestimated.
      * The first build thread takes the sample; a later one would include the blocks stored before it.
      */
    if (Int64 unset = 0; !memory_usage_before_adding_blocks.load(std::memory_order_relaxed))
        memory_usage_before_adding_blocks.compare_exchange_strong(unset, JoinCommon::getCurrentQueryMemoryUsage(), std::memory_order_relaxed);

    /// The prepared key columns by their positions in the right header. A key of several clauses is prepared once.
    Columns all_key_columns(right_sample_block.columns());
    auto prepare_key_columns = [&]
    {
        std::ranges::fill(all_key_columns, nullptr);
        for (const auto & clause : clauses)
        {
            for (size_t right_key : clause.right_keys)
            {
                if (all_key_columns[right_key])
                    continue;

                const auto & column = block.getByPosition(source_position(right_key)).column;
                auto prepared_key_column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
                /// Keep the dictionary for the single-LowCardinality-column maps; their key getter needs it.
                if (!isLowCardinalityType(keyType()))
                    prepared_key_column = prepared_key_column->convertToFullColumnIfLowCardinality();
                /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
                all_key_columns[right_key] = replaceNegativeZeros(prepared_key_column);
            }
        }
    };
    prepare_key_columns();

    /// The position in `source_block` of the right condition of a clause.
    const auto condition_position = [&](const auto & clause)
    {
        return clause.right_condition ? std::optional(source_position(*clause.right_condition)) : std::nullopt;
    };

    size_t dropped_rows = 0;
    /// The next round would drop the rows whose keys the tables hold.
    if (canFilterKnownKeys())
    {
        const auto & clause = clauses.front();
        Columns key_columns;
        for (size_t right_key : clause.right_keys)
            key_columns.push_back(all_key_columns[right_key]);
        const size_t rows = block.rows();
        if (!dropRowsOfKnownKeys(block, key_columns, condition_position(clause), context.getStream()))
            return accepted_or_stop(limitReached());
        dropped_rows = rows - block.rows();
        if (dropped_rows)
            prepare_key_columns();
    }

    ScatteredBlock::Selector selector(block.rows());

    if (strictness == JoinStrictness::Asof)
    {
        chassert(kind == JoinKind::Left || kind == JoinKind::Inner);

        /// Filter out rows with NULLs in ASOF key, nulls are not joined with anything since they are not comparable
        /// We support only INNER/LEFT ASOF join, so rows with NULLs never return from the right joined table.
        /// So filter them out here not to handle in implementation.
        const size_t asof_key = clauses.front().right_keys.back();
        const auto & asof_column = block.getByPosition(source_position(asof_key));

        if (asof_column.type->isNullable())
        {
            /// filter rows with nulls in asof key
            if (const auto * asof_const_column = typeid_cast<const ColumnConst *>(asof_column.column.get()))
            {
                if (asof_const_column->isNullAt(0))
                    return AddBlockResult::StopReading;
            }
            else if (auto asof_null_map = assert_cast<const ColumnNullable &>(*all_key_columns[asof_key]).tryGetNullMapData())
            {
                /// A column without a null map has no NULLs.
                const auto & asof_column_nullable = *asof_null_map;

                auto new_selector = ScatteredBlock::Indexes::create();
                auto & new_selector_data = new_selector->getData();

                /// Intersect with the original selector to keep only rows that
                /// both belong to this partition and have a non-NULL ASOF key
                for (size_t r : selector)
                    if (!asof_column_nullable[r])
                        new_selector_data.push_back(r);

                selector = ScatteredBlock::Selector(std::move(new_selector));
            }
        }
    }

    const size_t rows = selector.size();

    Block block_to_save = selectColumns(block, saved_columns_in_source);
    /// A parallel build stores copies of narrow rows, made here on a build stream (`shrinkToFit` copies every column).
    /// The producer then reuses its memory instead of faulting in fresh memory for every block.
    const bool shrunk = (build_layout.num_slots > 1 && !useZeroCopyApproach(block)) || shrink_blocks.load(std::memory_order_relaxed);
    if (shrunk)
        block_to_save = block_to_save.shrinkToFit();

    auto & build_stream = data->build_streams[context.getStream()];
    /// Whether the store requested a round that could reach a `break` limit. That round takes this block, so it would stop this
    /// stream right after it.
    bool round_may_reach_break_limit = false;
    bool accepted_after_limit = false;

    {
        if (storage_join_lock)
            throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "addBlockToJoin called when HashJoin locked to prevent updates");

        assertBlocksHaveEqualStructureAllowReplicated(data->sample_block, block_to_save, "joined block");

        Columns columns;
        RowDataStorePtr row_store;
        if (data->row_store_state == RowStoreState::Initialized)
        {
            auto [row_store_columns, remaining_columns] = extractRowStoreColumns(block_to_save, data->column_access_indexes);
            columns = std::move(remaining_columns);
            row_store = RowDataStore::create(data->row_store_layout, row_store_columns);
        }
        else
            columns = block_to_save.getColumns();

        StoredBlocksList new_block;
        new_block.emplace_back(std::move(columns), std::move(selector), std::move(row_store));
        auto * stored_columns = &new_block.back();
        const size_t data_allocated_bytes = stored_columns->allocatedBytes();

        VectorWithMemoryTracking<JoinCommon::JoinMask> join_masks;
        join_masks.reserve(clauses.size());
        for (const auto & clause : clauses)
            join_masks.push_back(JoinCommon::getColumnAsMask(block, condition_position(clause)));

        /// Made before the block is registered, so that its bytes are known and a refused block registers nothing. A splice
        /// keeps the iterator.
        auto & stream_state = delayed->streams[context.getStream()];
        WaitingBlock waiting{
            .stored = new_block.begin(),
            .key_columns = std::move(all_key_columns),
            .join_masks = std::move(join_masks),
            .selector = copySelector(stored_columns->selector),
            .shrunk = shrunk};
        waiting.bytes = waiting.bytesBeyondStoredBlock();

        /// The sketch takes the keys that the insert takes. Before the lock, which a round that opens waits for, and before the
        /// block is registered, so that a throw leaves no block that the waiting counters do not count. A block that is refused
        /// is in the sketch, but not in `sketched_rows`. With `OR` the rounds are unsized, so no key is sketched.
        ColumnRawPtrs key_columns;
        std::optional<NullMapView> null_map;
        ColumnPtr null_map_holder;
        if (parameters->spec->hasOneClause())
        {
            for (size_t right_key : clauses.front().right_keys)
                key_columns.push_back(waiting.key_columns[right_key].get());
            null_map_holder = extractNestedColumnsAndNullMap(key_columns, null_map);
            {
                ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinSketchKeysMicroseconds);
                data->tables.front()->sketchKeys(
                    {key_columns, stored_columns->selector, /*stored_block_no=*/0, null_map, waiting.join_masks.front()},
                    delayed->sketchOf(context.getStream()));
            }
            if (delayed->tracks_key_ranges && !stream_state.keys_do_not_fit)
            {
                stream_state.key_ranges.resize(key_columns.size());
                stream_state.keys_do_not_fit = !updateJoinKeyValueRanges(key_columns, null_map, stream_state.key_ranges);
            }
            if (delayed->copies_keys_to_arena)
                waiting.key_bytes = keyColumnBytes(key_columns);
        }
        else if (delayed->copies_keys_to_arena)
        {
            /// Each clause table copies the keys of its clause into its own arena.
            for (const auto & clause : clauses)
                for (size_t right_key : clause.right_keys)
                    waiting.key_bytes += waiting.key_columns[right_key]->byteSize();
        }

        /// A refused block comes again once, after a repeated round.
        for (size_t attempt = 0;; ++attempt)
        {
            /// So that every stream inserts while a round runs, a stream helps the round to its end before it stores another block.
            /// Right before the lock: a stream that passed this check and then waits for the lock waits out the round without
            /// inserting.
            helpRepeatedRounds(context.getStream());
            /// A repeated round holds the lock exclusively from the take of the waiting blocks to its end, so the store waits for
            /// the round before it acquires the block, and the round sees no store.
            std::shared_lock store_lock(delayed->mutex);
            if (spill_check == SpillCheck::RefuseIfNoRoom && delayed->round_refused.load(std::memory_order_relaxed))
                return AddBlockResult::Refused;
            /// A round that ran since the check at the top reached a `break` limit: it stopped this stream if it had a block of the
            /// stream, and with `limit_stops_each_stream` false it stops every stream. A stream that has not stopped processes
            /// this block, as at the top.
            accepted_after_limit = limitReached();
            if (stopped_by_limit(accepted_after_limit))
                return AddBlockResult::StopReading;

            /// A stored block must leave room in the spill budget and in the memory of the query for what inserting the stored blocks
            /// adds.
            const size_t block_bytes = data_allocated_bytes + waiting.bytes;
            const bool checks_budget = spill_check == SpillCheck::RefuseIfNoRoom && !data->budget->isUnlimited();
            if (checks_budget)
            {
                const size_t next_round_min = delayed->estimated_min_next_round_bytes.load(std::memory_order_relaxed);
                if (const auto acquired = tryAcquireForSpill(*data->budget, block_bytes, next_round_min, next_round_min);
                    acquired != SpillAcquireResult::Acquired)
                {
                    if (acquired == SpillAcquireResult::NoMemoryRoom)
                        LOG_TRACE(
                            log,
                            "{}The hard memory limits have no room for the next round after a block of {} rows: "
                            "{} bytes for the next round",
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
                            data->budget->getUsed(),
                            data->budget->getLimit());
                    /// A repeated round inserts the waiting blocks and drops those whose keys the tables hold. After it, this block
                    /// may be dropped too, even if the waiting rows all bring new keys.
                    if (canRunRepeatedRounds())
                    {
                        if (delayed->waiting_rows.load(std::memory_order_relaxed))
                            delayed->round_requested.store(true, std::memory_order_relaxed);
                        else if (
                            canFilterKnownKeys()
                            && !findNewKeyRows(key_columns, null_map, waiting.join_masks.front(), stream_state.known_key_words, nullptr))
                        {
                            countRowsDroppedBeforeStore(rows + dropped_rows);
                            break;
                        }
                    }
                    const size_t rounds_closed = delayed->rounds_closed.load(std::memory_order_relaxed);
                    store_lock.unlock();
                    maybeRunRepeatedRound(context.getStream(), spill_check);
                    helpRepeatedRounds(context.getStream());
                    /// A round that did not fit refuses the block again, see the check after the lock.
                    if (attempt == 0 && canRunRepeatedRounds() && delayed->rounds_closed.load(std::memory_order_acquire) != rounds_closed)
                        continue;
                    return AddBlockResult::Refused;
                }
            }
            else
                data->budget->acquireUnchecked(block_bytes);
            /// The splice below registers the block and empties `new_block`.
            SCOPE_EXIT({
                if (!new_block.empty())
                    data->budget->release(block_bytes);
            });

            /// The `push_back` after the splice must not throw. A `reserve` of one more would reallocate at every block.
            if (stream_state.waiting.size() == stream_state.waiting.capacity())
                stream_state.waiting.reserve(2 * stream_state.waiting.size() + 1);

            doDebugAsserts();
            /// Register the block and account for it while a local list still owns it: `splice` cannot throw,
            /// so the build stream's list, `data->allocated_size` and `data->rows_to_join` always describe the same set
            /// of stored blocks. Same ordering as `tryRerangeRightTableDataImpl`; a list node keeps its address.
            stored_columns->block_no = data->stored_columns_index->add(stored_columns);
            data->addChargedBytes(data->allocated_size, data_allocated_bytes);
            data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
            build_stream.columns.splice(build_stream.columns.end(), new_block);
            data->addChargedBytes(data->waiting_bytes, waiting.bytes);
            stream_state.waiting.push_back(std::move(waiting));
            delayed->waiting_blocks.fetch_add(1, std::memory_order_relaxed);
            if (dropped_rows)
                countRowsDroppedBeforeStore(dropped_rows);
            doDebugAsserts();

            const auto & waiting_block = stream_state.waiting.back();
            delayed->sketched_rows.fetch_add(rows, std::memory_order_release);
            if (delayed->copies_keys_to_arena)
                delayed->waiting_key_bytes.fetch_add(waiting_block.key_bytes, std::memory_order_relaxed);

            /// A waiting block keeps metadata, such as the key columns that the join does not store, until a round inserts it, and the
            /// round may copy as much again into its arenas. The checks above do not bound it by the memory the query has left, so
            /// the store requests a repeated round once that and one more block like this one would not fit there.
            if (waiting_block.bytes
                && JoinSpillBudget::add(data->waiting_bytes.load(std::memory_order_relaxed), block_bytes) > getQueryRoom())
                delayed->round_requested.store(true, std::memory_order_relaxed);

            const size_t waiting_rows = delayed->waiting_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
            /// One stream refreshes the estimate each time the waiting rows grow by 1/16. Another one that comes meanwhile goes on,
            /// unless the rows have grown by 1/8 and by a block per stream since the last refresh: it then waits for the refresh, so
            /// that the stores cannot run far past the estimate that requests the rounds.
            const size_t rows_at_refresh = delayed->rows_at_refresh.load(std::memory_order_relaxed);
            if (waiting_rows > rows_at_refresh + rows_at_refresh / 16)
            {
                if (!delayed->refreshing.exchange(true, std::memory_order_acquire))
                {
                    SCOPE_EXIT({
                        delayed->refreshing.store(false, std::memory_order_release);
                        delayed->refreshing.notify_all();
                    });
                    refreshEstimate();
                }
                else if (waiting_rows > rows_at_refresh + std::max(rows_at_refresh / 8, rows * context.getNumStreams()))
                    delayed->refreshing.wait(true, std::memory_order_acquire);
            }

            /// The limits of the join are checked at the end of each round, see `checkSizeLimitsAfterRound`. A round runs once the
            /// next one could reach a limit: the keys are bounded, as the limits count the keys of all the tables and each waiting
            /// row may be a new key in each of them, and the bytes are estimated as `JoinSwitcher` estimates them.
            if (context.joinChecksLimits())
            {
                delayed->checks_join_size_limits.store(true, std::memory_order_relaxed);
                const size_t bytes = getTotalByteCount();
                updatePeakBuildBytes(bytes);
                const size_t bytes_after_next_round = JoinSpillBudget::add(bytes, getNextRoundBytes());
                /// Decided for the bytes after the next round, so that a round with several workers shrinks each block right
                /// after its insert, rather than at its end on one thread. A waiting block still holds its key columns, so its
                /// round shrinks it.
                if (!shrink_blocks.load(std::memory_order_relaxed) && shouldShrinkStoredBlocks(bytes_after_next_round))
                    startShrinkingStoredBlocks(bytes_after_next_round);
                const auto limits = parameters->getSizeLimits();
                const size_t keys_bound = JoinSpillBudget::add(getTotalRowCount(), JoinSpillBudget::mul(waiting_rows, data->tables.size()));
                if ((limits.max_rows && keys_bound >= limits.max_rows) || (limits.max_bytes && bytes_after_next_round >= limits.max_bytes))
                {
                    delayed->round_requested.store(true, std::memory_order_relaxed);
                    round_may_reach_break_limit = limits.overflow_mode == OverflowMode::BREAK && delayed->limit_stops_each_stream;
                }
            }
            break;
        }
    }
    maybeRunRepeatedRound(context.getStream(), spill_check);
    /// The round that takes this block may reach the `break` limit, so the stream waits for the end of the round and stops right
    /// after this block, rather than reading one more block that it would not store. The round closes under the exclusive lock.
    if (round_may_reach_break_limit)
    {
        helpRepeatedRounds(context.getStream());
        std::shared_lock round_end_lock(delayed->mutex);
    }
    return accepted_or_stop(accepted_after_limit);
}

HashJoin::BlockState HashJoin::insertStoredBlock(const WaitingBlock & waiting, size_t stream, bool check_spill_budget)
{
    const auto maps_kind = getMapsKind();
    auto & build_stream = data->build_streams[stream];
    StoredBlock * stored_columns = &*waiting.stored;

    bool flag_per_row = needUsedFlagsForPerRightTableRow();

    for (size_t onexpr_idx = 0; onexpr_idx < clauses.size(); ++onexpr_idx)
    {
        ColumnRawPtrs key_columns;
        for (size_t right_key : clauses[onexpr_idx].right_keys)
            key_columns.push_back(waiting.key_columns[right_key].get());

        /// We will insert to the map only keys, where all components are not NULL.
        std::optional<NullMapView> null_map;
        ColumnPtr null_map_holder = extractNestedColumnsAndNullMap(key_columns, null_map);

        /// If RIGHT or FULL save blocks with nulls for NotJoinedBlocks
        UInt8 save_nullmap = 0;
        if (!flag_per_row && isRightOrFull(kind) && null_map)
        {
            /// Only check rows belonging to this partition's selector
            for (size_t r : waiting.selector)
            {
                if ((*null_map)[r])
                {
                    save_nullmap = 1;
                    break;
                }
            }
        }

        const auto & join_mask_col = waiting.join_masks[onexpr_idx];
        /// Save blocks that do not hold conditions in ON section
        ColumnUInt8::MutablePtr not_joined_map = nullptr;
        bool has_right_not_joined = false;
        if (!flag_per_row && isRightOrFull(kind) && join_mask_col.getKind() != JoinCommon::JoinMask::Kind::AllTrue)
        {
            ///  - build mask in the source block row space
            ///  - set bits only for rows that belong to THIS slot (by selector)
            not_joined_map = ColumnUInt8::create(join_mask_col.getSize(), static_cast<UInt8>(0));
            const auto & sel = waiting.selector;

            auto mark_if_needed = [&](size_t row)
            {
                if (!join_mask_col.isRowFiltered(row))
                    return; // ON condition passed -> not "non-joined"
                if (save_nullmap && (*null_map)[row])
                    return; // already covered by null-keys map
                not_joined_map->getData()[row] = 1;
                has_right_not_joined = true;
            };

            for (size_t r : sel)
                mark_if_needed(r);
        }

        ColumnPtr packed_keys;
        if (const auto & packing = data->tables[onexpr_idx]->packedIntegerKeys())
        {
            packed_keys = packing->pack(key_columns);
            key_columns = {packed_keys.get()};
#ifdef DEBUG_OR_SANITIZER_BUILD
            for (size_t row : waiting.selector)
                chassert((null_map && (*null_map)[row]) || packed_keys->getUInt(row) != PackedIntegerJoinKeys::out_of_range);
#endif
        }

        BuildResult result;

        dispatchJoinShape(
            kind,
            strictness,
            maps_kind,
            [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
            {
                static_assert((strictness_ == JoinStrictness::Asof) == std::is_same_v<Maps, HashJoin::MapsAsof>);
                const HashJoinTable::InsertSettings settings{
                    .any_take_last_row = anyTakeLastRow(),
                    .enable_software_prefetch = enableSoftwarePrefetch(),
                    .must_keep_right_blocks = mustKeepRightBlocks(),
                    .asof_type = getAsofType(),
                    .asof_inequality = getAsofInequality()};
                ArenaReservation arena_reservation;
                result = data->tables[onexpr_idx]->insert<Maps>(
                    settings,
                    {key_columns, waiting.selector, stored_columns->block_no, null_map, join_mask_col},
                    stream,
                    [&](size_t bytes, bool buffers)
                    {
                        if (buffers)
                            data->addPooledBytes(data->bucket_bytes, data->table_reserve, bytes);
                        else
                            settleArenaBytes(arena_reservation, bytes);
                    },
                    [&](size_t bytes) { return !check_spill_budget || reserveArenaBytes(arena_reservation, bytes); });
                if (!result.all_values_unique)
                    all_values_unique.store(false, std::memory_order_relaxed);

                /// On the first clause only: the per-row used flags do not depend on the inserts, and `JoinUsedFlags`
                /// expects one entry per block.
                if (flag_per_row && onexpr_idx == 0)
                    used_flags->reinit<kind_, strictness_, mapsKindOf<Maps>()>(
                        stream, stored_columns->block_no, stored_columns->blockRows());
            });

        if (result.capacity_limit_reached)
            return BlockState::PartlyInserted;

        if (save_nullmap && result.is_inserted)
        {
            auto & h = build_stream.nullmaps.emplace_back(stored_columns, null_map_holder);
            if (merges_key_null_maps)
            {
                /// The round acquired this map with its plan, whether it checks the spill budget or not, see `openRound`.
                h.budget_bytes = h.allocatedBytes();
                data->addPooledBytes(data->nullmaps_allocated_size, data->merged_null_map_reserve, h.budget_bytes);
            }
            else
            {
                /// The map of one `Nullable` key is the map of a stored column, which the block counts, or of a key column that
                /// the store counted in the waiting bytes of the block. The round releases those after the insert, so it does not
                /// plan for the map.
                data->addChargedBytes(data->nullmaps_allocated_size, h.allocatedBytes());
                if (!containsNullMap(stored_columns->columns, h.column.get()))
                {
                    h.budget_bytes = h.allocatedBytes();
                    data->budget->acquireUnchecked(h.budget_bytes);
                }
            }
        }

        /// The round acquired this map with the used flags of its plan, whether it checks the spill budget or not, see `openRound`.
        if (has_right_not_joined)
        {
            auto & h = build_stream.nullmaps.emplace_back(stored_columns, std::move(not_joined_map));
            h.budget_bytes = h.allocatedBytes();
            data->addPooledBytes(data->nullmaps_allocated_size, data->flag_bytes, h.budget_bytes);
        }

        /// A saved key null map implies `BuildResult::is_inserted`. The unmatched-row mask and per-row flags can also keep the block.
        /// Set maps have no per-row used flags.
        const bool block_is_referenced = result.is_inserted || has_right_not_joined || (flag_per_row && maps_kind != JoinMapsKind::Set);
        /// Every clause reads its keys out of the block before it goes. Only a set map gets here with
        /// more than one clause: several clauses always mean `flag_per_row`.
        const bool last_clause = onexpr_idx + 1 == clauses.size();

        if (!block_is_referenced && last_clause)
            return BlockState::Unreferenced;
    }
    return BlockState::Kept;
}

bool HashJoin::reserveArenaBytes(ArenaReservation & reservation, size_t bytes)
{
    const size_t held = reservation.from_reserve + reservation.acquired;
    if (bytes <= held)
        return true;
    size_t more = bytes - held;
    const size_t taken = takeFromPool(data->arena_reserve, more);
    reservation.from_reserve += taken;
    more -= taken;
    if (more == 0)
        return true;
    if (!data->budget->tryAcquire(more))
        return false;
    reservation.acquired += more;
    return true;
}

void HashJoin::settleArenaBytes(const ArenaReservation & reservation, size_t grown)
{
    /// The growth takes the acquired bytes first, so that the rest of the reserve stays for the later inserts of the round.
    const size_t used_acquired = std::min(grown, reservation.acquired);
    const size_t used_reserve = std::min(grown - used_acquired, reservation.from_reserve);
    data->budget->release(reservation.acquired - used_acquired);
    if (const size_t unused = reservation.from_reserve - used_reserve)
        data->arena_reserve.fetch_add(unused, std::memory_order_relaxed);
    data->addChargedBytes(data->bucket_bytes, used_acquired + used_reserve);
    data->addPooledBytes(data->bucket_bytes, data->arena_reserve, grown - used_acquired - used_reserve);
}

void HashJoin::dropStoredBlock(BuildStreamData & build_stream, StoredBlocksList::iterator stored, bool joined)
{
    const size_t rows = stored->selector.size();
    doDebugAsserts();
    LOG_TRACE(log, "Skipping inserting block with {} rows", rows);
    data->subBytes(data->allocated_size, stored->allocatedBytes());
    /// A set map references no block at all, so every block is dropped here even though its
    /// rows did take part in the join and must stay counted.
    if (getMapsKind() != JoinMapsKind::Set || !joined)
        data->rows_to_join.fetch_sub(rows, std::memory_order_relaxed);
    /// Nothing was inserted, so no refs to this block exist; null the index entry so
    /// that a stale ref trips the chassert in `StoredColumnsIndex::at` in debug builds
    /// (and dereferences nullptr deterministically in release builds) instead of
    /// silently reading freed memory.
    data->stored_columns_index->clearEntry(stored->block_no);
    build_stream.columns.erase(stored);
    doDebugAsserts();
}

void HashJoin::shrinkStoredBlocksToFit()
{
    const size_t total_bytes_in_join = getTotalByteCount();
    const Int64 current_memory_usage = JoinCommon::getCurrentQueryMemoryUsage();
    logShrinkingStoredBlocks(total_bytes_in_join, current_memory_usage);

    /// Only `StorageJoin` calls it, and its join has one build stream.
    for (auto & stored_columns : data->build_streams.front().columns)
        shrinkStoredBlock(stored_columns);

    auto new_total_bytes_in_join = getTotalByteCount();
    Int64 new_current_memory_usage = JoinCommon::getCurrentQueryMemoryUsage();

    LOG_DEBUG(
        log,
        "Shrunk stored blocks {} freed ({} by memory tracker), new memory consumption is {} ({} by memory tracker)",
        /// The shrink can also grow the byte count, e.g. when it rewrites blocks into new allocations.
        ReadableSize(static_cast<double>(total_bytes_in_join) - static_cast<double>(new_total_bytes_in_join)),
        ReadableSize(current_memory_usage - new_current_memory_usage),
        ReadableSize(new_total_bytes_in_join),
        ReadableSize(new_current_memory_usage));
}

bool HashJoin::shouldShrinkStoredBlocks(size_t total_bytes_in_join) const
{
    const auto max_total_bytes_in_join = parameters->getSizeLimits().max_bytes;
    return max_total_bytes_in_join && total_bytes_in_join > max_total_bytes_in_join / 2;
}

void HashJoin::startShrinkingStoredBlocks(size_t total_bytes_in_join)
{
    if (!shrink_blocks.exchange(true, std::memory_order_relaxed))
        logShrinkingStoredBlocks(total_bytes_in_join, JoinCommon::getCurrentQueryMemoryUsage());
}

void HashJoin::logShrinkingStoredBlocks(size_t total_bytes_in_join, Int64 current_memory_usage) const
{
    const auto max_total_bytes_in_join = parameters->getSizeLimits().max_bytes;
    const Int64 query_memory_usage_delta = current_memory_usage - memory_usage_before_adding_blocks.load(std::memory_order_relaxed);
    LOG_DEBUG(
        log,
        "Shrinking stored blocks, memory consumption is {} {} calculated by join, {} by memory tracker",
        ReadableSize(total_bytes_in_join),
        max_total_bytes_in_join ? fmt::format("/ {}", ReadableSize(max_total_bytes_in_join)) : "",
        ReadableSize(query_memory_usage_delta));
}

void HashJoin::shrinkStoredBlock(StoredBlock & stored_block)
{
    /// Each cloneResized below replaces a stored column object in place, so any emit table built by a
    /// prior query (a persistent StorageJoin builds one per SELECT, then OPTIMIZE/insert runs this) is
    /// left with dangling `const IColumn *`. Bump the generation on every exit - including the exception
    /// paths, where some columns were already replaced - so the next probe rebuilds it against the new
    /// columns. invalidateEmitTable only takes a mutex and increments a counter, so it is unwind-safe.
    SCOPE_EXIT({ data->stored_columns_index->invalidateEmitTable(); });

    doDebugAsserts();

    size_t old_size = stored_block.allocatedBytes();
    auto account_resized = [&](size_t new_size, bool check_underflow)
    {
        if (old_size >= new_size)
        {
            const size_t diff = old_size - new_size;
            if (check_underflow && data->allocated_size.load(std::memory_order_relaxed) < diff)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Blocks allocated size value is broken: "
                    "blocks_allocated_size = {}, old_size = {}, new_size = {}",
                    data->allocated_size.load(std::memory_order_relaxed),
                    old_size,
                    new_size);

            data->subBytes(data->allocated_size, diff);
        }
        else
            /// Sometimes after clone resized block can be bigger than original
            data->addBytes(data->allocated_size, new_size - old_size);
    };

    try
    {
        for (auto & column : stored_block.columns)
        {
            /// The null map is kept: a `RIGHT` or `FULL` join may hold it for its rows with a `NULL` key, and the spill budget
            /// counts such a map only in the block, see `insertStoredBlock`. A copy would leave the old map outside the budget.
            if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.get()))
                column = ColumnNullable::create(
                    ColumnPtr(nullable->getNestedColumn().cloneResized(column->size())), nullable->tryGetNullMapColumnPtr());
            else
                column = column->cloneResized(column->size());
        }

        /// `cloneResized` replaces each column with a new object.
        /// The raw pointers in `replicated_columns` pointed at the old objects and are now dangling.
        stored_block.rebuildReplicatedColumns();
    }
    catch (...)
    {
        /// If cloneResized throws (e.g., due to memory allocation failure or fault injection),
        /// some columns may have already been replaced with shrunk copies while
        /// data->allocated_size still reflects the old sizes. Recalculate to stay consistent.
        /// Also rebuild replicated_columns for columns that were already replaced, to avoid dangling pointers.
        stored_block.rebuildReplicatedColumns();
        account_resized(stored_block.allocatedBytes(), /*check_underflow=*/false);
        throw;
    }

    account_resized(stored_block.allocatedBytes(), /*check_underflow=*/true);
    doDebugAsserts();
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

bool HashJoin::mergesKeyNullMaps() const
{
    /// Only a single `LowCardinality` key whose dictionary holds no `Nullable` keeps its dictionary, see `tryGetLowCardinalityMethod`,
    /// so a `LowCardinality(Nullable)` key is a `ColumnNullable` here.
    const auto nullable_keys = std::ranges::count_if(
        clauses.front().right_keys,
        [&](size_t right_key) { return removeLowCardinality(right_sample_block.getByPosition(right_key).type)->isNullable(); });
    return nullable_keys > 1;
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
    if (block.columns() != right_table_keys.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "joinGet got {} key arguments for {} keys of the table", block.columns(), right_table_keys.columns());

    /// Two arguments can have one name and two types, so the keys get the names of the table.
    Block keys;
    for (size_t i = 0; i < block.columns(); ++i)
    {
        auto key = block.getByPosition(i);
        key.name = right_table_keys.getByPosition(i).name;
        keys.insert(std::move(key));
    }

    static_assert(
        !MapGetter<JoinKind::Left, JoinStrictness::Any, JoinMapsKind::Default>::flagged,
        "joinGet are not protected from hash table changes between block processing");

    const size_t attribute = sample_block_with_columns_to_add.getPositionByName(block_with_columns_to_add.getByPosition(0).name);
    const VectorWithMemoryTracking<size_t> attribute_saved_position{columns_to_add_saved_positions[attribute]};

    JoinProbe::LeftBlockState left_block_state;
    auto res = HashJoinMethods<JoinKind::Left, JoinStrictness::Any, MapsOne>::joinBlockImpl(
        *this, ScatteredBlock{std::move(keys)}, block_with_columns_to_add, attribute_saved_position, left_block_state,
        /* is_join_get = */ true)->next();
    chassert(res.is_last);
    return res.block.getByPosition(res.block.columns() - 1);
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

        return Chunk(result.block.getColumns(), result.block.rows());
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
                    join, std::move(block), join.sample_block_with_columns_to_add, join.columns_to_add_saved_positions,
                    left_block_state);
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
    return joinBlock(makeLeftBlock(std::move(chunk)));
}

JoinResultPtr HashJoin::joinBlock(Block block)
{
    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot join after data has been released");

    countProbeBlock(block.rows());

    checkTypesOfClauseColumns(block, /*check_conditions=*/ true);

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
    if (!data)
    {
        LOG_TEST(log, "{}Join data has been already released", instance_log_id);
        return;
    }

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

HashJoin::RightTableData::RightTableData(const HashJoinBuildLayout & layout)
    : build_streams(layout.num_build_streams)
{
}

size_t HashJoin::RightTableData::keys() const
{
    size_t res = 0;
    for (const auto & table : tables)
        res += table->keys();
    return res;
}

void HashJoin::RightTableData::addPooledBytes(std::atomic<size_t> & part, std::atomic<size_t> & pool, size_t n)
{
    budget->acquireUnchecked(n - takeFromPool(pool, n));
    addChargedBytes(part, n);
}

void HashJoin::RightTableData::releaseUnconsumedReserves()
{
    budget->release(
        table_reserve.exchange(0, std::memory_order_relaxed) + arena_reserve.exchange(0, std::memory_order_relaxed)
        + merged_null_map_reserve.exchange(0, std::memory_order_relaxed));
}

size_t HashJoin::RightTableData::budgetBytes() const
{
    /// The null maps count in `total_bytes`, but each holder counts its own share of `budget`.
    size_t nullmap_budget_bytes = 0;
    for (const auto & build_stream : build_streams)
        for (const auto & nullmap : build_stream.nullmaps)
            nullmap_budget_bytes += nullmap.budget_bytes;
    return total_bytes.load(std::memory_order_relaxed) - nullmaps_allocated_size.load(std::memory_order_relaxed) + nullmap_budget_bytes
        + table_reserve.load(std::memory_order_relaxed) + arena_reserve.load(std::memory_order_relaxed)
        + merged_null_map_reserve.load(std::memory_order_relaxed) + flag_bytes.load(std::memory_order_relaxed);
}

HashJoin::RightTableData::~RightTableData()
{
    /// Freeing takes time per heap allocation more than per byte, and starting the pool takes a fixed time. So the pool
    /// frees only a table of many objects: stored columns, null maps, `ASOF` lookups. Arena chunks double, so arenas are not counted.
    static constexpr size_t PARALLEL_DESTROY_THRESHOLD_OBJECTS = 2000;

    budget->release(budgetBytes());

    try
    {
        /// A cancelled build never reached `onBuildPhaseFinish`, so its lists may still be per build stream.
        spliceBuildStreamLists();
        auto & stored = build_streams.front();
        const size_t num_blocks = stored.columns.size();
        size_t num_asof_buckets = 0;
        size_t num_asof_keys = 0;
        for (const auto & table : tables)
        {
            const auto work = table->parallelClearWork();
            num_asof_buckets += work.buckets;
            num_asof_keys += work.keys;
        }
        /// Every stored block has the columns of `sample_block`, though a row store keeps several of them in one buffer.
        const size_t num_objects = num_blocks * sample_block.columns() + stored.nullmaps.size() + num_asof_keys;
        /// The planner gives one build stream to a join with the serial layout or with one thread, so its table is freed serially.
        const size_t num_threads = std::min(build_streams.size(), num_blocks + num_asof_buckets);
        if (num_threads <= 1 || num_objects < PARALLEL_DESTROY_THRESHOLD_OBJECTS)
            return;

        /// The jobs refer to these containers. The pool comes after them, so its destructor waits for the jobs first.
        std::vector<StoredBlocksList> sublists(std::min(num_threads, num_blocks));
        for (size_t block = 0; !stored.columns.empty(); ++block)
        {
            auto & sublist = sublists[block % sublists.size()];
            sublist.splice(sublist.end(), stored.columns, stored.columns.begin());
        }
        NullmapList nullmaps = std::move(stored.nullmaps);
        std::vector<std::unique_ptr<Arena>> released_arenas;
        for (auto & table : tables)
            std::ranges::move(table->releaseArenas(), std::back_inserter(released_arenas));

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
        for (auto & arena : released_arenas)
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

void HashJoin::RightTableData::spliceBuildStreamLists()
{
    auto & stored = build_streams.front();
    for (auto & build_stream : build_streams | std::views::drop(1))
    {
        stored.columns.splice(stored.columns.end(), build_stream.columns);
        /// A moved-from holder keeps its `budget_bytes`: pop it before the next `push_back` can throw, or its charge is released twice.
        while (!build_stream.nullmaps.empty())
        {
            stored.nullmaps.push_back(std::move(build_stream.nullmaps.front()));
            build_stream.nullmaps.pop_front();
        }
    }
}

/// Stream from not joined earlier rows of the right table.
/// Based on:
///   - map offsetInternal saved in used_flags for single disjuncts
///   - flags in BlockWithFlags for multiple disjuncts
///
/// For parallel iteration over two-level hash maps, bucket_idx and num_buckets
/// can be specified to process only buckets where (bucket % num_buckets == bucket_idx)
class NotJoinedHash final : public NotJoinedBlocks::RightColumnsFiller
{
public:
    NotJoinedHash(const HashJoin & parent_, UInt64 max_block_size_, bool flag_per_row_)
        : NotJoinedHash(parent_, max_block_size_, flag_per_row_, 0, 1)
    {
    }

    NotJoinedHash(const HashJoin & parent_, UInt64 max_block_size_, bool flag_per_row_,
                  size_t bucket_idx_, size_t num_buckets_)
        : parent(parent_)
        , max_block_size(max_block_size_)
        , flag_per_row(flag_per_row_)
        , bucket_idx(bucket_idx_)
        , num_buckets(num_buckets_)
    {
        if (parent.data == nullptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot join after data has been released");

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
        size_t rows_added = 0;
        auto fill_callback = [&]<JoinKind, JoinStrictness, typename Maps>()
        {
            /// Only RIGHT and FULL joins have non-joined rows, and those never run on a set map.
            if constexpr (SetJoinMaps<Maps>)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-joined right rows cannot be produced from a set map");
            else
                rows_added = fillColumns<Maps>(columns_right);
        };

        const auto maps_kind = parent.getMapsKind();
        if (!dispatchJoinShape(parent.kind, parent.strictness, maps_kind, fill_callback))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unknown JOIN strictness '{}' (must be one of: ANY, ALL, ASOF)", parent.strictness);

        if (!flag_per_row)
            fillNullsFromBlocks(columns_right, rows_added);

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
    bool flag_per_row;
    size_t bucket_idx;
    size_t num_buckets;

    HashJoinTable::Cursor position;
    std::optional<size_t> nulls_position;
    std::optional<HashJoin::StoredBlocksList::const_iterator> used_position;

    std::vector<GatherColumn> emit_gather;
    std::optional<size_t> emit_row_store_row_length;

    [[nodiscard]] bool isBlockInRange(size_t block_no) const
    {
        return num_buckets <= 1 || (block_no % num_buckets) == bucket_idx;
    }

    /// Flat here: a not-joined row is always one inline ref, never a list and never a default.
    void emitOutputs(MutableColumns & columns_right, PaddedSpan<const UInt64> words) const
    {
        const RefWordSelection selection{
            .begin = words.data(), .end = words.data() + words.size(), .rows = words.size(), .shape = RefWordShape::Flat};
        gatherJoinOutputColumns(columns_right, emit_gather, selection, emit_row_store_row_length);
    }

    template <typename Maps>
    size_t fillColumns(MutableColumns & columns_right)
    {
        size_t rows_added = 0;

        PaddedPODArray<UInt64> words;
        words.reserve(max_block_size);

        if (flag_per_row)
        {
            /// parent.data->columns is not partitioned by hash bucket, so distribute the stored
            /// right blocks across streams by their globally unique block_no instead
            if (!used_position.has_value())
                used_position = parent.data->build_streams.front().columns.begin();

            auto end = parent.data->build_streams.front().columns.end();

            for (auto & it = *used_position; it != end && rows_added < max_block_size; ++it)
            {
                const auto & mapped_block = *it;
                if (!isBlockInRange(mapped_block.block_no))
                    continue;

                size_t rows = mapped_block.blockRows();

                for (size_t row = 0; row < rows; ++row)
                {
                    if (!parent.isUsed(mapped_block.block_no, row))
                    {
                        ++rows_added;
                        words.push_back(RowRef(mapped_block.block_no, row).encode());
                    }
                }
            }
        }
        else
            rows_added = parent.data->tables.front()->scanNotJoined<Maps>(
                position, bucket_idx, num_buckets, *parent.used_flags, max_block_size, words);

        emitOutputs(columns_right, words);
        return rows_added;
    }

    void fillNullsFromBlocks(MutableColumns & columns_right, size_t & rows_added)
    {
        /// For parallel iteration, stream bucket_idx takes holders bucket_idx, bucket_idx + num_buckets, ...
        if (!nulls_position.has_value())
            nulls_position = bucket_idx;

        const auto & nullmaps = parent.data->build_streams.front().nullmaps;
        const size_t step = std::max<size_t>(num_buckets, 1);

        size_t nulls_added = 0;

        PaddedPODArray<UInt64> words;
        words.reserve(max_block_size);

        for (size_t & i = *nulls_position; i < nullmaps.size() && rows_added + nulls_added < max_block_size; i += step)
        {
            const auto & holder = nullmaps[i];
            const auto * columns = holder.columns;
            std::optional<NullMapView> nullmap;
            if (holder.column)
                nullmap = assert_cast<const ColumnUInt8 &>(*holder.column).getData();

            /// Iterate only the selector's rows to avoid emitting rows outside this partition.
            for (size_t row : columns->selector)
            {
                if (nullmap && (*nullmap)[row])
                {
                    ++nulls_added;
                    words.push_back(RowRef(columns->block_no, row).encode());
                }
            }
        }

        emitOutputs(columns_right, words);
        rows_added += nulls_added;
    }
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
    if (!JoinCommon::hasNonJoinedBlocks(kind, strictness) || !data || data->rows_to_join == 0)
        return {};

    const Block result_sample_block = getResultHeader();

    size_t left_columns_count = is_left_column_of_result.size();
    if (canRemoveColumnsFromLeftBlock())
        left_columns_count = std::ranges::count(is_left_column_of_result, true);

    size_t expected_columns_count = left_columns_count + required_right_keys.columns() + sample_block_with_columns_to_add.columns();
    if (expected_columns_count != result_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Unexpected number of columns in result sample block: {} expected {} ([{}] = {} left columns + [{}] + [{}])",
                        result_sample_block.columns(), expected_columns_count,
                        result_sample_block.dumpNames(), left_columns_count,
                        sample_block_with_columns_to_add.dumpNames(), required_right_keys.dumpNames());

    bool flag_per_row = needUsedFlagsForPerRightTableRow();

    /// The right columns of the result: the columns to add, then the required keys.
    VectorWithMemoryTracking<size_t> right_positions = columns_to_add_saved_positions;
    for (size_t right_key : required_right_keys_positions)
        right_positions.push_back(getSavedPosition(right_key));

    auto non_joined = std::make_unique<NotJoinedHash>(*this, max_block_size, flag_per_row, bucket_idx, num_buckets);
    return std::make_unique<NotJoinedBlocks>(std::move(non_joined), result_sample_block, left_columns_count, right_positions);
}

void HashJoin::reuseJoinedData(const HashJoin & join, const VectorWithMemoryTracking<size_t> & build_positions)
{
    data = join.data;
    bindSavedColumns(build_positions);
    peak_build_bytes.store(join.peak_build_bytes.load(std::memory_order_relaxed), std::memory_order_relaxed);
    from_storage_join = true;

    bool flag_per_row = needUsedFlagsForPerRightTableRow();
    if (flag_per_row)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageJoin with ORs is not supported");

    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [this]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
        { used_flags->reinit<kind_, strictness_, mapsKindOf<Maps>()>(data->tables.front()->bufferSizeInCells() + 1); });

    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->build_streams.front().columns);
}

BlocksList HashJoin::releaseJoinedBlocks()
{
    /// A set map stores the right blocks only for the algorithm that says it may take them. Asking
    /// for them without having said so would hand back an empty list and silently lose the right
    /// side, so say plainly that the join was built for a different contract.
    if (getMapsKind() == JoinMapsKind::Set && !right_blocks_may_be_taken)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Right blocks of a key-only join were asked for, but no algorithm said it would take them");

    LOG_TRACE(
        log, "{}Join data is being released, {} bytes and {} rows in hash table", instance_log_id, getTotalByteCount(), getTotalRowCount());

    if (!data)
        return {};

    const auto column_access_indexes = data->column_access_indexes;

    /// The keys that the waiting blocks prepared for their insert go before the blocks are materialized.
    for (size_t stream = 0; stream < delayed->streams.size(); ++stream)
        clearWaitingBlocks(stream);
    data->spliceBuildStreamLists();

    VectorWithMemoryTracking<size_t> positions;
    if (!data->build_streams.front().columns.empty())
        positions = getSavedPositionsOfRightHeader();

    StoredBlocksList right_columns = std::move(data->build_streams.front().columns);
    auto sample_block = std::move(data->sample_block);
    data.reset();
    /// Materializing the blocks below allocates, so it can throw here with `data` already gone.
    fiu_do_on(FailPoints::hash_join_throw_after_data_release,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the join data was released");
    });

    BlocksList restored_blocks;
    for (auto & saved_columns : right_columns)
        restored_blocks.emplace_back(
            restoreRightBlock(sample_block, materializeStoredBlock(saved_columns, column_access_indexes), positions));
    return restored_blocks;
}

VectorWithMemoryTracking<size_t> HashJoin::getSavedPositionsOfRightHeader() const
{
    VectorWithMemoryTracking<size_t> positions;
    positions.reserve(right_sample_block.columns());
    for (size_t right_position = 0; right_position < right_sample_block.columns(); ++right_position)
        positions.push_back(getSavedPosition(right_position));
    return positions;
}

Block HashJoin::restoreRightBlock(
    const Block & saved_sample, const Columns & saved_columns, const VectorWithMemoryTracking<size_t> & positions) const
{
    Block restored_block;
    for (size_t right_position = 0; right_position < positions.size(); ++right_position)
    {
        auto column = saved_sample.getByPosition(positions[right_position]);
        column.column = saved_columns[positions[right_position]];
        correctNullabilityInplace(column, isNullableOrLowCardinalityNullable(right_sample_block.getByPosition(right_position).type));
        restored_block.insert(column);
    }
    return restored_block;
}

void HashJoin::releaseJoinMaps()
{
    for (auto & table : data->tables)
    {
        table->releaseMaps();
        table->releaseArenas();
    }
    data->setBytes(data->bucket_bytes, 0);
    data->releaseUnconsumedReserves();
    data->budget->release(data->flag_bytes.exchange(0, std::memory_order_relaxed));
    delayed->cell_flag_bytes.store(0, std::memory_order_relaxed);
    for (size_t stream = 0; stream < data->build_streams.size(); ++stream)
    {
        clearWaitingBlocks(stream);
        auto & nullmaps = data->build_streams[stream].nullmaps;
        for (const auto & nullmap : nullmaps)
            data->budget->release(nullmap.budget_bytes);
        nullmaps.clear();
    }
    data->subChargedBytes(data->nullmaps_allocated_size, data->nullmaps_allocated_size.load(std::memory_order_relaxed));

    /// The used flags and the index of the stored blocks serve only the probe of these maps.
    for (auto & pending : used_flags->pending_per_build_stream)
        JoinStuff::JoinUsedFlags::PendingPerRowFlags{}.swap(pending);
    data->stored_columns_index = std::make_shared<StoredColumnsIndex>();
}

HashJoin::TakenStoredBlock HashJoin::takeStoredBlock(size_t & next_stream)
{
    while (next_stream < data->build_streams.size())
    {
        auto & build_stream = data->build_streams[next_stream];
        if (build_stream.columns.empty())
        {
            ++next_stream;
            continue;
        }
        const size_t bytes = build_stream.columns.front().allocatedBytes();
        /// Made first: the guard allocates, and if that throws, the block and its charge stay with the build stream.
        TakenStoredBlock taken{.source = this, .node = {}, .budget_charge = [budget = data->budget, bytes] { budget->release(bytes); }};
        taken.node.splice(taken.node.end(), build_stream.columns, build_stream.columns.begin());
        data->subChargedBytes(data->allocated_size, bytes);
        return taken;
    }
    return {};
}

Block HashJoin::materializeTakenBlock(StoredBlocksList & taken) const
{
    Columns columns = materializeStoredBlock(taken.front(), data->column_access_indexes);
    taken.pop_front();
    return data->sample_block.cloneWithColumns(columns);
}

Block HashJoin::materializeTakenRightBlock(StoredBlocksList & taken) const
{
    const Columns columns = materializeStoredBlock(taken.front(), data->column_access_indexes);
    taken.pop_front();
    return restoreRightBlock(data->sample_block, columns, getSavedPositionsOfRightHeader());
}

const ColumnWithTypeAndName & HashJoin::rightAsofKeyColumn() const
{
    /// It should be nullable when right side is nullable
    return savedBlockSample().getByPosition(rightAsofKeySavedPosition());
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

bool HashJoin::isUsed(UInt32 block_no, size_t row_idx) const
{
    return used_flags->getUsedSafe(block_no, row_idx);
}

bool HashJoin::needUsedFlagsForPerRightTableRow() const
{
    if (!parameters->spec->hasOneClause())
        return true;
    /// If it'a a all right join with inequal conditions, we need to mark each row
    if (parameters->spec->mixed && isRightOrFull(kind))
        return true;
    return false;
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
                columns_list.emplace_back(std::move(columns), ScatteredBlock::Selector());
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

            size_t new_rows = merged.columns.at(0)->size();
            if (new_rows > start_row)
            {
                const size_t merged_rows = new_rows - start_row;
                /// The rerange runs on one thread after the build, so no other call uses `arena(0)`.
                rows_ref.setRange(RowRef(merged.block_no, start_row).encode(), merged_rows, table.arena(0));
            }
        };

        StoredBlocksList sorted_columns;
        table.forEachMapped<MapsAll>([&](RowRefList & rows_ref) { merge_rows_into_one_block(sorted_columns, rows_ref); });
        doDebugAsserts();
        data->build_streams.front().columns.swap(sorted_columns);
        /// The replaced blocks are destroyed below; null their index entries so that any stale
        /// ref fails loudly instead of reading freed memory. All live cells were rewritten above.
        for (const auto & old_columns : sorted_columns)
            data->stored_columns_index->clearEntry(old_columns.block_no);
        size_t new_blocks_allocated_size = 0;
        for (auto & columns : data->build_streams.front().columns)
        {
            columns.selector = ScatteredBlock::Selector(columns.columns.at(0)->size());
            new_blocks_allocated_size += columns.allocatedBytes();
        }
        data->setBytes(data->allocated_size, new_blocks_allocated_size);

        /// Every stored block was replaced by a merged one with a fresh block_no, so the flags
        /// keyed by the old numbers are stale. Nothing has been marked yet - the probe runs later.
        if (matched_rows_stats && matched_rows_stats->hasRightFlags())
            matched_rows_stats->prepareRightFlags(data->build_streams.front().columns);

        doDebugAsserts();
    }
}

bool HashJoin::isRightTableRerangeEnabled() const
{
    return parameters->settings.allow_experimental_join_right_table_sorting && !parameters->spec->mixed && isInnerOrLeft(kind)
        && strictness == JoinStrictness::All && data && !data->sorted && parameters->spec->hasOneClause();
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
    return isRightTableRerangeEnabled() && !data->build_streams.front().columns.empty()
        && data->rows_to_join <= parameters->settings.join_to_sort_maximum_table_rows
        && data->avgPerKeyRows() >= parameters->settings.join_to_sort_minimum_perkey_rows;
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
    return !conversion_to_fixed_hash_map_attempted && data && data->rows_to_join && parameters->settings.enable_join_fixed_hash_table_conversion
        && (keyType() == Type::key32 || keyType() == Type::key64) && parameters->spec->hasOneClause() && strictness != JoinStrictness::Asof
        && !data->tables.front()->packedIntegerKeys();
}

/// The build leaves two things unset that probing reads: cell prefix sums, and the min/max
/// bounds a direct-addressed map keeps off while concurrent inserts could race. Call after the last insert.
void HashJoin::freezeMapsForProbing()
{
    for (auto & table : data->tables)
        table->freezeForProbing();
}

void HashJoin::reinitUsedFlags()
{
    if (needUsedFlagsForPerRightTableRow())
        return;

    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [this]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
        { used_flags->reinitAllowShrinking<kind_, strictness_, mapsKindOf<Maps>()>(data->tables.front()->bufferSizeInCells() + 1); });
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
    if (!table.tryConvertToFixedHashMap(is_signed))
        return;

    LOG_DEBUG(
        log,
        "{}Converted join hash map to fixed hash map (range: {}, keys: {}, type: {})",
        instance_log_id,
        table.keyRange().size,
        table.keys(),
        keyType());

    reinitUsedFlags();
    recomputeBucketBytes();
}

bool HashJoin::recordsRowRefsForStats() const
{
    return parameters->collectExactMatches() && !parameters->spec->mixed;
}

bool HashJoin::roundRefused() const
{
    return delayed->round_refused.load(std::memory_order_relaxed);
}

bool HashJoin::hasWaitingBlocks() const
{
    return delayed->waiting_blocks.load(std::memory_order_relaxed) != 0;
}

bool HashJoin::hasWaitingRows() const
{
    return delayed->waiting_rows.load(std::memory_order_relaxed) != 0;
}

bool HashJoin::limitReached() const { return delayed->limit_reached.load(std::memory_order_relaxed); }

bool HashJoin::isStreamStopped(size_t stream) const
{
    return delayed->streams[stream].stopped.load(std::memory_order_relaxed);
}

bool HashJoin::stopStream(size_t stream)
{
    return delayed->streams[stream].stopped.exchange(true, std::memory_order_relaxed);
}

bool HashJoin::checksJoinSizeLimits() const { return delayed->checks_join_size_limits.load(std::memory_order_relaxed); }

size_t HashJoin::getKeyCountEstimate() const
{
    const size_t keys = getTotalRowCount();
    if (!delayed->waiting_rows.load(std::memory_order_relaxed))
        return keys;
    return std::max(keys, delayed->estimated_keys.load(std::memory_order_relaxed));
}

size_t HashJoin::getNextRoundBytes() const
{
    if (!delayed->waiting_rows.load(std::memory_order_relaxed))
        return 0;
    return delayed->estimated_next_round_bytes.load(std::memory_order_relaxed);
}

void HashJoin::refreshEstimate()
{
    auto & state = *delayed;
    /// After the right input ends, the estimate stays the one that the last round was sized for.
    if (state.stage.load(std::memory_order_relaxed) != DelayedBuild::Stage::Storing)
        return;

    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    /// Read the count first so any sketch published before its stream counted those rows is visible to this refresh.
    const size_t sketched_rows = state.sketched_rows.load(std::memory_order_acquire);
    VectorWithMemoryTracking<JoinKeySketch *> sketches;
    sketches.reserve(state.streams.size());
    for (auto & stream : state.streams)
        if (auto * sketch = stream.published_sketch.load(std::memory_order_acquire))
            sketches.push_back(sketch);
    const double distinct_keys = state.sketch_union.merge(sketches);

    /// The keys of all the rounds, in the tables and waiting. A row dropped before it was stored brings no key that the tables lack.
    const size_t keys = std::min(static_cast<size_t>(std::llround(distinct_keys)), sketched_rows);
    state.estimated_keys.store(keys, std::memory_order_relaxed);
    if (data->tables.front()->holds<MapsAll>())
        state.repeated_key_share.store(JoinKeySketch::repeatedKeyShare(sketches), std::memory_order_relaxed);
    const RoundPlan plan = planRound(keys);
    size_t estimated_bytes = plan.bytes();
    /// With `OR` no key is sketched, so the rounds plan for none and every clause table grows as its own keys come. The estimate
    /// takes each clause table at the size it grows to if each waiting row brings it a new key, never below its current size:
    /// `planRound` counts the first table with the used flags and the arenas, and the loop adds the growth of the others.
    if (!parameters->spec->hasOneClause())
    {
        const HashJoinTable & first_table = *data->tables.front();
        const size_t first_table_keys = JoinSpillBudget::add(first_table.keys(), waiting_rows);
        const size_t first_bucket_cells = first_table.roundBuckets() ? planGrownBucketCells(first_table, first_table_keys) : 0;
        estimated_bytes = planRound(first_table_keys, /*bucket_cells_limit=*/0, /*min_bucket_cells=*/first_bucket_cells).bytes();
        for (size_t i = 1; i < data->tables.size(); ++i)
        {
            const HashJoinTable & clause_table = *data->tables[i];
            if (const size_t buckets = clause_table.roundBuckets())
            {
                const size_t table_keys = JoinSpillBudget::add(clause_table.keys(), waiting_rows);
                const size_t cells = JoinSpillBudget::mul(planGrownBucketCells(clause_table, table_keys), buckets);
                const size_t current_cells = clause_table.bufferSizeInCells();
                if (cells > current_cells)
                    estimated_bytes
                        = JoinSpillBudget::add(estimated_bytes, JoinSpillBudget::mul(cells - current_cells, clause_table.cellSize()));
            }
        }
    }
    state.estimated_next_round_bytes.store(estimated_bytes, std::memory_order_relaxed);
    state.estimated_min_next_round_bytes.store(planWithSmallerBuckets(keys, plan).value_or(plan).bytes(), std::memory_order_relaxed);
    state.rows_at_refresh.store(waiting_rows, std::memory_order_relaxed);

    if (canFilterKnownKeys())
        refreshKnownKeyFilter(keys, sketched_rows);
}

size_t HashJoin::findNewKeyRows(
    const ColumnRawPtrs & key_columns,
    std::optional<NullMapView> null_map,
    const JoinCommon::JoinMask & join_mask,
    PaddedPODArray<UInt64> & words,
    IColumn::Filter * new_key_rows) const
{
    chassert(!data->tables.front()->packedIntegerKeys());
    /// The key search of the probe, which writes the match word of each row: 0 if the tables do not hold its key.
    JoinProbe::DisjunctState disjunct{
        .columns = JoinOnKeyColumns(key_columns, null_map, join_mask),
        .key_getter = nullptr,
        .skip = {},
        .skip_buffer = {},
        .ready_keys_buffer = {}};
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
    /// A set map references no block, but the rows it joined stay counted, see `dropStoredBlock`.
    if (getMapsKind() == JoinMapsKind::Set)
        data->rows_to_join.fetch_add(rows, std::memory_order_relaxed);
    delayed->rows_taken.fetch_add(rows, std::memory_order_relaxed);
    delayed->rows_dropped_before_store.fetch_add(rows, std::memory_order_relaxed);
}

bool HashJoin::canFilterKnownKeys() const
{
    return canRunRepeatedRounds() && !isRightOrFull(kind);
}

void HashJoin::setKnownKeyFilter(size_t rows, size_t new_keys, double table_share)
{
    auto & state = *delayed;
    if (!rows)
        return;
    /// Estimate the fraction of repeats already in the tables by `table_share`, their share of the distinct keys.
    const double known_share = (1.0 - std::min(1.0, static_cast<double>(new_keys) / static_cast<double>(rows))) * table_share;
    const bool on = known_share >= 0.5;
    if (on == (state.known_key_filter_period.load(std::memory_order_relaxed) != 0))
        return;
    if (on)
        ++state.known_key_filter_period_count;
    state.known_key_filter_period.store(on ? state.known_key_filter_period_count : 0, std::memory_order_relaxed);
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
    auto & state = *delayed;
    auto & last_refresh = state.counts_at_last_refresh;
    const size_t rows = sketched_rows + state.rows_dropped_before_store.load(std::memory_order_relaxed);
    /// The first refresh after a round only starts the window: the estimate before the round may miss the keys of the blocks
    /// added while it waited for its lock.
    if (!last_refresh)
    {
        last_refresh = DelayedBuild::KeyAndRowCounts{.keys = keys, .rows = rows};
        return;
    }
    if (rows <= last_refresh->rows)
        return;
    const size_t table_keys = data->tables.front()->keys();
    const double table_share = keys ? std::min(1.0, static_cast<double>(table_keys) / static_cast<double>(keys)) : 0.0;
    setKnownKeyFilter(rows - last_refresh->rows, keys > last_refresh->keys ? keys - last_refresh->keys : 0, table_share);
    last_refresh = DelayedBuild::KeyAndRowCounts{.keys = keys, .rows = rows};
}

bool HashJoin::dropRowsOfKnownKeys(
    Block & block, const Columns & key_columns, std::optional<size_t> condition_position, size_t stream)
{
    auto & state = *delayed;
    auto & stream_state = state.streams[stream];
    const size_t period = state.known_key_filter_period.load(std::memory_order_relaxed);
    if (!period || stream_state.known_key_filter_skipped_period == period || !block.rows())
        return true;

    ColumnRawPtrs key_column_ptrs = JoinCommon::getRawPointers(key_columns);
    std::optional<NullMapView> null_map;
    const ColumnPtr null_map_holder = extractNestedColumnsAndNullMap(key_column_ptrs, null_map);
    const auto join_mask = JoinCommon::getColumnAsMask(block, condition_position);

    /// The streams help a round that wants to start before they wait for its lock.
    helpRepeatedRounds(stream);
    IColumn::Filter new_key_rows(block.rows());
    size_t new_keys = 0;
    {
        std::shared_lock lock(state.mutex);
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

HashJoin::RoundPlan HashJoin::planRound(size_t keys, size_t bucket_cells_limit, size_t min_bucket_cells) const
{
    RoundPlan plan;
    const auto & state = *delayed;
    const HashJoinTable & table = *data->tables.front();
    size_t cells = table.bufferSizeInCells();
    const size_t current_bytes = JoinSpillBudget::mul(cells, table.cellSize());
    const size_t buckets = table.roundBuckets();
    if (buckets)
    {
        std::tie(plan.bucket_cells, plan.robin_hood) = planBucketCells(table, keys);
        plan.bucket_cells = std::max(plan.bucket_cells, min_bucket_cells);
        if (bucket_cells_limit)
            plan.bucket_cells = std::min(plan.bucket_cells, bucket_cells_limit);
        cells = std::max(cells, JoinSpillBudget::mul(plan.bucket_cells, buckets));
        const size_t table_bytes = JoinSpillBudget::mul(cells, table.cellSize());
        const size_t raw_increase = table_bytes > current_bytes ? table_bytes - current_bytes : 0;
        const size_t unconsumed = data->table_reserve.load(std::memory_order_relaxed);
        plan.table_bytes_increase = raw_increase > unconsumed ? raw_increase - unconsumed : 0;
    }

    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    size_t flags_increase = 0;
    if (needUsedFlagsForPerRightTableRow())
        flags_increase = waiting_rows;
    else
    {
        plan.total_cell_flags_bytes = cellFlagsBytes(cells);
        const size_t base = state.cell_flag_bytes.load(std::memory_order_relaxed);
        flags_increase = plan.total_cell_flags_bytes > base ? plan.total_cell_flags_bytes - base : 0;
        /// A `RIGHT` or `FULL` join keeps the rows that its `ON` condition filters out, and the rows with a `NULL` key in the merged
        /// null map of its keys, see `insertStoredBlock`: a new `PaddedPODArray` of the rows of each block, with its padding.
        if (isRightOrFull(kind))
        {
            if (clauses.front().right_condition)
                flags_increase = JoinSpillBudget::add(flags_increase, waiting_rows);
            if (merges_key_null_maps)
            {
                const size_t padding = ColumnUInt8::Container::pad_left + ColumnUInt8::Container::pad_right;
                plan.merged_null_map_bytes = JoinSpillBudget::add(
                    waiting_rows, JoinSpillBudget::mul(state.waiting_blocks.load(std::memory_order_relaxed), padding));
            }
        }
    }
    plan.reserved_bytes = JoinSpillBudget::add(JoinSpillBudget::add(plan.table_bytes_increase, flags_increase), plan.merged_null_map_bytes);

    /// A repeated key of `MapsAll` adds a row-list node.
    if (table.holds<MapsAll>())
    {
        const double repeated_key_share = state.repeated_key_share.load(std::memory_order_relaxed);
        plan.arena_bytes = static_cast<size_t>(static_cast<double>(keys) * repeated_key_share) * row_ref_list_node_bytes;
        /// A key of `n` rows takes at most `(n - 1) / RowRefList::Batch::SLOTS` nodes besides its first one.
        const size_t new_keys = keys > table.keys() ? keys - table.keys() : 0;
        plan.arena_bytes = JoinSpillBudget::add(
            plan.arena_bytes,
            JoinSpillBudget::mul(
                (waiting_rows > new_keys ? waiting_rows - new_keys : 0) / RowRefList::Batch::SLOTS, row_ref_list_node_bytes));
        /// `keys` counts the keys of the earlier rounds too, whose nodes the table holds already. A waiting row adds at most one node.
        plan.arena_bytes = std::min(plan.arena_bytes, JoinSpillBudget::mul(waiting_rows, row_ref_list_node_bytes));
    }
    if (state.copies_keys_to_arena && waiting_rows)
        plan.arena_bytes = JoinSpillBudget::add(
            plan.arena_bytes,
            static_cast<size_t>(
                static_cast<double>(state.waiting_key_bytes.load(std::memory_order_relaxed))
                * std::min(1.0, static_cast<double>(keys) / static_cast<double>(waiting_rows))));
    return plan;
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
    /// lookups are faster in it out of the cache too.
    if (buckets > 1
        && JoinSpillBudget::mul(JoinSpillBudget::mul(plan.bucket_cells, buckets), table.cellSize()) > getMinBytesForPrefetchInJoin())
        return {};
    /// Each bucket grows by its own keys, so a typical bucket has the share of the keys.
    const size_t cells = table.grownBucketCells((keys + buckets - 1) / buckets);
    if (cells <= plan.bucket_cells)
        return {};
    return planRound(keys, /*bucket_cells_limit=*/0, /*min_bucket_cells=*/cells);
}

HashJoin::RoundPlan HashJoin::withOldBuffers(RoundPlan plan, size_t workers, bool grows_with_keys) const
{
    const HashJoinTable & table = *data->tables.front();
    const size_t buckets = table.roundBuckets();
    /// A round resizes a bucket that holds keys while the worker that does it holds the old buffer too. A bucket that grows as
    /// the keys come holds keys in each of its old buffers, and the last one can be larger than its buffer now.
    if (buckets && grows_with_keys)
        plan.transient_bytes = JoinSpillBudget::mul(
            workers, JoinSpillBudget::mul(table.bucketCellsBeforeGrowingTo(plan.bucket_cells), table.cellSize()));
    else if (buckets && table.keys() && JoinSpillBudget::mul(plan.bucket_cells, buckets) > table.bufferSizeInCells())
        plan.transient_bytes = JoinSpillBudget::mul(workers, table.bufferBytes() / buckets);
    return plan;
}

size_t HashJoin::cellFlagsBytes(size_t cells) const
{
    if (needUsedFlagsForPerRightTableRow())
        return 0;
    size_t bytes = 0;
    dispatchJoinShape(
        kind,
        strictness,
        getMapsKind(),
        [&]<JoinKind kind_, JoinStrictness strictness_, typename Maps>()
        {
            if constexpr (MapGetter<kind_, strictness_, mapsKindOf<Maps>()>::flagged)
                bytes = JoinSpillBudget::add(cells, 1);
        });
    return bytes;
}

bool HashJoin::tryReserveCellFlags(bool checked)
{
    auto & state = *delayed;
    data->releaseUnconsumedReserves();
    const size_t total = cellFlagsBytes(data->tables.front()->bufferSizeInCells());
    const size_t base = state.cell_flag_bytes.load(std::memory_order_relaxed);
    if (total <= base)
        return true;
    if (!checked || data->budget->isUnlimited())
        data->budget->acquireUnchecked(total - base);
    else if (tryAcquireForSpill(*data->budget, total - base, /*bytes_to_keep_free=*/0, total - base) != SpillAcquireResult::Acquired)
        return false;
    data->flag_bytes.fetch_add(total - base, std::memory_order_relaxed);
    state.cell_flag_bytes.store(total, std::memory_order_relaxed);
    return true;
}

bool HashJoin::canRunRepeatedRounds() const
{
    const auto & table = *data->tables.front();
    /// A set map that must keep the blocks still drops each block that brings no new key, see `HashJoinTable::insert`.
    return parameters->spec->hasOneClause() && !needUsedFlagsForPerRightTableRow()
        && (table.holds<MapsSet>() || (table.holds<MapsOne>() && !any_take_last_row));
}

void HashJoin::onBuildStreamInputFinished(size_t stream)
{
    delayed->finished_streams.fetch_add(1, std::memory_order_relaxed);
    /// The stream stores no more blocks, so it helps the rounds only here.
    helpRepeatedRounds(stream);
}

void HashJoin::helpRepeatedRounds(size_t stream)
{
    auto & state = *delayed;
    if (!state.round_running.load(std::memory_order_relaxed))
        return;

    size_t helped_round = 0;
    std::unique_lock lock(state.round_mutex);
    while (state.round_running.load(std::memory_order_relaxed))
    {
        BuildRound * round = state.published_round;
        if (!round || state.published_rounds == helped_round)
        {
            /// The stream that runs the round notifies when it publishes the round and when it clears `round_running`.
            state.round_cv.wait(lock);
            continue;
        }

        helped_round = state.published_rounds;
        ++round->helpers;
        lock.unlock();
        /// The stream that runs the round frees it only after its last helper leaves.
        SCOPE_EXIT({
            lock.lock();
            --round->helpers;
            if (round->helpers == 0)
                state.round_cv.notify_all();
        });
        insertRoundBlocks(*round, stream);
    }
}

bool HashJoin::repeatedRoundDue() const
{
    /// A store requests a round when the waiting blocks would leave no memory for the next block, when the next round could
    /// reach a size limit of the join, or when the spill budget refused a block, see `DelayedBuild::round_requested`. The round
    /// frees the waiting metadata and checks the limits even if the maps keep every block, so it runs for every kind of map and
    /// after half of the streams have finished their input, and it skips the gates on the waiting rows and on the rows per key.
    auto & state = *delayed;
    const bool requested = state.round_requested.load(std::memory_order_relaxed);
    if (state.stage.load(std::memory_order_relaxed) != DelayedBuild::Stage::Storing || state.stop.load(std::memory_order_relaxed)
        || state.round_refused.load(std::memory_order_relaxed))
        return false;
    if (requested)
        return true;
    if (state.waiting_rows.load(std::memory_order_relaxed)
            < std::max(DelayedBuild::min_waiting_rows_for_round, state.rows_taken.load(std::memory_order_relaxed))
        || state.sketched_rows.load(std::memory_order_relaxed)
            < DelayedBuild::min_rows_per_key_for_round * state.estimated_keys.load(std::memory_order_relaxed)
        || !canRunRepeatedRounds())
        return false;

    /// Once half of the streams have finished their input, the last round inserts the rest on every stream.
    return state.streams.size() <= 1 || state.finished_streams.load(std::memory_order_relaxed) * 2 < state.streams.size();
}

void HashJoin::maybeRunRepeatedRound(size_t stream, SpillCheck spill_check)
{
    if (!repeatedRoundDue())
        return;

    auto & state = *delayed;
    if (state.round_running.exchange(true))
    {
        helpRepeatedRounds(stream);
        return;
    }
    SCOPE_EXIT({
        std::lock_guard lock(state.round_mutex);
        state.round_running.store(false);
        state.round_cv.notify_all();
    });

    /// No stream stores from the take of the waiting blocks to the end of the round.
    std::unique_lock lock(state.mutex);
    /// A round that ran since the check above took the rows that waited then.
    if (!repeatedRoundDue())
        return;
    runRepeatedRound(stream, spill_check == SpillCheck::RefuseIfNoRoom && !data->budget->isUnlimited(), /*publish=*/true);
}

void HashJoin::runRepeatedRound(size_t stream, bool checked, bool publish)
{
    auto & state = *delayed;
    auto round = takeWaitingBlocks();
    /// When the open or an insert throws, the blocks that the round did not reach stay stored. The end of a round that inserts
    /// all its blocks can throw, and so can the check of the size limits after it, so they are not in the guard.
    bool closed = false;
    SCOPE_EXIT({
        if (!closed)
            closeRound(*round, /*repeated=*/true);
    });

    if (openRound(*round, checked))
    {
        if (!publish)
            round->max_workers = 1;
        if (round->max_workers > 1)
        {
            {
                std::lock_guard round_lock(state.round_mutex);
                state.published_round = round.get();
                ++state.published_rounds;
                state.round_cv.notify_all();
            }
            SCOPE_EXIT({
                std::unique_lock round_lock(state.round_mutex);
                state.published_round = nullptr;
                state.round_cv.wait(round_lock, [&] { return round->helpers == 0; });
            });
            insertRoundBlocks(*round, stream);
        }
        else
            insertRoundBlocks(*round, stream);
    }

    updatePeakBuildBytes(getTotalByteCount());
    closed = true;
    checkSizeLimitsAfterRound(*round, closeRound(*round, /*repeated=*/true));
}

void HashJoin::insertWaitingBlocks()
{
    if (!hasWaitingBlocks())
        return;

    /// A round like a repeated one, so that the join stays in `DelayedBuild::Stage::Storing` and stores the next blocks.
    std::unique_lock lock(delayed->mutex);
    runRepeatedRound(/*stream=*/0, /*checked=*/false, /*publish=*/false);
}

size_t HashJoin::tryFreeByEarlyRound(size_t at_least_bytes)
{
    auto & state = *delayed;
    /// A repeated round that a build stream runs holds the claim until its end.
    {
        std::unique_lock round_lock(state.round_mutex);
        while (state.round_running.exchange(true))
            state.round_cv.wait(round_lock);
    }
    SCOPE_EXIT({
        std::lock_guard round_lock(state.round_mutex);
        state.round_running.store(false);
        state.round_cv.notify_all();
    });

    std::unique_lock lock(state.mutex);
    const size_t waiting_rows = state.waiting_rows.load(std::memory_order_relaxed);
    const size_t table_keys = data->tables.front()->keys();
    const size_t estimated_keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t new_keys = estimated_keys > table_keys ? estimated_keys - table_keys : 0;
    /// Not if at most 1 waiting row in 17 repeats a key: the round would keep nearly every block.
    if (state.stage.load(std::memory_order_relaxed) != DelayedBuild::Stage::Storing || state.stop.load(std::memory_order_relaxed)
        || state.round_refused.load(std::memory_order_relaxed) || !canRunRepeatedRounds() || !waiting_rows
        || new_keys * (new_key_rate_check_rows_per_new_key + 1) >= waiting_rows * new_key_rate_check_rows_per_new_key)
        return 0;

    /// What this join holds of the budget, which other joins may share.
    const size_t before = data->budgetBytes();
    runRepeatedRound(/*stream=*/0, /*checked=*/!data->budget->isUnlimited(), /*publish=*/false);
    if (state.round_refused.load(std::memory_order_relaxed))
        return 0;
    const size_t after = data->budgetBytes();
    const size_t freed = before > after ? before - after : 0;
    return freed >= at_least_bytes ? freed : 0;
}

size_t HashJoin::getEmptyJoinBytes() const
{
    return JoinSpillBudget::add(getRawByteCount(), cellFlagsBytes(data->tables.front()->bufferSizeInCells()));
}

void HashJoin::insertStorageJoinBlock(const Block & block)
{
    chassert(delayed->streams.size() == 1);
    auto & state = *delayed;
    auto & stream_state = state.streams.front();
    /// `StorageJoin` takes every block and ignores the `break` result.
    state.limit_reached.store(false, std::memory_order_relaxed);

    /// If the insert fails without adding a key to the tables, the sketch goes back to the keys sketched before it, so that the
    /// next insert is not sized for the keys of the failed block. Keys that reached the tables stay in them, so the sketch keeps them.
    auto sketch_before = stream_state.sketch ? std::make_unique<JoinKeySketch>(*stream_state.sketch) : nullptr;
    const size_t sketched_rows_before = state.sketched_rows.load(std::memory_order_relaxed);
    const size_t table_keys_before = getTotalRowCount();
    const size_t rounds_closed_before = state.rounds_closed.load(std::memory_order_relaxed);
    try
    {
        addBlockToJoin(block, JoinBuildContext::serial());
        insertWaitingBlocks();
        /// The known-key filter can drop every row of the block, and then no round checks the limits.
        if (state.rounds_closed.load(std::memory_order_relaxed) == rounds_closed_before)
            parameters->getSizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED);
    }
    catch (...)
    {
        /// The blocks that still wait have no rows in the tables yet.
        auto & build_stream = data->build_streams.front();
        for (const auto & waiting : stream_state.waiting)
            dropStoredBlock(build_stream, waiting.stored, /*joined=*/false);
        clearWaitingBlocks(/*stream=*/0);
        state.resetWaitingCounters();

        if (getTotalRowCount() == table_keys_before)
        {
            stream_state.sketch = std::move(sketch_before);
            stream_state.published_sketch.store(stream_state.sketch.get(), std::memory_order_release);
            state.sketched_rows.store(sketched_rows_before, std::memory_order_release);
            /// Rebuilt from the restored sketch at the next refresh: a `StorageJoin` has one stream.
            state.sketch_union = {};
        }
        state.counts_at_last_refresh.reset();
        throw;
    }
}

std::unique_ptr<HashJoin::BuildRound> HashJoin::takeWaitingBlocks()
{
    auto & state = *delayed;
    auto round = std::make_unique<BuildRound>();
    const size_t num_blocks = state.waiting_blocks.load(std::memory_order_relaxed);
    /// The moves below cannot throw, so a stream loses no block if this does.
    round->blocks.reserve(num_blocks);
    round->kept_before.resize(state.streams.size());
    for (size_t stream = 0; stream < state.streams.size(); ++stream)
    {
        auto & waiting = state.streams[stream].waiting;
        /// The waiting blocks are the last ones of the list.
        chassert(data->build_streams[stream].columns.size() >= waiting.size());
        round->kept_before[stream] = data->build_streams[stream].columns.size() - waiting.size();
        for (auto & block : waiting)
            round->blocks.push_back({.waiting = std::move(block), .stream = stream});
        waiting.clear();
    }
    /// A table of one slot takes one insert at a time.
    round->max_workers = build_layout.num_slots > 1 ? std::min(data->build_streams.size(), num_blocks) : 1;
    return round;
}

void HashJoin::giveBackBlocks(BuildRound & round, size_t from)
{
    auto & state = *delayed;
    for (size_t i = from; i < round.blocks.size(); ++i)
    {
        auto & block = round.blocks[i];
        const size_t rows = block.waiting.selector.size();
        state.waiting_blocks.fetch_add(1, std::memory_order_relaxed);
        state.waiting_rows.fetch_add(rows, std::memory_order_relaxed);
        state.rows_taken.fetch_sub(rows, std::memory_order_relaxed);
        state.waiting_key_bytes.fetch_add(block.waiting.key_bytes, std::memory_order_relaxed);
        /// The list of the stream lost these blocks to the round, so it still has the capacity for them.
        auto & waiting = state.streams[block.stream].waiting;
        chassert(waiting.size() < waiting.capacity());
        waiting.push_back(std::move(block.waiting));
    }
    round.blocks.resize(from);
}

void HashJoin::tryPackIntegerKeys()
{
    const auto & state = *delayed;
    if (!state.tracks_key_ranges || state.rounds_closed.load(std::memory_order_relaxed))
        return;

    VectorWithMemoryTracking<JoinKeyValueRange> ranges(clauses.front().right_keys.size());
    for (const auto & stream : state.streams)
    {
        if (stream.keys_do_not_fit)
            return;
        for (size_t key = 0; key < stream.key_ranges.size(); ++key)
            ranges[key].merge(stream.key_ranges[key]);
    }

    auto packing = PackedIntegerJoinKeys::tryCreate(ranges);
    if (!packing)
        return;

    HashJoinTable & table = *data->tables.front();
    LOG_DEBUG(log, "{}Packing {} integer join keys into {} bits", instance_log_id, packing->numKeys(), packing->bits());
    table.usePackedIntegerKeys(std::move(*packing));
    data->growth_budget.configure(data->total_bytes, table.cellSize(), NUM_HASH_TABLE_BUCKETS, build_layout.num_slots);
    recomputeBucketBytes();
    ProfileEvents::increment(ProfileEvents::JoinPackedIntegerKeyTables);
}

bool HashJoin::openRound(BuildRound & round, bool checked, bool refusal_frees_memory)
{
    auto & state = *delayed;
    HashJoinTable & table = *data->tables.front();
    round.checked = checked;
    if (auto query_context = CurrentThread::tryGetQueryContext())
        round.query_status = query_context->getProcessListElement();
    /// The blocks of the round wait no more. A throw gives them back to their streams and stops the round, so that `closeRound`
    /// finds no block to erase, shrink or hand over.
    const int exceptions = std::uncaught_exceptions();
    SCOPE_EXIT({
        state.resetWaitingCounters();
        if (std::uncaught_exceptions() > exceptions)
        {
            round.stop.store(true, std::memory_order_relaxed);
            giveBackBlocks(round, /*from=*/0);
        }
    });

    /// A last round with no block leaves the tables as they are, but the used flags of the probe still need room.
    if (round.blocks.empty())
    {
        if (tryReserveCellFlags(checked))
            return true;
        state.round_refused.store(true, std::memory_order_relaxed);
        return false;
    }

    ProfileEvents::increment(ProfileEvents::HashJoinBuildRounds);
    round.timer.emplace(ProfileEvents::HashJoinBuildRoundMicroseconds);
    if (&round == state.last_round.get())
        tryPackIntegerKeys();
    refreshEstimate();
    const size_t keys = state.estimated_keys.load(std::memory_order_relaxed);
    const size_t buckets = table.roundBuckets();
    const bool unlimited = data->budget->isUnlimited();

    RoundPlan plan = withOldBuffers(planRound(keys), round.max_workers);
    /// A round whose plan could take the join to `max_bytes_in_join` leaves the tables to grow as the keys come, from the sizes
    /// that the earlier rounds gave them, and takes no sparser plan. A checked one acquires the tables that they grow to, or
    /// smaller ones, and the tables grow no further.
    const size_t max_bytes_in_join = parameters->getSizeLimits().max_bytes;
    const bool may_reach_max_bytes = max_bytes_in_join && state.checks_join_size_limits.load(std::memory_order_relaxed)
        && JoinSpillBudget::add(getTotalByteCount(), plan.bytes()) >= max_bytes_in_join;
    std::optional<RoundPlan> grown;
    if (checked && may_reach_max_bytes && buckets)
    {
        plan = withOldBuffers(planRound(keys), round.max_workers, /*grows_with_keys=*/true);
        if (const size_t grown_cells = planGrownBucketCells(table, keys); grown_cells > plan.bucket_cells)
            grown = withOldBuffers(planRound(keys, /*bucket_cells_limit=*/0, grown_cells), round.max_workers, /*grows_with_keys=*/true);
    }
    /// The last round takes the sparser tables if they fit. A join that cannot spill takes them as a join with a budget does.
    /// Without a budget, a one-bucket map takes them in every round. A one-bucket map of `keepPlannedTableSize` never takes them.
    const bool last = &round == state.last_round.get();
    const bool cannot_spill = unlimited && !right_blocks_may_be_taken;
    const bool takes_sparser
        = buckets == 1 ? !keeps_planned_table_size && ((last && checked) || unlimited) : last && (checked || cannot_spill);
    std::optional<RoundPlan> sparser;
    if (!may_reach_max_bytes && takes_sparser)
        if (const auto candidate = planWithLargerBuckets(keys, plan))
            sparser = withOldBuffers(*candidate, round.max_workers);

    if (checked)
    {
        auto acquire = [&](const RoundPlan & candidate, size_t bytes_to_keep_free = 0)
        {
            const size_t bytes = candidate.bytes();
            if (tryAcquireForSpill(*data->budget, bytes, bytes_to_keep_free, JoinSpillBudget::add(bytes, bytes_to_keep_free))
                != SpillAcquireResult::Acquired)
                return false;
            bool reserved = false;
            SCOPE_EXIT({
                if (!reserved)
                    data->budget->release(bytes);
            });
            if (!round.reserveGrowth(bytes))
                return false;
            reserved = true;
            /// The old buffers need the room only while the inserts resize the buckets, and no block is stored meanwhile.
            data->budget->release(candidate.transient_bytes);
            return true;
        };
        /// The sparser tables only make lookups faster, so they are taken only with room for them twice: the round keeps the
        /// slack that its inserts may need.
        bool acquired = sparser && acquire(*sparser, sparser->bytes());
        if (acquired)
            plan = *sparser;
        else if (grown && acquire(*grown))
        {
            plan = *grown;
            acquired = true;
        }
        else
            acquired = acquire(plan);
        if (!acquired)
        {
            /// On memory pressure only a sized round puts its buckets in the Robin Hood mode.
            const auto smaller = planWithSmallerBuckets(keys, plan);
            if (smaller && !(may_reach_max_bytes && smaller->robin_hood && table.robinHoodOnMemoryPressure()))
            {
                plan = withOldBuffers(*smaller, round.max_workers, /*grows_with_keys=*/may_reach_max_bytes);
                acquired = acquire(plan);
            }
        }
        /// A refusal that frees no memory cannot make the room that the memory limits lack, so the smallest tables go in unchecked
        /// when the spill budget has room for them.
        if (!acquired && !refusal_frees_memory
            && JoinSpillBudget::add(data->budget->getUsed(), plan.bytes()) < data->budget->getLimit())
        {
            LOG_DEBUG(
                log,
                "{}No room in the memory limits for the tables of {} keys, which take {} bytes unchecked",
                instance_log_id,
                keys,
                plan.bytes());
            checked = false;
            round.checked = false;
            round.reserveGrowth(plan.bytes());
        }
        else if (!acquired)
        {
            LOG_DEBUG(
                log,
                "{}No room in the spill budget or the memory limits for the tables of {} keys: {} bytes, {} of them in the arenas, "
                "{} used of {}",
                instance_log_id,
                keys,
                plan.bytes(),
                plan.arena_bytes,
                data->budget->getUsed(),
                data->budget->getLimit());
            state.round_refused.store(true, std::memory_order_relaxed);
            return false;
        }
    }
    else if (unlimited)
    {
        /// Without a budget the round takes the sparser tables if the memory limits have room for them twice, as with a budget.
        /// Otherwise it takes the smaller tables, if there are any, when its tables do not fit. The inserts may still fail at
        /// the memory limit.
        const size_t room = getQueryRoom();
        if (sparser && JoinSpillBudget::add(sparser->bytes(), sparser->bytes()) <= room)
            plan = *sparser;
        else if (plan.bytes() > room)
            if (const auto smaller = planWithSmallerBuckets(keys, plan))
                plan = withOldBuffers(*smaller, round.max_workers);
    }
    else
    {
        /// A round that the budget only counts cannot be refused, but it still reserves its tables in the workload when there
        /// is room, so that another query does not count on the same memory. A join without a spill threshold does not reserve.
        round.reserveGrowth(plan.bytes());
    }
    /// An unchecked round acquires the tables, the used flags and the null maps of its plan unchecked. Its inserts count their
    /// arenas after they grow.
    if (!checked)
        data->budget->acquireUnchecked(plan.reserved_bytes);

    /// The end of the round releases what its inserts leave of the table, arena and merged null map reserves, see `closeRound`.
    data->table_reserve.fetch_add(plan.table_bytes_increase, std::memory_order_relaxed);
    if (checked)
        data->arena_reserve.fetch_add(plan.arena_bytes, std::memory_order_relaxed);
    data->merged_null_map_reserve.fetch_add(plan.merged_null_map_bytes, std::memory_order_relaxed);
    data->flag_bytes.fetch_add(plan.reserved_bytes - plan.table_bytes_increase - plan.merged_null_map_bytes, std::memory_order_relaxed);
    state.cell_flag_bytes.store(
        std::max(state.cell_flag_bytes.load(std::memory_order_relaxed), plan.total_cell_flags_bytes), std::memory_order_relaxed);

    /// Each worker scatters the block it inserts by slot, and may hold an old bucket buffer, see `withOldBuffers`. Fewer
    /// workers run if that does not fit in the memory that the query has left besides the tables and arenas. The tables of
    /// all the clauses have the same type and slots, so they scatter alike. A mask has a row for each row of the source block.
    if (round.max_workers > 1)
    {
        size_t worker_bytes = 0;
        for (const auto & round_block : round.blocks)
        {
            const auto & waiting = round_block.waiting;
            worker_bytes = std::max(worker_bytes, table.scatterBytes(waiting.selector.size(), waiting.join_masks.front().getSize()));
        }
        if (worker_bytes)
        {
            worker_bytes = JoinSpillBudget::add(worker_bytes, plan.transient_bytes / round.max_workers);
            const size_t room = getQueryRoom();
            const size_t tables_bytes = JoinSpillBudget::add(plan.reserved_bytes, plan.arena_bytes);
            round.max_workers = std::clamp<size_t>(room > tables_bytes ? (room - tables_bytes) / worker_bytes : 0, 1, round.max_workers);
        }
    }

    /// A round with `OR`, which sketches no keys, leaves the tables to grow as the keys come too.
    const bool grows_with_keys = may_reach_max_bytes || !parameters->spec->hasOneClause();
    if (grows_with_keys)
    {
        /// Only a join with one disjunct can spill, so a round that checks the spill budget has one table.
        for (auto & clause_table : data->tables)
            clause_table->leaveRoundUnsized(checked ? plan.bucket_cells : 0);
    }
    else if (plan.bucket_cells)
    {
        table.setRoundBucketSize(plan.bucket_cells, plan.robin_hood, /*may_grow=*/!checked);
        if (plan.robin_hood && table.robinHoodOnMemoryPressure())
            ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure, buckets);
    }

    LOG_TRACE(
        log,
        "{}Round of {} blocks for {} keys: {} cells per bucket{}, {} bytes {}, {} workers",
        instance_log_id,
        round.blocks.size(),
        keys,
        plan.bucket_cells,
        plan.robin_hood ? " in the Robin Hood mode" : "",
        plan.bytes(),
        checked ? "reserved" : "planned",
        round.max_workers);
    return true;
}

void HashJoin::insertRoundBlocks(BuildRound & round, size_t stream)
{
    /// Bounded by the number of workers, not by stream: any stream inserts the blocks of any stream.
    if (round.workers.fetch_add(1, std::memory_order_relaxed) >= round.max_workers)
        return;

    auto & state = *delayed;
    /// With one worker, the blocks from this index on have no rows in the tables.
    size_t inserts_begun = 0;
    try
    {
        for (size_t i = round.next_block.fetch_add(1, std::memory_order_relaxed); i < round.blocks.size() && !round.stopped(state);
             i = round.next_block.fetch_add(1, std::memory_order_relaxed))
        {
            if (round.query_status)
                round.query_status->checkTimeLimit();
            fiu_do_on(FailPoints::hash_join_throw_before_round_block_insert, {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before inserting a block in a hash join round");
            });
            auto & block = round.blocks[i];
            auto & waiting = block.waiting;
            inserts_begun = i + 1;
            /// Other workers insert blocks of the same lists, so the end of the round erases an unreferenced block.
            block.state = insertStoredBlock(waiting, stream, round.checked);
            /// The block goes to another algorithm whole.
            if (block.state == BlockState::PartlyInserted)
            {
                state.round_refused.store(true, std::memory_order_relaxed);
                return;
            }
            const bool referenced = block.state == BlockState::Kept;
            data->subBytes(data->waiting_bytes, waiting.bytes);
            waiting.key_columns.clear();
            waiting.join_masks.clear();
            /// Read after the insert, which acquired the growth of the tables past the plan, and after the block released its
            /// waiting bytes.
            const bool exhausted = round.checked && data->budget->exhausted();
            /// Right after its own insert, once the key columns that the block shared are freed. A round with one worker leaves
            /// the shrink to `closeRound`, because copies between the inserts slow the inserts down and gain no parallelism.
            if (referenced && !waiting.shrunk && round.max_workers > 1 && shrink_blocks.load(std::memory_order_relaxed))
            {
                shrinkStoredBlock(*waiting.stored);
                waiting.shrunk = true;
            }
            if (exhausted)
            {
                state.round_refused.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }
    catch (...)
    {
        round.stop.store(true, std::memory_order_relaxed);
        /// The blocks that a failed round with one worker did not begin to insert still wait, see `insertStorageJoinBlock`.
        if (round.max_workers == 1)
            giveBackBlocks(round, inserts_begun);
        throw;
    }
}

void HashJoin::shrinkKeptBlocks(const BuildRound & round)
{
    if (!data->earlier_blocks_shrunk)
    {
        for (size_t stream = 0; stream < round.kept_before.size(); ++stream)
        {
            auto it = data->build_streams[stream].columns.begin();
            for (size_t n = round.kept_before[stream]; n > 0; --n, ++it)
                shrinkStoredBlock(*it);
        }
    }
    for (const auto & block : round.blocks)
        if (block.state == BlockState::Kept && !block.waiting.shrunk)
            shrinkStoredBlock(*block.waiting.stored);
    data->earlier_blocks_shrunk = true;
}

void HashJoin::checkSizeLimitsAfterRound(const BuildRound & round, size_t not_reached)
{
    auto & state = *delayed;
    /// A round that stopped early or was refused leaves its blocks to another algorithm, which checks the limits.
    if (!state.checks_join_size_limits.load(std::memory_order_relaxed) || not_reached || round.stopped(state))
        return;
    /// No block waits, so the totals are exact. The stored blocks shrink as in a join that inserts each block at once, see
    /// `shouldShrinkStoredBlocks`, before the check counts them.
    if (!shrink_blocks.load(std::memory_order_relaxed) && shouldShrinkStoredBlocks(getTotalByteCount()))
    {
        startShrinkingStoredBlocks(getTotalByteCount());
        shrinkKeptBlocks(round);
    }
    if (!state.limit_reached.load(std::memory_order_relaxed)
        && !parameters->getSizeLimits().check(getTotalRowCount(), getTotalByteCount(), "JOIN", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
    {
        state.limit_reached.store(true, std::memory_order_relaxed);
        if (state.limit_stops_each_stream)
            for (const auto & block : round.blocks)
                state.streams[block.stream].stopped.store(true, std::memory_order_relaxed);
    }
}

size_t HashJoin::closeRound(BuildRound & round, bool repeated)
{
    round.releaseGrowth();
    round.timer.reset();
    auto & state = *delayed;
    state.rounds_closed.fetch_add(1, std::memory_order_release);
    /// The lookups of `findNewKeyRows` read the cell numbers of a two-level map. Also after a round that stopped or threw:
    /// other streams may look keys up until the join switches or the query stops.
    if (repeated && canFilterKnownKeys())
        data->tables.front()->computeBucketPrefixes();
    /// A round that stopped early hands the blocks that it did not insert whole over to another algorithm.
    const bool stopped_early = round.stopped(state);
    size_t not_reached = 0;
    for (auto & block : round.blocks)
    {
        const auto & waiting = block.waiting;
        if (block.state == BlockState::Waiting || block.state == BlockState::PartlyInserted)
        {
            data->subBytes(data->waiting_bytes, waiting.bytes);
            ++not_reached;
        }
        else if (block.state == BlockState::Unreferenced)
            dropStoredBlock(data->build_streams[block.stream], waiting.stored);
    }
    data->releaseUnconsumedReserves();

    const bool stopped = not_reached || stopped_early;
    if (shrink_blocks.load(std::memory_order_relaxed) && !stopped)
        shrinkKeptBlocks(round);
    if (repeated && !stopped && canFilterKnownKeys())
    {
        /// All the keys seen are in the tables now. The new keys of the rounds since the last one tell how often a key repeats.
        const size_t table_keys = data->tables.front()->keys();
        const size_t rows = state.rows_taken.load(std::memory_order_relaxed);
        auto & last = state.counts_at_last_round;
        setKnownKeyFilter(rows - last.rows, table_keys > last.keys ? table_keys - last.keys : 0, /*table_share=*/1.0);
        last = {.keys = table_keys, .rows = rows};
        state.counts_at_last_refresh.reset();
    }
    return not_reached;
}

size_t HashJoin::beginNextBuildStep()
{
    return beginNextBuildStep(SpillCheck::CountOnly);
}

size_t HashJoin::beginNextBuildStep(SpillCheck spill_check, bool refusal_frees_memory)
{
    auto & state = *delayed;
    std::unique_lock lock(state.mutex);
    switch (state.stage.load(std::memory_order_relaxed))
    {
        case DelayedBuild::Stage::Storing:
            if (state.stop.load(std::memory_order_relaxed) || state.round_refused.load(std::memory_order_relaxed))
            {
                state.stage.store(DelayedBuild::Stage::Done, std::memory_order_relaxed);
                return 0;
            }
            state.last_round = takeWaitingBlocks();
            try
            {
                if (!openRound(
                        *state.last_round, spill_check == SpillCheck::RefuseIfNoRoom && !data->budget->isUnlimited(), refusal_frees_memory))
                {
                    closeRound(*state.last_round, /*repeated=*/false);
                    state.last_round.reset();
                    state.stage.store(DelayedBuild::Stage::Done, std::memory_order_relaxed);
                    return 0;
                }
            }
            catch (...)
            {
                /// A round that throws while it opens, or while it closes after a refused open, ends here, so that the workload
                /// gets back what it reserved for the tables, and the spill budget what is left of the reserves of the round.
                data->releaseUnconsumedReserves();
                state.last_round.reset();
                throw;
            }
            state.stage.store(DelayedBuild::Stage::LastRound, std::memory_order_relaxed);
            return data->build_streams.size();
        case DelayedBuild::Stage::LastRound:
        {
            /// Before the close erases the blocks that the tables do not refer to.
            updatePeakBuildBytes(getTotalByteCount());
            /// Taken out of the state before the close, which can throw after it erased blocks of the round, so that no later
            /// call closes the round again.
            const auto round = std::move(state.last_round);
            state.stage.store(DelayedBuild::Stage::Done, std::memory_order_relaxed);
            const size_t not_reached = closeRound(*round, /*repeated=*/false);
            if (not_reached && !round->stopped(state))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The last build step left {} blocks", not_reached);
            chassert(state.stop || (state.waiting_rows == 0 && data->waiting_bytes == 0));
            checkSizeLimitsAfterRound(*round, not_reached);
            return 0;
        }
        case DelayedBuild::Stage::Done:
            return 0;
    }
}

void HashJoin::runBuildStep(size_t stream)
{
    auto & state = *delayed;
    /// Held for the whole step, so that `cancelBuildSteps` can wait for it.
    std::shared_lock lock(state.mutex);
    if (state.stage.load(std::memory_order_relaxed) != DelayedBuild::Stage::LastRound)
        return;

    /// No stream stores any more. The other steps insert blocks of the same round.
    insertRoundBlocks(*state.last_round, stream);
}

void HashJoin::cancelBuildSteps()
{
    delayed->stop.store(true, std::memory_order_relaxed);
    /// The build steps that run hold the lock shared and check `stop` between blocks.
    std::unique_lock lock(delayed->mutex);
}

void HashJoin::clearWaitingBlocks(size_t stream)
{
    auto & stream_state = delayed->streams[stream];
    for (const auto & block : stream_state.waiting)
    {
        data->subBytes(data->waiting_bytes, block.bytes);
        delayed->waiting_blocks.fetch_sub(1, std::memory_order_relaxed);
        delayed->waiting_rows.fetch_sub(block.selector.size(), std::memory_order_relaxed);
        delayed->waiting_key_bytes.fetch_sub(block.key_bytes, std::memory_order_relaxed);
    }
    stream_state.waiting.clear();
}

void HashJoin::onBuildPhaseFinish()
{
    /// Without `JoinBuildCoordinatorTransform` the build steps run here. One step inserts all the blocks of a round.
    while (beginNextBuildStep())
        runBuildStep(/*stream=*/0);

    freezeMapsForProbing();
    reinitUsedFlags();

    used_flags->finalizePerRowFlags(data->stored_columns_index->size());
    data->spliceBuildStreamLists();

    if (all_values_unique && strictness == JoinStrictness::All && isInnerOrLeft(kind) && parameters->spec->hasOneClause())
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

    recomputeBucketBytes();

    if (matched_rows_stats)
        matched_rows_stats->prepareRightFlagsIfNeeded(data->build_streams.front().columns);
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
        data && data->rows_to_join && parameters->spec->hasOneClause()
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
