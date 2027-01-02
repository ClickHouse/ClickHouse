#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <variant>
#include <vector>

#include <Interpreters/BoundJoinPredicate.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/RowRefs.h>

#include <Columns/ColumnNullable.h>
#include <Core/Block_fwd.h>
#include <Interpreters/HashJoin/JoinGrowthBudget.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <Common/HashTable/FixedHashMap.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/HashTableTraits.h>
#include <Common/HashTable/PartitionedFixedHashTable.h>
#include <Common/HashTable/TwoLevelHashMap.h>
#include <base/sanitizer_defs.h>
#include <base/scope_guard.h>

namespace DB
{
struct JoinOnKeyColumns;

struct JoinParameters;
class ExpressionActions;
using Sizes = std::vector<size_t>;

class MatchedRowsStats;
class HashJoinTable;
class SharedMutex;
class HashJoinBloomFilter;
struct JoinBloomFilterCandidate;

namespace JoinStuff
{
/// Flags needed to implement RIGHT and FULL JOINs.
class JoinUsedFlags;
}

namespace JoinPartitionedBuild
{
struct BuildTask;
}

namespace JoinCommon
{
class JoinMask;
}

/// Which flavour of the join maps a join runs on.
///  - `Default` is the smallest map the strictness allows: `HashJoin::MapsOne`, which stores a single
///    right row per key, wherever one row is enough (LEFT ANY/SEMI/ANTI), `HashJoin::MapsAll` otherwise.
///  - `All` forces `HashJoin::MapsAll`, which stores every right row of a key. It is required when there
///    is a mixed inequal condition in the join condition, for example `t1.a = t2.a AND t1.b > t2.b`: we
///    select all matched rows from the map and filter them by `t1.b > t2.b`.
///  - `Set` is `HashJoin::MapsSet`, which stores no right row at all. It is only valid for joins whose
///    result never contains a value taken from a right row, so the map only has to answer whether a key
///    is present. See `HashJoin::canUseSetMaps` for when it is picked.
enum class JoinMapsKind : uint8_t
{
    Default,
    All,
    Set,
};

template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
class HashJoinMethods;

/// Zero bits is one bucket, where routing folds away and the map behaves as single-level.
constexpr size_t BITS_FOR_BUCKET_SERIAL = 0;

constexpr size_t NUM_HASH_TABLE_BUCKETS = 1ull << DEFAULT_BITS_FOR_BUCKET;

/// The columns that one clause of a hash join reads. A left position is a position in a left block.
/// A right position is a position in the right header of the join.
struct HashJoinClause
{
    /// The keys of the two sides in the order of the hash key.
    VectorWithMemoryTracking<size_t> left_keys;
    VectorWithMemoryTracking<size_t> right_keys;
    std::optional<size_t> left_condition;
    std::optional<size_t> right_condition;
};

using HashJoinClauses = VectorWithMemoryTracking<HashJoinClause>;

/// The mixed condition of a hash join, bound to its inputs.
struct HashJoinMixedCondition
{
    ExpressionActionsPtr actions;
    /// The source of each required column of `actions`. A left position is a position in a left block.
    /// A right position is a position in the saved columns.
    VectorWithMemoryTracking<JoinColumnSource> sources;
    /// The required columns in their order, and the binding of `actions` to that order.
    Block input_header;
    VectorWithMemoryTracking<ssize_t> input_positions;
};

/// How a `HashJoin` is built: with two-level maps (the parallel layout) or one-bucket maps (the serial layout),
/// how many build streams may fill it, and whether its tables have one build slot (`num_slots` is 1) or one per bucket.
struct HashJoinBuildLayout
{
    bool two_level;
    size_t num_build_streams;
    size_t num_slots;
    /// See `IJoin::getProbeStreamsCutoff`.
    size_t probe_streams_cutoff = 0;

    /// One-bucket maps behind one slot, whatever the number of build streams.
    static HashJoinBuildLayout oneBucket(size_t num_build_streams) { return {false, std::max<size_t>(1, num_build_streams), 1}; }

    /// Two-level maps. With several build streams `num_slots` is above 1, and each table then has a build slot per bucket.
    /// With one build stream each table has one slot.
    static HashJoinBuildLayout twoLevel(size_t num_build_streams)
    {
        const size_t streams = std::max<size_t>(1, num_build_streams);
        return {true, streams, std::min<size_t>(std::bit_ceil(streams), NUM_HASH_TABLE_BUCKETS)};
    }

    [[nodiscard]] HashJoinBuildLayout withProbeStreamsCutoff(size_t cutoff) const
    {
        HashJoinBuildLayout layout = *this;
        layout.probe_streams_cutoff = cutoff;
        return layout;
    }
};

/// Who builds the join decides what it keeps. An owner other than `Direct` may replay the stored blocks into another join
/// after `HashJoin::releaseJoinMaps`, so the join stores every right column and keeps the set-map blocks that brought new
/// keys. `Grace` and `Auto` check a one-bucket table for a spill at its planned size. In a `Grace` build, a `break` limit stops
/// all streams together.
struct HashJoinBuildPolicy
{
    enum class Owner : uint8_t
    {
        Direct,
        Spilling,
        Grace,
        Auto,
    };

    Owner owner = Owner::Direct;
    JoinSpillBudgetPtr budget = {};
};

/// The growth limit that the buckets of one build slot share. Only the thread that inserts into the slot uses it.
struct JoinGrowthStop
{
    size_t max_cells = 0;
    bool growth_refused = false;
    /// The cells the buckets gained by growing during inserts, not counting the size `BuildSlots::prepareSlot` set.
    size_t grown_cells = 0;
};

template <typename Base>
class JoinHashTableGrower : public Base
{
public:
    static constexpr size_t round_max_fill_percent = 75;
    JoinGrowthStop * growth_stop = nullptr;

    /// Lets the table fill up to `max_fill` elements before it grows. The next resize sets the usual limit again. The table must
    /// keep an empty cell after the insert that overflows it, so `max_fill` is at most all cells but two.
    void setMaxFill(size_t max_fill)
    {
        chassert(max_fill + 2 <= this->bufSize());
        this->precalculated_max_fill = max_fill;
    }

    /// The number of elements above which an insert grows the table.
    [[nodiscard]] size_t maxFill() const { return this->precalculated_max_fill; }

    /// Grows without limit while `growth_stop->max_cells` is 0. Otherwise grows up to `max_cells`, then fills a bucket of
    /// that size to `round_max_fill_percent`, then refuses: sets `growth_refused` and returns false. The key that
    /// overflowed the bucket stays inserted.
    bool tryIncreaseSize()
    {
        const auto limit = growth_stop ? growth_stop->max_cells : 0;
        const auto cells = this->bufSize();
        if (cells == limit && this->overflow(cells * round_max_fill_percent / 100))
        {
            this->setMaxFill(cells * round_max_fill_percent / 100);
            return true;
        }
        this->increaseSize();
        if (!limit)
            return true;
        if (this->bufSize() > limit)
        {
            if (cells >= limit)
            {
                growth_stop->growth_refused = true;
                return false;
            }
            /// A fourfold resize would have skipped over the approved size.
            this->setBufSize(limit);
        }
        growth_stop->grown_cells += this->bufSize() - cells;
        return true;
    }

    /// A bucket at `max_cells` keeps its fill limit when its keys pile up: a lower limit would refuse keys that still fit.
    bool onCellsShifted(size_t num_cells, size_t num_elems)
    requires GrowerWithRobinHood<Base>
    {
        if (growth_stop && growth_stop->max_cells && this->bufSize() >= growth_stop->max_cells)
            return false;
        return Base::onCellsShifted(num_cells, num_elems);
    }
};

/// A bucket of a two-level join map. `JoinPartitionedBuild::insertWithRing` fills its cells directly.
template <typename Table>
class JoinBucket : public Table
{
public:
    using Table::emplaceIfZero;
    using Table::isRobinHood;

    [[nodiscard]] typename Table::cell_type * cells() { return this->buf; }

    /// Puts `key` into `cell`, which must be empty and where linear probing places the key. The caller keeps the bucket
    /// within `maxFill` of its grower, and it must not be in the Robin Hood mode.
    ALWAYS_INLINE void claimEmptyCell(typename Table::cell_type * cell, const typename Table::key_type & key)
    {
        new (cell) typename Table::cell_type(key, *this);
        ++this->m_size;
    }
};

template <typename... Args>
using JoinMapBucket = JoinBucket<HashMapTable<Args...>>;

/** Data structure for implementation of hash JOIN.
  * It is a hash table: keys -> rows of joined ("right") table.
  *
  * JOIN-s could be of these types:
  * - ALL × LEFT/INNER/RIGHT/FULL
  * - ANY × LEFT/INNER/RIGHT
  * - SEMI/ANTI x LEFT/RIGHT
  * - ASOF x LEFT/INNER
  *
  * ALL means usual JOIN, when rows are multiplied by number of matching rows from the "right" table.
  * ANY uses one line per unique key from right table. For LEFT JOIN it would be any row (with needed joined key) from the right table,
  * for RIGHT JOIN it would be any row from the left table and for INNER one it would be any row from right and any row from left.
  * SEMI JOIN filter left table by keys that are present in right table for LEFT JOIN, and filter right table by keys from left table
  * for RIGHT JOIN. In other words SEMI JOIN returns only rows which joining keys present in another table.
  * ANTI JOIN is the same as SEMI JOIN but returns rows with joining keys that are NOT present in another table.
  * SEMI/ANTI JOINs allow to get values from both tables. For filter table it gets any row with joining same key. For ANTI JOIN it returns
  * defaults other table columns.
  * ASOF JOIN is not-equi join. For one key column it finds nearest value to join according to join inequality.
  * It's expected that ANY|SEMI LEFT JOIN is more efficient that ALL one.
  *
  * If INNER is specified - leave only rows that have matching rows from "right" table.
  * If LEFT is specified - in case when there is no matching row in "right" table, fill it with default values instead.
  * If RIGHT is specified - first process as INNER, but track what rows from the right table was joined,
  *  and at the end, add rows from right table that was not joined and substitute default values for columns of left table.
  * If FULL is specified - first process as LEFT, but track what rows from the right table was joined,
  *  and at the end, add rows from right table that was not joined and substitute default values for columns of left table.
  *
  * Thus, LEFT and RIGHT JOINs are not symmetric in terms of implementation.
  *
  * All JOINs are done by equality condition on keys (equijoin).
  * Non-equality and other conditions are not supported.
  *
  * Implementation:
  *
  * 1. Build hash table in memory from "right" table.
  * This hash table is in form of keys -> row in case of ANY or keys -> [rows...] in case of ALL.
  * This is done in insertFromBlock method.
  *
  * With the parallel layout, several threads can build the hash table at once. A bucket is a part of the key space
  * that one thread at a time fills. It is a sub-table of a `TwoLevelHashTable`, or a set of cache lines
  * of the flat `PartitionedFixedHashTable`. The parallel layout has `NUM_HASH_TABLE_BUCKETS` buckets, and the
  * serial layout has one. With several build slots (`HashJoinBuildLayout::num_slots`), the build threads copy the keys and
  * row references of the right blocks into one queue per bucket, and each bucket has one writer at a time, see
  * `JoinPartitionedBuild`. With one slot, one thread inserts each block straight from its columns.
  *
  * 2. Process "left" table and join corresponding rows from "right" table by lookups in the map.
  * This is done in joinBlock methods.
  *
  * In case of ANY LEFT JOIN - form new columns with found values or default values.
  * This is the most simple. Number of rows in left table does not change.
  *
  * In case of ANY INNER JOIN - form new columns with found values,
  *  and also build a filter - in what rows nothing was found.
  * Then filter columns of "left" table.
  *
  * In case of ALL ... JOIN - form new columns with all found rows,
  *  and also fill 'offsets' array, describing how many times we need to replicate values of "left" table.
  * Then replicate columns of "left" table.
  *
  * How Nullable keys are processed:
  *
  * NULLs never join to anything, even to each other.
  * During building of map, we just skip keys with NULL value of any component.
  * During joining, we simply treat rows with any NULLs in key as non joined.
  *
  * Default values for outer joins (LEFT, RIGHT, FULL):
  *
  * Behaviour is controlled by 'join_use_nulls' settings.
  * If it is false, we substitute (global) default value for the data type, for non-joined rows
  *  (zero, empty string, etc. and NULL for Nullable data types).
  * If it is true, we always generate Nullable column and substitute NULLs for non-joined rows,
  *  as in standard SQL.
  */
class HashJoin : public IJoin
{
public:
    /// `right_sample_block` has the columns of the right header of the specification. A table of the `Join` engine
    /// keeps its own types in it where the specification has the types of the result.
    HashJoin(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block,
        bool any_take_last_row_,
        const String & instance_id_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {},
        const HashJoinBuildPolicy & policy = {});

    /// A join without an instance id.
    static std::shared_ptr<HashJoin> create(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block,
        HashJoinBuildLayout build_layout_,
        bool any_take_last_row_ = false,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {},
        const HashJoinBuildPolicy & policy = {})
    {
        return std::make_shared<HashJoin>(
            std::move(parameters_),
            std::move(right_sample_block),
            any_take_last_row_,
            /*instance_id_=*/"",
            build_layout_,
            stats_collecting_params_,
            policy);
    }

    ~HashJoin() override;

    std::string getName() const override { return "HashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::HASH); }

    const JoinParameters & getParameters() const override { return *parameters; }

    VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override;

    bool isCloneSupported() const override
    {
        return !getTotals() && getTotalRowCount() == 0;
    }

    bool preservesLeftBlockOrder() const override { return !allow_reordering; }
    bool canPreserveLeftBlockOrder() const override { return true; }
    void keepLeftPipelineInOrder() override { allow_reordering = false; }
    void allowLeftRowsReordering() override { allow_reordering = true; }

    std::shared_ptr<IJoin> clone(JoinParametersPtr parameters_,
        SharedHeader,
        SharedHeader right_sample_block_) const override
    {
        return cloneWith(parameters_, right_sample_block_, build_layout);
    }

    /// The join of a shard has the layout of this join, for the streams of the shard: built in parallel
    /// only if this join is and the shard has several streams.
    std::shared_ptr<IJoin> cloneForShard(
        JoinParametersPtr parameters_,
        SharedHeader,
        SharedHeader right_sample_block_,
        size_t num_streams,
        size_t /*total_streams*/) const override
    {
        return cloneWith(parameters_, right_sample_block_, layoutForShard(num_streams));
    }

    [[nodiscard]] HashJoinBuildLayout layoutForShard(size_t num_streams) const
    {
        return supportParallelJoin() && num_streams > 1 ? HashJoinBuildLayout::twoLevel(num_streams) : HashJoinBuildLayout::oneBucket(1);
    }

    /// Stores a right chunk, which a round inserts into the maps later. Returns false when the stream stops at a `break` limit
    /// that a round reached, see `limitReached`; the join may have stored this chunk.
    bool addChunk(Chunk chunk, JoinBuildContext context) override;

    enum class SpillCheck : uint8_t
    {
        CountOnly,
        /// Splitting can meet the spill threshold, but file buffers would consume the savings.
        BudgetOnly,
        RefuseIfNoRoom,
    };

    enum class AddChunkResult : uint8_t
    {
        /// The join took the chunk.
        Accepted,
        /// The join did not take the chunk: it does not fit in a limited spill budget with the next round, the next round does
        /// not fit in the memory that the query has left, or a round did not fit, see `roundRefused`.
        Refused,
        /// The caller must add no more chunks, as after `addChunk` returned `false`. The join may have taken this one.
        StopReading,
    };
    /// An empty chunk asks about the existing queue. Submit new rows only after filtering known keys.
    using CheckChunk = absl::FunctionRef<SpillCheck(const Chunk &)>;
    static SpillCheck countOnly(const Chunk &) { return SpillCheck::CountOnly; }
    /// Never refuses while `check_chunk` returns `CountOnly`. Before it refuses, it can run a round of the waiting blocks and
    /// try the chunk again. It takes a chunk whose keys the table already holds without storing it.
    AddChunkResult tryAddChunk(const Chunk & source_chunk, JoinBuildContext context, CheckChunk check_chunk);
    /// Before the first row: what the empty tables take, with the used flags of their cells that the last round charges.
    size_t getEmptyJoinBytes() const;
    static size_t getQueryRoom();
    /// `MemoryReservation::syncAndSpillBeforeSeal` on the reservation of the current query, if it has one.
    static void syncAndSpillBeforeSeal(ISpillable * spillable);

    /** Join data from the map (that was previously built by calls to addChunk) to the chunk with data from "left" table.
      * Could be called from different threads in parallel.
      */
    JoinResultPtr joinChunk(Chunk chunk) override;

    /// Check joinGet arguments and infer the return type.
    DataTypePtr joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null) const;

    /// Used by joinGet function that turns StorageJoin into a dictionary.
    /// `keys` has the key arguments. `result_column` is the column of the table to read and the type of the result.
    ColumnPtr joinGet(Chunk keys, const NameAndTypePair & result_column) const;

    /// A concurrent fill needs several slots. The planner fills a join with one slot, in either layout, from one
    /// stream, so its output row order stays reproducible.
    bool supportParallelJoin() const override { return build_layout.num_slots > 1; }
    size_t getMaxBuildThreads() const override { return build_layout.num_build_streams; }
    size_t getProbeStreamsCutoff() const override { return build_layout.probe_streams_cutoff; }

    bool supportParallelNonJoinedBlocksProcessing() const override;

    JoinPipelineType pipelineType() const override
    {
        /// No need to process anything in the right stream if hash table was already filled
        if (from_storage_join)
            return JoinPipelineType::FilledRight;

        /// Default pipeline processes right stream at first and then left.
        return JoinPipelineType::FillRightFirst;
    }

    /** For RIGHT and FULL JOINs.
      * A stream that will contain default values from left table, joined with rows from right table, that was not joined before.
      * Use only after all calls to joinBlock was done.
      */
    ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size) const override;

    ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size, size_t bucket_idx, size_t num_buckets) const override;

    /// Runs the build steps first if no `JoinBuildCoordinatorTransform` ran them.
    void onBuildPhaseFinish() override;

    /// A size limit or a run of duplicates can trigger a round during input. The last round takes the rest.
    /// Workers claim blocks in registration order. A single worker also inserts them in that order.
    bool hasBuildSteps() const override { return true; }
    /// The last round does not check the spill budget.
    size_t beginNextBuildStep() override { return beginNextBuildStep(SpillCheck::CountOnly); }
    /// The owner handles `roundRefused` after closing the last round.
    size_t beginNextBuildStep(SpillCheck spill_check);
    void runBuildStep(size_t) override;
    void cancelBuildSteps() override;

    /// A refused or interrupted round left the tables incomplete. Replay the stored blocks.
    bool roundRefused() const;
    /// Whether the waiting blocks hold any row.
    bool hasWaitingRows() const;
    /// A `break` stops the streams that contributed to the round. The others get one more block,
    /// except in a `grace_hash` bucket where they all stop together.
    bool limitReached() const;
    bool isStreamStopped(size_t stream) const;
    /// Marks build stream `stream` stopped and returns whether it was stopped already.
    bool stopStream(size_t stream);
    /// Whether a block came with the limits of the join to check.
    bool checksJoinSizeLimits() const;
    /// The keys that the tables would hold after the next round: the keys of the tables, or the estimate of the last refresh if
    /// blocks wait and it is larger.
    size_t getKeyCountEstimate() const;
    /// Retained bytes plus the expected growth of the next round.
    size_t getByteCountEstimate() const;
    /// Adds and inserts one block of `StorageJoin`, so that its readers see the rows. Call with exclusive access to the join. A
    /// `break` limit that an earlier call reached does not stop it. After a throw the rows inserted before it stay, and no block
    /// waits for the next call.
    void insertStorageJoinChunk(Chunk chunk);

    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

    /// Counts a block of the probe side for the statistics of the probe. `joinBlock` counts the blocks it joins.
    void countProbeBlock(size_t rows);

    bool hasPostBuildPhase() const override;
    void runPostBuildPhase() override;

    void takeOverJoinBloomFilters() override;
    VectorWithMemoryTracking<JoinBloomFilterCandidate> takeJoinBloomFilterCandidates();

    /// Number of unique keys in all built JOIN maps.
    size_t getTotalRowCount() const final;
    /// Sum size in bytes of all buffers, used for JOIN maps and for all memory pools.
    size_t getTotalByteCount() const final;
    /// Called once the build has stopped and before the maps are released.
    size_t bytesAtSwitch() const;
    /// Number of right-side rows ingested into the build.
    size_t getRightTableRowCount() const { return getJoinedData()->rows_to_join; }
    /// Peak bytes the build occupied
    size_t getPeakBuildBytes() const { return peak_build_bytes; }

    StepAnalysisReport getAnalysisReport() const override;
    const MatchedRowsStats * getMatchStats() const { return matched_rows_stats.get(); }

    bool alwaysReturnsEmptySet() const final;

    JoinKind getKind() const { return kind; }
    JoinStrictness getStrictness() const { return strictness; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

    const DataTypePtr & rightAsofKeyType() const;
    size_t rightAsofKeySavedPosition() const { return getSavedPosition(*rightAsofKey()); }

    /// Different types of keys for maps.
    #define APPLY_FOR_JOIN_VARIANTS(M) \
        M(key8)                        \
        M(key16)                       \
        M(key32)                       \
        M(key64)                       \
        M(key_string)                  \
        M(key_fixed_string)            \
        M(keys32)                      \
        M(keys64)                      \
        M(keys128)                     \
        M(keys256)                     \
        M(hashed)                      \
        M(low_cardinality_key_string)       \
        M(low_cardinality_key_fixed_string) \
        M(two_level_key8)              \
        M(two_level_key16)             \
        M(two_level_key32)             \
        M(two_level_key64)             \
        M(two_level_key_string)        \
        M(two_level_key_fixed_string)  \
        M(two_level_keys32)            \
        M(two_level_keys64)            \
        M(two_level_keys128)           \
        M(two_level_keys256)           \
        M(two_level_hashed)            \
        M(range8_key32)                \
        M(range16_key32)               \
        M(range17_key32)               \
        M(range18_key32)               \
        M(range8_key64)                \
        M(range16_key64)               \
        M(range17_key64)               \
        M(range18_key64)               \
        M(two_level_key_packed_string) \
        M(key_packed_string)

    /// Used for reading from StorageJoin and applying joinGet function. The single-LowCardinality-key
    /// maps store key values in maps physically identical to their non-LowCardinality counterparts, so
    /// they are read back the same way (the output key column is the parent LowCardinality type).
    /// The keysN maps hold the key columns packed into one fixed-width blob, so each key column is
    /// recovered from its own byte range. `hashed` is absent: its map key is a hash of the values.
    /// The packed `String` maps are absent too, because a key of 16 bytes or more is stored as its hash.
    /// Only the serial types are listed: a `JoinSource` reads a `StorageJoin` map, and `StorageJoin`
    /// always builds with the serial layout.
    #define APPLY_FOR_JOIN_VARIANTS_LIMITED(M) \
        M(key8)                                \
        M(key16)                               \
        M(key32)                               \
        M(key64)                               \
        M(key_string)                          \
        M(key_fixed_string)                    \
        M(keys32)                              \
        M(keys64)                              \
        M(keys128)                             \
        M(keys256)                             \
        M(low_cardinality_key_string)          \
        M(low_cardinality_key_fixed_string)

    /// The packed fixed-width maps, `keys32` to `keys256`, hold the keys of a clause if all of them are fixed-width
    /// and take at most this many bytes together.
    static constexpr size_t max_packed_keys_bytes = 32;

    enum class Type : uint8_t
    {
        #define M(NAME) NAME,
            APPLY_FOR_JOIN_VARIANTS(M)
        #undef M
    };

    /// True for the single-LowCardinality-column maps, whose key getter consumes the live
    /// ColumnLowCardinality (so the key column must not be materialized for them).
    static bool isLowCardinalityType(Type type)
    {
        switch (type)
        {
            case Type::low_cardinality_key_string:
            case Type::low_cardinality_key_fixed_string:
                return true;
            default:
                return false;
        }
    }

    /** Different data structures, that are used to perform JOIN.
      *
      * A join whose result never contains a value taken from a right row - see `MapGetter` - does not
      * need the mapped part of a cell at all: the table only has to answer whether a key is present.
      * Such a join instantiates the maps with `VoidMapped`, which selects the set counterpart of every
      * table below, so a cell holds the key alone. The counterpart has the same key, hash and buckets, so
      * code that reads only keys or bucket counts can resolve any map through `HashJoin::MapsSet`.
      */
    /// A one-bucket map keeps the single-level grower. At each rehash, `TwoLevelHashTableGrower` doubles a large bucket and the
    /// single-level grower quadruples it. Doubling suits the small buckets of a two-level map, but one bucket would rehash more often.
    using JoinHashTableGrowerSingleLevel = JoinHashTableGrower<HashTableGrowerWithPrecalculation<>>;

    template <typename Key, typename Mapped, typename Hash>
    using JoinHashMap = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        TwoLevelHashSet<Key, Hash, JoinHashTableGrowerSingleLevel, HashTableAllocator, BITS_FOR_BUCKET_SERIAL>,
        TwoLevelHashMap<Key, Mapped, Hash, JoinHashTableGrowerSingleLevel, HashTableAllocator, HashMapTable, BITS_FOR_BUCKET_SERIAL>>;

    template <typename Key, typename Mapped, typename Hash = DefaultHash<Key>>
    using JoinHashMapWithSavedHash = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        TwoLevelHashSetWithSavedHash<Key, Hash, JoinHashTableGrowerSingleLevel, HashTableAllocator, BITS_FOR_BUCKET_SERIAL>,
        TwoLevelHashMapWithSavedHash<
            Key,
            Mapped,
            Hash,
            JoinHashTableGrowerSingleLevel,
            HashTableAllocator,
            HashMapTable,
            BITS_FOR_BUCKET_SERIAL>>;

    /// `BuildSlots::prepareSlot` sets the initial size before inserting a slot's first block.
    using JoinTwoLevelHashTableGrower = JoinHashTableGrower<TwoLevelHashTableGrower<1>>;

    template <typename Key, typename Mapped, typename Hash>
    using JoinTwoLevelHashMap = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        TwoLevelHashTable<
            Key,
            HashTableCell<Key, Hash>,
            Hash,
            JoinTwoLevelHashTableGrower,
            HashTableAllocator,
            JoinBucket<HashSet<Key, Hash, JoinTwoLevelHashTableGrower>>>,
        TwoLevelHashMap<Key, Mapped, Hash, JoinTwoLevelHashTableGrower, HashTableAllocator, JoinMapBucket>>;

    template <typename Key, typename Mapped>
    using JoinTwoLevelHashMapWithSavedHash = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        TwoLevelHashSetWithSavedHash<Key, DefaultHash<Key>, JoinTwoLevelHashTableGrower>,
        TwoLevelHashMapWithSavedHash<Key, Mapped, DefaultHash<Key>, JoinTwoLevelHashTableGrower>>;

    template <typename Key, typename Mapped>
    using JoinFixedHashMap = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        PartitionedFixedHashSet<Key, sizeof(Key) * 8, BITS_FOR_BUCKET_SERIAL>,
        PartitionedFixedHashMap<Key, Mapped, sizeof(Key) * 8, BITS_FOR_BUCKET_SERIAL>>;

    template <typename Key, typename Mapped, size_t size_bits>
    using JoinFixedHashMapWithSizeBits = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        PartitionedFixedHashSet<Key, size_bits, BITS_FOR_BUCKET_SERIAL>,
        PartitionedFixedHashMap<Key, Mapped, size_bits, BITS_FOR_BUCKET_SERIAL>>;

    template <typename Key, typename Mapped>
    using JoinTwoLevelFixedHashMap = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        PartitionedFixedHashSet<Key, sizeof(Key) * 8, DEFAULT_BITS_FOR_BUCKET>,
        PartitionedFixedHashMap<Key, Mapped, sizeof(Key) * 8, DEFAULT_BITS_FOR_BUCKET>>;

    template <typename Mapped>
    struct MapsTemplate
    {
        /// NOLINTBEGIN(bugprone-macro-parentheses)
        using MappedType = Mapped;
        static constexpr bool has_mapped = !std::is_same_v<Mapped, VoidMapped>;
        std::shared_ptr<JoinFixedHashMap<UInt8, Mapped>>                          key8;
        std::shared_ptr<JoinFixedHashMap<UInt16, Mapped>>                         key16;
        std::shared_ptr<JoinTwoLevelFixedHashMap<UInt8, Mapped>>                  two_level_key8;
        std::shared_ptr<JoinTwoLevelFixedHashMap<UInt16, Mapped>>                 two_level_key16;
        std::shared_ptr<JoinHashMap<UInt32, Mapped, HashCRC32<UInt32>>>           key32;
        std::shared_ptr<JoinHashMap<UInt64, Mapped, HashCRC32<UInt64>>>           key64;
        std::shared_ptr<JoinHashMapWithSavedHash<std::string_view, Mapped>>              key_string;
        std::shared_ptr<JoinHashMapWithSavedHash<std::string_view, Mapped>>              key_fixed_string;
        std::shared_ptr<JoinHashMap<UInt32, Mapped, HashCRC32<UInt32>>>           keys32;
        std::shared_ptr<JoinHashMap<UInt64, Mapped, HashCRC32<UInt64>>>           keys64;
        std::shared_ptr<JoinHashMap<UInt128, Mapped, UInt128HashCRC32>>           keys128;
        std::shared_ptr<JoinHashMap<UInt256, Mapped, UInt256HashCRC32>>           keys256;
        std::shared_ptr<JoinHashMap<UInt128, Mapped, UInt128TrivialHash>>         hashed;
        std::shared_ptr<JoinHashMapWithSavedHash<std::string_view, Mapped>>      low_cardinality_key_string;
        std::shared_ptr<JoinHashMapWithSavedHash<std::string_view, Mapped>>      low_cardinality_key_fixed_string;
        std::shared_ptr<JoinTwoLevelHashMap<UInt32, Mapped, HashCRC32<UInt32>>>   two_level_key32;
        std::shared_ptr<JoinTwoLevelHashMap<UInt64, Mapped, HashCRC32<UInt64>>>   two_level_key64;
        std::shared_ptr<JoinTwoLevelHashMapWithSavedHash<std::string_view, Mapped>>      two_level_key_string;
        std::shared_ptr<JoinTwoLevelHashMapWithSavedHash<std::string_view, Mapped>>      two_level_key_fixed_string;
        std::shared_ptr<JoinTwoLevelHashMap<UInt32, Mapped, HashCRC32<UInt32>>>   two_level_keys32;
        std::shared_ptr<JoinTwoLevelHashMap<UInt64, Mapped, HashCRC32<UInt64>>>   two_level_keys64;
        std::shared_ptr<JoinTwoLevelHashMap<UInt128, Mapped, UInt128HashCRC32>>   two_level_keys128;
        std::shared_ptr<JoinTwoLevelHashMap<UInt256, Mapped, UInt256HashCRC32>>   two_level_keys256;
        std::shared_ptr<JoinTwoLevelHashMap<UInt128, Mapped, UInt128TrivialHash>> two_level_hashed;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt32, Mapped, 8>>          range8_key32;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt32, Mapped, 16>>         range16_key32;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt32, Mapped, 17>>         range17_key32;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt32, Mapped, 18>>         range18_key32;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt64, Mapped, 8>>          range8_key64;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt64, Mapped, 16>>         range16_key64;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt64, Mapped, 17>>         range17_key64;
        std::shared_ptr<JoinFixedHashMapWithSizeBits<UInt64, Mapped, 18>>         range18_key64;
        /// A single `String` key as a `PackedStringJoinKey`, see `enable_packed_string_keys_in_hash_join`.
        std::shared_ptr<JoinTwoLevelHashMap<UInt128, Mapped, UInt128HashCRC32>>   two_level_key_packed_string;
        std::shared_ptr<JoinHashMap<UInt128, Mapped, UInt128HashCRC32>>           key_packed_string;

        void create(Type which, RobinHoodMode robin_hood_mode, HashTableGrowthBudget * growth_budget)
        {
            visit(
                which,
                [robin_hood_mode, growth_budget]<typename Table>(std::shared_ptr<Table> & map)
                {
                    map = std::make_shared<Table>();
                    if constexpr (requires { map->setRobinHoodMode(robin_hood_mode, growth_budget); })
                        map->setRobinHoodMode(robin_hood_mode, growth_budget);
                });
        }

        /// Calls `f` with the map of type `which`, a `std::shared_ptr` that is null until `create`.
        template <typename Self, typename F>
        decltype(auto) visit(this Self && self, Type which, F && f)
        {
            switch (which)
            {
#define M(NAME) \
    case Type::NAME: return std::forward<F>(f)(self.NAME);
                APPLY_FOR_JOIN_VARIANTS(M)
#undef M
            }
            UNREACHABLE();
        }

        /// The map of type `which`, a `std::shared_ptr` that is null until `create`.
        template <Type which, typename Self>
        auto & mapOf(this Self & self)
        {
#define M(NAME) \
    if constexpr (which == Type::NAME) \
        return self.NAME;
            APPLY_FOR_JOIN_VARIANTS(M)
#undef M
        }

/// NOLINTEND(bugprone-macro-parentheses)
    };

    using MapsOne = MapsTemplate<RowRef>;
    using MapsAll = MapsTemplate<RowRefList>;
    using MapsAsof = MapsTemplate<AsofRowRefs>;
    using MapsSet = MapsTemplate<VoidMapped>;

    using MapsVariant = std::variant<MapsOne, MapsAll, MapsAsof, MapsSet>;

    struct NullMapHolder
    {
        UInt32 block_no;
        ColumnPtr column;
    };

    using NullmapList = std::deque<NullMapHolder>;
    using StoredBlocksList = std::list<StoredBlock>;

    enum class RowStoreState : uint8_t
    {
        Disabled,
        Enabled,
        Initialized,
    };

    struct RightTableData
    {
        RightTableData(const HashJoinBuildLayout & layout, const JoinSpillBudgetPtr & budget_);

        /// Releases what the join holds of `budget`. Frees a large table on a thread pool, see the definition.
        ~RightTableData();

        /// Declared before `tables`, whose growers point to it, so that it outlives them.
        JoinGrowthBudget growth_budget;

        /// The clauses of a block run in sequence. Each worker can use one arena across all clauses.
        VectorWithMemoryTracking<std::unique_ptr<Arena>> arenas;

        /// One table per `ON` disjunct:
        /// tab1 join tab2 on t1.x = t2.x or t1.y = t2.y
        /// =>
        /// tab1 join tab2 on t1.x = t2.x
        /// join tab2 on [not_joined(t1.x = t2.x)] and t1.y = t2.y
        std::vector<std::unique_ptr<HashJoinTable>> tables;
        Block sample_block; /// Block as it would appear in the BlockList
        /// The position in the right header of the build of each column of `sample_block`.
        VectorWithMemoryTracking<size_t> saved_columns_positions;
        /// Track index of "right" table columns in columns list or row store.
        ColumnAccessIndexes column_access_indexes;

        /// Registration puts the blocks in the same order as in `stored_columns_index`.
        StoredBlocksList blocks;
        NullmapList nullmaps;
        const size_t num_build_streams;

        /// Resolves RowRef::block_no to the stored block.
        StoredColumnsIndexPtr stored_columns_index = std::make_shared<StoredColumnsIndex>();

        /// These null maps count towards `max_bytes_in_join`. The stored columns already paid for them.
        size_t shared_nullmap_bytes = 0;
        /// Number of rows of right table to join
        std::atomic<size_t> rows_to_join = 0;
        /// The waiting key columns can trigger an early round that frees them.
        std::atomic<size_t> waiting_bytes = 0;
        /// Table growth enters the total when the round closes, including on unwind.
        std::atomic<size_t> total_bytes = 0;

        /// Holds the unaliased bytes, the reserves and any blocks in transit to another algorithm.
        const JoinSpillBudgetPtr budget;

        /// The used flags outlive the insert.
        size_t flag_bytes = 0;

        void releaseBytes(size_t bytes)
        {
            total_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            budget->release(bytes);
        }

        /// Only between phases, while no worker can change the join.
        void setTotalBytes(size_t bytes)
        {
            budget->settle(total_bytes.exchange(bytes, std::memory_order_relaxed), bytes);
        }

        size_t tableBytes() const;

        /// Whether the right table reranged by key
        bool sorted = false;
        /// Whether all blocks kept by earlier rounds have been shrunk.
        bool earlier_blocks_shrunk = false;
        /// Whether row-major storage is used or not and its layout if it is.
        RowStoreState row_store_state = RowStoreState::Enabled;
        RowDataStore::RowLayoutPtr row_store_layout;

        size_t keys() const;

        [[nodiscard]] size_t avgPerKeyRows() const
        {
            const size_t num_keys = keys();
            if (num_keys == 0)
                return 0;
            return rows_to_join / num_keys;
        }
    };

    /// If the right side of an `ALL` join has no duplicates inside the join key columns,
    /// we can switch to `RightAny` strictness for better performance, see `canRunAsRightAny`.
    /// Only ever goes from true to false, so a relaxed store needs no further ordering.
    std::atomic<bool> all_values_unique = true;
    bool all_join_was_promoted_to_right_any = false;

    using RightTableDataPtr = std::shared_ptr<RightTableData>;

    /// We keep correspondence between used_flags and hash table internal buffer.
    /// Hash table cannot be modified during HashJoin lifetime and must be protected with lock.
    void setLock(TableLockHolder rwlock_holder)
    {
        storage_join_lock = std::move(rwlock_holder);
    }

    /// `build_positions[i]` is the position in the right header of `join` of column `i` of the right header of this join.
    void reuseJoinedData(const HashJoin & join, const VectorWithMemoryTracking<size_t> & build_positions);

    RightTableDataPtr getJoinedData() const { return data; }

    /// Frees the maps and releases what the spill budget holds for them. The waiting blocks leave the counts and stay stored.
    /// Call while no build step or round runs.
    void releaseJoinMaps();

    struct TakenStoredBlock
    {
        scope_guard budget_charge;
        /// Has the columns of the right header.
        Chunk chunk;

        explicit operator bool() const { return static_cast<bool>(budget_charge); }
    };

    /// Claim the next block in registration order after `releaseJoinMaps`. Materialization can run in parallel.
    TakenStoredBlock takeStoredBlock();

    const Block & savedBlockSample() const { return data->sample_block; }
    /// The position in `savedBlockSample` of a column of the right header.
    size_t getSavedPosition(size_t right_position) const;

    /// Shrinks every stored block. Only `StorageJoin` calls it.
    void shrinkStoredBlocksToFit();

    void materializeColumnsFromLeftChunk(Chunk & chunk) const;

    bool enableSoftwarePrefetch() const { return enable_prefetch; }

    void setEnableLazyColumnsIndexing(bool value) override { enable_lazy_columns_indexing = value; }

    static bool canRemoveColumnsFromLeftBlock(const JoinParameters & parameters);

private:
    friend class HashJoinTable;
    friend struct JoinPartitionedBuild::BuildTask;
    friend class NotJoinedHash;
    friend class JoinSource;

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
    friend class HashJoinMethods;

    std::shared_ptr<IJoin> cloneWith(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block_,
        HashJoinBuildLayout build_layout_) const
    {
        auto cloned = std::make_shared<HashJoin>(parameters_, right_sample_block_, any_take_last_row, instance_id, build_layout_);
        cloned->allow_reordering = allow_reordering;
        return cloned;
    }

    JoinParametersPtr parameters;
    JoinKind kind;
    JoinStrictness strictness;
    bool use_row_flags = false;

    /// This join was created from StorageJoin and it is already filled.
    bool from_storage_join = false;

    const HashJoinClauses clauses;

    bool allow_reordering = false;

    const bool any_take_last_row; /// Overwrite existing values when encountering the same key again
    const String instance_id;
    const HashJoinBuildLayout build_layout;
    const HashJoinBuildPolicy::Owner build_owner;
    std::optional<TypeIndex> asof_type;
    const ASOFJoinInequality asof_inequality;

    /// Right table data. StorageJoin shares it between many Join objects.
    /// Flags that indicate that particular row already used in join.
    /// Flag is stored for every record in hash map.
    /// Number of this flags equals to hashtable buffer size (plus one for zero value).
    /// Changes in hash table broke correspondence,
    /// so we must guarantee constantness of hash table during HashJoin lifetime (using method setLock)
    mutable std::shared_ptr<JoinStuff::JoinUsedFlags> used_flags;

    std::unique_ptr<MatchedRowsStats> matched_rows_stats;
    RightTableDataPtr data;

    /// Block with columns from the right-side table.
    Block right_sample_block;
    /// The columns of the right side that the join adds to the result: all except the keys, and the keys that must be read from
    /// the right rows.
    NamesAndTypes columns_to_add;
    /// Block with key columns in the same order they appear in the right-side table (duplicates appear once).
    Block right_table_keys;
    /// The positions in `right_sample_block` of the columns of `right_table_keys` and of `columns_to_add`.
    VectorWithMemoryTracking<size_t> right_table_keys_positions;
    VectorWithMemoryTracking<size_t> columns_to_add_positions;
    /// The position in the saved sample of each column of `right_sample_block` that the data saves.
    VectorWithMemoryTracking<std::optional<size_t>> saved_positions;
    /// The positions in the saved sample of the columns of `columns_to_add`.
    VectorWithMemoryTracking<size_t> columns_to_add_saved_positions;
    /// Block with key columns right-side table keys that are needed in result (would be attached after joined columns).
    Block required_right_keys;
    /// For each column of `required_right_keys`: its position in `right_sample_block`, and the position in a left block
    /// of the left key that has its values.
    VectorWithMemoryTracking<size_t> required_right_keys_positions;
    VectorWithMemoryTracking<size_t> required_right_keys_sources;
    /// The columns of a left block that the result of the join has.
    VectorWithMemoryTracking<bool> is_left_column_of_result;

    std::optional<HashJoinMixedCondition> mixed_condition;

    /// Maximum number of rows in result block. If it is 0, then no limits.
    size_t max_joined_block_rows = 0;
    size_t max_joined_block_bytes = 0;
    bool joined_block_split_single_row = false;
    bool enable_lazy_columns_replication = false;
    bool enable_lazy_columns_indexing = false;
    bool enable_prefetch = true;

    /// When tracked memory consumption is more than a threshold, we will shrink to fit stored blocks.
    /// Reading a stale `false` only delays the shrink by one block, so relaxed is enough.
    std::atomic<bool> shrink_blocks = false;

    /// Peak of bytes observed in the hash table during the build phase
    std::atomic<size_t> peak_build_bytes = 0;

    void updatePeakBuildBytes(size_t bytes)
    {
        size_t prev = peak_build_bytes.load(std::memory_order_relaxed);
        while (prev < bytes && !peak_build_bytes.compare_exchange_weak(prev, bytes, std::memory_order_relaxed))
        {
        }
    }

    /// Track if conversion to fixed hash map was already attempted to prevent repeated checks.
    bool conversion_to_fixed_hash_map_attempted = false;

    /// Track if shared runtime filters were already published to keep publication one-shot.
    bool shared_runtime_filters_publish_attempted = false;

    VectorWithMemoryTracking<JoinBloomFilterCandidate> join_bloom_filter_candidates;
    std::unique_ptr<HashJoinBloomFilter> join_bloom_filter;

    const HashJoinStatsCollectingParams stats_collecting_params;
    bool build_phase_finished = false;

    std::atomic<size_t> probe_rows{0};
    std::atomic<size_t> probe_blocks{0};

    /// Whether the maps store keys alone, see `JoinMapsKind::Set`. Decided once, before they are created.
    bool use_set_maps = false;

    /// Identifier to distinguish different HashJoin instances in logs
    /// Several instances can be created, for example, in GraceHashJoin to handle different buckets
    String instance_log_id;

    LoggerPtr log;

    /// Should be set via setLock to protect hash table from modification from StorageJoin
    /// If set HashJoin instance is not available for modification (addChunk)
    TableLockHolder storage_join_lock = nullptr;

    size_t countMapBytes() const;
    size_t countRetainedBytes() const;

    /// The position in `columns_to_add` of the column that `joinGet` reads.
    size_t getPositionOfColumnToAdd(const String & column_name) const;
    void initRightBlockStructure(Block & saved_block_sample, VectorWithMemoryTracking<size_t> & saved_columns_positions);
    /// Fills `required_right_keys`: the keys of the result that have the values of their left keys.
    void initRequiredRightKeys(const VectorWithMemoryTracking<bool> & is_right_column_of_result);
    void moveKeysThatCannotBeRestoredFromLeft();
    /// The position in `right_sample_block` of the `ASOF` key, if the join is an `ASOF` join.
    std::optional<size_t> rightAsofKey() const;
    /// The column of `required_right_keys` that is the `ASOF` key, if any.
    std::optional<size_t> requiredAsofKey() const;
    /// Finds the columns of `right_sample_block` in the saved sample of `data`.
    /// `build_positions[i]` is the position of column `i` in the right header that built `data`.
    void bindSavedColumns(const VectorWithMemoryTracking<size_t> & build_positions);
    /// Compares the keys of `left_block` with the keys of the right header, and checks the conditions of the two sides.
    void checkTypesOfClauseColumns(const Block & left_block, bool check_conditions) const;

    class ContinuationResult;

    bool preferUseMapsAll() const;

    bool canUseSetMaps() const;

public:
    /// Once the caller commits to this join, a set map can release the blocks kept for replay.
    void dropRightBlocksKeptForAnotherAlgorithm();

private:
    struct WaitingBlock;
    struct DelayedBuild;
    struct BuildRound;

    /// The stored blocks that wait for a round, and the rounds. A `StorageJoin` clone that reuses the data of another join
    /// never builds, so its state stays empty.
    const std::unique_ptr<DelayedBuild> delayed;

    /// Whether `columns` holds a nullable column whose null map is `null_map`.
    static bool containsNullMap(const Columns & columns, const IColumn * null_map);
    StoredBlock makeStoredBlock(const Chunk & chunk, bool shrink) const;
    bool reserveBlock(size_t bytes, SpillCheck spill_check) const;
    void updateAfterStore(JoinBuildContext context, size_t rows, size_t waiting_rows, size_t block_bytes, size_t extra);

    /// Sets `waiting.referenced` if the maps refer to the block. Returns false when the round refuses growth; the maps may
    /// then hold some of its rows.
    bool insertStoredBlock(WaitingBlock & waiting, Arena & pool, BuildRound & round);
    /// Call after the keys of clause `keys` of the block are inserted. `referenced` tells whether the maps refer to the block.
    /// Saves the null map of a `RIGHT` or `FULL` join. Returns whether the join must keep the block: for a row reference or
    /// for a skipped `NULL` key.
    bool keepBlockWithSkippedNulls(WaitingBlock & waiting, const JoinOnKeyColumns & keys, bool referenced);
    /// Does for a block whose records the partitioned build has inserted what `insertStoredBlock` does after its inserts.
    void finishPartitionedBlock(WaitingBlock & waiting, bool referenced);
    /// Replaces the columns of `stored_block` with copies that fit their rows, but keeps the null maps of the nullable columns.
    void shrinkStoredBlock(StoredBlock & stored_block);
    /// Releases the block and its charge. Call only when no row refers to it.
    void dropStoredBlock(StoredBlocksList::iterator stored);

    /// Counts the rows whose key the first table lacks, and marks them in `new_key_rows`. Rows that the inserts skip do not
    /// count. After a refused or interrupted round every row counts, and none is marked. Call while no insert runs.
    size_t findNewKeyRows(const JoinOnKeyColumns & keys, IColumn::Filter & new_key_rows) const;
    bool canFilterKnownKeys() const;
    /// Drops the rows whose keys the first table holds, when a probe is likely to pay. Returns false when no row remains.
    bool dropRowsOfKnownKeys(Chunk & chunk, const JoinOnKeyColumns & keys);
    void countRowsDroppedBeforeStore(size_t rows);

    /// The tables a round sizes for `keys` keys, and what it acquires from the spill budget.
    struct RoundPlan
    {
        /// The cells of each bucket; zero for a map that has all its cells.
        size_t bucket_cells = 0;
        /// Whether the buckets take the Robin Hood mode: for their size, see `HashJoinTable::robinHoodBucket`, or to fit in the
        /// spill budget or the memory of the query, see `planWithSmallerBuckets`.
        bool robin_hood = false;
        size_t table_bytes = 0;
        size_t flag_bytes = 0;
        /// During a resize, one old buffer per worker can remain live.
        size_t old_buffer_bytes = 0;
        /// The forecast chooses a table size. Each new arena chunk needs its own charge.
        size_t arena_bytes = 0;
        size_t list_nodes = 0;

        [[nodiscard]] size_t bytes() const;
    };
    /// Estimates the keys of the next round from all sketches, publishes the estimates that the stores read, and returns the plan.
    RoundPlan refreshEstimate();
    RoundPlan sizeBuckets(RoundPlan plan, size_t bucket_cells) const;
    /// The plan one table size smaller, if the keys fill it to at most the limit at which an insert grows a bucket. That limit is
    /// higher in the Robin Hood mode, which the plan takes only if the keys need it and the table allows it on memory pressure.
    std::optional<RoundPlan> planWithSmallerBuckets(size_t keys, const RoundPlan & plan) const;
    /// The used flags of a join with a flag per cell, for a table of `cells` cells. Zero for any other join.
    size_t cellFlagsBytes(size_t cells) const;
    void settleCellFlags();
    /// Whether the build found an `ALL` join in which a left row matches at most one right row, so that it can run as `RightAny`.
    bool canRunAsRightAny() const;
    /// Makes a `RIGHT` or `FULL` join with unique right keys mark rows instead of cells, so that the scan after the probe reads the
    /// stored blocks in order. Call when the last round closes. Returns false if the keys repeat or the row flags do not fit.
    bool tryMarkRowsOfUniqueKeys();
    /// Whether the maps keep no reference to a block that brings no new key, so that a round drops it. Only such maps run the
    /// repeated rounds that no store requested.
    bool canRunRepeatedRounds() const;
    bool repeatedRoundDue() const;
    /// Returns with the store lock held. A stream arriving during an early round helps drain it first.
    std::shared_lock<SharedMutex> lockForStore();
    void maybeRunRepeatedRound(CheckChunk check_chunk, std::shared_lock<SharedMutex> & store_lock);
    /// `lock` is the exclusive lock. It is released while at most `max_workers` streams insert, so that arriving streams can help.
    void runRepeatedRound(CheckChunk check_chunk, std::unique_lock<SharedMutex> & lock, size_t max_workers);
    /// Call under the exclusive lock. Plans and charges a round of the waiting blocks. Returns false if no block waits or there is
    /// no room, see `roundRefused`.
    bool openRound(bool last, SpillCheck spill_check, size_t workers);
    void insertRoundBlocks();
    void shrinkKeptBlocks();
    /// Only the owner closes a round. The exclusive lock ensures all workers have stopped using the queue.
    void closeRound();
    void clearWaitingBlocks();

    /// The key type of the maps of every table.
    Type keyType() const;

    /// The maps flavour this join runs on. All the dispatch entry points take it.
    JoinMapsKind getMapsKind() const;

    bool canRemoveColumnsFromLeftBlock() const;

    void validateAdditionalFilterExpression(std::shared_ptr<ExpressionActions> additional_filter_expression);

    bool isRightTableRerangeEnabled() const;
    bool rightTableCanBeReranged() const;
    void tryRerangeRightTableData();

    template <JoinKind KIND, typename Maps, JoinStrictness STRICTNESS>
    void tryRerangeRightTableDataImpl();

    bool canConvertToFixedHashMap() const;

    /// Publish a SharedFixedHashTableRuntimeFilter that replaces the Set/BloomFilter
    /// installed by BuildRuntimeFilterStep, when the build side is a FixedHashMap.
    void publishSharedRuntimeFilters();
    void tryConvertToFixedHashMap();

    void freezeMapsForProbing();

    /// Layout is from the sample block, before any fill thread.
    void initRowStore();

    void reinitCellFlags();

    bool recordsRowRefsForStats() const;

    void doDebugAsserts() const;
};
}
