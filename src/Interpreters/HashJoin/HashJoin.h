#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <variant>
#include <vector>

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
#include <base/sanitizer_defs.h>
#include <base/scope_guard.h>
#include <Common/HashTable/FixedHashMap.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/HashTableTraits.h>
#include <Common/HashTable/PartitionedFixedHashTable.h>
#include <Common/HashTable/TwoLevelHashMap.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class TableJoin;
class ExpressionActions;
using Sizes = std::vector<size_t>;

class MatchedRowsStats;
class HashJoinTable;
struct HashJoinBuildState;
struct HashJoinRound;
struct HashJoinWaitingBlock;
struct HashJoinPreparedBlock;

namespace JoinStuff
{
/// Flags needed to implement RIGHT and FULL JOINs.
class JoinUsedFlags;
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

/// How a `HashJoin` is built: with two-level maps (the parallel layout) or one-bucket maps (the serial layout),
/// how many build streams may fill it, and how many slots split the buckets of its maps.
struct HashJoinBuildLayout
{
    bool two_level;
    size_t num_build_streams;
    size_t num_slots;
    bool widen_probe = false;

    /// One-bucket maps behind one slot, whatever the number of build streams.
    static HashJoinBuildLayout oneBucket(size_t num_build_streams) { return {false, std::max<size_t>(1, num_build_streams), 1}; }

    /// Two-level maps with one slot per build stream, rounded up to a power of two and capped at the bucket count.
    static HashJoinBuildLayout twoLevel(size_t num_build_streams)
    {
        const size_t streams = std::max<size_t>(1, num_build_streams);
        return {true, streams, std::min<size_t>(std::bit_ceil(streams), NUM_HASH_TABLE_BUCKETS)};
    }

    [[nodiscard]] HashJoinBuildLayout withWideProbe() const
    {
        HashJoinBuildLayout layout = *this;
        layout.widen_probe = true;
        return layout;
    }
};

/// Whether the buckets of a build slot may grow, and whether an insert found one at its fill limit. Shared by the buckets of the
/// slot. A round sets `growth_disabled` and clears `growth_refused` while no insert runs. The inserts read both and write
/// `growth_refused` under the slot lock, see `BuildSlots`.
struct JoinGrowthStop
{
    bool growth_disabled = false;
    bool growth_refused = false;
};

/// While `growth_stop` refuses the growth, an insert that fills a bucket above its limit keeps the key and leaves the bucket
/// as it is, and the insert loop stops after that row. The bucket still has free cells: its fill limit is below its size.
template <typename Base>
class JoinHashTableGrower : public Base
{
public:
    JoinGrowthStop * growth_stop = nullptr;

    /// Called by the hash table instead of a resize, see `HashTable::emplaceNonZeroImpl`.
    [[nodiscard]] bool refuseGrowthIfDisabled() const
    {
        if (!growth_stop || !growth_stop->growth_disabled)
            return false;
        growth_stop->growth_refused = true;
        return true;
    }
};

struct BuildResult
{
    bool is_inserted = false;
    bool all_values_unique = true;
    /// The insert stopped early: after the row whose new key took its bucket above the fill limit, before a row whose arena
    /// growth `reserve_arena` refused, or before its first row in a slot whose bucket another insert had taken above the limit.
    bool capacity_limit_reached = false;
};

/// What `addBlockToJoin` saves of the keys of a right block for its insert in a round, see `HashJoinTable::saveKeys`.
struct SavedKeys
{
    /// Saved map hash per row for unpacked `String` and `FixedString` keys (0 for skipped rows), if they were saved.
    PaddedPODArray<UInt64> map_hashes;
    /// Prebuilt 128-bit keys for `hashed` and `key_packed_string` key getters.
    PaddedPODArray<UInt128> prebuilt_keys;

    /// `allocated_bytes` counts the padding of an empty array too, which allocates nothing.
    [[nodiscard]] size_t allocatedBytes() const
    {
        return (map_hashes.capacity() ? map_hashes.allocated_bytes() : 0)
            + (prebuilt_keys.capacity() ? prebuilt_keys.allocated_bytes() : 0);
    }
};

/// Where the insert of a waiting block takes a key column from. The insert reads a key column again from the stored block that
/// holds it, so a copy is kept only for a conversion that costs more to redo than to keep, or for a column the block does not hold.
struct WaitingKeySource
{
    /// The converted copy: a `LowCardinality`, sparse or replicated column made full, or a key column that the stored block does
    /// not hold as a column.
    ColumnPtr converted;
    /// Otherwise the position of the column in the stored block.
    size_t stored_position = 0;
    /// The stored column has a `-0.`, so the insert replaces it again, see `replaceNegativeZeros`.
    bool replace_negative_zeros = false;
};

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
  * that is always filled under the same lock. It is a sub-table of a `TwoLevelHashTable`, or a set of cache lines
  * of the flat `PartitionedFixedHashTable`. The parallel layout has `NUM_HASH_TABLE_BUCKETS` buckets, and the
  * serial layout has one. A slot is a group of buckets with one lock (see `BuildSlots`). The serial
  * layout has one slot, and the parallel layout one per build stream, rounded up to a power of two and capped at the bucket count.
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
    HashJoin(
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader right_sample_block,
        bool any_take_last_row_,
        const String & instance_id_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {});

    static std::shared_ptr<HashJoin> create(
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader right_sample_block,
        HashJoinBuildLayout build_layout_,
        bool any_take_last_row_ = false,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {})
    {
        return std::make_shared<HashJoin>(
            std::move(table_join_),
            std::move(right_sample_block),
            any_take_last_row_,
            /*instance_id_=*/"",
            build_layout_,
            stats_collecting_params_);
    }

    ~HashJoin() override;

    std::string getName() const override { return "HashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::HASH); }
    const HashJoinBuildLayout & getBuildLayout() const { return build_layout; }

    const TableJoin & getTableJoin() const override { return *table_join; }

    bool isCloneSupported() const override
    {
        return getTotals().empty() && getTotalRowCount() == 0;
    }

    /// The left side is streamed through once, each row emitted in input order.
    bool preservesLeftBlockOrder() const override { return true; }

    std::shared_ptr<IJoin> clone(const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader,
        SharedHeader right_sample_block_) const override
    {
        return cloneWith(table_join_, right_sample_block_, build_layout);
    }

    /// The join of a shard has the layout of this join, for the streams of the shard: built in parallel
    /// only if this join is and the shard has several streams.
    std::shared_ptr<IJoin> cloneForShard(
        const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader,
        SharedHeader right_sample_block_,
        size_t num_streams,
        size_t /*total_streams*/) const override
    {
        return cloneWith(table_join_, right_sample_block_, layoutForShard(num_streams));
    }

    [[nodiscard]] HashJoinBuildLayout layoutForShard(size_t num_streams) const
    {
        return supportParallelJoin() && num_streams > 1 ? HashJoinBuildLayout::twoLevel(num_streams) : HashJoinBuildLayout::oneBucket(1);
    }

    /** Add block of data from right hand of JOIN to the map.
      * Returns false, if some limit was exceeded and you should not insert more data.
      */
    bool addBlockToJoin(const Block & source_block_, size_t num_rows, JoinBuildContext context) override;

    using StoredBlocksList = std::list<StoredBlock>;

    struct TakenStoredBlock
    {
        const HashJoin * source = nullptr;
        StoredBlocksList node;
        /// Releases the block's charge to the spill budget.
        scope_guard budget_charge;

        explicit operator bool() const { return !node.empty(); }
        Block materialize() { return source->materializeTakenBlock(node); }
    };

    /// Replaces the unlimited spill budget of the join, before its first block. With `limit_stops_each_stream`, a `break` limit
    /// stops each build stream at its own block, see `HashJoinBuildState::Stream::stopAt`; otherwise it stops them all at once.
    void setSpillBudget(JoinSpillBudgetPtr budget, bool limit_stops_each_stream);
    /// What a build call does when the spill budget or the memory limits have no room for a block or for the tables of a round.
    enum class SpillCheck : uint8_t
    {
        /// Refuses it, so that the caller can spill.
        RefuseIfNoRoom,
        /// Takes it anyway: the budget only counts it.
        CountOnly,
    };
    enum class AddBlockResult : uint8_t
    {
        /// The join took the block, or dropped its rows because the tables hold their keys.
        Accepted,
        /// The join did not take the block: it does not fit, or an early round did not fit.
        Refused,
        /// The caller must add no more blocks, as after `addBlockToJoin` returned `false`. The join may have taken this one.
        StopReading,
    };
    AddBlockResult tryAddBlockToJoin(const Block & source_block_, JoinBuildContext context, SpillCheck spill_check);
    void onStreamInputFinished(size_t stream);

    enum class LastRoundStatus : uint8_t
    {
        /// No block waits, and the budget took the used flags of the cells, if the join needs them.
        NothingToInsert,
        /// The last round inserted nothing: the spill budget or the memory limits have no room for its tables or the flags, or
        /// an early round did not fit.
        Refused,
        /// The round is open, and up to `max_workers` threads insert its blocks in `runBuildStep`.
        Opened,
    };
    struct OpenLastRoundResult
    {
        LastRoundStatus status = LastRoundStatus::NothingToInsert;
        size_t max_workers = 0;
    };
    /// Opens the last round after all right inputs ended and reserves its tables. `closeLastRound` finishes the round and
    /// reports whether it fit.
    OpenLastRoundResult openLastRound(SpillCheck spill_check);
    void runBuildStep(size_t stream) override;
    bool closeLastRound();
    /// Stops the last round and waits until all its workers exit.
    void stopLastRound();
    /// Inserts the blocks that wait in one unchecked round on this thread, for a join that no last round finishes.
    void insertWaitingBlocks();
    /// Adds and inserts one block of `StorageJoin`, so that its readers see the rows. Call with exclusive access to the join. A
    /// `break` limit that an earlier call reached does not stop it. After a throw the rows inserted before it stay, and no block
    /// waits for the next call.
    void insertStorageJoinBlock(const Block & block);

    /// Inserts waiting blocks early when repeated keys can free memory; returns freed bytes if `>= at_least_bytes`, else `0`.
    size_t tryFreeByEarlyRound(size_t at_least_bytes);

    /// Takes one `StoredBlock` from the build streams (starting at `next_stream`), moving its budget charge into `TakenStoredBlock`.
    TakenStoredBlock takeStoredBlock(size_t & next_stream);
    /// Materializes the first block of `taken` and removes it from the list.
    Block materializeTakenBlock(StoredBlocksList & taken) const;
    StoredBlocksList takeStoredBlocks();

    bool hasWaitingBlocks() const;
    /// Whether the waiting blocks hold any row. Unlike `hasWaitingBlocks`, safe to call while the streams add blocks.
    bool hasWaitingRows() const;
    bool limitReached() const;
    /// Whether an early round did not fit. The maps may hold part of its blocks then, and only a new join inserts them.
    bool earlyRoundDidNotFit() const;
    /// Before the first row: what the empty tables take, with the used flags of their cells that the last round charges.
    size_t getEmptyJoinBytes() const;
    /// Whether a block came with the limits of the join to check.
    bool checksJoinSizeLimits() const;
    /// Marks build stream `stream` stopped and returns whether it was stopped already.
    bool stopStream(size_t stream);
    size_t getKeyCountEstimate() const;
    size_t getNextRoundBytes() const;
    /// `getTotalByteCount` without its debug check, which walks the block lists and races with the threads that add to them.
    size_t getRawByteCount() const;

    void checkTypesOfKeys(const Block & block) const override;

    using IJoin::joinBlock;

    /** Join data from the map (that was previously built by calls to addBlockToJoin) to the block with data from "left" table.
      * Could be called from different threads in parallel.
      */
    JoinResultPtr joinBlock(Block block) override;

    /// Check joinGet arguments and infer the return type.
    DataTypePtr joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null) const;

    /// Used by joinGet function that turns StorageJoin into a dictionary.
    ColumnWithTypeAndName joinGet(const Block & block, const Block & block_with_columns_to_add) const;

    bool isFilled() const override { return from_storage_join; }

    /// A concurrent fill needs several slots. The planner fills a join with one slot, in either layout, from one
    /// stream, so its output row order stays reproducible.
    bool supportParallelJoin() const override { return build_layout.num_slots > 1; }
    size_t getMaxBuildThreads() const override { return build_layout.num_build_streams; }
    bool resizeProbeSideToMaxStreams() const override { return build_layout.widen_probe; }

    bool supportParallelNonJoinedBlocksProcessing() const override;

    void setTotals(const Block & block) override;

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
      * left_sample_block is passed without account of 'use_nulls' setting (columns will be converted to Nullable inside).
      */
    IBlocksStreamPtr getNonJoinedBlocks(
        const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size) const override;

    IBlocksStreamPtr getNonJoinedBlocks(
        const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size,
        size_t bucket_idx, size_t num_buckets) const override;

    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override
    {
        hash_table_matches = matched_right_rows;
        probe_phase_finished = true;
    }

    void runPostBuildPhase() override;

    /// Number of unique keys in all built JOIN maps.
    size_t getTotalRowCount() const final;
    /// Sum size in bytes of all buffers, used for JOIN maps and for all memory pools.
    size_t getTotalByteCount() const final;
    /// Number of right-side rows ingested into the build.
    size_t getRightTableRowCount() const { return getJoinedData()->rows_to_join; }
    /// Peak bytes the build occupied
    size_t getPeakBuildBytes() const { return peak_build_bytes; }

    StepAnalysisReport getAnalysisReport() const override;
    const MatchedRowsStats * getMatchStats() const { return matched_rows_stats.get(); }

    bool alwaysReturnsEmptySet() const final;

    JoinKind getKind() const { return kind; }
    JoinStrictness getStrictness() const { return strictness; }
    const std::optional<TypeIndex> & getAsofType() const { return asof_type; }
    ASOFJoinInequality getAsofInequality() const { return asof_inequality; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

    const ColumnWithTypeAndName & rightAsofKeyColumn() const;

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
      * table below, so a cell holds the key alone.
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

    /// A bucket starts with 2 cells and gets its size in a round, see `BuildSlots::applyRoundBucketSize`, or at
    /// the first insert of its slot in an unsized round, see `BuildSlots::reserveOnFirstInsert`.
    using JoinTwoLevelHashTableGrower = JoinHashTableGrower<TwoLevelHashTableGrower<1>>;

    template <typename Key, typename Mapped, typename Hash>
    using JoinTwoLevelHashMap = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        TwoLevelHashSet<Key, Hash, JoinTwoLevelHashTableGrower>,
        TwoLevelHashMap<Key, Mapped, Hash, JoinTwoLevelHashTableGrower>>;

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

        [[nodiscard]] size_t getTotalByteCountImpl(Type which) const
        {
            switch (which)
            {
            #define M(NAME) \
                case Type::NAME: return NAME ? NAME->getBufferSizeInBytes() : 0;
                APPLY_FOR_JOIN_VARIANTS(M)
            #undef M
            }
        }

        [[nodiscard]] size_t getBufferSizeInCells(Type which) const
        {
            switch (which)
            {
            #define M(NAME) \
                case Type::NAME: return NAME ? NAME->getBufferSizeInCells() : 0;
                APPLY_FOR_JOIN_VARIANTS(M)
            #undef M
            }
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
        const StoredBlock * columns{};
        ColumnPtr column;
        size_t selector_rows = 0;
        /// What the holder counts in `spill_budget`: nothing for the null map of a stored column, which its block counts, or for
        /// the map of the rows that the `ON` condition filters out, which a round reserves.
        size_t budget_bytes = 0;

        NullMapHolder() = default;
        explicit NullMapHolder(const StoredBlock * columns_, ColumnPtr column_)
            : columns(columns_), column(column_)
        {
            // we can cache the selector size at construction to make the holder robust
            // even if columns are moved/cleared later
            selector_rows = columns ? columns->selector.size() : (this->column ? this->column->size() : 0);
        }

        [[nodiscard]] size_t allocatedBytes() const;
    };

    using NullmapList = std::deque<NullMapHolder>;

    enum class RowStoreState : uint8_t
    {
        Disabled,
        Enabled,
        Initialized,
    };

    /// The lists of one build stream. Its new blocks go to the end of `columns`, under shared `HashJoinBuildState::round_mutex`, and
    /// the rounds erase the blocks they drop from it. `onBuildPhaseFinish` splices them into the lists of the first build stream.
    struct BuildStreamData
    {
        StoredBlocksList columns;
        NullmapList nullmaps;
        bool shrink_done = false;
    };

    struct RightTableData
    {
        explicit RightTableData(const HashJoinBuildLayout & layout);

        /// Frees a large table on a thread pool, see the definition.
        ~RightTableData();

        void spliceBuildStreamLists();

        /// Declared before `tables`, whose growers point to it, so that it outlives them.
        JoinGrowthBudget growth_budget;

        /// One table per `ON` disjunct:
        /// tab1 join tab2 on t1.x = t2.x or t1.y = t2.y
        /// =>
        /// tab1 join tab2 on t1.x = t2.x
        /// join tab2 on [not_joined(t1.x = t2.x)] and t1.y = t2.y
        std::vector<std::unique_ptr<HashJoinTable>> tables;
        Block sample_block; /// Block as it would appear in the BlockList
        /// Track index of "right" table columns in columns list or row store.
        ColumnAccessIndexes column_access_indexes;

        /// `StorageJoin` has one build stream.
        std::vector<BuildStreamData> build_streams;

        /// Resolves RowRef::block_no to the stored block.
        StoredColumnsIndexPtr stored_columns_index = std::make_shared<StoredColumnsIndex>();

        std::atomic<size_t> allocated_size = 0;
        std::atomic<size_t> nullmaps_allocated_size = 0;
        /// What the waiting blocks keep for their insert beyond the stored columns.
        std::atomic<size_t> waiting_metadata_size = 0;
        /// Number of rows of right table to join
        std::atomic<size_t> rows_to_join = 0;
        /// A running total: summing the buckets would read what other build threads are mutating.
        /// `bucket_bytes` accumulates deltas, so a post-build step that swaps maps must recompute it.
        std::atomic<size_t> bucket_bytes = 0;

        /// `allocated_size + nullmaps_allocated_size + waiting_metadata_size + bucket_bytes` in one atomic: summing the parts while build
        /// threads update them can under-count `max_bytes_in_join`. Size-limit checks and `peak_build_bytes` read only this.
        std::atomic<size_t> total_bytes = 0;

        /// Add `total_bytes` first so a concurrent size-limit check cannot under-count.
        void addBytes(std::atomic<size_t> & part, size_t n)
        {
            total_bytes.fetch_add(n, std::memory_order_relaxed);
            part.fetch_add(n, std::memory_order_relaxed);
        }

        void subBytes(std::atomic<size_t> & part, size_t n)
        {
            part.fetch_sub(n, std::memory_order_relaxed);
            total_bytes.fetch_sub(n, std::memory_order_relaxed);
        }

        void setBytes(std::atomic<size_t> & part, size_t n)
        {
            const size_t old = part.exchange(n, std::memory_order_relaxed);
            if (n >= old)
                total_bytes.fetch_add(n - old, std::memory_order_relaxed);
            else
                total_bytes.fetch_sub(old - n, std::memory_order_relaxed);
        }

        /// Whether the right table reranged by key
        bool sorted = false;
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

    /// For INNER/LEFT ALL JOINs, if the right side has no duplicates inside the join key columns,
    /// we can switch from ALL to RightAny strictness for better performance.
    /// Only ever goes from true to false, so a relaxed store needs no further ordering.
    std::atomic<bool> all_values_unique = true;
    bool all_join_was_promoted_to_right_any = false;

    using RightTableDataPtr = std::shared_ptr<RightTableData>;

    /// We keep correspondence between used_flags and hash table internal buffer.
    /// Hash table cannot be modified during HashJoin lifetime and must be protected with lock.
    void setLock(TableLockHolder rwlock_holder)
    {
        storage_join_lock = rwlock_holder;
    }

    void reuseJoinedData(const HashJoin & join);

    RightTableDataPtr getJoinedData() const { return data; }
    BlocksList releaseJoinedBlocks();
    /// Frees the maps and what only they need. The join can then only give its stored blocks away, see `takeStoredBlock`.
    void releaseJoinMaps();

    /// Modify right block (update structure according to sample block) to save it in block list
    static Block prepareRightBlock(const Block & block, const Block & saved_block_sample_);
    Block prepareRightBlock(const Block & block) const;

    const Block & savedBlockSample() const { return data->sample_block; }

    bool isUsed(UInt32 block_no, size_t row_idx) const;

    void debugKeys() const;

    void shrinkStoredBlocksToFit();

    void setMaxJoinedBlockRows(size_t value) { max_joined_block_rows = value; }
    void setMaxJoinedBlockBytes(size_t value) { max_joined_block_bytes = value; }

    void materializeColumnsFromLeftBlock(Block & block) const;
    Block materializeColumnsFromRightBlock(Block block) const;

    bool enableLazyColumnsReplication() const { return enable_lazy_columns_replication; }
    bool enableSoftwarePrefetch() const { return enable_prefetch; }

    void setEnableLazyColumnsIndexing(bool value) override { enable_lazy_columns_indexing = value; }

    static bool isUsedByAnotherAlgorithm(const TableJoin & table_join);
    static bool canRemoveColumnsFromLeftBlock(const TableJoin & table_join);

private:
    friend struct HashJoinRound;
    friend struct HashJoinWaitingBlock;
    friend class NotJoinedHash;
    friend class JoinSource;

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
    friend class HashJoinMethods;

    std::shared_ptr<IJoin> cloneWith(
        const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader right_sample_block_,
        HashJoinBuildLayout build_layout_) const
    {
        return std::make_shared<HashJoin>(table_join_, right_sample_block_, any_take_last_row, instance_id, build_layout_);
    }

    std::shared_ptr<TableJoin> table_join;
    JoinKind kind;
    JoinStrictness strictness;

    /// This join was created from StorageJoin and it is already filled.
    bool from_storage_join = false;

    const bool any_take_last_row; /// Overwrite existing values when encountering the same key again
    const String instance_id;
    const HashJoinBuildLayout build_layout;
    std::optional<TypeIndex> asof_type;
    const ASOFJoinInequality asof_inequality;

    std::mutex totals_mutex;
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
    /// Block with columns from the right-side table except key columns.
    Block sample_block_with_columns_to_add;
    /// Block with key columns in the same order they appear in the right-side table (duplicates appear once).
    Block right_table_keys;
    /// Block with key columns right-side table keys that are needed in result (would be attached after joined columns).
    Block required_right_keys;
    /// Left table column names that are sources for required_right_keys columns
    std::vector<String> required_right_keys_sources;

    std::vector<std::pair<size_t, size_t>> additional_filter_required_rhs_pos;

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
    std::atomic<Int64> memory_usage_before_adding_blocks = 0;

    /// Peak of bytes observed in the hash table during the build phase
    std::atomic<size_t> peak_build_bytes = 0;

    /// The spill budget shared with the wrapping join, see `setSpillBudget`.
    JoinSpillBudgetPtr spill_budget;
    const std::unique_ptr<HashJoinBuildState> build_state;

    enum class RoundResult : uint8_t
    {
        Done,
        /// No block waited, so no round opened.
        NothingToInsert,
        /// The spill budget or the memory limits have no room for the tables. Nothing was inserted.
        Refused,
        /// The keys outgrew the tables, the inserts outgrew the budget, the round failed, or `stopLastRound` stopped it. The maps
        /// hold part of the blocks.
        Incomplete,
    };
    using Round = HashJoinRound;
    /// Null when `result` is `NothingToInsert` or `Refused`.
    std::shared_ptr<Round> openRound(bool last, SpillCheck spill_check, RoundResult & result);
    void insertRoundBlocks(Round & round, size_t stream);
    RoundResult closeRound(Round & round, bool stopped_externally = false);
    /// Releases what the round reserved in the workload and counts the round as completed. Only the first call does it.
    void releaseGrowthAndRecordRoundEnd(Round & round);
    /// Moves the blocks of the round from index `from` on back to the streams they came from, in reverse order, without
    /// allocating: only after the round took them, while no stream appends.
    void giveBackBlocks(Round & round, size_t from);

    /// Runs the early round that a block asked for, or helps the one that runs, and returns after its end.
    bool runOrHelpEarlyRound(size_t stream, SpillCheck spill_check);
    void helpEarlyRound(size_t stream);
    bool tryReserveCellFlags(SpillCheck spill_check);
    void accountInsertedMapBytes(size_t bytes, bool buffers);
    void releaseUnconsumedReserves();
    /// The bytes of the spill budget that one insert holds for the growth of its arena: taken from
    /// `HashJoinBuildState::unconsumed_arena_reserve`, and acquired.
    struct ArenaReservation
    {
        size_t from_reserve = 0;
        size_t acquired = 0;
    };
    /// Makes `reservation` at least `bytes`, unless the arena is counted only after the insert. False if the spill budget has no room.
    bool reserveArenaBytes(ArenaReservation & reservation, size_t bytes);
    /// Counts the `grown` bytes of the arena, out of `reservation` first, and frees the rest of `reservation`.
    void settleArenaBytes(ArenaReservation & reservation, size_t grown);
    size_t getJoinBudgetBytes() const;
    bool earlyRoundMayFree() const;
    size_t cellFlagsBytes(size_t cells) const;

    struct ClauseInsertResult
    {
        /// Whether anything that outlives the build phase points into the block.
        bool referenced = false;
        bool capacity_limit_reached = false;
    };
    /// Inserts the rows of `stored_block` into the maps of clause `clause`. For a `RIGHT` or `FULL` join it keeps the null map and
    /// the not-joined map of the block in the lists of build stream `stream`, whose arena the insert allocates in.
    ClauseInsertResult insertClause(
        size_t clause,
        StoredBlock & stored_block,
        const ColumnRawPtrs & key_columns,
        ConstNullMapPtr null_map,
        const ColumnPtr & null_map_holder,
        const JoinCommon::JoinMask & join_mask,
        size_t stream,
        const SavedKeys & saved_keys);

    /// The spill check and the store of a block that `prepareWaitingBlock` prepared. Call under the shared
    /// `HashJoinBuildState::round_mutex`. Returns false if the join refused the block, which then stays in `new_block`.
    /// `dropped_rows` are the rows that `dropRowsOfKnownKeys` dropped from the block, counted only if the join takes it.
    bool tryAddWaitingBlock(
        StoredBlocksList & new_block,
        HashJoinPreparedBlock & prepared,
        JoinBuildContext context,
        SpillCheck spill_check,
        bool shrunk,
        size_t dropped_rows);
    /// The position of a right column in the columns of a stored block, if the block holds it as a column.
    std::optional<size_t> storedColumnPosition(const String & name) const;
    static bool containsNullMap(const Columns & columns, const IColumn * null_map);
    /// The waiting block of `stored`: where its insert takes the key columns from, its null map, `ON` mask and saved keys,
    /// and their bytes. It reads only the block and updates only the sketch of `stream`, so it needs no round lock. `key_columns` are the
    /// prepared key columns, with `OR` those of all clauses one after another.
    HashJoinPreparedBlock prepareWaitingBlock(
        const StoredBlock & stored,
        const Block & block,
        const Columns & key_columns,
        const VectorWithMemoryTracking<WaitingKeySource> & key_sources,
        size_t stream);
    /// Merges the sketches and publishes what the next round would reserve. Only one thread runs it at a time.
    void refreshEstimate();
    /// Looks the keys of all `join_mask.getSize()` rows of the block up in the tables with the key search of the probe, and returns
    /// how many rows the insert would take with a key that the tables do not hold. Sets `(*new_key_rows)[row]` to whether `row` is
    /// such a row, if given. `words` is a buffer for the match words. Only for a join that drops blocks, while no insert runs.
    size_t findNewKeyRows(
        const ColumnRawPtrs & key_columns,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        PaddedPODArray<UInt64> & words,
        IColumn::Filter * new_key_rows) const;
    /// Whether the join may run the known-key filter, see `HashJoinBuildState::known_key_filter_period`.
    bool canFilterKnownKeys() const;
    /// Turns the known-key filter on or off for `rows` seen rows that brought `new_keys` new keys, while the tables hold
    /// `table_share` of the keys seen.
    void setKnownKeyFilter(size_t rows, size_t new_keys, double table_share);
    /// The decision of the refresh, from the estimate `keys` of the sketches over `sketched_rows` rows.
    void refreshKnownKeyFilter(size_t keys, size_t sketched_rows);
    /// Keeps only the rows of `block` that the insert would take with a key that the tables do not hold, while the known-key
    /// filter is on for build stream `stream`. `key_columns` are the prepared key columns of the block. Returns false, with
    /// `block` unchanged, if no row would be left: then it counts the rows as dropped. Only for a join that drops blocks, and not
    /// `RIGHT` or `FULL`.
    bool dropRowsOfKnownKeys(Block & block, const Columns & key_columns, size_t stream);
    void countRowsDroppedBeforeStore(size_t rows);

    /// The tables a round sizes for `keys` keys, and what it reserves.
    struct RoundPlan
    {
        /// The cells of each bucket; zero for a map that has all its cells.
        size_t bucket_cells = 0;
        /// Whether the buckets take the Robin Hood mode: for their size with `enable_robin_hood_hash_for_joins`, or to fit in a
        /// smaller budget, see `planWithSmallerBuckets`.
        bool robin_hood = false;
        /// Increase in hash table buffer bytes over the current buffers.
        size_t table_bytes_increase = 0;
        /// Total cell-indexed `used_flags` bytes after the round (`0` when not cell-flagged).
        size_t total_cell_flags_bytes = 0;
        /// Permanent growth of hash table buffers, used flags, and not-joined maps.
        size_t reserved_bytes = 0;
        /// The old buffers that the inserts hold while they resize a bucket, checked on admission only.
        size_t transient_bytes = 0;
        /// The arena growth: the row-list nodes of the repeated keys and the copies of new string keys. Held from admission, so
        /// that the inserts take it before they reserve more, see `reserveArenaBytes`.
        size_t arena_bytes = 0;

        [[nodiscard]] size_t bytes() const;
    };
    /// With `grown`, the most the tables take when their buckets grow as the keys come, as in an unsized round.
    /// A bucket in the plain mode takes at least `min_bucket_cells` cells.
    RoundPlan planRound(size_t keys, size_t bucket_cells_limit = 0, bool grown = false, size_t min_bucket_cells = 0) const;
    /// The plan one table size smaller, if the keys fill it to at most the limit at which an insert grows a bucket. That limit is
    /// higher in the Robin Hood mode, which the plan takes only if the keys need it and the table allows it on memory pressure.
    std::optional<RoundPlan> planWithSmallerBuckets(size_t keys, const RoundPlan & plan) const;
    /// The plan with the bucket size that a bucket with the share of the keys grows to, see `HashJoinTable::grownBucketCells`,
    /// if that size is larger and, for a two-level map, the tables of `plan` fit in the L2 cache.
    std::optional<RoundPlan> planWithLargerBuckets(size_t keys, const RoundPlan & plan) const;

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

    const HashJoinStatsCollectingParams stats_collecting_params;
    bool build_phase_finished = false;
    bool probe_phase_finished = false;

    /// Rows emitted from hash-table matches across all probe threads (excludes default/miss rows).
    std::optional<size_t> hash_table_matches;

    /// Whether the maps store keys alone, see `JoinMapsKind::Set`. Decided once, before they are created.
    bool use_set_maps = false;

    /// Identifier to distinguish different HashJoin instances in logs
    /// Several instances can be created, for example, in GraceHashJoin to handle different buckets
    String instance_log_id;

    LoggerPtr log;

    /// Should be set via setLock to protect hash table from modification from StorageJoin
    /// If set HashJoin instance is not available for modification (addBlockToJoin)
    TableLockHolder storage_join_lock = nullptr;

    void recomputeBucketBytes();

    void initRightBlockStructure(Block & saved_block_sample);

    class ContinuationResult;

    bool preferUseMapsAll() const;

    bool canUseSetMaps() const;

public:
    bool mustKeepRightBlocks() const;

    /// Called by the algorithm that wraps this join, before it feeds it anything, when it may take
    /// the right blocks back out. Off by default: a join nobody wraps
    /// keeps no block a set map does not need, and whether some algorithm merely appears in
    /// `join_algorithm` says nothing about what was instantiated.
    void keepRightBlocksForAnotherAlgorithm() { right_blocks_may_be_taken = true; }

    /// Called by an algorithm that checks this join against `getNextRoundBytes`, before it feeds it anything. A one-bucket map
    /// then keeps the planned tables that this estimate counts, instead of taking the larger size it would grow to.
    void keepPlannedTableSize() { keeps_planned_table_size = true; }

    /// Called once that algorithm can no longer take them - it has settled on this join. A join that
    /// stores only the keys reads nothing from them, so they can go.
    void dropRightBlocksKeptForAnotherAlgorithm();

private:

    /// The key type of the maps of every table.
    Type keyType() const;

    /// The maps flavour this join runs on. All the dispatch entry points take it.
    JoinMapsKind getMapsKind() const;

    bool isUsedByAnotherAlgorithm() const;

    /// Whether a wrapping algorithm said it may take the right blocks. See
    /// `keepRightBlocksForAnotherAlgorithm`.
    bool right_blocks_may_be_taken = false;
    bool keeps_planned_table_size = false;
    bool canRemoveColumnsFromLeftBlock() const;

    /// Closes the last round, drops the waiting blocks and releases what the maps hold in `spill_budget`. The maps stay.
    void releaseBuildState();

    bool shouldShrinkStoredBlocks(size_t total_bytes_in_join) const;
    void shrinkStoredBlock(StoredBlock & stored_block);
    /// Once per round: shrinks the kept blocks of the earlier rounds, in the build streams whose blocks are not all shrunk yet.
    void shrinkEarlierRoundBlocks(Round & round);
    /// Frees the columns of a stored block that nothing points into and stops counting it. Its node stays in its list. `joined`:
    /// its rows took part in the join.
    void releaseStoredBlock(StoredBlock & stored, bool joined);

    void validateAdditionalFilterExpression(std::shared_ptr<ExpressionActions> additional_filter_expression);
    bool needUsedFlagsForPerRightTableRow(std::shared_ptr<TableJoin> table_join_) const;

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
    void initRowStore(const Block & block);

    void reinitUsedFlags();

    bool recordsRowRefsForStats() const;

    void doDebugAsserts() const;
};
}
