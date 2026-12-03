#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <deque>
#include <functional>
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
#include <Interpreters/HashJoin/JoinHashTableGrower.h>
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

namespace DB
{

class TableJoin;
class ExpressionActions;
using Sizes = std::vector<size_t>;

class MatchedRowsStats;
class HashJoinTable;
class JoinSpillBudget;
struct TwoPhaseBuild;
struct HashJoinRound;
struct HashJoinWaitingBlock;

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

    /// One-bucket maps behind one slot, whatever the number of build streams.
    static HashJoinBuildLayout oneBucket(size_t num_build_streams) { return {false, std::max<size_t>(1, num_build_streams), 1}; }

    /// Two-level maps with one slot per build stream, rounded up to a power of two and capped at the bucket count.
    static HashJoinBuildLayout twoLevel(size_t num_build_streams)
    {
        const size_t streams = std::max<size_t>(1, num_build_streams);
        return {true, streams, std::min<size_t>(std::bit_ceil(streams), NUM_HASH_TABLE_BUCKETS)};
    }
};

struct BuildResult
{
    bool is_inserted = false;
    bool all_values_unique = true;
    /// In a round, or an insert on arrival: a new key did not fit in its bucket, and the insert stopped before it.
    bool full = false;
    /// In a round, or an insert on arrival: the highest fill of a bucket that the insert added to, in percent.
    size_t max_fill_percent = 0;
};

/// What the arrival of a right block keeps for its insert in a round of a two-phase build, see `HashJoinTable::arrive`.
struct ArrivedRows
{
    /// The map bucket of each row of a number key, if the map has more than one bucket. A row that the insert skips has
    /// bucket 0.
    PaddedPODArray<UInt8> buckets;
    /// The map's hash of each row of any other key: the round inserts, checks the fill and prefetches with it, and takes the
    /// bucket from it. A row that the insert skips has hash 0.
    PaddedPODArray<UInt64> hashes;
    /// The keys of all rows, for a key getter that builds them ahead.
    PaddedPODArray<UInt128> prebuilt_keys;

    size_t allocatedBytes() const { return buckets.allocated_bytes() + hashes.allocated_bytes() + prebuilt_keys.allocated_bytes(); }
};

/// Where the insert of a waiting block of a two-phase build takes a key column from. The stored block keeps the original key
/// columns, so only a conversion that costs more to redo than to keep leaves a copy.
struct WaitingKeySource
{
    /// The converted copy: a `LowCardinality`, sparse or replicated column made full, or a key column that the stored block does
    /// not hold as a column.
    ColumnPtr kept;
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
        size_t reserve_num_,
        const String & instance_id_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {});

    /// A join without a reserve or an instance id.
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
            /*reserve_num_=*/0,
            /*instance_id_=*/"",
            build_layout_,
            stats_collecting_params_);
    }

    ~HashJoin() override;

    std::string getName() const override { return "HashJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::HASH); }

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

    /// `joinPipelinesByShards` never installs `NonJoinedBlocksTransform`: a clone reporting parallel
    /// non-joined processing would skip the unmatched right rows of a RIGHT/FULL join.
    std::shared_ptr<IJoin> cloneNoParallel(
        const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader,
        SharedHeader right_sample_block_) const override
    {
        return cloneWith(table_join_, right_sample_block_, HashJoinBuildLayout::oneBucket(1));
    }

    /** Add block of data from right hand of JOIN to the map.
      * Returns false, if some limit was exceeded and you should not insert more data.
      */
    bool addBlockToJoin(const Block & source_block_, size_t num_rows, JoinBuildContext context) override;

    /// `refused`: the spill budget refused the block, which is then not in the join. `checked = false` admits it anyway.
    bool addBlockToJoin(const Block & source_block_, JoinBuildContext context, bool & refused, bool checked = true);

    /// With a spill budget the join builds in two phases. A right block is stored as it arrives, and a sketch counts its keys.
    /// Rounds insert the blocks that wait into tables sized for the keys the sketch counted; the last one runs after the last block.
    /// Before a block is stored, the budget admits it with the tables the next round would allocate, and a round admits its
    /// tables before it allocates them. `held_elsewhere` is what the owner holds outside this join. Call before the first insert.
    /// With `limit_stops_each_stream`, a `break` limit stops each build stream after its own block that reaches it, as an insert
    /// without rounds does. Otherwise every stream stops at the first such block, as a bucket of `GraceHashJoin` does.
    void setSpillBudget(JoinSpillBudget * budget, bool limit_stops_each_stream, std::function<size_t()> held_elsewhere = {});

    /// Call while no block arrives: it reads the lists that arrivals append to.
    bool hasWaitingBlocks() const;

    /// After `Refused` or `Full` the blocks of the round wait no more, so only `releaseJoinMaps` or `takeStoredBlocks` may follow.
    /// When a `break` limit stops every stream at once, a `Full` round that reached the limit erased the blocks it did not read, so
    /// `onBuildPhaseFinish` may follow it too.
    enum class RoundResult : uint8_t
    {
        Done,
        /// The budget has no room for the tables. Nothing was inserted.
        Refused,
        /// The keys outgrew the tables, or the inserts outgrew the budget. The maps hold part of the blocks.
        Full,
    };
    /// `openRound`, `insertRoundShare` and `closeRound` on this thread, while no block arrives. The last round inserts all the
    /// waiting blocks once no block arrives any more, before `onBuildPhaseFinish`; after an early round the blocks that arrive
    /// wait again. `checked = false` admits the round whatever the budget says.
    RoundResult runRound(bool last, bool checked);

    /// A round in three steps, see `HashJoinRound`. `openRound` takes the waiting blocks, sizes the tables and reserves: null
    /// with `Done` when nothing waits, and null with `Refused` when the tables do not fit. Then the build streams run
    /// `insertRoundShare` at the same time, each on its own thread, and `closeRound` runs once every share returned. No block may
    /// arrive during `openRound` or `closeRound`; blocks that arrive between them wait for the next round.
    using Round = HashJoinRound;
    std::shared_ptr<Round> openRound(bool last, bool checked, RoundResult & result);
    void insertRoundShare(Round & round, size_t stream);
    RoundResult closeRound(Round & round);
    /// How many build streams insert shares of `round`, at most.
    static size_t roundWorkers(const Round & round);

    /// Whether an arrival asked for an early round.
    bool wantsEarlyRound() const;
    /// Whether blocks of build stream `stream` wait for a round. That stream may call it while blocks arrive: only that stream
    /// appends to the list it reads.
    bool hasWaitingBlocks(size_t stream) const;
    /// Whether the waiting blocks could reach a limit of the join. Only a round tells whether they do.
    bool wantsRoundForLimits() const;
    /// Whether blocks wait at a join that drops the blocks no cell points into, and the estimate says enough of their rows repeat a
    /// key for an early round to free memory.
    bool earlyRoundMayFree() const;
    /// A `break` limit was reached in a round.
    bool limitReached() const;
    /// Whether build stream `stream` stops reading at a `break` limit, see `setSpillBudget`.
    bool limitStopsStream(size_t stream) const;
    /// Call after a round reached a `break` limit: stops build stream `stream`, and returns whether it had stopped already.
    bool stopStream(size_t stream);

    /// The keys in the tables and, while blocks wait, the new keys they bring as far as the sketch counted them.
    size_t getKeyCountEstimate() const;
    /// While blocks wait: what the next round would allocate for the keys the sketch counted so far.
    size_t getNextRoundBytes() const;

    /// `getTotalByteCount` without the debug checks, which walk the block lists that other threads may be changing.
    size_t getRawByteCount() const;
    /// The used flags that `onBuildPhaseFinish` allocates, one byte per cell of the map.
    size_t usedFlagsBytesAfterBuild() const;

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

    bool hasPostBuildPhase() const override;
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

    /// A bucket starts with 2 cells and gets its initial size at the first insert of its slot, see `BuildSlots::reserveOnFirstInsert`,
    /// or in a round of a two-phase build, see `BuildSlots::sizeForRound`.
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

        void create(Type which, bool robin_hood_allowed)
        {
            visit(which, [robin_hood_allowed]<typename Table>(std::shared_ptr<Table> & map)
            {
                map = std::make_shared<Table>();
                if constexpr (requires { map->setRobinHoodAllowed(robin_hood_allowed); })
                    map->setRobinHoodAllowed(robin_hood_allowed);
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
    using StoredBlocksList = std::list<StoredBlock>;

    struct TableBuffers
    {
        size_t cells = 0;
        size_t bytes = 0;
    };

    enum class RowStoreState : uint8_t
    {
        Disabled,
        Enabled,
        Initialized,
    };

    /// The lists of one build stream: only its inserts change them, and they are moved only after the inserts stop,
    /// so they need no mutex. `onBuildPhaseFinish` splices them into the lists of the first build stream.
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
        /// What the waiting blocks of a two-phase build keep for their insert beyond the stored columns.
        std::atomic<size_t> waiting_size = 0;
        /// Number of rows of right table to join
        std::atomic<size_t> rows_to_join = 0;
        /// A running total: summing the buckets would read what other build threads are mutating.
        /// `bucket_bytes` accumulates deltas, so a post-build step that swaps maps must recompute it.
        std::atomic<size_t> bucket_bytes = 0;

        /// `allocated_size + nullmaps_allocated_size + waiting_size + bucket_bytes` in one atomic, plus the blocks that
        /// `takeBuildStreamBlock` handed over until `releaseTakenBlock`: summing the parts while build threads update them can
        /// under-count `max_bytes_in_join`. Size-limit checks and `peak_build_bytes` read only this.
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
    /// Frees the maps and what only they need. The join can then only hand its stored blocks over.
    void releaseJoinMaps();

    /// The hand-over of the stored blocks, one at a time, after `releaseJoinMaps`: `takeBuildStreamBlock` moves the first
    /// block of a build stream out (empty when there is none) and keeps counting its bytes until `releaseTakenBlock`.
    StoredBlocksList takeBuildStreamBlock(size_t stream);
    static size_t takenBlockBytes(const StoredBlocksList & taken);
    /// The block with the columns of `savedBlockSample`. Frees the row store as it rebuilds the columns, and the rest of `taken`
    /// before it returns.
    Block materializeTakenBlock(StoredBlocksList && taken) const;
    void releaseTakenBlock(size_t stored_bytes);

    /// All the stored blocks, with the maps freed. The join can only materialize them after that.
    StoredBlocksList takeStoredBlocks();

    /// Modify right block (update structure according to sample block) to save it in block list
    static Block prepareRightBlock(const Block & block, const Block & saved_block_sample_);
    Block prepareRightBlock(const Block & block) const;

    const Block & savedBlockSample() const { return data->sample_block; }

    bool isUsed(UInt32 block_no, size_t row_idx) const;

    void debugKeys() const;

    void shrinkStoredBlocksToFit(size_t & total_bytes_in_join, bool force_optimize = false, size_t stream = 0);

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
    friend class NotJoinedHash;
    friend class JoinSource;

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
    friend class HashJoinMethods;

    std::shared_ptr<IJoin> cloneWith(
        const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader right_sample_block_,
        HashJoinBuildLayout build_layout_) const
    {
        return std::make_shared<HashJoin>(table_join_, right_sample_block_, any_take_last_row, reserve_num, instance_id, build_layout_);
    }

    std::shared_ptr<TableJoin> table_join;
    JoinKind kind;
    JoinStrictness strictness;

    /// This join was created from StorageJoin and it is already filled.
    bool from_storage_join = false;

    const bool any_take_last_row; /// Overwrite existing values when encountering the same key again
    const size_t reserve_num;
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

    /// Not owned. Null when the join does not spill, see `setSpillBudget`.
    JoinSpillBudget * spill_budget = nullptr;
    std::function<size_t()> spill_held_elsewhere;
    /// The state of the two-phase build, null without a spill budget.
    std::unique_ptr<TwoPhaseBuild> two_phase;

    size_t spillHeldBytes() const;

    struct ClauseInsertResult
    {
        /// Whether anything that outlives the build phase points into the block.
        bool referenced = false;
        bool nullmap_stored = false;
        bool full = false;
        size_t max_fill_percent = 0;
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
        const ArrivedRows * arrived = nullptr);

    /// The arrival of a block in a two-phase build: the arrival pass over the keys, the spill check and the store.
    /// `key_columns` are the prepared key columns of the only clause, and `key_sources` where its insert takes them from.
    void addWaitingBlock(
        StoredBlocksList && new_block,
        const Block & block,
        const Columns & key_columns,
        std::vector<WaitingKeySource> key_sources,
        JoinBuildContext context,
        bool & refused,
        bool checked,
        bool shrunk);
    /// The position of a right column in the columns of a stored block, if the block holds it as a column.
    std::optional<size_t> storedColumnPosition(const String & name) const;
    /// An insert of a block on arrival, for a join that drops blocks once its keys stopped, see `TwoPhaseBuild::insert_on_arrival`.
    /// `key_columns` are the prepared key columns of the only clause.
    void insertOnArrival(
        StoredBlocksList && new_block,
        const Block & block,
        const Columns & key_columns,
        std::vector<WaitingKeySource> key_sources,
        size_t stream,
        bool & refused);
    /// The waiting block of `stored` after the arrival pass: where its insert takes the key columns from, its null map, `ON`
    /// mask and what the arrival prepared, and their bytes. Also returns how the arrival read the keys.
    HashJoinWaitingBlock prepareWaitingBlock(
        const StoredBlock & stored,
        const Block & block,
        const Columns & key_columns,
        std::vector<WaitingKeySource> key_sources,
        size_t stream,
        ColumnRawPtrs & key_column_ptrs,
        ColumnPtr & null_map_of_keys_holder,
        ConstNullMapPtr & null_map_of_keys);
    /// Merges the sketches and publishes what the next round would reserve. Only one thread runs it at a time.
    void refreshEstimate();
    /// Releases up to `bytes` of the reservation of the round, once they count in the held bytes.
    void releaseRoundBytes(size_t bytes);
    /// Ends `round` at its close, or when it is dropped unclosed: clears the open flag, releases the reservation and counts the time.
    void endRound(Round & round);
    /// The verdict for the stats cache: at least 100,000 right rows came, and fewer than 1 in 16 of them brought a new key. A join
    /// that cannot drop blocks keeps the verdict of the cache.
    bool repeatsDominate() const;
    /// Drops a block whose keys are all in the table, unstored, as an insert would drop it, and returns whether it did. Not for
    /// a `RIGHT` or `FULL` join, whose insert keeps the rows with a `NULL` key or filtered out by `ON`, which this check skips.
    bool dropBlockWithoutNewKeys(
        const ColumnRawPtrs & key_columns,
        const ScatteredBlock::Selector & selector,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        const ArrivedRows & arrived);

    /// The tables a round sizes for `keys` keys, and what it reserves.
    struct RoundPlan
    {
        /// The cells of each bucket; zero for a map that has all its cells.
        size_t bucket_cells = 0;
        /// The growth of the tables, the used flags and the not-joined maps.
        size_t reserved_bytes = 0;
        /// What the arena of the inserts may need. It is admitted while they run, not reserved.
        size_t arena_bytes = 0;

        size_t bytes() const;
    };
    TableBuffers tableBuffers() const;
    RoundPlan planRound(size_t keys, size_t bucket_cells_limit = 0) const;
    /// The same for tables with `buffers`. With `grown`, the most the tables take when their buckets grow as the keys come, as an
    /// insert without rounds grows them.
    RoundPlan planRound(TableBuffers buffers, size_t keys, size_t bucket_cells_limit, bool grown) const;
    /// The plan one table size smaller, if the keys fill it to at most the limit at which an insert grows a bucket.
    std::optional<RoundPlan> smallerPlan(size_t keys, const RoundPlan & plan) const;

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

    JoinResultPtr runJoinDispatch(ScatteredBlock block);

    bool preferUseMapsAll() const;

    bool canUseSetMaps() const;

public:
    bool mustKeepRightBlocks() const;

    /// Called by the algorithm that wraps this join, before it feeds it anything, when it may take
    /// the right blocks back out. Off by default: a join nobody wraps
    /// keeps no block a set map does not need, and whether some algorithm merely appears in
    /// `join_algorithm` says nothing about what was instantiated.
    void keepRightBlocksForAnotherAlgorithm() { right_blocks_may_be_taken = true; }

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
    bool canRemoveColumnsFromLeftBlock() const;

    void shrinkBuildStreamBlocks(BuildStreamData & build_stream);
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
