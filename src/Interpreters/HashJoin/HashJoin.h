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

struct JoinParameters;
class ExpressionActions;
using Sizes = std::vector<size_t>;

class MatchedRowsStats;
class HashJoinTable;
class HashJoinBloomFilter;
struct JoinBloomFilterCandidate;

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
/// how many build streams may fill it, and how many slots split the buckets of its maps.
struct HashJoinBuildLayout
{
    bool two_level;
    size_t num_build_streams;
    size_t num_slots;
    /// See `IJoin::getProbeStreamsCutoff`.
    size_t probe_streams_cutoff = 0;

    /// One-bucket maps behind one slot, whatever the number of build streams.
    static HashJoinBuildLayout oneBucket(size_t num_build_streams) { return {false, std::max<size_t>(1, num_build_streams), 1}; }

    /// Two-level maps with one slot per build stream, rounded up to a power of two and capped at the bucket count.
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

/// Whether the buckets of a build slot may grow, and whether an insert found one at its fill limit. Shared by the buckets of the
/// slot. A round sets `growth_disabled`, `max_cells` and `max_fill_percent` and clears `growth_refused` while no insert runs.
/// The inserts read them and write `growth_refused` under the slot lock, see `BuildSlots`.
struct JoinGrowthStop
{
    bool growth_disabled = false;
    bool growth_refused = false;
    /// If set, the buckets grow at most to this many cells, and there they fill up to `max_fill_percent` of their cells.
    size_t max_cells = 0;
    size_t max_fill_percent = 0;
};

/// While `growth_stop` refuses the growth, an insert that fills a bucket above its limit keeps the key and leaves the bucket
/// as it is, and the insert loop stops after that row. The bucket still has free cells: its fill limit is below its size.
template <typename Base>
class JoinHashTableGrower : public Base
{
public:
    JoinGrowthStop * growth_stop = nullptr;

    /// Called by the hash table instead of a resize, see `HashTable::emplaceNonZeroImpl`.
    [[nodiscard]] bool refuseGrowthIfDisabled()
    {
        if (!growth_stop)
            return false;
        if (!growth_stop->growth_disabled)
        {
            const size_t cells = Base::bufSize();
            if (!growth_stop->max_cells || cells < growth_stop->max_cells)
                return false;
            /// The key that overflowed the old limit fits under the new one, so the insert goes on.
            const size_t max_fill = cells / 100 * growth_stop->max_fill_percent + cells % 100 * growth_stop->max_fill_percent / 100;
            if (Base::overflow(max_fill))
            {
                Base::setMaxFill(max_fill);
                return true;
            }
        }
        growth_stop->growth_refused = true;
        return true;
    }

    /// A bucket that has all the cells it may get keeps its fill limit when its keys pile up: a lower one would not make it grow,
    /// it would refuse the next keys.
    bool onCellsShifted(size_t num_cells, size_t num_elems)
    requires GrowerWithRobinHood<Base>
    {
        if (growth_stop && (growth_stop->growth_disabled || (growth_stop->max_cells && Base::bufSize() >= growth_stop->max_cells)))
            return false;
        return Base::onCellsShifted(num_cells, num_elems);
    }

    /// A step that would pass `growth_stop->max_cells` stops at it, see `HashTable::resize`.
    void increaseSize()
    {
        const size_t cells = Base::bufSize();
        Base::increaseSize();
        if (growth_stop && growth_stop->max_cells && cells < growth_stop->max_cells && Base::bufSize() > growth_stop->max_cells)
            Base::setBufSize(growth_stop->max_cells);
    }
};

struct BuildResult
{
    bool is_inserted = false;
    bool all_values_unique = true;
    /// The insert stopped early: after the row whose new key took its bucket above the fill limit, before its first row in a
    /// slot whose bucket another insert had taken above the limit, or before a row whose arena growth the spill budget refused,
    /// see `HashJoin::reserveArenaBytes`.
    bool capacity_limit_reached = false;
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
    /// `right_sample_block` has the columns of the right header of the specification. A table of the `Join` engine
    /// keeps its own types in it where the specification has the types of the result.
    HashJoin(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block,
        bool any_take_last_row_,
        const String & instance_id_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {});

    /// A join without an instance id.
    static std::shared_ptr<HashJoin> create(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block,
        HashJoinBuildLayout build_layout_,
        bool any_take_last_row_ = false,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {})
    {
        return std::make_shared<HashJoin>(
            std::move(parameters_),
            std::move(right_sample_block),
            any_take_last_row_,
            /*instance_id_=*/"",
            build_layout_,
            stats_collecting_params_);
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

    bool addChunk(Chunk chunk, JoinBuildContext context) override;

    /// Stores a right block, which a round inserts into the maps later. Returns false when the stream stops at a `break` limit
    /// that a round reached, see `limitReached`; the join may have stored this block.
    bool addBlockToJoin(const Block & source_block_, JoinBuildContext context);

    /// Before the first block, transfers the join's charge to `budget`. A limited budget also bounds the arena chunk size.
    /// `limit_stops_each_stream` selects the `break` behavior described by `limitReached`. The per-stream rule applies before this call.
    void setSpillBudget(JoinSpillBudgetPtr budget, bool limit_stops_each_stream);
    /// What `tryAddBlockToJoin` does when a block does not fit: in the spill budget with the next round, or with the next round
    /// in the memory that the query has left.
    enum class SpillCheck : uint8_t
    {
        /// Refuses it, so that the caller can spill.
        RefuseIfNoRoom,
        /// Takes it anyway: the budget only counts it.
        CountOnly,
    };
    enum class AddBlockResult : uint8_t
    {
        /// The join took the block.
        Accepted,
        /// The join did not take the block: it does not fit in a limited spill budget with the next round, the next round does
        /// not fit in the memory that the query has left, or a round did not fit, see `roundRefused`.
        Refused,
        /// The caller must add no more blocks, as after `addBlockToJoin` returned `false`. The join may have taken this one.
        StopReading,
    };
    /// Refuses a block only with `SpillCheck::RefuseIfNoRoom`. If the maps drop blocks, see `canRunRepeatedRounds`, a refused
    /// block requests a repeated round while blocks wait, and comes again once if a round closed since. If the join filters
    /// known keys, see `canFilterKnownKeys`, a refused block that brings no new key while no block waits is dropped instead,
    /// and counts as taken.
    AddBlockResult tryAddBlockToJoin(const Block & source_block_, JoinBuildContext context, SpillCheck spill_check);
    /// The same for a block with the layout of `savedBlockSample`, as `prepareRightBlock` returns it.
    AddBlockResult tryAddSavedBlockToJoin(const Block & saved_block, JoinBuildContext context, SpillCheck spill_check);
    /// Runs a repeated round of the waiting blocks on this thread, once no other round runs, if the maps drop blocks and the
    /// waiting rows repeat enough keys for the round to free some. Returns what it freed of what this join holds in the spill
    /// budget if that is at least `at_least_bytes`, else 0, also when the round did not fit, see `roundRefused`.
    size_t tryFreeByEarlyRound(size_t at_least_bytes);
    /// Before the first row: what the empty tables take, with the used flags of their cells that the last round charges.
    size_t getEmptyJoinBytes() const;

    JoinResultPtr joinChunk(Chunk chunk) override;

    /** Join data from the map (that was previously built by calls to addBlockToJoin) to the block with data from "left" table.
      * Could be called from different threads in parallel.
      */
    JoinResultPtr joinBlock(Block block);

    /// Check joinGet arguments and infer the return type.
    DataTypePtr joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null) const;

    /// Used by joinGet function that turns StorageJoin into a dictionary.
    ColumnWithTypeAndName joinGet(const Block & block, const Block & block_with_columns_to_add) const;

    /// A concurrent fill needs several slots. The planner fills a join with one slot, in either layout, from one
    /// stream, so its output row order stays reproducible.
    bool supportParallelJoin() const override { return build_layout.num_slots > 1; }
    size_t getMaxBuildThreads() const override { return build_layout.num_build_streams; }
    size_t getProbeStreamsCutoff() const override { return build_layout.probe_streams_cutoff; }

    bool supportParallelNonJoinedBlocksProcessing() const override;

    void setTotals(Chunk chunk) override;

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

    /// The join stores its right blocks as they come. While they come, the build streams may insert the stored blocks of every
    /// stream together when that drops most of them, or when that could reach a size limit of the join, which is checked at the
    /// end of each round. The last build step inserts the rest the same way. Its workers take the blocks of the first stream
    /// first, and the blocks of a stream in the order they came, but several workers insert at the same time.
    bool hasBuildSteps() const override { return true; }
    /// Helps the repeated rounds that run, and returns when none does. Once half of the streams have called it, a store begins
    /// only a round that a store requested, see `repeatedRoundDue`. `tryFreeByEarlyRound` and `insertWaitingBlocks` still begin
    /// rounds.
    void onBuildStreamInputFinished(size_t stream) override;
    /// The last round does not check the spill budget.
    size_t beginNextBuildStep() override;
    /// The last round checks a limited spill budget only with `SpillCheck::RefuseIfNoRoom`, and then the caller acts on
    /// `roundRefused`. After the build steps of the last round, the next call takes the round out of the join before it closes
    /// it, so a later call returns 0 and never closes it again.
    /// With `refusal_frees_memory` false, a round that only the memory limits refuse takes its smallest tables unchecked.
    size_t beginNextBuildStep(SpillCheck spill_check, bool refusal_frees_memory = true);
    void runBuildStep(size_t stream) override;
    void cancelBuildSteps() override;

    /// Whether a round that checks the spill budget found no room: for its tables or used flags, in the budget or in the memory
    /// that the query has left, or in the budget for the growth of its arenas or after a block. The in-memory build is then
    /// over: the blocks that the rounds did not insert stay stored, and the caller switches to another algorithm or splits.
    bool roundRefused() const;
    /// Whether a build stream holds stored blocks that no round has taken yet. Exact while no build stream stores a block.
    bool hasWaitingBlocks() const;
    /// Whether the waiting blocks hold any row.
    bool hasWaitingRows() const;
    /// Whether the check at the end of a round found a `break` limit of the join reached, until `insertStorageJoinBlock` adds the
    /// next block. Then each build stream that had a block in that round stops at once, and a stream that had none processes its
    /// next block and then stops. Without `limit_stops_each_stream`, see `setSpillBudget`, every stream stops at its next
    /// block, which the join does not store.
    bool limitReached() const;
    bool isStreamStopped(size_t stream) const;
    /// Marks build stream `stream` stopped and returns whether it was stopped already.
    bool stopStream(size_t stream);
    /// Whether a block came with the limits of the join to check.
    bool checksJoinSizeLimits() const;
    /// The keys that the tables would hold after the next round: the keys of the tables, or the estimate of the last refresh if
    /// blocks wait and it is larger.
    size_t getKeyCountEstimate() const;
    /// What the next round would reserve, its arenas included, as the last refresh estimated it. With `OR`, each clause table is
    /// planned for its own keys and the waiting rows, see `refreshEstimate`. Zero while no block waits.
    size_t getNextRoundBytes() const;
    /// `getTotalByteCount` without its debug check, which walks the block lists and races with the threads that add to them.
    size_t getRawByteCount() const;
    /// Inserts the blocks that wait in one unchecked round on this thread, for a join that no last round finishes.
    void insertWaitingBlocks();
    /// Adds and inserts one block of `StorageJoin`, so that its readers see the rows. Call with exclusive access to the join. A
    /// `break` limit that an earlier call reached does not stop it. After a throw the rows inserted before it stay, and no block
    /// waits for the next call.
    void insertStorageJoinBlock(const Block & block);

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
        /// What the holder counts in `RightTableData::budget`: nothing for the null map of a stored column, which its block
        /// counts.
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
    using StoredBlocksList = std::list<StoredBlock>;

    enum class RowStoreState : uint8_t
    {
        Disabled,
        Enabled,
        Initialized,
    };

    /// The lists of one build stream. Its new blocks go to the end of `columns` under the shared lock of `DelayedBuild`, and the
    /// rounds erase the blocks they drop from it. `onBuildPhaseFinish` splices them into the lists of the first build stream.
    struct BuildStreamData
    {
        StoredBlocksList columns;
        NullmapList nullmaps;
    };

    struct RightTableData
    {
        explicit RightTableData(const HashJoinBuildLayout & layout);

        /// Releases what the join holds of `budget`. Frees a large table on a thread pool, see the definition.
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
        /// The position in the right header of the build of each column of `sample_block`.
        VectorWithMemoryTracking<size_t> saved_columns_positions;
        /// Track index of "right" table columns in columns list or row store.
        ColumnAccessIndexes column_access_indexes;

        /// `StorageJoin` has one build stream.
        std::vector<BuildStreamData> build_streams;

        /// Resolves RowRef::block_no to the stored block.
        StoredColumnsIndexPtr stored_columns_index = std::make_shared<StoredColumnsIndex>();

        std::atomic<size_t> allocated_size = 0;
        std::atomic<size_t> nullmaps_allocated_size = 0;
        /// Number of rows of right table to join
        std::atomic<size_t> rows_to_join = 0;
        /// A running total: summing the buckets would read what other build threads are mutating.
        /// `bucket_bytes` accumulates deltas, so a post-build step that swaps maps must recompute it.
        std::atomic<size_t> bucket_bytes = 0;
        /// What the stored blocks that wait for their insert keep beyond their columns, see `HashJoin::hasBuildSteps`.
        std::atomic<size_t> waiting_bytes = 0;

        /// `allocated_size + nullmaps_allocated_size + bucket_bytes + waiting_bytes` in one atomic: summing them while build
        /// threads update them can under-count `max_bytes_in_join`. Size-limit checks and `peak_build_bytes` read only this.
        std::atomic<size_t> total_bytes = 0;

        /// Holds `total_bytes` except `nullmaps_allocated_size`, the `NullMapHolder::budget_bytes` of each null map, the pools
        /// below, and the bytes of the blocks that `HashJoin::takeStoredBlock` took until they are released.
        JoinSpillBudgetPtr budget = std::make_shared<JoinSpillBudget>(JoinSpillBudget::unlimited);

        /// Acquired from `budget` by a round, see `HashJoin::openRound`, and not yet in `total_bytes`. Only a round that checks the
        /// budget fills `arena_reserve`. The inserts of the round take the growth of the buffers out of `table_reserve`, the
        /// growth of the arenas out of `arena_reserve`, and the merged null maps of several `Nullable` keys out of
        /// `merged_null_map_reserve`, see `HashJoin::mergesKeyNullMaps`, before they acquire more. The end of the round releases
        /// these three, see `releaseUnconsumedReserves`. `flag_bytes` holds what the rounds plan for the used flags and for the
        /// masks of the rows that the `ON` condition filters out, until the maps are released. The inserts take the masks out of it.
        std::atomic<size_t> table_reserve = 0;
        std::atomic<size_t> arena_reserve = 0;
        std::atomic<size_t> merged_null_map_reserve = 0;
        std::atomic<size_t> flag_bytes = 0;

        /// Add `total_bytes` first so a concurrent size-limit check cannot under-count.
        void addBytes(std::atomic<size_t> & part, size_t n)
        {
            budget->acquireUnchecked(n);
            addChargedBytes(part, n);
        }

        /// Like `addBytes`, for `n` bytes that the caller has acquired from `budget`.
        void addChargedBytes(std::atomic<size_t> & part, size_t n)
        {
            total_bytes.fetch_add(n, std::memory_order_relaxed);
            part.fetch_add(n, std::memory_order_relaxed);
        }

        void subBytes(std::atomic<size_t> & part, size_t n)
        {
            subChargedBytes(part, n);
            budget->release(n);
        }

        /// Like `subBytes`, but the caller keeps the charge of the `n` bytes in `budget` and releases it later.
        void subChargedBytes(std::atomic<size_t> & part, size_t n)
        {
            part.fetch_sub(n, std::memory_order_relaxed);
            total_bytes.fetch_sub(n, std::memory_order_relaxed);
        }

        /// Call while no other thread changes `part`.
        void setBytes(std::atomic<size_t> & part, size_t n)
        {
            const size_t old = part.load(std::memory_order_relaxed);
            if (n >= old)
                addBytes(part, n - old);
            else
                subBytes(part, old - n);
        }

        /// Like `addBytes`, but takes what it can of the `n` bytes out of `pool` before it acquires the rest.
        void addPooledBytes(std::atomic<size_t> & part, std::atomic<size_t> & pool, size_t n);

        /// Releases what is left in `table_reserve`, `arena_reserve` and `merged_null_map_reserve`. Call while no insert runs.
        void releaseUnconsumedReserves();

        /// What the join holds of `budget`, without the blocks that `HashJoin::takeStoredBlock` took. Call while no round inserts.
        size_t budgetBytes() const;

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
        storage_join_lock = std::move(rwlock_holder);
    }

    /// `build_positions[i]` is the position in the right header of `join` of column `i` of the right header of this join.
    void reuseJoinedData(const HashJoin & join, const VectorWithMemoryTracking<size_t> & build_positions);

    RightTableDataPtr getJoinedData() const { return data; }
    /// The blocks have the layout and the nullability of the right header.
    BlocksList releaseJoinedBlocks();
    /// Frees the maps and releases what the spill budget holds for them. The waiting blocks leave the counts and stay stored.
    /// Call while no build step or round runs.
    void releaseJoinMaps();

    struct TakenStoredBlock
    {
        const HashJoin * source = nullptr;
        StoredBlocksList node;
        /// Releases the block's charge to the spill budget.
        scope_guard budget_charge;

        explicit operator bool() const { return !node.empty(); }
        /// The block has the layout of `savedBlockSample`.
        Block materialize() { return source->materializeTakenBlock(node); }
        /// The block has the layout and the nullability of the right header.
        Block materializeRightBlock() { return source->materializeTakenRightBlock(node); }
    };

    /// Takes the next block and its budget charge from `next_stream` onward. Call serially after `releaseJoinMaps`.
    TakenStoredBlock takeStoredBlock(size_t & next_stream);

    /// Modify right block (update structure according to sample block) to save it in block list.
    /// `saved_columns_positions[i]` is the position in `block` of column `i` of `saved_block_sample_`.
    static Block prepareRightBlock(
        const Block & block, const Block & saved_block_sample_, const VectorWithMemoryTracking<size_t> & saved_columns_positions);

    const Block & savedBlockSample() const { return data->sample_block; }
    /// The position in `savedBlockSample` of a column of the right header.
    size_t getSavedPosition(size_t right_position) const;
    /// The position in the right header of each column of `savedBlockSample`.
    const VectorWithMemoryTracking<size_t> & savedColumnsPositions() const { return data->saved_columns_positions; }


    bool isUsed(UInt32 block_no, size_t row_idx) const;

    void debugKeys() const;

    /// Shrinks every stored block. Only `StorageJoin` calls it.
    void shrinkStoredBlocksToFit();

    void setMaxJoinedBlockRows(size_t value) { max_joined_block_rows = value; }
    void setMaxJoinedBlockBytes(size_t value) { max_joined_block_bytes = value; }

    void materializeColumnsFromLeftBlock(Block & block) const;

    bool enableLazyColumnsReplication() const { return enable_lazy_columns_replication; }
    bool enableSoftwarePrefetch() const { return enable_prefetch; }

    void setEnableLazyColumnsIndexing(bool value) override { enable_lazy_columns_indexing = value; }

    static bool canRemoveColumnsFromLeftBlock(const JoinParameters & parameters);

private:
    friend class NotJoinedHash;
    friend class JoinSource;

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
    friend class HashJoinMethods;

    /// Materializes the first block of `taken` and removes it from the list.
    Block materializeTakenBlock(StoredBlocksList & taken) const;
    Block materializeTakenRightBlock(StoredBlocksList & taken) const;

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

    /// This join was created from StorageJoin and it is already filled.
    bool from_storage_join = false;

    const HashJoinClauses clauses;

    bool allow_reordering = false;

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
    /// `mergesKeyNullMaps` of the only clause. False with several clauses, whose per-row used flags need no null map.
    bool merges_key_null_maps = false;
    /// The positions in `right_sample_block` of the columns of `right_table_keys` and of `sample_block_with_columns_to_add`.
    VectorWithMemoryTracking<size_t> right_table_keys_positions;
    VectorWithMemoryTracking<size_t> columns_to_add_positions;
    /// The position in the saved sample of each column of `right_sample_block` that the data saves.
    VectorWithMemoryTracking<std::optional<size_t>> saved_positions;
    /// The positions in the saved sample of the columns of `sample_block_with_columns_to_add`.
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
    std::atomic<Int64> memory_usage_before_adding_blocks = 0;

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
    /// If set HashJoin instance is not available for modification (addBlockToJoin)
    TableLockHolder storage_join_lock = nullptr;

    void recomputeBucketBytes();

    void initRightBlockStructure(Block & saved_block_sample, VectorWithMemoryTracking<size_t> & saved_columns_positions);
    AddBlockResult addBlockToJoinImpl(
        const Block & source_block, JoinBuildContext context, SpillCheck spill_check, bool is_saved_block);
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
    /// The same for every column of `right_sample_block`. The join saves all of them.
    VectorWithMemoryTracking<size_t> getSavedPositionsOfRightHeader() const;
    /// A block of the right header from the columns of a stored block.
    /// `positions[i]` is the position in the stored block of column `i` of the right header.
    Block restoreRightBlock(
        const Block & saved_sample, const Columns & saved_columns, const VectorWithMemoryTracking<size_t> & positions) const;
    /// Compares the keys of `left_block` with the keys of the right header, and checks the conditions of the two sides.
    void checkTypesOfClauseColumns(const Block & left_block, bool check_conditions) const;

    class ContinuationResult;

    bool preferUseMapsAll() const;

    bool canUseSetMaps() const;

public:
    bool mustKeepRightBlocks() const;

    /// Called by the algorithm that wraps this join, before it feeds it anything, when it may take
    /// the right blocks back out with `releaseJoinedBlocks`. Off by default: a join nobody wraps
    /// keeps no block a set map does not need, and whether some algorithm merely appears in
    /// `join_algorithm` says nothing about what was instantiated.
    void keepRightBlocksForAnotherAlgorithm() { right_blocks_may_be_taken = true; }

    /// Called by an algorithm that checks this join against `getNextRoundBytes`, before it feeds it anything. A one-bucket map
    /// then keeps the planned tables that this estimate counts, instead of taking the larger size it would grow to.
    void keepPlannedTableSize() { keeps_planned_table_size = true; }

    /// Called once that algorithm can no longer take them - it has settled on this join. A join that
    /// stores only the keys reads nothing from them, so they can go.
    void dropRightBlocksKeptForAnotherAlgorithm();

    void setSpillThreshold(size_t max_bytes_before_external_join) { data->growth_budget.setSpillThreshold(max_bytes_before_external_join); }

private:
    struct WaitingBlock;
    enum class BlockState : uint8_t;
    struct DelayedBuild;
    struct BuildRound;

    /// The stored blocks that wait for a round, and the rounds. A `StorageJoin` clone that reuses the data of another join
    /// never builds, so its state stays empty.
    const std::unique_ptr<DelayedBuild> delayed;

    /// Whether `columns` holds a nullable column whose null map is `null_map`.
    static bool containsNullMap(const Columns & columns, const IColumn * null_map);
    /// Whether several of the right keys of the only clause are `Nullable` columns, so that `extractNestedColumnsAndNullMap` merges
    /// their null maps into a new column of one byte per row. No stored column holds it, and the store of the block does not count it.
    /// The constructor keeps it in `merges_key_null_maps`.
    bool mergesKeyNullMaps() const;
    /// Inserts the rows of a stored block into the tables, with the arena, the used flags and the null maps of build
    /// stream `stream`. Returns `Unreferenced` if nothing refers to the block after the last table, so that it can go, and
    /// `PartlyInserted` if an insert stopped at a bucket that must not grow or because the spill budget refused the growth of
    /// its arena, see `BuildResult::capacity_limit_reached`: then the tables may hold some, all or none of its rows, and the
    /// tables after that one are left as they are.
    BlockState insertStoredBlock(const WaitingBlock & waiting, size_t stream, bool check_spill_budget);
    /// Whether the stored blocks must shrink, with `total_bytes_in_join` in the join.
    bool shouldShrinkStoredBlocks(size_t total_bytes_in_join) const;
    /// Sets `shrink_blocks`, and logs the start of the shrink if it was not set yet.
    void startShrinkingStoredBlocks(size_t total_bytes_in_join);
    void logShrinkingStoredBlocks(size_t total_bytes_in_join, Int64 current_memory_usage) const;
    /// Replaces the columns of `stored_block` with copies that fit their rows, but keeps the null maps of the nullable columns.
    void shrinkStoredBlock(StoredBlock & stored_block);
    /// The bytes of the spill budget that one insert holds for the growth of its arena: taken from
    /// `RightTableData::arena_reserve`, and acquired.
    struct ArenaReservation
    {
        size_t from_reserve = 0;
        size_t acquired = 0;
    };
    /// Makes `reservation` at least `bytes`. Returns false if the spill budget has no room.
    bool reserveArenaBytes(ArenaReservation & reservation, size_t bytes);
    /// Counts the `grown` bytes of the arena, out of `reservation` first, and frees the rest of `reservation`.
    void settleArenaBytes(const ArenaReservation & reservation, size_t grown);
    /// Erases a stored block that nothing refers to from the list of `build_stream`, and its bytes from the counts.
    /// `joined`: its rows took part in the join.
    void dropStoredBlock(BuildStreamData & build_stream, StoredBlocksList::iterator stored, bool joined = true);

    /// Merges the sketches of the build streams and publishes the estimate. Only one thread runs it at a time: a store that
    /// claimed `DelayedBuild::refreshing`, or `openRound`, which runs while no block is stored.
    void refreshEstimate();
    /// Looks the keys of all `join_mask.getSize()` rows of the block up in the tables with the key search of the probe, and returns
    /// how many rows the insert would take with a key that the tables do not hold. Sets `(*new_key_rows)[row]` to whether `row` is
    /// such a row, if given. `words` is a buffer for the match words. Only for a join that drops blocks, while no insert runs.
    size_t findNewKeyRows(
        const ColumnRawPtrs & key_columns,
        std::optional<NullMapView> null_map,
        const JoinCommon::JoinMask & join_mask,
        PaddedPODArray<UInt64> & words,
        IColumn::Filter * new_key_rows) const;
    /// Whether the join may run the known-key filter, see `DelayedBuild::known_key_filter_period`.
    bool canFilterKnownKeys() const;
    /// Turns the known-key filter on or off for `rows` seen rows that brought `new_keys` new keys, while the tables hold
    /// `table_share` of the keys seen.
    void setKnownKeyFilter(size_t rows, size_t new_keys, double table_share);
    /// The decision of the refresh, from the estimate `keys` of the sketches over `sketched_rows` rows.
    void refreshKnownKeyFilter(size_t keys, size_t sketched_rows);
    /// Keeps only the rows of `block` that the insert would take with a key that the tables do not hold, while the known-key
    /// filter is on for build stream `stream`. `key_columns` are the prepared key columns of the block, `condition_position` is the
    /// position in it of the right condition of the clause. Returns false, with `block` unchanged, if no row would be left: then
    /// it counts the rows as dropped. Only for a join that drops blocks, and not `RIGHT` or `FULL`.
    bool dropRowsOfKnownKeys(Block & block, const Columns & key_columns, std::optional<size_t> condition_position, size_t stream);
    void countRowsDroppedBeforeStore(size_t rows);

    /// The tables a round sizes for `keys` keys, and what it acquires from the spill budget.
    struct RoundPlan
    {
        /// The cells of each bucket; zero for a map that has all its cells.
        size_t bucket_cells = 0;
        /// Whether the buckets take the Robin Hood mode: for their size, see `HashJoinTable::robinHoodBucket`, or to fit in the
        /// spill budget or the memory of the query, see `planWithSmallerBuckets`.
        bool robin_hood = false;
        /// The growth of the buffers of the table, beyond `RightTableData::table_reserve`.
        size_t table_bytes_increase = 0;
        /// The cell-indexed used flags of the table after the round, zero for a join without them.
        size_t total_cell_flags_bytes = 0;
        /// A merged null map for each waiting block, see `RightTableData::merged_null_map_reserve`, zero for a join without them.
        size_t merged_null_map_bytes = 0;
        /// `table_bytes_increase`, `merged_null_map_bytes`, and the growth of the used flags and the masks of the rows that the
        /// `ON` condition filters out, see `RightTableData::flag_bytes`.
        size_t reserved_bytes = 0;
        /// The old buffers that the inserts hold while they resize a bucket, see `withOldBuffers`.
        size_t transient_bytes = 0;
        /// The growth of the arenas: the row-list nodes of the repeated keys of `MapsAll` and the copies of new string keys. The
        /// inserts of a round that checks the spill budget take it before they reserve more, see `reserveArenaBytes`.
        size_t arena_bytes = 0;

        [[nodiscard]] size_t bytes() const;
    };
    /// The plan of a round of the waiting blocks. A bucket takes at least `min_bucket_cells` cells, and at most
    /// `bucket_cells_limit` if it is set. Call while no round inserts: it reads the table as it is.
    RoundPlan planRound(size_t keys, size_t bucket_cells_limit = 0, size_t min_bucket_cells = 0) const;
    /// The plan one table size smaller, if the keys fill it to at most the limit at which an insert grows a bucket. That limit is
    /// higher in the Robin Hood mode, which the plan takes only if the keys need it and the table allows it on memory pressure.
    std::optional<RoundPlan> planWithSmallerBuckets(size_t keys, const RoundPlan & plan) const;
    /// The plan with the bucket size that a bucket with the share of the keys grows to, see `HashJoinTable::grownBucketCells`,
    /// if that size is larger and, for a two-level map, the tables of `plan` fit in the L2 cache.
    std::optional<RoundPlan> planWithLargerBuckets(size_t keys, const RoundPlan & plan) const;
    /// Adds to `plan` the old buffers that `workers` inserts hold at once while they resize a bucket that holds keys. If
    /// `grows_with_keys`, the buckets grow to the size of `plan` as the keys come, see `HashJoinTable::leaveRoundUnsized`.
    RoundPlan withOldBuffers(RoundPlan plan, size_t workers, bool grows_with_keys = false) const;
    /// The used flags of a join with a flag per cell, for a table of `cells` cells. Zero for any other join.
    size_t cellFlagsBytes(size_t cells) const;
    /// Acquires from the spill budget the used flags of the table as it is, unchecked unless `checked` and the budget is limited.
    /// Returns false if the budget or the memory that the query has left has no room for them.
    bool tryReserveCellFlags(bool checked);

    /// Whether the maps keep no reference to a block that brings no new key, so that a round drops it. Only such maps run the
    /// repeated rounds that no store requested.
    bool canRunRepeatedRounds() const;
    /// Whether a repeated round is due: the streams store, the build has not stopped, and no round was refused. Then a round
    /// that a store requested is due; any other only for `canRunRepeatedRounds`, when enough rows wait for the estimated keys
    /// and fewer than half of the streams have finished their input. Takes no lock, so `maybeRunRepeatedRound` checks it
    /// before its claim and again under the exclusive lock of `DelayedBuild`.
    bool repeatedRoundDue() const;
    /// Called by build stream `stream` after it stores a block, without the lock of `DelayedBuild`. Inserts the waiting blocks
    /// of every stream when a round is due, see `repeatedRoundDue`. If another stream runs a round, helps it instead, see
    /// `helpRepeatedRounds`. With `SpillCheck::RefuseIfNoRoom` the round checks a limited spill budget, see `openRound`.
    void maybeRunRepeatedRound(size_t stream, SpillCheck spill_check);
    /// Inserts the waiting blocks of every stream in a repeated round, as build stream `stream`, see `openRound` for `checked`.
    /// With `publish`, the other streams help a round of several workers, see `helpRepeatedRounds`. Call under the exclusive
    /// lock of `DelayedBuild`, and with `publish` with `DelayedBuild::round_running` claimed.
    void runRepeatedRound(size_t stream, bool checked, bool publish);
    /// While a repeated round runs, inserts blocks of each published round once, as stream `stream`, and waits between them.
    /// Returns when no round runs. Call without the lock of `DelayedBuild`, which the stream that runs the round holds.
    void helpRepeatedRounds(size_t stream);
    /// Moves the waiting blocks of every build stream into a new round. Call under the exclusive lock of `DelayedBuild`.
    std::unique_ptr<BuildRound> takeWaitingBlocks();
    /// Moves the blocks of `round` from index `from` on back to the waiting blocks of their streams, in the order they came,
    /// and counts them as waiting again. Call when a round throws, while no other worker inserts its blocks.
    void giveBackBlocks(BuildRound & round, size_t from);
    /// Sizes the tables under the exclusive lock of `DelayedBuild`. A nonempty checked round needs room for its plan in the
    /// spill budget and query memory, and workload approval when applicable. An empty round needs only the outstanding cell flags.
    /// An unchecked round charges tables, flags and null maps up front. Inserts account for arena growth afterwards.
    /// Checked buckets may grow when the round leaves them unsized to check `max_bytes_in_join`. On refusal, sets
    /// `DelayedBuild::round_refused` and returns false before insertion. A planning exception returns the blocks to their streams.
    bool openRound(BuildRound & round, bool checked, bool refusal_frees_memory = true);
    /// Lets the still empty table hold each combination of integer keys as one `UInt64`, if the value ranges of the stored right
    /// keys allow it. Only for the last round: a later block could hold a key outside of the ranges.
    void tryPackIntegerKeys();
    /// Inserts blocks of `round` with the arena, the used flags and the null maps of build stream `stream`, until none is left,
    /// the build steps are cancelled, or a checked round finds no room for a block, see `DelayedBuild::round_refused`. On a
    /// throw, a round with one worker gives back the blocks it did not begin to insert. Several streams may call it for one round
    /// at the same time.
    void insertRoundBlocks(BuildRound & round, size_t stream);
    /// Shrinks the kept blocks of this round and earlier rounds that still need it.
    void shrinkKeptBlocks(const BuildRound & round);
    /// Erases the blocks that `round` left with no reference from the lists of their streams. The blocks it did not insert
    /// whole stay stored, and it returns their number. Releases what the round reserved in the workload, and what the inserts
    /// left of the reserves of the round, see `RightTableData::releaseUnconsumedReserves`. Only a `repeated` round, not the last
    /// one, readies the lookups of `findNewKeyRows` and sets the known-key filter. Counts the round in
    /// `DelayedBuild::rounds_closed`. Call under the exclusive lock of `DelayedBuild`, after the inserts of the round.
    size_t closeRound(BuildRound & round, bool repeated);
    /// Checks `max_rows_in_join` and `max_bytes_in_join` after `closeRound` returned `not_reached` for `round`, if the join
    /// checks its limits and the round inserted all its blocks. Before the check, shrinks the stored blocks if they must shrink,
    /// see `shouldShrinkStoredBlocks`. A `throw` limit throws; a `break` limit sets `DelayedBuild::limit_reached` and, with
    /// `limit_stops_each_stream`, see `setSpillBudget`, also stops the streams of the blocks of `round`. Call under the exclusive
    /// lock of `DelayedBuild`.
    void checkSizeLimitsAfterRound(const BuildRound & round, size_t not_reached);
    /// Takes the waiting blocks of build stream `stream` out of the counts. Call while no build step or round runs.
    void clearWaitingBlocks(size_t stream);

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

    void validateAdditionalFilterExpression(std::shared_ptr<ExpressionActions> additional_filter_expression);
    bool needUsedFlagsForPerRightTableRow() const;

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
