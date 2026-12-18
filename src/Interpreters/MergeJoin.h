#pragma once

#include <limits>
#include <optional>

#include <Core/Block.h>
#include <Core/SortDescription.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/SortedBlocksWriter.h>
#include <QueryPipeline/SizeLimits.h>
#include <Common/CacheBase.h>
#include <Common/PODArray.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class TableJoin;
class MergeJoinCursor;
struct MergeJoinEqualRange;
class RowBitmaps;
class ExpressionActions;
enum class JoinTableSide : uint8_t;

namespace JoinStuff
{
class JoinUsedFlags;
}

class MergeJoin : public IJoin
{
public:
    static constexpr Int32 nulls_direction = -1;

    /// `size_limits_override` replaces the `max_rows_in_join` / `max_bytes_in_join` limits of the
    /// TableJoin.
    MergeJoin(std::shared_ptr<TableJoin> table_join_, SharedHeader right_sample_block, std::optional<SizeLimits> size_limits_override = {});

    /// State of the order-preserving probe of one left block (`keep_left_block_order` mode).
    /// Filled by `matchInOrder`, drained by `emitInOrder`, and carried across continuation
    /// chunks inside `NotProcessed`.
    struct OrderedProbeState
    {
        /// `right_block` of a range gathered into `gathered_right_columns`: `right_start` then
        /// indexes the gathered storage instead of a right block. SIZE_MAX blocks cannot exist,
        /// so the sentinel needs no reserved-value checks.
        static constexpr size_t gathered_block = std::numeric_limits<size_t>::max();

        /// `row_groups` value of a left row without matches. Group ids are bounded by the rows
        /// of one block, so the sentinel is unreachable.
        static constexpr size_t no_group = std::numeric_limits<size_t>::max();

        struct RightRange
        {
            size_t right_block;
            size_t right_start;
            size_t right_length;
        };

        /// Match lists shared by groups of left rows. All rows of one sorted equal-key span
        /// match the same right ranges, so they share one list instead of each row holding a
        /// copy - a per-row layout would make L equal-key rows matching ranges in B right blocks
        /// allocate L * B entries before any output is emitted, while this one stays linear in
        /// the input sizes. Group g matches `ranges[group_offsets[g] .. group_offsets[g + 1])`,
        /// ordered by right block and right row; the original left row r belongs to the group
        /// `row_groups[r]` (`no_group` when the row has no matches).
        std::vector<RightRange> ranges;
        std::vector<size_t> group_offsets;
        std::vector<size_t> row_groups;

        /// When the right side is on disk, `matchInOrder` copies the matched right rows out of
        /// every block while it is loaded for the matching anyway (within the memory budget), so
        /// `emitInOrder` does not have to load right blocks at all - the emission order follows
        /// the original left rows, whose matches can hop between blocks arbitrarily. Holds the
        /// `right_columns_to_add` columns of the gathered rows, referenced by the ranges with
        /// `right_block == gathered_block`. Gathering is a storage optimization only: ranges
        /// that stay block-referenced (past the budget) are emitted through the block cache at
        /// exactly the same output positions.
        Columns gathered_right_columns;

        /// The fields below are used only with a mixed JOIN ON condition. Then the ranges are
        /// only candidates (the rows are equal by the keys), and `emitInOrderWithMixedCondition`
        /// evaluates the condition on them. For this, `gathered_right_columns` also holds the
        /// right columns that the condition reads, after the `right_columns_to_add` columns.

        /// INNER ANY: the claim-once flag (in `inner_any_used_flags`) of the key of each group.
        struct KeyClaim
        {
            UInt32 right_block;
            size_t right_row;
        };
        VectorWithMemoryTracking<KeyClaim> group_claims;

        /// The position of each range in the sorted right blocks, which a gathered range does
        /// not keep. Filled only when the used right rows are collected (`used_rows_bitmap`).
        struct RangeOrigin
        {
            size_t right_block;
            size_t right_start;
            size_t right_block_rows;
        };
        VectorWithMemoryTracking<RangeOrigin> range_origins;

        /// Continuation: whether the row `next_row` already has a pair that passes the condition.
        bool row_matched = false;

        /// Continuation position: the next output row is the original left row `next_row` paired
        /// with `ranges[next_range]` at `range_offset`.
        size_t next_row = 0;
        size_t next_range = 0;
        size_t range_offset = 0;
    };

    /// One bit per row of the sorted left block, set when the row has already produced at least
    /// one result row. A padded word array with manual bit access, the same construct as
    /// `IEJoinTransform::bit_array`.
    struct LeftMatchedBitmap
    {
        PaddedPODArray<UInt64> words;

        [[nodiscard]] bool empty() const { return words.empty(); }
        void reset(size_t rows) { words.resize_fill((rows + 63) / 64); }
        [[nodiscard]] bool test(size_t pos) const { return (words[pos / 64] >> (pos % 64)) & 1; }
        void set(size_t pos) { words[pos / 64] |= UInt64(1) << (pos % 64); }

        /// Sets the bit. Returns true when the bit was not set before (a transition).
        bool setOnce(size_t pos)
        {
            UInt64 & word = words[pos / 64];
            const UInt64 mask = UInt64(1) << (pos % 64);
            const bool was_unset = !(word & mask);
            word |= mask;
            return was_unset;
        }
    };

    /// INNER ANY with a mixed JOIN ON condition: the claim-once flag (in `inner_any_used_flags`)
    /// of the key of the equal-key run that starts at the row `left_start` of the sorted left
    /// block. The flag is the one of the globally first right row of the key.
    struct AnyInnerClaim
    {
        size_t left_start = std::numeric_limits<size_t>::max();
        UInt32 right_block = 0;
        size_t right_row = 0;
    };

    struct NotProcessed
    {
        Block block;
        size_t left_position{};
        size_t left_key_tail{};
        size_t right_position{};
        size_t right_block{};
        /// With a mixed JOIN ON condition: whether a row of the sorted left block has already
        /// produced at least one result row. Carried across continuations of the same block.
        LeftMatchedBitmap left_row_matched{};
        /// Set only by the order-preserving probe.
        std::shared_ptr<OrderedProbeState> ordered_state{};

        [[nodiscard]] bool empty() const { return block.empty(); }
    };

    std::string getName() const override { return "PartialMergeJoin"; }

    std::string getAlgorithm() const override { return toString(JoinAlgorithm::PARTIAL_MERGE); }
    /// The classic probe re-sorts left blocks by the join key (once per right block), so it does
    /// not preserve the left stream's original order. The order-preserving probe
    /// (`keep_left_block_order`) matches on a sorted copy of the keys and emits the output in
    /// the original row order instead.
    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;
    void checkTypesOfKeys(const Block & block) const override;
    JoinResultPtr joinBlock(Block block) override;
    void joinBlock(Block & block, std::optional<MergeJoin::NotProcessed> & not_processed);

    void setTotals(const Block &) override;

    bool hasPostBuildPhase() const override { return true; }
    void runPostBuildPhase() override;

    size_t getTotalRowCount() const override { return right_blocks.row_count; }
    size_t getTotalByteCount() const override { return right_blocks.bytes; }
    /// Has to be called only after `runPostBuildPhase`
    bool alwaysReturnsEmptySet() const override;

    IBlocksStreamPtr getNonJoinedBlocks(const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size) const override;

    StepAnalysisReport getAnalysisReport() const override;

    /// Called by `SpillingHashJoin` before draining the collected right blocks into this join:
    /// the data already exceeds the external-join threshold, so the right side goes to disk right
    /// away instead of waiting for the size limits to trip.
    void spillRightBlocksToDisk();

    static bool isSupported(const std::shared_ptr<TableJoin> & table_join);
    static bool isSupported(JoinKind kind, JoinStrictness strictness);

private:
    friend class NotJoinedMerge;

    struct RightBlockInfo
    {
        std::shared_ptr<Block> block;
        size_t block_number;
        size_t & skip;
        RowBitmaps * bitmaps;
        std::unique_ptr<std::vector<bool>> used_bitmap;

        RightBlockInfo(std::shared_ptr<Block> block_, size_t block_number, size_t & skip_, RowBitmaps * bitmaps);
        ~RightBlockInfo(); /// apply used bitmap
        void setUsed(size_t start, size_t length);
    };

    /// There're two size limits for right-hand table: max_rows_in_join, max_bytes_in_join.
    /// max_bytes is preferred. If it isn't set we approximate it as (max_rows * bytes/row).
    struct BlockByteWeight
    {
        size_t operator()(const Block & block) const { return block.bytes(); }
    };

    using Cache = CacheBase<size_t, Block, std::hash<size_t>, BlockByteWeight>;

    mutable SharedMutex rwlock;
    std::shared_ptr<TableJoin> table_join;
    SizeLimits size_limits;
    SortDescription left_sort_description;
    SortDescription right_sort_description;
    SortDescription left_merge_description;
    SortDescription right_merge_description;
    Block right_sample_block;
    Block right_table_keys;
    /// Columns from right side of join, both key and additional
    Block right_columns_to_add;
    SortedBlocksWriter::Blocks right_blocks;

    Names key_names_right;
    Names key_names_left;

    /// Additional conditions for rows to join from JOIN ON section.
    /// Only rows where conditions are met can be joined.
    String mask_column_name_left;
    String mask_column_name_right;

    /// Non-equi condition from JOIN ON that uses columns of both tables (e.g. `t1.x < t2.y`).
    /// It is evaluated on candidate pairs that matched the equality keys; only pairs where it is
    /// true are joined.
    std::shared_ptr<const ExpressionActions> mixed_join_expression;

    /// A source column of `mixed_join_expression`: its name, type and the side to take it from.
    struct MixedConditionColumn
    {
        String name;
        DataTypePtr type;
        bool from_right;
        /// For a right column: its position in `mixed_condition_right_columns`.
        size_t right_position = 0;
    };
    std::vector<MixedConditionColumn> mixed_condition_columns;

    /// The right columns that `mixed_join_expression` reads, with the types of the stored right
    /// blocks. The order-preserving probe gathers them together with `right_columns_to_add`.
    Block mixed_condition_right_columns;

    Blocks min_max_right_blocks;
    std::shared_ptr<SortedBlocksBuffer> left_blocks_buffer;
    std::shared_ptr<RowBitmaps> used_rows_bitmap;
    /// INNER ANY must emit one row per KEY, not one row per matching left row - the semantics
    /// `HashJoin` implements with a claim-once flag per hash-table entry. Here the claim target
    /// is the key's globally first right row (every probe scans the sorted right blocks in order,
    /// so all probes resolve one key to the same block and row): per-row atomic flags over the
    /// final sorted right blocks, shared by all probe streams, one byte per right row. Allocated
    /// by `runPostBuildPhase` only for INNER ANY; null otherwise.
    std::shared_ptr<JoinStuff::JoinUsedFlags> inner_any_used_flags;
    /// Row counts of the final sorted right blocks, recorded while they stream through the merge
    /// (only for INNER ANY): the spilled blocks are not loaded again before the probe, so this is
    /// the only place their sizes are visible for sizing `inner_any_used_flags`.
    std::vector<size_t> right_blocks_row_counts;
    mutable std::unique_ptr<Cache> cached_right_blocks;
    /// Byte cap of the per-left-block gather buffer of the order-preserving probe, set by
    /// `mergeFlushedRightBlocks` to half of the probe memory limit (whose full value sizes
    /// `cached_right_blocks`). A hard bound: every match run is measured before it is copied,
    /// and a run that would cross the cap stops the gathering (the spilled right blocks are
    /// row-capped, so a block-granular check could overshoot by one arbitrarily wide block).
    /// Each probe stream has its own buffer, so the peak is one cap of shrunk data per
    /// stream - transiently about twice that while the gathered columns grow.
    size_t gather_max_bytes = 0;
    std::vector<std::shared_ptr<Block>> loaded_right_blocks;
    std::unique_ptr<SortedBlocksWriter> disk_writer;
    /// Set of files with sorted blocks
    SortedBlocksWriter::SortedFiles flushed_right_blocks;
    std::atomic<bool> is_in_memory{true};
    const bool is_any_join;
    const bool is_all_join;
    const bool is_semi_join;
    const bool is_inner;
    const bool is_left;
    const bool is_right;
    const bool is_full;
    /// Mirror of `HashJoin::canRemoveColumnsFromLeftBlock`: the join emits only the output left
    /// columns, matching the hash join's layout (and the plan's join output header) exactly -
    /// required for the `SpillingHashJoin` fallback, whose header the plan computes from the
    /// hash join. See `removeNonOutputLeftColumns`.
    const bool prune_left_columns;
    bool keep_left_block_order = false;
    const size_t max_joined_block_rows;
    /// Byte cap of one output chunk, honored by the order-preserving probe (the classic probe
    /// splits by rows only). The hash join it replaces under `SpillingHashJoin` honors it too.
    const size_t max_joined_block_bytes;
    const size_t max_rows_in_right_block;
    const size_t max_files_to_merge;

    /// Non-atomic is safe: the standalone build side is single threaded, and `SpillingHashJoin`
    /// serializes its drain into this join with `merge_join_insert_mutex` (which also provides
    /// the happens-before ordering for these counters).
    UInt64 build_sort_time_ns = 0;
    /// Written only by the post-build phase, which runs once.
    UInt64 right_spilled_compressed_bytes = 0;
    std::atomic<UInt64> probe_sort_time_ns{0};
    std::atomic<UInt64> total_left_rows{0};
    std::atomic<UInt64> matched_left_rows{0};

    Names lowcard_right_keys;

    LoggerPtr log;

    void changeLeftColumns(Block & block, MutableColumns && columns) const;
    void removeNonOutputLeftColumns(Block & block) const;
    void addRightColumns(Block & block, MutableColumns && columns);

    template <bool is_all>
    std::optional<NotProcessed> extraBlock(Block & processed, MutableColumns && left_columns, MutableColumns && right_columns,
                             size_t left_position, size_t left_key_tail, size_t right_position,
                             size_t right_block_number, LeftMatchedBitmap && left_row_matched);

    void mergeRightBlocks();

    template <bool in_memory>
    size_t rightBlocksCount() const;
    template <bool in_memory, bool is_all>
    void joinSortedBlock(Block & block, std::optional<NotProcessed> & not_processed);
    template <bool in_memory>
    std::shared_ptr<Block> loadRightBlock(size_t pos) const;

    std::shared_ptr<Block> getRightBlock(size_t pos) const
    {
        if (is_in_memory)
            return loadRightBlock<true>(pos);
        return loadRightBlock<false>(pos);
    }

    size_t getRightBlocksCount() const
    {
        if (is_in_memory)
            return rightBlocksCount<true>();
        return rightBlocksCount<false>();
    }

    void joinBlockInOrder(Block & block, std::optional<NotProcessed> & not_processed);
    std::shared_ptr<OrderedProbeState> matchInOrder(const Block & block);
    void emitInOrder(Block & block, const std::shared_ptr<OrderedProbeState> & state, std::optional<NotProcessed> & not_processed);
    void emitInOrderWithMixedCondition(Block & block, const std::shared_ptr<OrderedProbeState> & state, std::optional<NotProcessed> & not_processed);

    template <bool is_all> /// ALL or ANY
    bool leftJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                  MutableColumns & left_columns, MutableColumns & right_columns, size_t & left_key_tail, size_t & matched_rows,
                  LeftMatchedBitmap * left_row_matched);
    bool semiLeftJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                  MutableColumns & left_columns, MutableColumns & right_columns, size_t & left_key_tail, size_t & matched_rows,
                  LeftMatchedBitmap * left_row_matched, AnyInnerClaim & any_inner_claim);
    bool allInnerJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                  MutableColumns & left_columns, MutableColumns & right_columns, size_t & left_key_tail, size_t & matched_rows,
                  LeftMatchedBitmap * left_row_matched);

    /// Support for a mixed JOIN ON condition (`mixed_join_expression`).

    void validateMixedJoinExpression();

    /// Candidate pairs of the classic probe: the left rows [left_start, left_start + left_length)
    /// of the sorted left block with the right rows [right_start, right_start + right_length) of
    /// one right block. The rows are equal by the keys.
    struct MixedConditionRange
    {
        size_t left_start;
        size_t left_length;
        size_t right_start;
        size_t right_length;
        /// INNER ANY: the claim-once flag of the key of the range (see `AnyInnerClaim`).
        bool has_claim = false;
        UInt32 claim_block = 0;
        size_t claim_row = 0;

        [[nodiscard]] size_t rows() const { return left_length * right_length; }
    };

    /// The ranges of one right block whose candidate pairs wait for the evaluation of the
    /// condition. The condition is executed once for the whole batch, not once for each range:
    /// an execution has a fixed cost, and a range often has only a few pairs.
    struct MixedConditionBatch
    {
        MergeJoin & join;
        const Block & left_block;
        RightBlockInfo & right_block_info;
        const Columns & right_columns_to_add;
        MutableColumns & left_columns;
        MutableColumns & right_columns;
        LeftMatchedBitmap * left_row_matched;
        size_t & matched_rows;

        VectorWithMemoryTracking<MixedConditionRange> ranges;
        /// The number of candidate pairs in `ranges`.
        size_t rows = 0;

        void add(const MixedConditionRange & range);
        /// Evaluates the condition on the batch and emits the pairs that pass.
        void flush();
    };

    /// Evaluates the condition on the candidate pairs of the ranges. Returns a full UInt8 column
    /// of `rows` values: the pairs of the ranges one after another, each range in [right][left]
    /// order. NULL results become 0.
    ColumnPtr evaluateMixedJoinExpression(const Block & left_block, const Block & right_block,
                                          const VectorWithMemoryTracking<MixedConditionRange> & ranges, size_t rows) const;

    /// Executes the condition on its input columns, which hold `result_rows` candidate pairs.
    /// Returns a full UInt8 column: NULL results become 0.
    ColumnPtr executeMixedJoinExpression(ColumnsWithTypeAndName && inputs, size_t result_rows) const;

    /// ALL-strictness analog of joinEquals: adds the range to the batch, and so only its
    /// candidate pairs that pass the condition are emitted. The emission marks used right rows
    /// per row and sets bits of joined left rows in `left_row_matched` (if not null).
    /// `matched_rows` counts the left rows whose bit changes to 1: like the hash join, a left
    /// row counts as matched only when a pair passes the condition, and the bit transition
    /// removes double counting when an equal-key run spans right blocks.
    /// Returns false when the range was cut by `max_joined_block_size_rows` (same contract as
    /// joinEquals); the batch is flushed then.
    bool joinEqualsWithMixedCondition(MixedConditionBatch & batch, MergeJoinEqualRange & range) const;

    /// ANY/SEMI analog: adds the range to the batch. The emission finds the first passing pair
    /// for each left row of the range that has no passing pair yet (per `left_row_matched`),
    /// emits it, and marks the row. `matched_rows` counts the marked rows (each one is a bit
    /// transition). With `any_inner_claim` (INNER ANY) a pair is emitted only if it claims the
    /// key: one output row per key.
    void joinAnyWithMixedCondition(MixedConditionBatch & batch, const MergeJoinEqualRange & range,
                                   const AnyInnerClaim * any_inner_claim) const;

    /// The emission of one range of a batch. `mask` holds the results of the condition for
    /// the candidate pairs of the range, in [right][left] order.
    void emitEqualsWithMask(MixedConditionBatch & batch, const MixedConditionRange & range, const UInt8 * mask);
    void emitAnyWithMask(MixedConditionBatch & batch, const MixedConditionRange & range, const UInt8 * mask);

    Block modifyRightBlock(const Block & src_block) const;
    bool saveRightBlock(Block && block);

    void mergeInMemoryRightBlocks();
    void mergeFlushedRightBlocks();

    void initRightTableWriter();

    bool needConditionJoinColumn() const;
    void addConditionJoinColumn(Block & block, JoinTableSide block_side) const;
};

}
