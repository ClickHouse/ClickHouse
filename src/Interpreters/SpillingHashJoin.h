#pragma once

#include <atomic>
#include <mutex>
#include <optional>

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/SpillableAdapter.h>
#include <Common/SharedMutex.h>


namespace DB
{

class HashJoin;
class GraceHashJoin;
struct HashJoinBuildLayout;
class MergeJoin;

/// An IJoin wrapper that automatically switches to an external join to spill to disk when memory limits are exceeded.
/// The external join is GraceHashJoin, or MergeJoin (partial merge) when the query plan requires
/// the left stream's original row order (`keepLeftPipelineInOrder`): GraceHashJoin scatters left
/// rows into buckets by hash and returns them per bucket, while MergeJoin spills only the sorted
/// right side and streams every left block through exactly once, in order.
///
/// Blocks are fed into a HashJoin, possibly from multiple threads concurrently.
/// A SharedMutex protects the COLLECTING -> GRACE_HASH_JOIN / MERGE_JOIN transition: addBlockToJoin takes a shared lock, while
/// the switch, spill and beginNextBuildStep take an exclusive lock.
/// If the data exceeds max_bytes_before_external_join, the external join is created and the HashJoin build streams are converted via
/// addBlockToJoin calls possibly from multiple threads. Inserts into a MergeJoin target are serialized
/// by merge_join_insert_mutex, so its build stays single-threaded; GraceHashJoin inserts stay concurrent.
/// If all blocks fit in memory, the HashJoin is promoted to chosen_join with zero rework.
///
/// The HashJoin stores the right blocks and inserts them in rounds (see `IJoin::hasBuildSteps`), the last one after the right
/// input ends. The threshold is a byte budget that the HashJoin checks before it stores a block and before each round (see
/// `HashJoin::tryAddBlockToJoin` and `HashJoin::roundRefused`). When a block does not fit, this join switches and the block goes
/// to the external join. When a round does not fit, it stops and this join switches; the blocks that the round did not insert
/// stay stored for the conversion. After a switch at the end of the right input, the build steps convert the build streams.
///
/// While not pinned, hasDelayedBlocks returns true so that the pipeline includes the
/// delayed-block transforms needed by GraceHashJoin. When HashJoin is used,
/// isDelayedBlocksProcessingEnabled is false and the probe streams close those transforms after the build.
/// The read-in-order-through-join optimisation in optimizeReadInOrder.cpp asks
/// canPreserveLeftBlockOrder first and, if the in-order plan is chosen, pins this join with
/// keepLeftPipelineInOrder: from then on the spill fallback is MergeJoin, no delayed-block
/// transforms are added, and the output keeps the left stream's order.
class SpillingHashJoin final : public IJoin
{
public:
    /// `max_bytes_before_external_join_` replaces the spill threshold of `table_join_`, for the join of a shard, see
    /// `cloneForShard`. Whether the join can spill still depends on the threshold of `table_join_`.
    SpillingHashJoin(
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {},
        bool any_take_last_row_ = false,
        std::optional<size_t> max_bytes_before_external_join_ = std::nullopt);

    ~SpillingHashJoin() override;

    std::string getName() const override;
    std::string getAlgorithm() const override;
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

    /// A join executed by shards spills by shards: each shard has its own join, which collects the right
    /// side of the shard in memory and switches to the external join on its own. The joins of the shards
    /// run at the same time, so `max_bytes_before_external_join` is divided between them in proportion to
    /// their streams: together they keep in memory no more than this join would. A shard with more data
    /// for a stream than the others can therefore spill while the join as a whole is under the threshold.
    /// A share has a lower bound, so that a small threshold is not divided into shares which a hash
    /// table with a few rows is already above (see `min_shard_threshold_for_stream`).
    ///
    /// The join itself has no `clone`: the plan optimizations which replace a join with its clone were
    /// not made for a join which can change its algorithm (see `JoinStep::clone`).
    bool isCloneForShardSupported() const override;
    std::shared_ptr<IJoin> cloneForShard(
        const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_,
        size_t num_streams,
        size_t total_streams) const override;

    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;
    void checkTypesOfKeys(const Block & block) const override;
    void initialize(const Block & sample_block) override;
    JoinResultPtr joinBlock(Block block) override;

    void setTotals(const Block & block) override;
    const Block & getTotals() const override;

    size_t getTotalRowCount() const override;
    size_t getTotalByteCount() const override;
    bool alwaysReturnsEmptySet() const override;

    StepAnalysisReport getAnalysisReport() const override;

    ISpillable * getSpillable() override { return &spillable; }
    /// While collecting: the whole right side, spilled by switching to the external join, or nothing after `cancelBuildSteps`.
    /// After the switch to GraceHashJoin: the grace join and the blocks of unconverted build streams.
    /// Nothing after the switch to MergeJoin, or once the build ended in memory.
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    bool supportParallelJoin() const override;
    size_t getMaxBuildThreads() const override;
    size_t getProbeStreamsCutoff() const override;
    bool supportParallelNonJoinedBlocksProcessing() const override;
    bool isParallelNonJoinedProcessingEnabled() const override;

    IBlocksStreamPtr
    getNonJoinedBlocks(const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size) const override;

    IBlocksStreamPtr getNonJoinedBlocks(
        const Block & left_sample_block,
        const Block & result_sample_block,
        UInt64 max_block_size,
        size_t stream_idx,
        size_t num_streams) const override;

    IBlocksStreamPtr getDelayedBlocks() override;
    DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t num_streams) override;
    /// Pinned to the left order, the spill fallback is MergeJoin, which needs no delayed-block
    /// transforms (and their outputs would be interleaved with the main ones, breaking the order).
    bool hasDelayedBlocks() const override { return !keep_left_block_order; }
    bool isDelayedBlocksProcessingEnabled() const override;

    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;
    void allowLeftRowsReordering() override;

    /// Runs the build steps first if no `JoinBuildCoordinatorTransform` ran them.
    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

    /// The build steps of the inner `HashJoin`, and after a switch, the conversion of its build streams.
    void onBuildStreamInputFinished(size_t stream) override;
    bool hasBuildSteps() const override;
    size_t beginNextBuildStep() override;
    void runBuildStep(size_t stream) override;
    void cancelBuildSteps() override;

    /// Forwarded to the join actually chosen in `onBuildPhaseFinish`, so that an in-memory
    /// `HashJoin` still gets its post-build optimizations (right-table reranging, conversion to a
    /// fixed hash map, publishing the shared runtime filter).
    /// After a spill to `MergeJoin`, forwarding runs its post-build phase, which merges the right
    /// blocks. After a spill to `GraceHashJoin`, which does not override these methods,
    /// `GraceHashJoin` itself runs the post-build phase only when the right table ended up in a
    /// single bucket. Multi-bucket spills skip it, because a hash table holding one bucket cannot
    /// produce a runtime filter valid for the whole right table.
    bool hasPostBuildPhase() const override;
    void runPostBuildPhase() override;

    /// An order-preserving join can spill to `MergeJoin`, so the build streams keep their filters.
    void takeOverJoinBloomFilters() override;

    void setEnableLazyColumnsIndexing(bool value) override;

private:
    SpillableAdapter<SpillingHashJoin> spillable{*this};

    enum class State
    {
        COLLECTING, // Right-side blocks are being collected in HashJoin, no spilling yet.
        GRACE_HASH_JOIN, // Spilled to disk and switched to GraceHashJoin, but the blocks of some build streams may still be unconverted.
        MERGE_JOIN, // Spilled to disk and switched to MergeJoin (pinned to the left order), but the blocks of some build streams may still be unconverted.
        IN_MEMORY_JOIN, // All blocks fit in memory, using HashJoin directly without switching.
        FAILED // A switch threw after freeing the maps, so no join can take more blocks.
    };

    /// The build of the inner `HashJoin`. It changes under `switch_mutex`.
    enum class BuildStage : uint8_t
    {
        /// The right input is read.
        ReadingRightInput,
        /// The build steps insert the stored blocks into the maps of `hash_join`.
        BuildingTables,
        /// `spill` stopped the build steps to switch to the external join, so the maps can miss rows.
        LastRoundStopped,
        /// The build steps convert the build streams into the external join.
        ConvertingBuildStreams,
        /// No build step is left, or `cancelBuildSteps` stopped them.
        Sealed,
    };

    /// The switch, called with `switch_mutex` held exclusively while collecting and no build step inserts. It frees the maps
    /// first. With `spill_immediately`, or when `context` is one of several build streams that read the right input and a
    /// new block of another stream could reach a `break` limit, it converts the build streams before it publishes the new
    /// join. Otherwise the caller converts them.
    void switchToExternalJoinLocked(JoinBuildContext context, bool spill_immediately);
    /// Every insert into the external join funnels through here, except the stored blocks that the conversion hands to
    /// `GraceHashJoin::addTakenBlock`: MergeJoin inserts are serialized by `merge_join_insert_mutex` (single-threaded
    /// build), GraceHashJoin inserts stay concurrent.
    bool addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context);
    void tryConvertBuildStreams(JoinBuildContext context);
    void throwIfSwitchFailed() const;

    LoggerPtr log;
    std::shared_ptr<TableJoin> table_join;
    SharedHeader left_sample_block;
    Block right_sample_block;
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t initial_num_buckets;
    size_t max_num_buckets;
    bool any_take_last_row;
    size_t max_bytes_before_external_join;

    /// Held shared by `runBuildStep`, so that `cancelBuildSteps` can wait for the steps that run. Taken before `switch_mutex`.
    SharedMutex step_mutex;
    SharedMutex switch_mutex;
    std::atomic<BuildStage> build_stage{BuildStage::ReadingRightInput};
    /// Null without a threshold or without a temporary disk.
    JoinSpillBudgetPtr spill_budget;
    /// Serializes `HashJoin::takeStoredBlock` in the conversion.
    std::mutex convert_mutex;
    size_t next_build_stream_to_convert = 0;
    std::atomic<bool> all_blocks_claimed{false};
    /// Serializes the inserts into the pinned MergeJoin fallback: its build stays
    /// single-threaded even though multiple build threads hand their blocks over (see
    /// `addBlockToExternalJoin`).
    std::mutex merge_join_insert_mutex;
    mutable std::mutex totals_mutex;
    bool supports_parallel_non_joined_blocks_processing{false};

    /// The query plan requires the left stream's original row order: the spill fallback is pinned
    /// to MergeJoin instead of GraceHashJoin. Set by `keepLeftPipelineInOrder` during query plan
    /// optimization, before the query pipeline runs, so plain bool is enough.
    bool keep_left_block_order = false;

    std::atomic<State> state{State::COLLECTING};

    /// The error of the failed switch, written before `state` becomes `FAILED`.
    std::exception_ptr switch_failure;

    std::shared_ptr<HashJoin> hash_join;

    /// GraceHashJoin created during overflow. Also assigned to chosen_join.
    std::shared_ptr<GraceHashJoin> grace_join;

    /// MergeJoin created during overflow when pinned to the left order. Also assigned to chosen_join.
    std::shared_ptr<MergeJoin> merge_join;

    /// The real join, created when switching out of COLLECTING state.
    JoinPtr chosen_join;
};

}
