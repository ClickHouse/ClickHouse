#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/SpillableAdapter.h>
#include <Common/SharedMutex.h>


namespace DB
{

class HashJoin;
struct HashJoinRound;
class GraceHashJoin;
class JoinSpillBudget;
struct HashJoinBuildLayout;
class MergeJoin;

/// An IJoin wrapper that automatically switches to an external join to spill to disk when memory limits are exceeded.
/// The external join is GraceHashJoin, or MergeJoin (partial merge) when the query plan requires
/// the left stream's original row order (`keepLeftPipelineInOrder`): GraceHashJoin scatters left
/// rows into buckets by hash and returns them per bucket, while MergeJoin spills only the sorted
/// right side and streams every left block through exactly once, in order.
///
/// Blocks are fed into a HashJoin, possibly from multiple threads concurrently.
/// A `SharedMutex` protects the COLLECTING -> GRACE_HASH_JOIN / MERGE_JOIN transition and the rounds of the `HashJoin`.
/// `addBlockToJoin` takes a shared lock. `switchToExternalJoin` takes an exclusive lock, and a round takes one at least to open
/// and to close. The `HashJoin` builds in two phases (see `HashJoin::setSpillBudget`): it stores the blocks as they arrive, and
/// its rounds insert them into hash tables sized for their keys. The last round runs after the last block, see `nextBuildStep`
/// and `runPostBuildPhase`. Each block and the tables of each round are admitted against `max_bytes_before_external_join` (see
/// `JoinSpillBudget`). A block or a round that the threshold refuses creates the external join, and the stored blocks of the
/// `HashJoin` are handed over to it one at a time, possibly from multiple threads. Inserts into a `MergeJoin` target are
/// serialized by `merge_join_insert_mutex`, so its build stays single-threaded; `GraceHashJoin` inserts stay concurrent. If
/// the build ends under the threshold, the `HashJoin` is promoted to `chosen_join`.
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
    SpillingHashJoin(
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t initial_num_buckets_,
        size_t max_num_buckets_,
        HashJoinBuildLayout build_layout_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {},
        bool any_take_last_row_ = false);

    ~SpillingHashJoin() override;

    std::string getName() const override;
    std::string getAlgorithm() const override;
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool anyTakeLastRow() const override { return any_take_last_row; }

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
    /// While collecting: the whole right side, spilled by switching to the external join.
    /// After the switch to GraceHashJoin: the grace join and the blocks of unconverted build streams.
    /// Nothing after the switch to MergeJoin, or once the build phase finished: `spill` then does nothing.
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    bool supportParallelJoin() const override;
    size_t getMaxBuildThreads() const override;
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
    /// Pinned to the left order, the spill fallback is MergeJoin, which needs no delayed-block
    /// transforms (and their outputs would be interleaved with the main ones, breaking the order).
    bool hasDelayedBlocks() const override { return !keep_left_block_order; }
    bool isDelayedBlocksProcessingEnabled() const override;

    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;

    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

    /// Forwarded to the chosen join, so that an in-memory `HashJoin` still gets its post-build
    /// optimizations (right-table reranging, conversion to a fixed hash map, publishing the shared
    /// runtime filter). Without build steps, the post-build phase first ends the build, see `endBuild`.
    /// After a spill to `MergeJoin`, forwarding runs its post-build phase, which merges the right
    /// blocks. After a spill to `GraceHashJoin`, which does not override these methods,
    /// `GraceHashJoin` itself runs the post-build phase only when the right table ended up in a
    /// single bucket. Multi-bucket spills skip it, because a hash table holding one bucket cannot
    /// produce a runtime filter valid for the whole right table.
    bool hasPostBuildPhase() const override;
    void runPostBuildPhase() override;

    /// A parallel build ends in steps that the build streams run: the last round and, if it does not fit, the hand-over of the
    /// blocks to the external join.
    bool buildsInSteps() const override { return true; }
    JoinBuildStepPtr nextBuildStep() override;
    void abandonBuildSteps() override;
    void onBuildStreamsWaiting(size_t waiting) override;
    void helpBuild(size_t stream) override { helpEarlyRound(stream); }

    void setEnableLazyColumnsIndexing(bool value) override;

private:
    class LastRoundStep;
    class HandOverStep;

    SpillableAdapter<SpillingHashJoin> spillable{*this};

    enum class State
    {
        COLLECTING, // Right-side blocks are being collected in HashJoin, no spilling yet.
        GRACE_HASH_JOIN, // Spilled to disk and switched to GraceHashJoin, but the blocks of some build streams may still be unconverted.
        MERGE_JOIN, // Spilled to disk and switched to MergeJoin (pinned to the left order), but the blocks of some build streams may still be unconverted.
        IN_MEMORY_JOIN, // All blocks fit in memory, using HashJoin directly without switching.
        FAILED // A switch or a round threw: the maps may be freed or hold part of the blocks, so no join can take more blocks.
    };

    /// Creates the external join (MergeJoin when pinned to the left order, GraceHashJoin
    /// otherwise) and starts converting the HashJoin build streams into it.
    /// Unless `hand_over`, the caller hands the blocks over. Does nothing if the join no longer collects.
    void switchToExternalJoin(JoinBuildContext context, bool hand_over = true);
    /// The switch itself, under the exclusive `switch_mutex`, while the join collects and no early round inserts.
    /// `spill_immediately` is for the memory-pressure path: a new GraceHashJoin then repartitions as it takes the data over,
    /// instead of holding all of it in bucket 0 until the next spill request (MergeJoin always puts the drained blocks on
    /// disk right away). It hands the blocks over under the lock.
    void switchUnderLock(JoinBuildContext context, bool spill_immediately);
    /// The end of the build without build steps. Unless the join switched already, it runs the last round if blocks wait, and
    /// promotes the join or switches to the external one. Then it finishes the chosen join and runs its post-build phase.
    void endBuild();
    /// Whether the in-memory join fits when no block waits for a round.
    bool fitsWithoutRound() const;
    /// Runs the early round that an arrival asked for, and switches to the external join if the round does not fit. Returns
    /// whether the join still collects. One stream claims the round, and holds the exclusive lock only to open and to close it:
    /// the streams that come meanwhile help it insert, then store their blocks for the next round. Unless `needed` for a
    /// refused block, or for a stream to learn whether it stops at a `break` limit, it skips the round while at least half of the
    /// streams ended their input: the last round inserts with them all.
    bool runEarlyRound(JoinBuildContext context, bool needed);
    /// Inserts a share of the early round that another stream claimed, if one inserts now.
    void helpEarlyRound(size_t stream);
    /// Call under the exclusive `switch_mutex`. Returns, under it again, once no early round inserts.
    void waitForEarlyRound(std::unique_lock<SharedMutex> & lock);
    /// Waits, without a lock, for the early round that another stream runs, if any. Returns whether one ran.
    bool waitForEarlyRoundToClose();
    /// For a stream whose waiting blocks could reach a limit: returns once they went through a round, or once the join switched.
    /// Only then does the stream know whether it stops at a `break` limit. Runs the round if no other stream claims it.
    void waitForLimitsRound(JoinBuildContext context);
    /// The close of a round of `hash_join`, under the exclusive `switch_mutex`. Returns whether it fit.
    bool closeRound(HashJoinRound & round);
    void promoteHashJoin();
    void finishChosenJoin();
    /// Every insert into the external join funnels through here: MergeJoin inserts are
    /// serialized by `merge_join_insert_mutex` (single-threaded build), GraceHashJoin inserts
    /// stay concurrent.
    bool addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context);
    /// After a `break` limit of the in-memory join, the streams stop as they would have there, see `HashJoin::setSpillBudget`.
    bool addBlockAfterSwitch(const Block & block, size_t num_rows, JoinBuildContext context);
    /// Hands the blocks of the HashJoin over, one at a time, until none is left to claim.
    void tryConvertBuildStreams(JoinBuildContext context);
    /// Records the current exception as the failure of the join, so that every later call throws it.
    void fail(const String & what);
    void throwIfFailed() const;
    /// A round of `hash_join`, under the exclusive `switch_mutex`. Returns whether it fit. A round that throws fails the join.
    bool runRound(bool last);
    /// The share of build stream `stream` of `round`. A share that throws stops the round and fails the join.
    void insertRoundShare(HashJoinRound & round, size_t stream);

    LoggerPtr log;
    std::shared_ptr<TableJoin> table_join;
    SharedHeader left_sample_block;
    Block right_sample_block;
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t initial_num_buckets;
    size_t max_num_buckets;
    bool any_take_last_row;
    size_t max_bytes_before_external_join;

    SharedMutex switch_mutex;
    std::unique_ptr<JoinSpillBudget> spill_budget;
    std::mutex convert_mutex;
    /// The build stream whose blocks are claimed next, under `convert_mutex`.
    size_t next_build_stream_to_convert = 0;
    std::atomic<bool> all_blocks_claimed{false};
    /// Set by `onBuildPhaseFinish`: `nextBuildStep` or `runPostBuildPhase` ends the build.
    bool build_end_pending = false;
    /// Set by `onBuildPhaseFinish`, under `switch_mutex`. `getMemoryStats` reads it without the lock.
    std::atomic<bool> build_phase_finished{false};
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

    /// The error of a failed switch or round, written by the thread that claimed it, before `state` becomes `FAILED`.
    std::atomic<bool> failure_claimed{false};
    int failure_code = 0;
    String failure_message;

    std::shared_ptr<HashJoin> hash_join;
    /// The last round while the build streams insert it, see `nextBuildStep`.
    std::shared_ptr<HashJoinRound> last_round;
    /// The build streams hand the blocks over to the external join, see `nextBuildStep`.
    bool hand_over_pending = false;

    /// Claimed by the stream that runs an early round, from its open to the switch after it, see `runEarlyRound`. `spill`
    /// does nothing meanwhile. Cleared under `round_mutex` with `round_cv` notified, because `waitForLimitsRound` waits for it.
    std::atomic<bool> round_claimed{false};
    /// Set by the build coordinator: how many build streams ended their input.
    std::atomic<size_t> waiting_build_streams{0};
    std::mutex round_mutex;
    std::condition_variable round_cv;
    /// Under `round_mutex`: `early_round` is set while the round takes helpers, and `early_round_running` until it closes.
    std::shared_ptr<HashJoinRound> early_round;
    size_t early_round_helpers = 0;
    bool early_round_running = false;

    /// GraceHashJoin created during overflow. Also assigned to chosen_join.
    std::shared_ptr<GraceHashJoin> grace_join;

    /// MergeJoin created during overflow when pinned to the left order. Also assigned to chosen_join.
    std::shared_ptr<MergeJoin> merge_join;

    /// The real join, created when switching out of COLLECTING state.
    JoinPtr chosen_join;
};

}
