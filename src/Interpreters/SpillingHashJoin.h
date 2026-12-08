#pragma once

#include <atomic>
#include <exception>
#include <mutex>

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

/// An `IJoin` wrapper of `HashJoin` that inserts the stored right blocks on all build streams, where a `HashJoin` alone inserts
/// them on one thread, so it also wraps the hash joins that cannot spill. A join that can spill switches automatically to an
/// external join to spill to disk when memory limits are exceeded.
/// The external join is GraceHashJoin, or MergeJoin (partial merge) when the query plan requires
/// the left stream's original row order (`keepLeftPipelineInOrder`): GraceHashJoin scatters left
/// rows into buckets by hash and returns them per bucket, while MergeJoin spills only the sorted
/// right side and streams every left block through exactly once, in order.
///
/// Blocks are fed into a HashJoin, possibly from multiple threads concurrently.
/// A SharedMutex protects the COLLECTING -> GRACE_HASH_JOIN / MERGE_JOIN transition: addBlockToJoin takes a shared lock, while
/// the switch, spill and beginNextBuildWave take an exclusive lock.
/// If the data exceeds max_bytes_before_external_join, the external join is created and the HashJoin build streams are converted by
/// addBlockToJoin calls and build waves, possibly from multiple threads. Inserts into a MergeJoin target are serialized
/// by merge_join_insert_mutex, so its build stays single-threaded; GraceHashJoin inserts stay concurrent.
/// If all blocks fit in memory, the HashJoin is promoted to chosen_join with zero rework.
///
/// While it can spill and is not pinned, hasDelayedBlocks returns true so that the pipeline includes the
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
    /// A join that can spill has no `clone`: the plan optimizations which replace a join with its clone were
    /// not made for a join which can change its algorithm (see `JoinStep::clone`).
    bool isCloneForShardSupported() const override;
    bool isCloneSupported() const override;
    std::shared_ptr<IJoin> clone(
        const std::shared_ptr<TableJoin> & table_join_, SharedHeader left_sample_block_, SharedHeader right_sample_block_) const override;
    bool canSpill() const { return spill_budget != nullptr; }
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

    ISpillable * getSpillable() override { return canSpill() ? &spillable : nullptr; }
    /// While collecting: the whole right side, spilled by switching to the external join.
    /// After the switch to GraceHashJoin: the grace join and the blocks of unconverted build streams.
    /// Nothing after the switch to MergeJoin, or once the build is sealed.
    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);

    bool supportParallelJoin() const override;
    size_t getMaxBuildThreads() const override;
    bool resizeProbeSideToMaxStreams() const override;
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
    bool hasDelayedBlocks() const override { return canSpill() && !keep_left_block_order; }
    bool isDelayedBlocksProcessingEnabled() const override;

    /// A join that cannot spill stays a `HashJoin`, which keeps the left order.
    bool preservesLeftBlockOrder() const override { return !canSpill() || keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;

    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

    void onBuildStreamFinished(size_t stream) override;
    bool hasBuildWaves() const override { return true; }
    size_t beginNextBuildWave() override;
    void runBuildWave(size_t stream) override;
    void cancelBuildWaves() override;
    /// A build without `JoinBuildCoordinatorTransform` runs its build waves here, one after another.
    bool hasPostBuildPhase() const override { return true; }
    void runPostBuildPhase() override;

    void setEnableLazyColumnsIndexing(bool value) override;

private:
    SpillableAdapter<SpillingHashJoin> spillable{*this};

    enum class State
    {
        COLLECTING, // Right-side blocks are being collected in HashJoin, no spilling yet.
        GRACE_HASH_JOIN, // Spilled to disk and switched to GraceHashJoin, but the blocks of some build streams may still be unconverted.
        MERGE_JOIN, // Spilled to disk and switched to MergeJoin (pinned to the left order), but the blocks of some build streams may still be unconverted.
        IN_MEMORY_JOIN, // All blocks fit in memory, using HashJoin directly without switching.
        FAILED // An insert, a build wave, an early round or a switch threw, so no join can take more blocks.
    };

    /// `onBuildPhaseFinish` leaves `Idle` once the right inputs end, and `beginNextBuildWave` moves through the other stages.
    enum class WaveStage : uint8_t
    {
        /// The right inputs are still read. `spill` may run an early round of `hash_join`, or switch to the external join.
        Idle,
        /// All right inputs ended. `beginNextBuildWave` tries to open the last round of `hash_join`, if the join has not switched.
        BuildTablesPending,
        /// The last round is open, and the build threads insert its blocks in `runBuildWave`. `spill` stops them and closes the
        /// round before it switches.
        BuildingTables,
        /// The last round ended, was refused or stopped, had nothing to insert, or never opened because the join had switched.
        /// Until `Sealed`, `spill` can still switch to the external join.
        BuiltUnsealed,
        /// The build threads move the stored blocks of `hash_join` into the external join in `runBuildWave`.
        ConvertingBuildStreams,
        /// The join that the probe uses is chosen and finishes its own build after this, or `cancelBuildWaves` stopped the build.
        /// `spill` frees nothing.
        Sealed,
    };

    void switchUnderLock(bool spill_immediately);
    bool addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context);
    bool addBlockAfterSwitch(const Block & block, size_t num_rows, JoinBuildContext context);
    void tryConvertBuildStreams(JoinBuildContext context);
    template <typename F>
    decltype(auto) failIfThrows(const char * what, F && fn);
    /// Called with `switch_mutex` held exclusively, in a `catch` block, with a string literal. It does not allocate, so a
    /// failure at the memory limit still publishes `FAILED`.
    void fail(const char * what) noexcept;
    void throwIfFailed() const;

    LoggerPtr log;
    std::shared_ptr<TableJoin> table_join;
    SharedHeader left_sample_block;
    Block right_sample_block;
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t initial_num_buckets;
    size_t max_num_buckets;
    bool any_take_last_row;
    size_t max_bytes_before_external_join;

    /// Lock hierarchy when both are taken: `wave_mutex` before `switch_mutex`.
    SharedMutex wave_mutex;
    SharedMutex switch_mutex;
    /// Null without a threshold, without a temporary disk, or for a join that `GraceHashJoin` cannot run. The join then stays
    /// in memory, as `HashJoin` alone would.
    JoinSpillBudgetPtr spill_budget;
    std::mutex convert_mutex;
    size_t next_build_stream_to_convert = 0;
    std::atomic<bool> all_blocks_claimed{false};

    std::atomic<WaveStage> wave_stage{WaveStage::Idle};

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

    /// Written before `state` becomes `FAILED`.
    std::exception_ptr failure;
    const char * failure_context = nullptr;

    std::shared_ptr<HashJoin> hash_join;

    /// GraceHashJoin created during overflow. Also assigned to chosen_join.
    std::shared_ptr<GraceHashJoin> grace_join;

    /// MergeJoin created during overflow when pinned to the left order. Also assigned to chosen_join.
    std::shared_ptr<MergeJoin> merge_join;

    /// The real join, created when switching out of COLLECTING state.
    JoinPtr chosen_join;
};

}
