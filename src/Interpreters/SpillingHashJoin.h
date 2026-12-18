#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/SpillableAdapter.h>
#include <Common/SharedMutex.h>

#include <absl/functional/function_ref.h>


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
/// switchToExternalJoin takes an exclusive lock.
/// If the data exceeds max_bytes_before_external_join, the external join is created and the HashJoin build streams are converted via
/// addBlockToJoin calls possibly from multiple threads. Inserts into a MergeJoin target are serialized
/// by merge_join_insert_mutex, so its build stays single-threaded; GraceHashJoin inserts stay concurrent.
/// If all blocks fit in memory, the HashJoin is promoted to chosen_join with zero rework.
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
    /// While collecting: the whole right side, spilled by switching to the external join.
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

    /// Build a fresh spilling join with the same configuration (empty state) for plan-cache reuse.
    std::shared_ptr<IJoin> clone(const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader left_sample_block_, SharedHeader right_sample_block_) const override;

    /// Replace the temporary-disk scope with the one of the query that is about to execute this
    /// join. A cached plan keeps the scope captured when it was built; spills of later executions
    /// must be charged to the current query instead. Called before the build starts.
    void setTemporaryDataOnDiskScope(TemporaryDataOnDiskScopePtr tmp_data_) { tmp_data = std::move(tmp_data_); }

    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;
    void allowLeftRowsReordering() override;

    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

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

    void setEnableLazyColumnsIndexing(bool value) override;

private:
    SpillableAdapter<SpillingHashJoin> spillable{*this};

    enum class State
    {
        COLLECTING, // Right-side blocks are being collected in HashJoin, no spilling yet.
        GRACE_HASH_JOIN, // Spilled to disk and switched to GraceHashJoin, but the blocks of some build streams may still be unconverted.
        MERGE_JOIN, // Spilled to disk and switched to MergeJoin (pinned to the left order), but the blocks of some build streams may still be unconverted.
        IN_MEMORY_JOIN, // All blocks fit in memory, using HashJoin directly without switching.
        FAILED // A switch requested by `spill` threw after freeing the maps, so no join can take more blocks.
    };

    /// Creates the external join (MergeJoin when pinned to the left order, GraceHashJoin
    /// otherwise) and starts converting the HashJoin build streams into it. `spill_immediately` is for the
    /// memory-pressure path: a new GraceHashJoin then repartitions as it takes the data over,
    /// instead of holding all of it in bucket 0 until the next spill request (MergeJoin always
    /// puts the drained blocks on disk right away).
    void switchToExternalJoin(JoinBuildContext context, bool spill_immediately = false);
    /// Halves the hash tables of `hash_join` if that makes `reaches_threshold` false for the bytes of the join and the new
    /// bucket buffers fit in memory. Returns whether the join can stay in memory.
    /// `num_threads` is the largest number of threads that can halve at once.
    bool stayInMemoryByHalving(absl::FunctionRef<bool(size_t)> reaches_threshold, size_t num_threads);
    /// If another thread has opened a halving round, halves buckets with it if it halves, and waits until the round closes.
    /// Must be called without `switch_mutex`, which that thread holds exclusively until then.
    void takePartInHalving();
    /// Lets no more threads take part in the halving, and waits until those taking part are done with their buckets.
    void waitForHalvingHelpers();
    /// Every insert into the external join funnels through here: MergeJoin inserts are
    /// serialized by `merge_join_insert_mutex` (single-threaded build), GraceHashJoin inserts
    /// stay concurrent.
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
    HashJoinBuildLayout build_layout;
    HashJoinStatsCollectingParams stats_collecting_params;
    size_t max_bytes_before_external_join;

    SharedMutex switch_mutex;
    std::atomic<size_t> next_build_stream_to_convert{0};

    /// The halving round of `stayInMemoryByHalving`: open until the thread that opened it returns, and started while other
    /// threads can take part in it with buckets from `halving_next_bucket`. `halving_helpers` counts those still halving.
    std::mutex halving_mutex;
    std::condition_variable halving_cv;
    std::atomic<bool> halving_open{false};
    bool halving_started = false;
    size_t halving_helpers = 0;
    std::atomic<size_t> halving_next_bucket{0};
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
    int switch_error_code = 0;
    String switch_error_message;

    std::shared_ptr<HashJoin> hash_join;

    /// GraceHashJoin created during overflow. Also assigned to chosen_join.
    std::shared_ptr<GraceHashJoin> grace_join;

    /// MergeJoin created during overflow when pinned to the left order. Also assigned to chosen_join.
    std::shared_ptr<MergeJoin> merge_join;

    /// The real join, created when switching out of COLLECTING state.
    JoinPtr chosen_join;
};

}
