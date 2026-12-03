#pragma once

#include <atomic>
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

/// An `IJoin` wrapper that switches to an external join (`GraceHashJoin`, or `MergeJoin` when `keepLeftPipelineInOrder`
/// pins the left stream's row order) when `max_bytes_before_external_join` or the memory scheduler demands spilling.
///
/// Right blocks are stored in `HashJoin` in two-phase mode against a `JoinSpillBudget` shared with `GraceHashJoin`.
/// `switch_mutex` protects the `COLLECTING` -> external join transition: `addBlockToJoin` holds a shared lock while
/// `switchUnderLock`, build-wave open/close, and `spill` take an exclusive lock. Build waves build the in-memory hash
/// tables first, sync with the memory scheduler outside `switch_mutex` before sealing, and on overflow hand stored
/// blocks over to the external join before delegating any remaining build waves to `chosen_join`.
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
    /// Reports spillable bytes until the chosen join is sealed (`WaveStage::Sealed`), keeping Wave 1 hash tables visible
    /// to the memory scheduler between table build and seal.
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
    /// Pinned to the left order, the spill fallback is `MergeJoin`, which needs no delayed-block transforms.
    bool hasDelayedBlocks() const override { return !keep_left_block_order; }
    bool isDelayedBlocksProcessingEnabled() const override;

    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;

    void onBuildPhaseFinish() override;
    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override;

    void onBuildStreamFinished(size_t stream) override;
    bool hasBuildWaves() const override { return true; }
    size_t beginNextBuildWave() override;
    void runBuildWave(size_t stream) override;
    void cancelBuildWaves() override;

    bool hasPostBuildPhase() const override;
    void runPostBuildPhase() override;

    void setEnableLazyColumnsIndexing(bool value) override;

private:
    SpillableAdapter<SpillingHashJoin> spillable{*this};

    enum class State : uint8_t
    {
        COLLECTING,
        GRACE_HASH_JOIN,
        MERGE_JOIN,
        IN_MEMORY_JOIN,
        FAILED,
    };

    enum class WaveStage : uint8_t
    {
        Idle,
        BuildTablesPending,
        BuildingTables,
        BuiltUnsealed,
        HandingOver,
        HandOverRunning,
        DelegatingWaves,
        Sealed,
    };

    void switchToExternalJoin(JoinBuildContext context);
    void switchUnderLock(JoinBuildContext context, bool spill_immediately, bool hand_over_now);
    void promoteHashJoin();
    size_t startDelegatingOrSeal(std::unique_lock<SharedMutex> & lock);
    void finishWavesInline();
    bool addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context);
    bool addBlockAfterSwitch(const Block & block, size_t num_rows, JoinBuildContext context);
    void tryConvertBuildStreams(JoinBuildContext context);
    void fail(const String & what);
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
    JoinSpillBudgetPtr spill_budget;
    std::mutex convert_mutex;
    size_t next_build_stream_to_convert = 0;
    std::atomic<bool> all_blocks_claimed{false};

    std::atomic<WaveStage> wave_stage{WaveStage::Idle};

    /// Serializes inserts into the single-threaded `MergeJoin` fallback.
    std::mutex merge_join_insert_mutex;
    mutable std::mutex totals_mutex;
    bool supports_parallel_non_joined_blocks_processing{false};

    bool keep_left_block_order = false;

    std::atomic<State> state{State::COLLECTING};

    int failure_code = 0;
    String failure_message;

    std::shared_ptr<HashJoin> hash_join;
    std::shared_ptr<GraceHashJoin> grace_join;
    std::shared_ptr<MergeJoin> merge_join;
    JoinPtr chosen_join;
};

}
