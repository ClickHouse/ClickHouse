#pragma once

#include <mutex>
#include <optional>

#include <Core/Block.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>


namespace DB
{

/// Used when setting 'join_algorithm' set to JoinAlgorithm::AUTO.
/// Starts JOIN with join-in-memory algorithm and switches to join-on-disk on the fly if there's no memory to place right table.
/// Current join-in-memory and join-on-disk are JoinAlgorithm::HASH and JoinAlgorithm::PARTIAL_MERGE joins respectively.
class JoinSwitcher : public IJoin
{
public:
    JoinSwitcher(
        std::shared_ptr<TableJoin> table_join_,
        SharedHeader right_sample_block_,
        bool any_take_last_row_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {},
        std::optional<UInt64> estimated_probe_rows_ = {});

    std::string getName() const override { return "JoinSwitcher"; }

    std::string getAlgorithm() const override { return join->getAlgorithm(); }
    const TableJoin & getTableJoin() const override { return *table_join; }
    bool anyTakeLastRow() const override { return join->anyTakeLastRow(); }

    /// Add block of data from right hand of JOIN into current join object.
    /// If join-in-memory memory limit exceeded switches to join-on-disk and continue with it.
    /// @returns false, if join-on-disk disk limit exceeded
    bool addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context) override;

    void checkTypesOfKeys(const Block & block) const override
    {
        join->checkTypesOfKeys(block);
    }

    JoinResultPtr joinBlock(Block block) override
    {
        return join->joinBlock(block);
    }

    JoinResultPtr joinBlockWithProbeHistory(Block block, FingerprintProbeHistory * history) override
    {
        return join->joinBlockWithProbeHistory(std::move(block), history);
    }

    const Block & getTotals() const override
    {
        return join->getTotals();
    }

    void setTotals(const Block & block) override
    {
        join->setTotals(block);
    }

    size_t getTotalRowCount() const override
    {
        return join->getTotalRowCount();
    }

    size_t getTotalByteCount() const override
    {
        return join->getTotalByteCount();
    }

    bool alwaysReturnsEmptySet() const override
    {
        return join->alwaysReturnsEmptySet();
    }

    StepAnalysisReport getAnalysisReport() const override
    {
        return join->getAnalysisReport();
    }

    IBlocksStreamPtr
    getNonJoinedBlocks(const Block & left_sample_block, const Block & result_sample_block, UInt64 max_block_size) const override
    {
        return join->getNonJoinedBlocks(left_sample_block, result_sample_block, max_block_size);
    }

    IBlocksStreamPtr getDelayedBlocks() override
    {
        return join->getDelayedBlocks();
    }

    DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t num_streams) override
    {
        return join->getDelayedBlocksBuild(num_streams);
    }

    bool hasDelayedBlocks() const override
    {
        return join->hasDelayedBlocks();
    }

    /// Holds once `keepLeftPipelineInOrder` pins this join, which also pins the `MergeJoin` it may switch to.
    bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;

    void invalidateAutoFingerprintProbeEstimate() override { join->invalidateAutoFingerprintProbeEstimate(); }

    void onBuildPhaseFinish() override;

    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override { join->onProbePhaseFinish(matched_right_rows); }

    bool hasPostBuildPhase() const override { return join->hasPostBuildPhase(); }

    void runPostBuildPhase() override { join->runPostBuildPhase(); }

    void setEnableLazyColumnsIndexing(bool value) override { join->setEnableLazyColumnsIndexing(value); }

private:
    JoinPtr join;
    SizeLimits limits;
    bool switched;
    bool keep_left_block_order = false;
    mutable std::mutex switch_mutex;
    std::shared_ptr<TableJoin> table_join;
    const Block right_sample_block;

    /// Change join-in-memory to join-on-disk moving right hand JOIN data from one to another.
    /// Throws an error if join-on-disk do not support JOIN kind or strictness.
    bool switchJoin(JoinBuildContext context);
};

}
