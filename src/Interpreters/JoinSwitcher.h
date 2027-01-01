#pragma once

#include <Core/Block.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinParameters.h>


namespace DB
{

/// Used when setting 'join_algorithm' set to JoinAlgorithm::AUTO.
/// Starts JOIN with join-in-memory algorithm and switches to join-on-disk on the fly if there's no memory to place right table.
/// Current join-in-memory and join-on-disk are JoinAlgorithm::HASH and JoinAlgorithm::PARTIAL_MERGE joins respectively.
class JoinSwitcher : public IJoin
{
public:
    JoinSwitcher(
        JoinParametersPtr parameters_,
        SharedHeader right_sample_block_,
        bool any_take_last_row_,
        const HashJoinStatsCollectingParams & stats_collecting_params_ = {});

    [[nodiscard]] std::string getName() const override { return "JoinSwitcher"; }

    [[nodiscard]] std::string getAlgorithm() const override { return join->getAlgorithm(); }
    [[nodiscard]] const JoinParameters & getParameters() const override { return *parameters; }
    [[nodiscard]] bool anyTakeLastRow() const override { return join->anyTakeLastRow(); }

    /// Add chunk of data from right hand of JOIN into current join object.
    /// If join-in-memory memory limit exceeded switches to join-on-disk and continue with it.
    /// @returns false, if join-on-disk disk limit exceeded
    bool addChunk(Chunk chunk, JoinBuildContext context) override;

    JoinResultPtr joinChunk(Chunk chunk) override
    {
        return join->joinChunk(std::move(chunk));
    }

    [[nodiscard]] VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override
    {
        return join->getResultSources();
    }

    [[nodiscard]] size_t getTotalRowCount() const override
    {
        return join->getTotalRowCount();
    }

    [[nodiscard]] size_t getTotalByteCount() const override
    {
        return join->getTotalByteCount();
    }

    [[nodiscard]] bool alwaysReturnsEmptySet() const override
    {
        return join->alwaysReturnsEmptySet();
    }

    [[nodiscard]] StepAnalysisReport getAnalysisReport() const override
    {
        return join->getAnalysisReport();
    }

    [[nodiscard]] ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size) const override
    {
        return join->getNonJoinedChunks(max_block_size);
    }

    /// Holds once `keepLeftPipelineInOrder` pins this join, which also pins the `MergeJoin` it may switch to.
    [[nodiscard]] bool preservesLeftBlockOrder() const override { return keep_left_block_order; }
    [[nodiscard]] bool canPreserveLeftBlockOrder() const override;
    void keepLeftPipelineInOrder() override;
    void allowLeftRowsReordering() override { join->allowLeftRowsReordering(); }

    /// Finishes the build of the join, then switches to `MergeJoin` if the built `HashJoin` is over the limits.
    void onBuildPhaseFinish() override;

    void onProbePhaseFinish(std::optional<size_t> matched_right_rows) override { join->onProbePhaseFinish(matched_right_rows); }

    [[nodiscard]] bool hasPostBuildPhase() const override { return join->hasPostBuildPhase(); }

    void runPostBuildPhase() override { join->runPostBuildPhase(); }

    void setEnableLazyColumnsIndexing(bool value) override { join->setEnableLazyColumnsIndexing(value); }

private:
    JoinPtr join;
    SizeLimits limits;
    bool switched;
    bool keep_left_block_order = false;
    JoinParametersPtr parameters;
    const Block right_sample_block;

    /// Change join-in-memory to join-on-disk moving right hand JOIN data from one to another.
    /// Throws an error if join-on-disk do not support JOIN kind or strictness.
    void switchJoin();
};

}
