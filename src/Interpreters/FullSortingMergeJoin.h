#pragma once

#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/TableJoin.h>
#include <Common/logger_useful.h>
#include <Poco/Logger.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

/// Dummy class, actual joining is done by MergeTransform
class FullSortingMergeJoin : public IJoin
{
public:
    explicit FullSortingMergeJoin(std::shared_ptr<TableJoin> table_join_, int null_direction_ = 1, bool is_parallel_ = false)
        : table_join(table_join_)
        , null_direction(null_direction_)
        , is_parallel(is_parallel_)
    {
        if (!isSupported(getJoinSpec()))
            throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "FullSortingMergeJoin doesn't support specified query");
        LOG_TRACE(getLogger("FullSortingMergeJoin"), "Will use full sorting merge join");
    }

    [[nodiscard]] std::string getName() const override { return "FullSortingMergeJoin"; }

    [[nodiscard]] std::string getAlgorithm() const override { return toString(JoinAlgorithm::FULL_SORTING_MERGE); }

    [[nodiscard]] const TableJoin & getTableJoin() const override { return *table_join; }

    /// The merging transform returns the columns of the left input and then the columns of the right input.
    [[nodiscard]] VectorWithMemoryTracking<JoinColumnSource> getResultSources() const override
    {
        return getConcatenatedResultSources();
    }

    [[nodiscard]] bool isCloneSupported() const override
    {
        return !getTotals();
    }

    [[nodiscard]] std::shared_ptr<IJoin> clone(const std::shared_ptr<TableJoin> & table_join_,
        SharedHeader,
        SharedHeader) const override
    {
        return std::make_shared<FullSortingMergeJoin>(table_join_, null_direction, is_parallel);
    }

    [[nodiscard]] int getNullDirection() const { return null_direction; }

    /// True when `parallel_full_sorting_merge` was the algorithm selected from the `join_algorithm` priority
    /// list, rather than plain `full_sorting_merge`. Both build this same object, so this cannot be recovered
    /// from list membership alone (`full_sorting_merge,parallel_full_sorting_merge` selects the former and
    /// never reaches the latter). `optimizeParallelFullSortingMergeJoin` shards the join only when this is
    /// set, so listing the parallel variant as a fallback does not silently change behavior.
    [[nodiscard]] bool isParallel() const { return is_parallel; }

    /// Strictness/kind combinations that MergeJoinAlgorithm (the engine behind this join) implements.
    /// Mirrors the checks in MergeJoinAlgorithm's constructor (MergeJoinTransform.cpp).
    static bool isMergeAlgorithmStrictnessAndKindSupported(JoinKind kind, JoinStrictness strictness)
    {
        if (strictness != JoinStrictness::Any && strictness != JoinStrictness::All && strictness != JoinStrictness::Asof)
            return false;

        if (strictness == JoinStrictness::Asof)
            return isInner(kind) || isLeft(kind);

        return isInner(kind) || isLeft(kind) || isRight(kind) || isFull(kind);
    }

    /// The actual joining is done by `MergeJoinAlgorithm`. It never evaluates a condition, so accepting one here
    /// would silently drop it.
    static bool isSupported(const JoinSpec & join_spec)
    {
        return !join_spec.mixed && join_spec.clauses.size() == 1
            && !join_spec.clauses.front().left_condition && !join_spec.clauses.front().right_condition
            && isMergeAlgorithmStrictnessAndKindSupported(join_spec.kind, join_spec.strictness);
    }

    [[nodiscard]] size_t getTotalRowCount() const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FullSortingMergeJoin::getTotalRowCount should not be called");
    }

    [[nodiscard]] size_t getTotalByteCount() const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FullSortingMergeJoin::getTotalByteCount should not be called");
    }

    [[nodiscard]] bool alwaysReturnsEmptySet() const override { return false; }

    [[nodiscard]] StepAnalysisReport getAnalysisReport() const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FullSortingMergeJoin::getAnalysisReport should not be called");
    }

    [[nodiscard]] ChunksStreamPtr getNonJoinedChunks(UInt64 /* max_block_size */) const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FullSortingMergeJoin::getNonJoinedChunks should not be called");
    }

    /// Left and right streams have the same priority and are processed simultaneously
    [[nodiscard]] JoinPipelineType pipelineType() const override { return JoinPipelineType::YShaped; }

private:
    std::shared_ptr<TableJoin> table_join;
    int null_direction;
    bool is_parallel;
};

}
