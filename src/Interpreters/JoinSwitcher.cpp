#include <Common/typeid_cast.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/QueryExecutionCounters.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

JoinSwitcher::JoinSwitcher(
    JoinParametersPtr parameters_,
    SharedHeader right_sample_block_,
    const bool any_take_last_row_,
    const HashJoinStatsCollectingParams & stats_collecting_params_)
    : limits(parameters_->getSizeLimits())
    , switched(false)
    , parameters(parameters_)
    , right_sample_block(right_sample_block_->cloneEmpty())
{
    join = HashJoin::create(
        parameters, right_sample_block_, HashJoinBuildLayout::oneBucket(1), any_take_last_row_, stats_collecting_params_);
    /// Until the build phase ends this join may have to hand its right blocks to `MergeJoin`.
    assert_cast<HashJoin *>(join.get())->keepRightBlocksForAnotherAlgorithm();

    if (!limits.hasLimits())
        limits.max_bytes = parameters->settings.default_max_bytes_in_join;
}

bool JoinSwitcher::addChunk(Chunk chunk, JoinBuildContext context)
{
    std::lock_guard lock(switch_mutex);

    /// `MergeJoin` checks no limits of its own, so it does not matter whether `context` asks for them.
    if (switched)
        return join->addChunk(std::move(chunk), context);

    /// HashJoin with external limits check

    join->addChunk(std::move(chunk), context.callerChecksLimits());
    size_t rows = join->getTotalRowCount();
    size_t bytes = join->getTotalByteCount();

    if (!limits.softCheck(rows, bytes))
        return switchJoin(context);

    return true;
}

void JoinSwitcher::onBuildPhaseFinish()
{
    join->onBuildPhaseFinish();

    /// The switch to `MergeJoin` only happens while blocks are being added, and that is over: if it
    /// did not happen, nothing will take the right blocks now, so a join that stores only the keys
    /// can drop them.
    std::lock_guard lock(switch_mutex);
    if (!switched)
        assert_cast<HashJoin *>(join.get())->dropRightBlocksKeptForAnotherAlgorithm();
}

bool JoinSwitcher::canPreserveLeftBlockOrder() const
{
    /// The in-memory join has to keep the order on its own, and the order-preserving `MergeJoin` probe covers these joins.
    const auto strictness = parameters->spec->strictness;
    return join->preservesLeftBlockOrder() && !join->hasDelayedBlocks() && isInnerOrLeft(parameters->spec->kind)
        && (strictness == JoinStrictness::All || strictness == JoinStrictness::Any);
}

void JoinSwitcher::keepLeftPipelineInOrder()
{
    /// The plan pins the join before the build phase, so it cannot have switched yet.
    chassert(canPreserveLeftBlockOrder() && !switched);
    keep_left_block_order = true;
}

bool JoinSwitcher::switchJoin(JoinBuildContext context)
{
    HashJoin * hash_join = assert_cast<HashJoin *>(join.get());
    BlocksList right_blocks = hash_join->releaseJoinedBlocks(true);

    /// Destroy old join & create new one.
    auto merge_join = std::make_shared<MergeJoin>(parameters, std::make_shared<const Block>(right_sample_block));
    /// The header of the plan has the columns that the hash join returns.
    if (merge_join->getResultSources() != hash_join->getResultSources())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoin returns other columns than the HashJoin that it replaces");
    if (keep_left_block_order)
        merge_join->keepLeftPipelineInOrder();
    join = std::move(merge_join);

    bool success = true;
    for (const Block & saved_block : right_blocks)
        success = success && join->addChunk(Chunk(saved_block.getColumns(), saved_block.rows()), context);

    switched = true;

    QueryExecutionCounters::addUsedJoinAlgorithm(JoinAlgorithm::PARTIAL_MERGE);

    return success;
}

}
