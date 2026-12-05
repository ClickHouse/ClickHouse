#include <Common/typeid_cast.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/QueryExecutionCounters.h>

namespace DB
{

JoinSwitcher::JoinSwitcher(
    std::shared_ptr<TableJoin> table_join_,
    SharedHeader right_sample_block_,
    const bool any_take_last_row_,
    const HashJoinStatsCollectingParams & stats_collecting_params_)
    : limits(table_join_->sizeLimits())
    , switched(false)
    , table_join(table_join_)
    , right_sample_block(right_sample_block_->cloneEmpty())
{
    join = HashJoin::create(
        table_join, right_sample_block_, HashJoinBuildLayout::oneBucket(1), any_take_last_row_, stats_collecting_params_);
    /// Until the build phase ends this join may have to hand its right blocks to `MergeJoin`.
    assert_cast<HashJoin *>(join.get())->keepRightBlocksForAnotherAlgorithm();

    if (!limits.hasLimits())
        limits.max_bytes = table_join->defaultMaxBytes();
}

bool JoinSwitcher::addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context)
{
    std::lock_guard lock(switch_mutex);

    /// `MergeJoin` checks no limits of its own, so it does not matter whether `context` asks for them.
    if (switched)
        return join->addBlockToJoin(block, num_rows, context);

    /// HashJoin with external limits check

    join->addBlockToJoin(block, num_rows, context.callerChecksLimits());
    /// The keys of the blocks that wait for a round are not in the tables yet.
    const auto * hash_join = assert_cast<const HashJoin *>(join.get());
    size_t rows = hash_join->getKeyCountEstimate();
    size_t bytes = JoinSpillBudget::add(join->getTotalByteCount(), hash_join->getNextRoundBytes());

    if (!limits.softCheck(rows, bytes))
        return switchJoin(context);

    return true;
}

void JoinSwitcher::onBuildPhaseFinish()
{
    join->onBuildPhaseFinish();
}

void JoinSwitcher::runPostBuildPhase()
{
    {
        std::lock_guard lock(switch_mutex);
        if (!switched)
        {
            /// The estimate that `addBlockToJoin` checks may miss the tables that the last round built.
            if (!limits.softCheck(join->getTotalRowCount(), join->getTotalByteCount()))
                switchJoin(JoinBuildContext::serial());
            /// The switch to `MergeJoin` happens no later than here: if it did not happen, nothing will take the
            /// right blocks now, so a join that stores only the keys can drop them.
            else
                assert_cast<HashJoin *>(join.get())->dropRightBlocksKeptForAnotherAlgorithm();
        }
    }
    if (join->hasPostBuildPhase())
        join->runPostBuildPhase();
}

bool JoinSwitcher::canPreserveLeftBlockOrder() const
{
    /// The in-memory join has to keep the order on its own, and the order-preserving `MergeJoin` probe covers these joins.
    const auto strictness = table_join->strictness();
    return join->preservesLeftBlockOrder() && !join->hasDelayedBlocks() && isInnerOrLeft(table_join->kind())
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
    BlocksList right_blocks = hash_join->releaseJoinedBlocks();

    /// Destroy old join & create new one.
    auto merge_join = std::make_shared<MergeJoin>(table_join, std::make_shared<const Block>(right_sample_block));
    if (keep_left_block_order)
        merge_join->keepLeftPipelineInOrder();
    /// A switch after the build phase comes after the totals of the right side.
    if (const Block & totals = hash_join->getTotals(); !totals.empty())
        merge_join->setTotals(totals);
    join = std::move(merge_join);

    bool success = true;
    for (const Block & saved_block : right_blocks)
        success = success && join->addBlockToJoin(saved_block, saved_block.rows(), context);

    switched = true;

    QueryExecutionCounters::addUsedJoinAlgorithm(JoinAlgorithm::PARTIAL_MERGE);

    return success;
}

}
