#include <Common/typeid_cast.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/HashJoin/HashJoin.h>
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
    size_t rows = join->getTotalRowCount();
    size_t bytes = join->getTotalByteCount();

    if (!limits.softCheck(rows, bytes))
    {
        /// Another build stream may still hold blocks stored uncompressed before `enable_join_in_memory_compression`
        /// decided to compress; count them compressed before deciding to switch.
        assert_cast<HashJoin *>(join.get())->compressPendingBuildStreams();
        rows = join->getTotalRowCount();
        bytes = join->getTotalByteCount();
        if (!limits.softCheck(rows, bytes))
            return switchJoin(context);
    }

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
    auto right_blocks = hash_join->releaseJoinedBlocks(true);

    /// Destroy old join & create new one.
    auto merge_join = std::make_shared<MergeJoin>(table_join, std::make_shared<const Block>(right_sample_block));
    if (keep_left_block_order)
        merge_join->keepLeftPipelineInOrder();
    join = std::move(merge_join);

    /// Consume the released blocks one by one: each is decompressed (if the hash join compressed
    /// its stored data with `enable_join_in_memory_compression`) and freed right after insertion.
    bool success = true;
    while (success && !right_blocks.empty())
    {
        Block saved_block = right_blocks.next();
        success = join->addBlockToJoin(saved_block, saved_block.rows(), context);
    }

    switched = true;

    QueryExecutionCounters::addUsedJoinAlgorithm(JoinAlgorithm::PARTIAL_MERGE);

    return success;
}

}
