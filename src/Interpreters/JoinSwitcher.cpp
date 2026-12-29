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
        parameters, right_sample_block_, HashJoinBuildLayout::oneBucket(1), any_take_last_row_, stats_collecting_params_,
        {.owner = HashJoinBuildPolicy::Owner::Auto});

    if (!limits.hasLimits())
        limits.max_bytes = parameters->settings.default_max_bytes_in_join;
}

bool JoinSwitcher::addChunk(Chunk chunk, JoinBuildContext context)
{
    /// `MergeJoin` checks no limits of its own, so it does not matter whether `context` asks for them.
    if (switched)
        return join->addChunk(std::move(chunk), context);

    /// HashJoin with external limits check

    join->addChunk(std::move(chunk), context.callerChecksLimits());
    /// The keys of the blocks that wait for a round are not in the tables yet.
    const auto * hash_join = assert_cast<const HashJoin *>(join.get());
    size_t rows = hash_join->getKeyCountEstimate();
    size_t bytes = hash_join->getByteCountEstimate();

    if (!limits.softCheck(rows, bytes))
        switchJoin();

    return true;
}

void JoinSwitcher::onBuildPhaseFinish()
{
    join->onBuildPhaseFinish();

    if (!switched)
    {
        /// The last round can build larger tables than `addChunk` estimated.
        if (!limits.softCheck(join->getTotalRowCount(), join->getTotalByteCount()))
            switchJoin();
        else /// No switch comes after this check, so nothing takes the right blocks any more.
            assert_cast<HashJoin *>(join.get())->dropRightBlocksKeptForAnotherAlgorithm();
    }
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

void JoinSwitcher::switchJoin()
{
    HashJoin * hash_join = assert_cast<HashJoin *>(join.get());
    hash_join->releaseJoinMaps();

    auto merge_join = std::make_shared<MergeJoin>(parameters, std::make_shared<const Block>(right_sample_block));
    /// The header of the plan has the columns that the hash join returns.
    if (merge_join->getResultSources() != hash_join->getResultSources())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoin returns other columns than the HashJoin that it replaces");
    if (keep_left_block_order)
        merge_join->keepLeftPipelineInOrder();

    while (auto taken = hash_join->takeStoredBlock())
        merge_join->addChunk(Chunk(taken.block.getColumns(), taken.block.rows()), JoinBuildContext::serial());

    join = std::move(merge_join);
    switched = true;

    QueryExecutionCounters::addUsedJoinAlgorithm(JoinAlgorithm::PARTIAL_MERGE);
}

}
