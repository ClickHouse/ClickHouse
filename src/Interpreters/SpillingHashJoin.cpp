#include <Interpreters/SpillingHashJoin.h>

#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Common/ProfileEvents.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/logger_useful.h>

#include <base/unit.h>

#include <algorithm>
#include <atomic>

namespace ProfileEvents
{
extern const Event JoinSpillingHashJoinBytesAtSwitch;
extern const Event JoinSpillingHashJoinSwitchedToGraceJoin;
extern const Event JoinSpillingHashJoinSwitchedToMergeJoin;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

constexpr auto build_step_failed = "A build step of the in-memory join failed";

/// The least share of `max_bytes_before_external_join` of the join of a shard, for one stream of the shard.
/// A hash table with a few rows takes tens of kilobytes, and a threshold which is below it is never
/// reached: the external join splits its buckets up to `grace_hash_join_max_buckets`, or until a split
/// does not help, and then keeps a bucket in memory over the threshold (see `GraceHashJoin::hasMemoryOverflow`).
/// A threshold which is enough for the join must not be divided into shares which are not, so a share is
/// not less than this, or than the whole threshold if it is less. The joins of the shards together keep
/// more than the threshold in memory then, but only if it is less than this for a stream, when what they
/// keep is small anyway.
constexpr size_t min_shard_threshold_for_stream = 1_MiB;

}

SpillingHashJoin::SpillingHashJoin(
    std::shared_ptr<TableJoin> table_join_,
    SharedHeader left_sample_block_,
    SharedHeader right_sample_block_,
    TemporaryDataOnDiskScopePtr tmp_data_,
    size_t initial_num_buckets_,
    size_t max_num_buckets_,
    HashJoinBuildLayout build_layout_,
    const HashJoinStatsCollectingParams & stats_collecting_params_,
    bool any_take_last_row_,
    std::optional<size_t> max_bytes_before_external_join_)
    : log(getLogger("SpillingHashJoin"))
    , table_join(std::move(table_join_))
    , left_sample_block(std::move(left_sample_block_))
    , right_sample_block(right_sample_block_->cloneEmpty())
    , tmp_data(std::move(tmp_data_))
    , initial_num_buckets(initial_num_buckets_)
    , max_num_buckets(max_num_buckets_)
    , any_take_last_row(any_take_last_row_)
    , max_bytes_before_external_join(max_bytes_before_external_join_.value_or(table_join->maxBytesBeforeExternalJoin()))
{
    hash_join = HashJoin::create(table_join, right_sample_block_, build_layout_, any_take_last_row, stats_collecting_params_);
    /// Until the build phase ends this join may have to hand its right blocks to `GraceHashJoin`.
    if (max_bytes_before_external_join > 0 && tmp_data && GraceHashJoin::isSupported(table_join))
    {
        spill_budget = std::make_shared<JoinSpillBudget>(max_bytes_before_external_join);
        hash_join->keepRightBlocksForAnotherAlgorithm();
        hash_join->setSpillBudget(spill_budget, /*limit_stops_each_stream=*/true);
    }
    supports_parallel_non_joined_blocks_processing = hash_join->supportParallelNonJoinedBlocksProcessing();
}

SpillingHashJoin::~SpillingHashJoin() = default;

template <typename F>
decltype(auto) SpillingHashJoin::failIfThrows(const char * what, F && fn)
{
    try
    {
        return fn();
    }
    catch (...)
    {
        fail(what);
        throw;
    }
}

bool SpillingHashJoin::addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context)
{
    if (keep_left_block_order)
    {
        /// MergeJoin cannot build right side concurrently, thus protect it with a mutex
        /// TODO(antaljanosbenjamin): Make SortedBlockWriter multi-threaded
        chassert(!chosen_join->supportParallelJoin());
        std::lock_guard lock(merge_join_insert_mutex);
        return chosen_join->addBlockToJoin(block, num_rows, context);
    }

    return chosen_join->addBlockToJoin(block, num_rows, context);
}

void SpillingHashJoin::tryConvertBuildStreams(JoinBuildContext context)
{
    chassert(grace_join || merge_join);

    if (all_blocks_claimed.load(std::memory_order_acquire))
        return;

    while (true)
    {
        HashJoin::TakenStoredBlock taken_block;
        {
            std::lock_guard lock(convert_mutex);
            taken_block = hash_join->takeStoredBlock(next_build_stream_to_convert);
            if (!taken_block)
            {
                all_blocks_claimed.store(true, std::memory_order_release);
                return;
            }
        }

        if (grace_join)
        {
            grace_join->addTakenBlock(std::move(taken_block), context.callerChecksLimits());
            continue;
        }

        const Block block = taken_block.materialize();
        addBlockToExternalJoin(block, block.rows(), context.callerChecksLimits());
    }
}

bool SpillingHashJoin::addBlockAfterSwitch(const Block & block, size_t num_rows, JoinBuildContext context)
{
    throwIfFailed();
    tryConvertBuildStreams(context);
    if (!hash_join->limitReached())
        return addBlockToExternalJoin(block, num_rows, context);
    /// The in-memory join decides where each stream stops, so the external join takes the block without checking the limits.
    if (!hash_join->stopStream(context.getStream()))
        addBlockToExternalJoin(block, num_rows, context.callerChecksLimits());
    return false;
}

std::string SpillingHashJoin::getName() const
{
    if (!canSpill())
        return hash_join->getName();
    static constexpr auto name_format = "SpillingHashJoin({})";

    return fmt::format(name_format, hash_join->getName());
}

bool SpillingHashJoin::isCloneForShardSupported() const
{
    return state.load(std::memory_order_acquire) == State::COLLECTING && hash_join->isCloneSupported();
}

bool SpillingHashJoin::isCloneSupported() const
{
    return !canSpill() && isCloneForShardSupported();
}

std::shared_ptr<IJoin> SpillingHashJoin::clone(
    const std::shared_ptr<TableJoin> & table_join_, SharedHeader left_sample_block_, SharedHeader right_sample_block_) const
{
    return std::make_shared<SpillingHashJoin>(
        table_join_,
        std::move(left_sample_block_),
        std::move(right_sample_block_),
        tmp_data,
        initial_num_buckets,
        max_num_buckets,
        hash_join->getBuildLayout(),
        HashJoinStatsCollectingParams{},
        any_take_last_row,
        /*max_bytes_before_external_join_=*/0);
}

std::shared_ptr<IJoin> SpillingHashJoin::cloneForShard(
    const std::shared_ptr<TableJoin> & table_join_,
    SharedHeader left_sample_block_,
    SharedHeader right_sample_block_,
    size_t num_streams,
    size_t total_streams) const
{
    /// Divide first, so that a threshold close to the largest number does not overflow.
    const size_t share = max_bytes_before_external_join / std::max<size_t>(1, total_streams) * num_streams;
    const size_t least_share
        = std::min(max_bytes_before_external_join, min_shard_threshold_for_stream * std::max<size_t>(1, num_streams));
    const size_t shard_threshold = canSpill() ? std::max<size_t>({1, share, least_share}) : 0;

    /// The statistics of the sizes of the hash table are about the whole right side: a shard neither
    /// uses nor updates them.
    auto shard_join = std::make_shared<SpillingHashJoin>(
        table_join_,
        std::move(left_sample_block_),
        std::move(right_sample_block_),
        tmp_data,
        initial_num_buckets,
        max_num_buckets,
        hash_join->layoutForShard(num_streams),
        HashJoinStatsCollectingParams{},
        any_take_last_row,
        shard_threshold);

    if (keep_left_block_order)
        shard_join->keepLeftPipelineInOrder();

    return shard_join;
}

bool SpillingHashJoin::supportParallelJoin() const
{
    return hash_join->supportParallelJoin();
}

size_t SpillingHashJoin::getMaxBuildThreads() const
{
    return hash_join->getMaxBuildThreads();
}

bool SpillingHashJoin::resizeProbeSideToMaxStreams() const
{
    return hash_join->resizeProbeSideToMaxStreams();
}

std::string SpillingHashJoin::getAlgorithm() const
{
    switch (state.load(std::memory_order_acquire))
    {
        case State::GRACE_HASH_JOIN:
            return toString(JoinAlgorithm::GRACE_HASH);
        case State::MERGE_JOIN:
            return toString(JoinAlgorithm::PARTIAL_MERGE);
        case State::COLLECTING:
        case State::IN_MEMORY_JOIN:
        case State::FAILED:
            return toString(JoinAlgorithm::HASH);
    }
}

bool SpillingHashJoin::addBlockToJoin(const Block & block, size_t num_rows, JoinBuildContext context)
{
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
        return addBlockAfterSwitch(block, num_rows, context);

    {
        std::shared_lock lock(switch_mutex);
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
        {
            lock.unlock();
            return addBlockAfterSwitch(block, num_rows, context);
        }

        try
        {
            const auto result = hash_join->tryAddBlockToJoin(block, context, HashJoin::SpillCheck::RefuseIfNoRoom);
            if (result != HashJoin::AddBlockResult::Refused)
                return result != HashJoin::AddBlockResult::StopReading;
        }
        catch (...)
        {
            lock.unlock();
            std::unique_lock ulock(switch_mutex);
            fail("Adding a block to the in-memory join failed");
            throw;
        }
    }

    chassert(canSpill());
    {
        std::unique_lock lock(switch_mutex);
        if (state.load(std::memory_order_relaxed) == State::COLLECTING)
            switchToExternalJoinLocked(/*spill_immediately=*/false);
    }
    return addBlockAfterSwitch(block, num_rows, context);
}

ProcessorMemoryStats SpillingHashJoin::getMemoryStats() const
{
    if (build_stage.load(std::memory_order_acquire) == BuildStage::Sealed)
        return {};

    const State cur_state = state.load(std::memory_order_acquire);
    if (cur_state != State::COLLECTING)
    {
        if (cur_state != State::GRACE_HASH_JOIN)
            return {};

        auto res = grace_join->getMemoryStats();
        if (!all_blocks_claimed.load(std::memory_order_acquire))
        {
            const auto unconverted_bytes = hash_join->getRawByteCount();
            res.spillable_memory_bytes = JoinSpillBudget::add(res.spillable_memory_bytes, unconverted_bytes);
            res.need_reserved_memory_bytes = JoinSpillBudget::add(res.need_reserved_memory_bytes, unconverted_bytes);
        }
        return res;
    }

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = hash_join->getRawByteCount();
    res.need_reserved_memory_bytes = res.spillable_memory_bytes;
    return res;
}

size_t SpillingHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes || build_stage.load(std::memory_order_acquire) == BuildStage::Sealed)
        return 0;

    std::unique_lock lock(switch_mutex);
    throwIfFailed();
    if (build_stage.load(std::memory_order_relaxed) == BuildStage::BuildingTables)
    {
        /// A failing worker takes `switch_mutex` while it holds `step_mutex`, so stop the workers and wait for `step_mutex`
        /// with `switch_mutex` released.
        lock.unlock();
        hash_join->stopLastRound();
        std::unique_lock step_lock(step_mutex);
        lock.lock();
        throwIfFailed();
        if (build_stage.load(std::memory_order_relaxed) == BuildStage::BuildingTables)
        {
            failIfThrows(build_step_failed, [&] { hash_join->closeLastRound(); });
            build_stage.store(BuildStage::AfterLastRound, std::memory_order_release);
        }
    }
    if (build_stage.load(std::memory_order_relaxed) == BuildStage::Sealed)
        return 0;

    if (state.load(std::memory_order_relaxed) != State::COLLECTING)
    {
        lock.unlock();
        return grace_join ? grace_join->spill(at_least_bytes) : 0;
    }

    if (build_stage.load(std::memory_order_relaxed) == BuildStage::ReadingRightInput)
    {
        const size_t freed
            = failIfThrows("An early round of the in-memory join failed", [&] { return hash_join->tryFreeByEarlyRound(at_least_bytes); });
        if (freed > 0)
            return freed;
    }

    const size_t before = hash_join->getRawByteCount();
    switchToExternalJoinLocked(/*spill_immediately=*/true);
    const size_t after = getTotalByteCount();
    return before > after ? before - after : 0;
}

void SpillingHashJoin::switchToExternalJoinLocked(bool spill_immediately)
{
    /// The target is pinned at plan time: MergeJoin when the plan requires the left stream's row
    /// order (the pipeline was then built without the delayed-block transforms GraceHashJoin
    /// needs), GraceHashJoin otherwise.
    const State target_state = keep_left_block_order ? State::MERGE_JOIN : State::GRACE_HASH_JOIN;
    const JoinAlgorithm target_algorithm = keep_left_block_order ? JoinAlgorithm::PARTIAL_MERGE : JoinAlgorithm::GRACE_HASH;
    const ProfileEvents::Event switch_event = keep_left_block_order
        ? ProfileEvents::JoinSpillingHashJoinSwitchedToMergeJoin
        : ProfileEvents::JoinSpillingHashJoinSwitchedToGraceJoin;

    /// A scheduler-requested switch must partition the data, not just rebuild it in one bucket.
    /// Meaningful only for GraceHashJoin: the MergeJoin fallback always spills immediately by
    /// construction - `spillRightBlocksToDisk` switches to the disk writer before the first
    /// drained block.
    const size_t num_buckets = spill_immediately ? std::max<size_t>(initial_num_buckets, 2) : initial_num_buckets;

    const auto make_external_join = [&]() -> JoinPtr
    {
        if (keep_left_block_order)
        {
            merge_join = std::make_shared<MergeJoin>(
                table_join,
                std::make_shared<const Block>(right_sample_block),
                SizeLimits(/*max_rows_=*/0, max_bytes_before_external_join, OverflowMode::THROW));
            merge_join->spillRightBlocksToDisk();
            merge_join->keepLeftPipelineInOrder();
            return merge_join;
        }

        grace_join = std::make_shared<GraceHashJoin>(
            num_buckets,
            max_num_buckets,
            table_join,
            left_sample_block,
            std::make_shared<const Block>(right_sample_block),
            tmp_data,
            any_take_last_row,
            max_bytes_before_external_join,
            getMaxBuildThreads(),
            spill_budget);
        grace_join->initialize(*left_sample_block);
        return grace_join;
    };

    const size_t held_bytes = hash_join->getTotalByteCount();
    LOG_DEBUG(
        log,
        "{}, switching to {}: {} holds {} bytes and {} keys",
        spill_immediately ? "Spill requested under memory pressure" : "Memory spill threshold reached",
        keep_left_block_order ? "MergeJoin (the plan requires the left block order)" : "GraceHashJoin",
        hash_join->getName(),
        held_bytes,
        hash_join->getTotalRowCount());
    ProfileEvents::increment(switch_event);
    ProfileEvents::increment(ProfileEvents::JoinSpillingHashJoinBytesAtSwitch, held_bytes);

    failIfThrows(
        keep_left_block_order ? "Switching the join to MergeJoin failed" : "Switching the join to GraceHashJoin failed",
        [&]
        {
            /// The empty tables of the new join count against the spill budget, so release the old maps first.
            hash_join->releaseJoinMaps();
            chosen_join = make_external_join();
            /// While the build streams replay the stored blocks into `GraceHashJoin`, a new block of another stream can reach a
            /// `break` limit, and the blocks that are still to replay would then be dropped, though they came first. So with
            /// several streams the replay runs before any new block. `spill` has no build stream of its own, so it replays too.
            const auto & limits = table_join->sizeLimits();
            const bool new_block_can_stop_replay = grace_join && getMaxBuildThreads() > 1
                && build_stage.load(std::memory_order_relaxed) == BuildStage::ReadingRightInput && limits.hasLimits()
                && limits.overflow_mode == OverflowMode::BREAK && !table_join->legacyJoinSizeLimitsTriggerSpilling()
                && !hash_join->limitReached();
            /// Under the exclusive lock, before the new join is published, so that the `serial` context of the replay does not
            /// overlap another insert into that join.
            if (spill_immediately || new_block_can_stop_replay)
                tryConvertBuildStreams(JoinBuildContext::serial());
        });

    state.store(target_state, std::memory_order_release);
    QueryExecutionCounters::addUsedJoinAlgorithm(target_algorithm);
}

void SpillingHashJoin::fail(const char * what) noexcept
{
    if (state.load(std::memory_order_relaxed) == State::FAILED)
        return;
    failure = std::current_exception();
    failure_context = what;
    state.store(State::FAILED, std::memory_order_release);
}

void SpillingHashJoin::throwIfFailed() const
{
    if (state.load(std::memory_order_acquire) == State::FAILED)
        throw Exception(getExceptionErrorCode(failure), "{}: {}", failure_context, getExceptionMessage(failure, /*with_stacktrace=*/false));
}

void SpillingHashJoin::onBuildStreamInputFinished(size_t stream)
{
    std::shared_lock lock(switch_mutex);
    if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        hash_join->onStreamInputFinished(stream);
}

void SpillingHashJoin::onBuildPhaseFinish()
{
    std::unique_lock lock(switch_mutex);
    throwIfFailed();
    build_stage.store(BuildStage::RightInputFinished, std::memory_order_release);
}

size_t SpillingHashJoin::beginNextBuildStep()
{
    std::unique_lock lock(switch_mutex);
    throwIfFailed();

    const BuildStage stage = build_stage.load(std::memory_order_relaxed);
    if (stage == BuildStage::ReadingRightInput || stage == BuildStage::Sealed)
        return 0;

    const auto collecting = [this] { return state.load(std::memory_order_relaxed) == State::COLLECTING; };
    if (stage == BuildStage::RightInputFinished || stage == BuildStage::BuildingTables)
    {
        bool fit = true;
        if (stage == BuildStage::BuildingTables)
            fit = failIfThrows(build_step_failed, [&] { return hash_join->closeLastRound(); });
        else if (collecting())
        {
            const auto start
                = failIfThrows(build_step_failed, [&] { return hash_join->openLastRound(HashJoin::SpillCheck::RefuseIfNoRoom); });
            if (start.status == HashJoin::LastRoundStatus::Opened)
            {
                build_stage.store(BuildStage::BuildingTables, std::memory_order_release);
                return start.max_workers;
            }
            fit = start.status == HashJoin::LastRoundStatus::NothingToInsert;
        }
        if (!fit && collecting())
            switchToExternalJoinLocked(/*spill_immediately=*/false);
        build_stage.store(BuildStage::AfterLastRound, std::memory_order_release);
    }

    if (canSpill() && collecting())
    {
        /// Must run outside `switch_mutex` so a scheduler-triggered `spill` can switch to the external join before seal.
        lock.unlock();
        syncJoinSpillBeforeSeal(&spillable);
        lock.lock();
        throwIfFailed();
    }

    if (collecting())
    {
        LOG_DEBUG(
            log,
            "All blocks fit in memory ({} bytes, {} keys), promoting HashJoin",
            hash_join->getTotalByteCount(),
            hash_join->getTotalRowCount());
        chosen_join = hash_join;
        state.store(State::IN_MEMORY_JOIN, std::memory_order_release);
    }
    else if (!all_blocks_claimed.load(std::memory_order_acquire))
    {
        build_stage.store(BuildStage::ConvertingBuildStreams, std::memory_order_release);
        return keep_left_block_order || hash_join->getRawByteCount() == 0 ? 1 : getMaxBuildThreads();
    }

    build_stage.store(BuildStage::Sealed, std::memory_order_release);
    lock.unlock();
    chosen_join->onBuildPhaseFinish();
    if (chosen_join == hash_join && canSpill())
        hash_join->dropRightBlocksKeptForAnotherAlgorithm();
    chosen_join->runPostBuildPhase();
    return 0;
}

void SpillingHashJoin::runBuildStep(size_t stream)
{
    std::shared_lock step_lock(step_mutex);
    const BuildStage stage = build_stage.load(std::memory_order_acquire);
    if (stage == BuildStage::BuildingTables || stage == BuildStage::ConvertingBuildStreams)
    {
        try
        {
            if (stage == BuildStage::BuildingTables)
                hash_join->runBuildStep(stream);
            else
                tryConvertBuildStreams(JoinBuildContext::forStream(stream, getMaxBuildThreads()));
        }
        catch (...)
        {
            std::unique_lock lock(switch_mutex);
            fail(stage == BuildStage::BuildingTables ? build_step_failed : "Converting the build streams to the external join failed");
            throw;
        }
    }
}

void SpillingHashJoin::cancelBuildSteps()
{
    hash_join->stopLastRound();
    std::unique_lock step_lock(step_mutex);
    std::unique_lock lock(switch_mutex);
    if (build_stage.load(std::memory_order_relaxed) == BuildStage::BuildingTables)
    {
        try
        {
            hash_join->closeLastRound();
        }
        catch (...) /// Ok: `fail` saves it for `throwIfFailed`
        {
            fail(build_step_failed);
        }
    }
    build_stage.store(BuildStage::Sealed, std::memory_order_release);
}

void SpillingHashJoin::runPostBuildPhase()
{
    /// One worker takes every share of a build step.
    while (beginNextBuildStep())
        runBuildStep(0);
}

bool SpillingHashJoin::canPreserveLeftBlockOrder() const
{
    /// The in-memory join processes the probe side when the build fits under the threshold, so it
    /// must preserve the order on its own.
    bool in_memory_join_preserves_order = hash_join->preservesLeftBlockOrder();
    if (!canSpill())
        return in_memory_join_preserves_order;

    /// Hash-key equality must survive the switch: the hash join matches the key's byte
    /// representation while MergeJoin matches with `compareAt`, and for some types the two
    /// disagree - floating point (`-0.0` == `+0.0`, NaNs with different payloads compare equal
    /// but hash differently), `JSON` and `Dynamic` (the hash depends on the physical layout) -
    /// also when nested. Crossing the spill threshold must not change the result, so such keys
    /// cannot take the order-preserving fallback (see `keyTypeBreaksHashSharding`).
    auto keys_preserve_hash_equality = [this]
    {
        auto keys_ok = [](const Names & key_names, const Block & header)
        {
            for (const auto & name : key_names)
            {
                const auto * key = header.findByName(name);
                /// Be conservative when a key column cannot be found.
                if (!key || QueryPlanOptimizations::keyTypeBreaksHashSharding(*key->type))
                    return false;
            }
            return true;
        };

        const auto & on_clause = table_join->getOnlyClause();
        return keys_ok(on_clause.key_names_left, *left_sample_block) && keys_ok(on_clause.key_names_right, right_sample_block);
    };

    /// The spill fallback must be able to run as an order-preserving MergeJoin. `any_take_last_row`
    /// has no MergeJoin counterpart: it picks the first match in the right sort order instead.
    bool merge_join_fallback_is_possible = MergeJoin::isSupported(table_join)
        && (table_join->strictness() == JoinStrictness::Any || table_join->strictness() == JoinStrictness::All)
        && isInnerOrLeft(table_join->kind()) && !(any_take_last_row && table_join->strictness() == JoinStrictness::Any)
        && keys_preserve_hash_equality();

    return in_memory_join_preserves_order && merge_join_fallback_is_possible;
}

void SpillingHashJoin::keepLeftPipelineInOrder()
{
    /// The callers must check `canPreserveLeftBlockOrder` first (see IJoin::keepLeftPipelineInOrder).
    /// In particular, RIGHT and FULL joins can never keep the left order: the non-joined right
    /// rows are emitted out of band and have no position in the left order.
    if (!canPreserveLeftBlockOrder())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "SpillingHashJoin cannot preserve the left block order for this join");

    /// The pin must land before the build phase starts: the choice of the spill fallback and the
    /// delayed-block transforms in the pipeline depend on it.
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "SpillingHashJoin got the left-order pin after the build phase started");

    keep_left_block_order = true;
}

void SpillingHashJoin::onProbePhaseFinish(std::optional<size_t> matched_right_rows)
{
    chosen_join->onProbePhaseFinish(matched_right_rows);
}

void SpillingHashJoin::setEnableLazyColumnsIndexing(bool value)
{
    hash_join->setEnableLazyColumnsIndexing(value);
}

void SpillingHashJoin::checkTypesOfKeys(const Block & block) const
{
    hash_join->checkTypesOfKeys(block);
}

void SpillingHashJoin::initialize(const Block & sample_block)
{
    left_sample_block = std::make_shared<const Block>(sample_block.cloneEmpty());
    hash_join->initialize(sample_block);
}

JoinResultPtr SpillingHashJoin::joinBlock(Block block)
{
    /// During header computation (transformHeader), `joinBlock` is called with an empty block
    /// before any data is added. Delegate to the appropriate join in COLLECTING state.
    if (state.load(std::memory_order_acquire) == State::COLLECTING)
        return hash_join->joinBlock(std::move(block));

    return chosen_join->joinBlock(std::move(block));
}

void SpillingHashJoin::setTotals(const Block & block)
{
    std::lock_guard lock(totals_mutex);
    IJoin::setTotals(block);
}

const Block & SpillingHashJoin::getTotals() const
{
    std::lock_guard lock(totals_mutex);
    return IJoin::getTotals();
}

size_t SpillingHashJoin::getTotalRowCount() const
{
    if (state.load(std::memory_order_acquire) == State::COLLECTING)
        return hash_join->getTotalRowCount();
    return chosen_join->getTotalRowCount();
}

size_t SpillingHashJoin::getTotalByteCount() const
{
    if (state.load(std::memory_order_acquire) == State::COLLECTING)
        return hash_join->getTotalByteCount();
    return chosen_join->getTotalByteCount();
}

bool SpillingHashJoin::alwaysReturnsEmptySet() const
{
    if (state.load(std::memory_order_acquire) == State::COLLECTING)
        return hash_join->alwaysReturnsEmptySet();
    return chosen_join->alwaysReturnsEmptySet();
}

StepAnalysisReport SpillingHashJoin::getAnalysisReport() const
{
    /// This method always runs after the built phase, so in principal we could have
    /// written it without this if statement. However, we keep it
    /// for canonicity with the other accessors and safety in case the call order ever changes.
    if (state.load(std::memory_order_acquire) == State::COLLECTING)
    {
        return hash_join->getAnalysisReport();
    }
    return chosen_join->getAnalysisReport();
}

bool SpillingHashJoin::supportParallelNonJoinedBlocksProcessing() const
{
    return supports_parallel_non_joined_blocks_processing;
}

bool SpillingHashJoin::isParallelNonJoinedProcessingEnabled() const
{
    return state == State::IN_MEMORY_JOIN && supports_parallel_non_joined_blocks_processing
        && chosen_join->supportParallelNonJoinedBlocksProcessing();
}

IBlocksStreamPtr
SpillingHashJoin::getNonJoinedBlocks(const Block & left_sample_block_, const Block & result_sample_block, UInt64 max_block_size) const
{
    chassert(chosen_join);
    return chosen_join->getNonJoinedBlocks(left_sample_block_, result_sample_block, max_block_size);
}

IBlocksStreamPtr SpillingHashJoin::getNonJoinedBlocks(
    const Block & left_sample_block_, const Block & result_sample_block, UInt64 max_block_size, size_t stream_idx, size_t num_streams) const
{
    chassert(chosen_join);
    return chosen_join->getNonJoinedBlocks(left_sample_block_, result_sample_block, max_block_size, stream_idx, num_streams);
}

IBlocksStreamPtr SpillingHashJoin::getDelayedBlocks()
{
    chassert(chosen_join);
    return chosen_join->getDelayedBlocks();
}

DelayedBlocksBuildPtr SpillingHashJoin::getDelayedBlocksBuild(size_t num_streams)
{
    chassert(chosen_join);
    return chosen_join->getDelayedBlocksBuild(num_streams);
}

bool SpillingHashJoin::isDelayedBlocksProcessingEnabled() const
{
    /// `hasDelayedBlocks` is false under the left-order pin: the pipeline is then built without
    /// the delayed-block transforms, and the MergeJoin fallback has none to process anyway (it
    /// inherits the nullptr `IJoin::getDelayedBlocks`). The conjunction is defensive - no
    /// `JoiningTransform` with a delayed input can observe a pinned join.
    return hasDelayedBlocks() && state.load(std::memory_order_acquire) != State::IN_MEMORY_JOIN;
}

}
