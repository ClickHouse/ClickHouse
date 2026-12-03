#include <Interpreters/SpillingHashJoin.h>

#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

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
extern const int FAULT_INJECTED;
extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
extern const char spilling_hash_join_throw_after_maps_release[];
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
    bool any_take_last_row_)
    : log(getLogger("SpillingHashJoin"))
    , table_join(std::move(table_join_))
    , left_sample_block(std::move(left_sample_block_))
    , right_sample_block(right_sample_block_->cloneEmpty())
    , tmp_data(std::move(tmp_data_))
    , initial_num_buckets(initial_num_buckets_)
    , max_num_buckets(max_num_buckets_)
    , any_take_last_row(any_take_last_row_)
    , max_bytes_before_external_join(table_join->maxBytesBeforeExternalJoin())
{
    hash_join = HashJoin::create(table_join, right_sample_block_, build_layout_, any_take_last_row, stats_collecting_params_);
    /// Until the build phase ends this join may have to hand its right blocks to `GraceHashJoin`.
    hash_join->keepRightBlocksForAnotherAlgorithm();
    spill_budget = std::make_unique<JoinSpillBudget>(max_bytes_before_external_join);
    hash_join->setSpillBudget(spill_budget.get(), /*limit_stops_each_stream=*/true);
    supports_parallel_non_joined_blocks_processing = hash_join->supportParallelNonJoinedBlocksProcessing();
}

SpillingHashJoin::~SpillingHashJoin() = default;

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

    const size_t num_build_streams = hash_join->getMaxBuildThreads();
    while (true)
    {
        HashJoin::StoredBlocksList taken;
        {
            std::lock_guard lock(convert_mutex);
            for (; next_build_stream_to_convert < num_build_streams; ++next_build_stream_to_convert)
            {
                taken = hash_join->takeBuildStreamBlock(next_build_stream_to_convert);
                if (!taken.empty())
                    break;
            }
            if (taken.empty())
            {
                all_blocks_claimed.store(true, std::memory_order_release);
                return;
            }
        }

        if (grace_join)
        {
            grace_join->addHandedOverBlock(std::move(taken), context.callerChecksLimits());
            continue;
        }

        const auto bytes = HashJoin::takenBlockBytes(taken);
        SCOPE_EXIT({ hash_join->releaseTakenBlock(bytes); });
        const Block block = hash_join->materializeTakenBlock(std::move(taken));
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
    static constexpr auto name_format = "SpillingHashJoin({})";

    return fmt::format(name_format, hash_join->getName());
}

bool SpillingHashJoin::supportParallelJoin() const
{
    return hash_join->supportParallelJoin();
}

size_t SpillingHashJoin::getMaxBuildThreads() const
{
    return hash_join->getMaxBuildThreads();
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
    /// Fast path: already switched to the external join (no switch lock needed).
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
        return addBlockAfterSwitch(block, num_rows, context);

    for (bool retried = false;; retried = true)
    {
        helpEarlyRound(context.getStream());
        bool refused = false;
        bool res = true;
        bool limits_round = false;
        {
            /// Shared so build threads do not serialize, but still excludes them while it is drained.
            std::shared_lock lock(switch_mutex);
            if (state.load(std::memory_order_acquire) != State::COLLECTING)
                break;
            res = hash_join->addBlockToJoin(block, context, refused);
            limits_round = !refused && hash_join->wantsRoundForLimits();
        }
        /// A round that made room lets the refused block try once more: a round this stream runs, or one that another stream
        /// inserts now.
        const bool round_done = (hash_join->wantsEarlyRound() && runEarlyRound(context, /*needed=*/refused || limits_round))
            || (refused && waitForEarlyRoundToClose());
        if (!refused)
        {
            if (limits_round)
                waitForLimitsRound(context);
            return res && !hash_join->limitStopsStream(context.getStream());
        }
        if (!round_done || retried)
            break;
    }

    switchToExternalJoin(context);
    return addBlockAfterSwitch(block, num_rows, context);
}

void SpillingHashJoin::onBuildStreamsWaiting(size_t waiting)
{
    waiting_build_streams.store(waiting, std::memory_order_relaxed);
}

bool SpillingHashJoin::runEarlyRound(JoinBuildContext context, bool needed)
{
    if (!needed && waiting_build_streams.load(std::memory_order_relaxed) * 2 >= context.getNumStreams() && context.getNumStreams() > 1)
        return true;
    /// A stream that loses the claim goes on: it does not queue for the round.
    if (round_claimed.exchange(true, std::memory_order_acq_rel))
        return true;
    SCOPE_EXIT({
        std::lock_guard round_lock(round_mutex);
        round_claimed.store(false, std::memory_order_release);
        round_cv.notify_all();
    });

    std::shared_ptr<HashJoinRound> round;
    bool fits = true;
    {
        /// Exclusive only to take the waiting lists and size the tables.
        std::unique_lock lock(switch_mutex);
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
            return false;
        if (!hash_join->wantsEarlyRound())
            return true;
        HashJoin::RoundResult result;
        try
        {
            round = hash_join->openRound(/*last=*/false, /*checked=*/true, result);
        }
        catch (...)
        {
            fail("A round of the in-memory join failed");
            throw;
        }
        if (!round)
            fits = result == HashJoin::RoundResult::Done;
        /// No stream can help a round of one worker: it inserts alone, under the lock.
        else if (HashJoin::roundWorkers(*round) <= 1)
        {
            /// Also after a throw: the round ends under the lock, before a switch releases the maps it counts in.
            SCOPE_EXIT({ round.reset(); });
            insertRoundShare(*round, context.getStream());
            fits = closeRound(*round);
        }
        else
        {
            std::lock_guard round_lock(round_mutex);
            early_round = round;
            early_round_running = true;
        }
    }

    if (round)
    {
        /// After the close, or after a throw: a switch waits for this. A round that a throw left ends first, under the lock,
        /// so that it cannot end after the switch released the maps it counts in.
        SCOPE_EXIT({
            if (round)
            {
                std::unique_lock lock(switch_mutex);
                round.reset();
            }
            std::lock_guard round_lock(round_mutex);
            early_round_running = false;
            round_cv.notify_all();
        });
        {
            /// Whatever happens, no helper still inserts when this scope ends: helpers only insert, they never wait for the
            /// pipeline.
            SCOPE_EXIT({
                std::unique_lock round_lock(round_mutex);
                early_round.reset();
                round_cv.wait(round_lock, [&] { return early_round_helpers == 0; });
            });
            insertRoundShare(*round, context.getStream());
        }
        /// A helper may have failed.
        throwIfFailed();
        /// Exclusive only to erase the dropped blocks from the stream lists.
        std::unique_lock lock(switch_mutex);
        fits = closeRound(*round);
        round.reset();
    }

    if (fits)
        return true;
    switchToExternalJoin(context);
    return false;
}

void SpillingHashJoin::helpEarlyRound(size_t stream)
{
    /// Not a reference: the stream that runs the round keeps it until no helper is left, and then ends it under the lock.
    HashJoinRound * round = nullptr;
    {
        std::lock_guard round_lock(round_mutex);
        if (!early_round)
            return;
        round = early_round.get();
        ++early_round_helpers;
    }
    SCOPE_EXIT({
        std::lock_guard round_lock(round_mutex);
        --early_round_helpers;
        round_cv.notify_all();
    });
    insertRoundShare(*round, stream);
}

void SpillingHashJoin::waitForLimitsRound(JoinBuildContext context)
{
    while (true)
    {
        {
            std::unique_lock round_lock(round_mutex);
            round_cv.wait(round_lock, [&] { return !round_claimed.load(std::memory_order_acquire); });
        }
        {
            std::shared_lock lock(switch_mutex);
            if (state.load(std::memory_order_acquire) != State::COLLECTING || !hash_join->hasWaitingBlocks(context.getStream())
                || !hash_join->wantsEarlyRound())
                return;
        }
        if (!runEarlyRound(context, /*needed=*/true))
            return;
    }
}

bool SpillingHashJoin::waitForEarlyRoundToClose()
{
    std::unique_lock round_lock(round_mutex);
    if (!early_round_running)
        return false;
    round_cv.wait(round_lock, [&] { return !early_round_running; });
    return true;
}

void SpillingHashJoin::waitForEarlyRound(std::unique_lock<SharedMutex> & lock)
{
    /// The inserts of an early round run without the lock. The round closes before the join may switch.
    while (true)
    {
        {
            std::lock_guard round_lock(round_mutex);
            if (!early_round_running)
                return;
        }
        lock.unlock();
        waitForEarlyRoundToClose();
        lock.lock();
    }
}

bool SpillingHashJoin::closeRound(HashJoinRound & round)
{
    try
    {
        return hash_join->closeRound(round) == HashJoin::RoundResult::Done;
    }
    catch (...)
    {
        fail("A round of the in-memory join failed");
        throw;
    }
}

ProcessorMemoryStats SpillingHashJoin::getMemoryStats() const
{
    /// `spill` does nothing once the build phase finished, so the scheduler moves on to a spillable that can free memory.
    if (build_phase_finished.load(std::memory_order_relaxed))
        return {};

    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        /// Nothing to report for the MergeJoin fallback either: it writes the right side through
        /// its disk writer as it arrives, so a pinned join holds no spillable memory.
        if (!grace_join)
            return {};

        auto res = grace_join->getMemoryStats();
        if (getMaxBuildThreads() > 1)
        {
            /// The blocks that the grace join has not taken over yet still count in the HashJoin.
            const auto unconverted_bytes = hash_join->getRawByteCount();
            res.spillable_memory_bytes += unconverted_bytes;
            res.need_reserved_memory_bytes += unconverted_bytes;
        }
        return res;
    }

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = hash_join->getRawByteCount();
    /// The released blocks stay alive while the grace join re-inserts them, and the next round allocates its tables.
    res.need_reserved_memory_bytes = JoinSpillBudget::add(res.spillable_memory_bytes, hash_join->getNextRoundBytes());
    return res;
}

size_t SpillingHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes)
        return 0;

    /// No round, switch or end of the build phase runs while the spill reads the join and acts on it.
    std::unique_lock lock(switch_mutex);
    throwIfFailed();
    /// As when the build streams have finished: the last round or the hand-over may run now.
    if (build_phase_finished.load(std::memory_order_relaxed))
        return 0;
    /// The MergeJoin fallback spills by construction, so a pinned join has nothing more to
    /// release here (`grace_join` stays null).
    if (state.load(std::memory_order_relaxed) != State::COLLECTING)
        return grace_join ? grace_join->spill(at_least_bytes) : 0;
    /// A stream runs an early round. Its close decides whether the join fits, and the switch after a round that did not fit is
    /// that stream's.
    if (round_claimed.load(std::memory_order_acquire))
        return 0;
    const size_t before = getTotalByteCount();
    /// A join that drops blocks inserts the waiting ones first, and switches only if that frees too little.
    if (hash_join->earlyRoundMayFree() && runRound(/*last=*/false))
    {
        const size_t after = getTotalByteCount();
        if (before > after && before - after >= at_least_bytes)
            return before - after;
    }
    /// In the same hold: after a round that did not fit, only the switch may follow, so the build phase must not end in between.
    switchUnderLock(JoinBuildContext::serial(), /*spill_immediately=*/true);
    const size_t after = getTotalByteCount();
    /// Check the new grace bucket's spillable estimate before requesting a repartition.
    return before > after ? before - after : 0;
}

void SpillingHashJoin::switchToExternalJoin(JoinBuildContext context, bool hand_over)
{
    {
        std::unique_lock lock(switch_mutex);
        waitForEarlyRound(lock);
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
            return;
        switchUnderLock(context, /*spill_immediately=*/false);
    }

    if (hand_over)
        tryConvertBuildStreams(context);
}

void SpillingHashJoin::switchUnderLock(JoinBuildContext context, bool spill_immediately)
{
    /// The target is pinned at plan time: MergeJoin when the plan requires the left stream's row
    /// order (the pipeline was then built without the delayed-block transforms GraceHashJoin
    /// needs), GraceHashJoin otherwise. Everything but the target join creation is the same.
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

    /// `grace_join` and `merge_join` are set only once the join is ready: `getMemoryStats` reads `grace_join` after a failure too.
    const auto make_external_join = [&]() -> JoinPtr
    {
        if (keep_left_block_order)
        {
            auto join = std::make_shared<MergeJoin>(
                table_join,
                std::make_shared<const Block>(right_sample_block),
                SizeLimits(/*max_rows_=*/0, max_bytes_before_external_join, OverflowMode::THROW));
            join->spillRightBlocksToDisk();
            join->keepLeftPipelineInOrder();
            merge_join = join;
            return join;
        }

        auto join = std::make_shared<GraceHashJoin>(
            num_buckets,
            max_num_buckets,
            table_join,
            left_sample_block,
            std::make_shared<const Block>(right_sample_block),
            tmp_data,
            any_take_last_row,
            max_bytes_before_external_join,
            getMaxBuildThreads());
        join->initialize(*left_sample_block);
        join->setHandOverSource(hash_join);
        grace_join = join;
        return join;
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

    try
    {
        chosen_join = make_external_join();
        /// The maps go before the new state is published, so that no insert into the external join counts them.
        hash_join->releaseJoinMaps();
        /// `spill` has no build-stream identity. Replay under the exclusive lock before publishing
        /// the new join, so its `serial` context cannot overlap another insert into that join.
        if (spill_immediately)
        {
            fiu_do_on(FailPoints::spilling_hash_join_throw_after_maps_release,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the in-memory maps were released");
            });
            tryConvertBuildStreams(context);
        }
    }
    catch (...)
    {
        /// The maps may be freed and some blocks gone too, so neither join can take another block. A retry would build the
        /// external join from what is left. Threads waiting on the lock must see the failure, not `COLLECTING`.
        fail(fmt::format("Switching the join to {} failed", keep_left_block_order ? "MergeJoin" : "GraceHashJoin"));
        throw;
    }

    state.store(target_state, std::memory_order_release);
    QueryExecutionCounters::addUsedJoinAlgorithm(target_algorithm);
}

void SpillingHashJoin::fail(const String & what)
{
    /// The first failure is kept. A stream that fails at the same time throws its own exception and writes nothing here.
    if (failure_claimed.exchange(true, std::memory_order_acq_rel))
        return;
    failure_code = getCurrentExceptionCode();
    failure_message = fmt::format("{}: {}", what, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    state.store(State::FAILED, std::memory_order_release);
}

void SpillingHashJoin::throwIfFailed() const
{
    /// Each thread gets its own exception, because the pipeline appends to the message of the one it catches.
    if (state.load(std::memory_order_acquire) == State::FAILED)
        throw Exception(failure_code, "{}", failure_message);
}

/// The build streams insert shares of the last round.
class SpillingHashJoin::LastRoundStep final : public JoinBuildStep
{
public:
    LastRoundStep(SpillingHashJoin & join_, std::shared_ptr<HashJoinRound> round_) : join(join_), round(std::move(round_)) {}

    size_t numWorkers() const override { return HashJoin::roundWorkers(*round); }
    void run(size_t stream) override { join.insertRoundShare(*round, stream); }

private:
    SpillingHashJoin & join;
    std::shared_ptr<HashJoinRound> round;
};

/// The build streams hand the blocks of `hash_join` over to the external join.
class SpillingHashJoin::HandOverStep final : public JoinBuildStep
{
public:
    HandOverStep(SpillingHashJoin & join_, size_t num_workers_) : join(join_), num_workers(num_workers_) {}

    size_t numWorkers() const override { return num_workers; }
    void run(size_t stream) override
    {
        join.tryConvertBuildStreams(JoinBuildContext::forStream(stream, num_workers));
    }

private:
    SpillingHashJoin & join;
    const size_t num_workers;
};

void SpillingHashJoin::insertRoundShare(HashJoinRound & round, size_t stream)
{
    try
    {
        hash_join->insertRoundShare(round, stream);
    }
    catch (...)
    {
        fail("A round of the in-memory join failed");
        throw;
    }
}

JoinBuildStepPtr SpillingHashJoin::nextBuildStep()
{
    throwIfFailed();
    bool fits = true;
    {
        std::unique_lock lock(switch_mutex);
        if (hand_over_pending)
        {
            /// The streams handed the blocks over.
            hand_over_pending = false;
        }
        else if (last_round)
        {
            /// Every stream with a share has run it.
            const auto round = std::move(last_round);
            fits = closeRound(*round);
        }
        else if (!std::exchange(build_end_pending, false))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A build step was asked for after the build ended");
        /// The join may have switched before the end of the build.
        else if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            if (!hash_join->hasWaitingBlocks())
                fits = fitsWithoutRound();
            else
            {
                HashJoin::RoundResult result;
                try
                {
                    last_round = hash_join->openRound(/*last=*/true, /*checked=*/true, result);
                }
                catch (...)
                {
                    fail("A round of the in-memory join failed");
                    throw;
                }
                if (last_round)
                    return std::make_shared<LastRoundStep>(*this, last_round);
                fits = result == HashJoin::RoundResult::Done;
            }
        }

        if (fits && state.load(std::memory_order_relaxed) == State::COLLECTING)
            promoteHashJoin();
    }

    if (!fits)
    {
        switchToExternalJoin(JoinBuildContext::serial(), /*hand_over=*/false);
        /// `MergeJoin` takes one block at a time.
        size_t stored_blocks = 0;
        if (grace_join)
            for (const auto & build_stream : hash_join->getJoinedData()->build_streams)
                stored_blocks += build_stream.columns.size();
        hand_over_pending = true;
        return std::make_shared<HandOverStep>(*this, std::clamp<size_t>(stored_blocks, 1, getMaxBuildThreads()));
    }

    finishChosenJoin();
    return nullptr;
}

void SpillingHashJoin::abandonBuildSteps()
{
    std::unique_lock lock(switch_mutex);
    last_round.reset();
}

bool SpillingHashJoin::runRound(bool last)
{
    try
    {
        const auto result = hash_join->runRound(last, /*checked=*/true);
        return result == HashJoin::RoundResult::Done;
    }
    catch (...)
    {
        fail("A round of the in-memory join failed");
        throw;
    }
}

void SpillingHashJoin::onBuildPhaseFinish()
{
    std::unique_lock lock(switch_mutex);
    throwIfFailed();
    /// From here on a spill does nothing, see `spill`. The build ends in a later `work`, in `nextBuildStep` or `runPostBuildPhase`,
    /// so the memory spill scheduler no longer counts this join when the end of the build allocates or writes to disk.
    build_phase_finished.store(true, std::memory_order_relaxed);
    build_end_pending = true;
}

bool SpillingHashJoin::fitsWithoutRound() const
{
    /// Nothing waits, but a map that has all its cells from the start can already hold more than the threshold, and the used
    /// flags come after the build.
    return JoinSpillBudget::add(hash_join->getRawByteCount(), hash_join->usedFlagsBytesAfterBuild()) < max_bytes_before_external_join;
}

void SpillingHashJoin::promoteHashJoin()
{
    LOG_DEBUG(
        log,
        "All blocks fit in memory ({} bytes, {} keys), promoting HashJoin",
        hash_join->getTotalByteCount(),
        hash_join->getTotalRowCount());
    chosen_join = hash_join;
    state.store(State::IN_MEMORY_JOIN, std::memory_order_release);
}

void SpillingHashJoin::finishChosenJoin()
{
    chosen_join->onBuildPhaseFinish();

    /// The switch to `GraceHashJoin` can only happen while collecting, and that is over: whatever
    /// right blocks were kept in case it did are now dead weight for the whole probe phase, so a
    /// join that stores only the keys can drop them.
    if (state.load(std::memory_order_acquire) == State::IN_MEMORY_JOIN)
        hash_join->dropRightBlocksKeptForAnotherAlgorithm();
}

void SpillingHashJoin::endBuild()
{
    throwIfFailed();
    bool fits = true;
    {
        std::unique_lock lock(switch_mutex);
        if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            fits = hash_join->hasWaitingBlocks() ? runRound(/*last=*/true) : fitsWithoutRound();
            if (fits)
                promoteHashJoin();
        }
    }
    if (!fits)
        switchToExternalJoin(JoinBuildContext::serial());

    finishChosenJoin();
    if (chosen_join->hasPostBuildPhase())
        chosen_join->runPostBuildPhase();
}

bool SpillingHashJoin::canPreserveLeftBlockOrder() const
{
    /// The in-memory join processes the probe side when the build fits under the threshold, so it
    /// must preserve the order on its own.
    bool in_memory_join_preserves_order = hash_join->preservesLeftBlockOrder();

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

bool SpillingHashJoin::hasPostBuildPhase() const
{
    /// Stay defensive: with no chosen join there is nothing to post-process.
    return build_end_pending || (chosen_join && chosen_join->hasPostBuildPhase());
}

void SpillingHashJoin::runPostBuildPhase()
{
    if (std::exchange(build_end_pending, false))
        endBuild();
    else if (chosen_join)
        chosen_join->runPostBuildPhase();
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

bool SpillingHashJoin::isDelayedBlocksProcessingEnabled() const
{
    /// `hasDelayedBlocks` is false under the left-order pin: the pipeline is then built without
    /// the delayed-block transforms, and the MergeJoin fallback has none to process anyway (it
    /// inherits the nullptr `IJoin::getDelayedBlocks`). The conjunction is defensive - no
    /// `JoiningTransform` with a delayed input can observe a pinned join.
    return hasDelayedBlocks() && state.load(std::memory_order_acquire) != State::IN_MEMORY_JOIN;
}

}
