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

/// The least share of `max_bytes_before_external_join` of the join of a shard, for one stream of the shard.
/// A hash table with a few rows takes tens of kilobytes, and a threshold which is below it is never
/// reached: the external join splits its buckets until there are too many of them and fails (see
/// `GraceHashJoin::rehashBuckets`). A threshold which is enough for the join must not be divided into
/// shares which are not, so a share is not less than this, or than the whole threshold if it is less.
/// The joins of the shards together keep more than the threshold in memory then, but only if it is
/// less than this for a stream, when what they keep is small anyway.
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
    , spill_budget(std::make_shared<JoinSpillBudget>(max_bytes_before_external_join))
{
    hash_join = HashJoin::create(table_join, right_sample_block_, build_layout_, any_take_last_row, stats_collecting_params_);
    hash_join->keepRightBlocksForAnotherAlgorithm();
    hash_join->enableTwoPhaseBuild(spill_budget, /*limit_stops_each_stream=*/true);
    supports_parallel_non_joined_blocks_processing = hash_join->supportParallelNonJoinedBlocksProcessing();
}

SpillingHashJoin::~SpillingHashJoin() = default;

bool SpillingHashJoin::addBlockToExternalJoin(const Block & block, size_t num_rows, JoinBuildContext context)
{
    if (keep_left_block_order)
    {
        /// `MergeJoin` cannot build the right side concurrently.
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
        HashJoin::PoppedStoredBlock popped;
        {
            std::lock_guard lock(convert_mutex);
            popped = hash_join->popStoredBlock(next_build_stream_to_convert);
            if (!popped)
            {
                all_blocks_claimed.store(true, std::memory_order_release);
                return;
            }
        }

        if (grace_join)
        {
            grace_join->addHandedOverBlock(std::move(popped), context.callerChecksLimits());
            continue;
        }

        const Block block = popped.materialize();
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

bool SpillingHashJoin::isCloneForShardSupported() const
{
    return state.load(std::memory_order_acquire) == State::COLLECTING && hash_join->isCloneSupported();
}

std::shared_ptr<IJoin> SpillingHashJoin::cloneForShard(
    const std::shared_ptr<TableJoin> & table_join_,
    SharedHeader left_sample_block_,
    SharedHeader right_sample_block_,
    size_t num_shards) const
{
    /// A shard has one stream.
    const size_t share = max_bytes_before_external_join / std::max<size_t>(1, num_shards);
    const size_t least_share = std::min(max_bytes_before_external_join, min_shard_threshold_for_stream);
    const size_t shard_threshold = std::max<size_t>({1, share, least_share});

    /// A shard is built by one stream, so its in-memory join has the serial layout. The statistics of
    /// the sizes of the hash table are about the whole right side: a shard neither uses nor updates them.
    auto shard_join = std::make_shared<SpillingHashJoin>(
        table_join_,
        std::move(left_sample_block_),
        std::move(right_sample_block_),
        tmp_data,
        initial_num_buckets,
        max_num_buckets,
        HashJoinBuildLayout::oneBucket(1),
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
        throwIfFailed();
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
        {
            lock.unlock();
            return addBlockAfterSwitch(block, num_rows, context);
        }

        bool refused = false;
        bool res = false;
        try
        {
            res = hash_join->tryAddBlockToJoin(block, context, refused);
        }
        catch (...)
        {
            lock.unlock();
            std::unique_lock ulock(switch_mutex);
            fail("Adding a block to the in-memory join failed");
            throw;
        }
        if (!refused)
            return res;
    }

    switchToExternalJoin(context);
    return addBlockAfterSwitch(block, num_rows, context);
}

ProcessorMemoryStats SpillingHashJoin::getMemoryStats() const
{
    if (wave_stage.load(std::memory_order_acquire) == WaveStage::Sealed)
        return {};

    const State cur_state = state.load(std::memory_order_acquire);
    if (cur_state != State::COLLECTING)
    {
        if (cur_state != State::GRACE_HASH_JOIN || !grace_join)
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
    res.need_reserved_memory_bytes = JoinSpillBudget::add(res.spillable_memory_bytes, hash_join->getNextRoundBytes());
    return res;
}

size_t SpillingHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes || wave_stage.load(std::memory_order_acquire) == WaveStage::Sealed)
        return 0;

    std::unique_lock lock(switch_mutex);
    while (true)
    {
        throwIfFailed();
        if (wave_stage.load(std::memory_order_relaxed) == WaveStage::Sealed)
            return 0;
        if (wave_stage.load(std::memory_order_relaxed) != WaveStage::BuildingTables)
            break;

        /// Stop active wave workers outside `switch_mutex` and fence them with `wave_mutex` before closing.
        lock.unlock();
        hash_join->stopBuildWave();
        std::unique_lock wave_lock(wave_mutex);
        lock.lock();
        throwIfFailed();
        if (wave_stage.load(std::memory_order_relaxed) == WaveStage::Sealed)
            return 0;
        if (wave_stage.load(std::memory_order_relaxed) == WaveStage::BuildingTables)
        {
            try
            {
                hash_join->closeBuildWave();
            }
            catch (...)
            {
                fail("A build wave of the in-memory join failed");
                throw;
            }
            wave_stage.store(WaveStage::BuiltUnsealed, std::memory_order_release);
        }
    }

    if (state.load(std::memory_order_relaxed) != State::COLLECTING)
    {
        auto grace = grace_join;
        lock.unlock();
        return grace ? grace->spill(at_least_bytes) : 0;
    }

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::Idle)
    {
        size_t freed = 0;
        try
        {
            freed = hash_join->tryFreeByEarlyRound(at_least_bytes);
        }
        catch (...)
        {
            fail("An early round of the in-memory join failed");
            throw;
        }
        if (freed > 0)
            return freed;
    }

    const size_t before = hash_join->getRawByteCount();
    switchUnderLock(JoinBuildContext::serial(), /*spill_immediately=*/true, /*hand_over_now=*/true);
    const size_t after = getTotalByteCount();
    return before > after ? before - after : 0;
}

void SpillingHashJoin::switchToExternalJoin(JoinBuildContext context)
{
    {
        std::unique_lock lock(switch_mutex);
        throwIfFailed();
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
            return;
        switchUnderLock(context, /*spill_immediately=*/false, /*hand_over_now=*/false);
    }

    tryConvertBuildStreams(context);
}

void SpillingHashJoin::switchUnderLock(JoinBuildContext context, bool spill_immediately, bool hand_over_now)
{
    const State target_state = keep_left_block_order ? State::MERGE_JOIN : State::GRACE_HASH_JOIN;
    const JoinAlgorithm target_algorithm = keep_left_block_order ? JoinAlgorithm::PARTIAL_MERGE : JoinAlgorithm::GRACE_HASH;
    const ProfileEvents::Event switch_event = keep_left_block_order
        ? ProfileEvents::JoinSpillingHashJoinSwitchedToMergeJoin
        : ProfileEvents::JoinSpillingHashJoinSwitchedToGraceJoin;

    const size_t num_buckets = spill_immediately ? std::max<size_t>(initial_num_buckets, 2) : initial_num_buckets;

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
            getMaxBuildThreads(),
            spill_budget);
        join->initialize(*left_sample_block);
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
        hash_join->releaseJoinMaps();
        if (hand_over_now)
            tryConvertBuildStreams(context);
    }
    catch (...)
    {
        fail(fmt::format("Switching the join to {} failed", keep_left_block_order ? "MergeJoin" : "GraceHashJoin"));
        throw;
    }

    state.store(target_state, std::memory_order_release);
    QueryExecutionCounters::addUsedJoinAlgorithm(target_algorithm);
}

void SpillingHashJoin::fail(const String & what)
{
    if (state.load(std::memory_order_relaxed) == State::FAILED)
        return;
    failure_code = getCurrentExceptionCode();
    failure_message = fmt::format("{}: {}", what, getCurrentExceptionMessage(/*with_stacktrace=*/false));
    state.store(State::FAILED, std::memory_order_release);
}

void SpillingHashJoin::throwIfFailed() const
{
    if (state.load(std::memory_order_acquire) == State::FAILED)
        throw Exception(failure_code, "{}", failure_message);
}

void SpillingHashJoin::onBuildStreamFinished(size_t stream)
{
    std::shared_lock lock(switch_mutex);
    if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        hash_join->onStreamInputFinished(stream);
}

void SpillingHashJoin::onBuildPhaseFinish()
{
    std::unique_lock lock(switch_mutex);
    throwIfFailed();
    wave_stage.store(WaveStage::BuildTablesPending, std::memory_order_release);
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

size_t SpillingHashJoin::startDelegatingOrSeal(std::unique_lock<SharedMutex> & lock)
{
    chassert(chosen_join);
    const bool in_memory = state.load(std::memory_order_relaxed) == State::IN_MEMORY_JOIN;
    if (!in_memory && chosen_join->hasBuildWaves())
    {
        wave_stage.store(WaveStage::DelegatingWaves, std::memory_order_release);
        lock.unlock();
        chosen_join->onBuildPhaseFinish();
        return beginNextBuildWave();
    }

    wave_stage.store(WaveStage::Sealed, std::memory_order_release);
    lock.unlock();

    chosen_join->onBuildPhaseFinish();
    if (in_memory)
        hash_join->dropRightBlocksKeptForAnotherAlgorithm();
    if (chosen_join->hasPostBuildPhase())
        chosen_join->runPostBuildPhase();
    return 0;
}

size_t SpillingHashJoin::beginNextBuildWave()
{
    throwIfFailed();

    if (wave_stage.load(std::memory_order_acquire) == WaveStage::DelegatingWaves)
    {
        const size_t workers = chosen_join->beginNextBuildWave();
        if (workers > 0)
            return workers;

        std::unique_lock lock(switch_mutex);
        throwIfFailed();
        if (wave_stage.exchange(WaveStage::Sealed, std::memory_order_acq_rel) == WaveStage::Sealed)
            return 0;
        lock.unlock();

        if (chosen_join->hasPostBuildPhase())
            chosen_join->runPostBuildPhase();
        return 0;
    }

    std::unique_lock lock(switch_mutex);
    throwIfFailed();

    const WaveStage initial_stage = wave_stage.load(std::memory_order_relaxed);
    if (initial_stage == WaveStage::Sealed || initial_stage == WaveStage::Idle)
        return 0;

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::BuildingTables)
    {
        bool fit = false;
        try
        {
            fit = hash_join->closeBuildWave();
        }
        catch (...)
        {
            fail("A build wave of the in-memory join failed");
            throw;
        }
        if (!fit && state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            switchUnderLock(JoinBuildContext::serial(), /*spill_immediately=*/false, /*hand_over_now=*/false);
            wave_stage.store(WaveStage::HandingOver, std::memory_order_release);
        }
        else
        {
            wave_stage.store(WaveStage::BuiltUnsealed, std::memory_order_release);
        }
    }

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::BuildTablesPending)
    {
        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
        {
            wave_stage.store(WaveStage::HandingOver, std::memory_order_release);
        }
        else
        {
            bool fit = false;
            size_t workers = 0;
            try
            {
                workers = hash_join->openBuildWave(/*checked=*/true, fit);
            }
            catch (...)
            {
                fail("A build wave of the in-memory join failed");
                throw;
            }

            if (!fit)
            {
                switchUnderLock(JoinBuildContext::serial(), /*spill_immediately=*/false, /*hand_over_now=*/false);
                wave_stage.store(WaveStage::HandingOver, std::memory_order_release);
            }
            else if (workers > 0)
            {
                wave_stage.store(WaveStage::BuildingTables, std::memory_order_release);
                return workers;
            }
            else
            {
                wave_stage.store(WaveStage::BuiltUnsealed, std::memory_order_release);
            }
        }
    }

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::BuiltUnsealed)
    {
        if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            /// Must run outside `switch_mutex` so a scheduler-triggered `spill` can switch to the external join before seal.
            lock.unlock();
            syncJoinBuildWaveBeforeSeal(&spillable);
            lock.lock();
            throwIfFailed();
        }

        if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            promoteHashJoin();
            return startDelegatingOrSeal(lock);
        }

        wave_stage.store(WaveStage::HandingOver, std::memory_order_release);
    }

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::HandOverRunning)
        return startDelegatingOrSeal(lock);

    if (wave_stage.load(std::memory_order_relaxed) == WaveStage::HandingOver)
    {
        if (all_blocks_claimed.load(std::memory_order_acquire))
            return startDelegatingOrSeal(lock);

        wave_stage.store(WaveStage::HandOverRunning, std::memory_order_release);
        if (keep_left_block_order || hash_join->getRawByteCount() == 0)
            return 1;
        return getMaxBuildThreads();
    }

    return 0;
}

void SpillingHashJoin::runBuildWave(size_t stream)
{
    {
        std::shared_lock wave_lock(wave_mutex);
        const WaveStage stage = wave_stage.load(std::memory_order_acquire);
        if (stage == WaveStage::BuildingTables)
        {
            try
            {
                hash_join->runBuildWave(stream);
            }
            catch (...)
            {
                std::unique_lock lock(switch_mutex);
                fail("A build wave of the in-memory join failed");
                throw;
            }
            return;
        }
        if (stage == WaveStage::HandOverRunning)
        {
            try
            {
                tryConvertBuildStreams(JoinBuildContext::forStream(stream, getMaxBuildThreads()));
            }
            catch (...)
            {
                std::unique_lock lock(switch_mutex);
                fail("Handing blocks over to the external join failed");
                throw;
            }
            return;
        }
    }

    if (wave_stage.load(std::memory_order_acquire) == WaveStage::DelegatingWaves)
        chosen_join->runBuildWave(stream);
}

void SpillingHashJoin::cancelBuildWaves()
{
    hash_join->stopBuildWave();
    std::unique_lock wave_lock(wave_mutex);
    JoinPtr delegate;
    {
        std::unique_lock lock(switch_mutex);
        if (wave_stage.load(std::memory_order_relaxed) == WaveStage::BuildingTables)
        {
            try
            {
                hash_join->closeBuildWave();
            }
            catch (...) /// Ok: `fail` saves it for `throwIfFailed`
            {
                fail("A build wave of the in-memory join failed");
            }
        }
        wave_stage.store(WaveStage::Sealed, std::memory_order_release);
        delegate = chosen_join;
    }
    if (delegate)
        delegate->cancelBuildWaves();
}

void SpillingHashJoin::finishWavesInline()
{
    while (const size_t workers = beginNextBuildWave())
    {
        for (size_t stream = 0; stream < workers; ++stream)
            runBuildWave(stream);
    }
}

bool SpillingHashJoin::canPreserveLeftBlockOrder() const
{
    bool in_memory_join_preserves_order = hash_join->preservesLeftBlockOrder();

    /// Hash-key equality must survive the switch: `HashJoin` matches the key's byte representation
    /// while `MergeJoin` matches with `compareAt` (see `keyTypeBreaksHashSharding`).
    auto keys_preserve_hash_equality = [this]
    {
        auto keys_ok = [](const Names & key_names, const Block & header)
        {
            for (const auto & name : key_names)
            {
                const auto * key = header.findByName(name);
                if (!key || QueryPlanOptimizations::keyTypeBreaksHashSharding(*key->type))
                    return false;
            }
            return true;
        };

        const auto & on_clause = table_join->getOnlyClause();
        return keys_ok(on_clause.key_names_left, *left_sample_block) && keys_ok(on_clause.key_names_right, right_sample_block);
    };

    bool merge_join_fallback_is_possible = MergeJoin::isSupported(table_join)
        && (table_join->strictness() == JoinStrictness::Any || table_join->strictness() == JoinStrictness::All)
        && isInnerOrLeft(table_join->kind()) && !(any_take_last_row && table_join->strictness() == JoinStrictness::Any)
        && keys_preserve_hash_equality();

    return in_memory_join_preserves_order && merge_join_fallback_is_possible;
}

void SpillingHashJoin::keepLeftPipelineInOrder()
{
    if (!canPreserveLeftBlockOrder())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "SpillingHashJoin cannot preserve the left block order for this join");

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
    const WaveStage stage = wave_stage.load(std::memory_order_acquire);
    return stage != WaveStage::Idle && stage != WaveStage::Sealed;
}

void SpillingHashJoin::runPostBuildPhase()
{
    const WaveStage stage = wave_stage.load(std::memory_order_acquire);
    if (stage != WaveStage::Idle && stage != WaveStage::Sealed)
        finishWavesInline();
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
    const WaveStage stage = wave_stage.load(std::memory_order_acquire);
    if (stage != WaveStage::Idle && stage != WaveStage::Sealed)
        finishWavesInline();

    /// During header computation (`transformHeader`), `joinBlock` is called with an empty block before build starts.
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
    const WaveStage stage = wave_stage.load(std::memory_order_acquire);
    if (stage != WaveStage::Idle && stage != WaveStage::Sealed)
        finishWavesInline();

    chassert(chosen_join);
    return chosen_join->getDelayedBlocks();
}

bool SpillingHashJoin::isDelayedBlocksProcessingEnabled() const
{
    return hasDelayedBlocks() && state.load(std::memory_order_acquire) != State::IN_MEMORY_JOIN;
}

}
