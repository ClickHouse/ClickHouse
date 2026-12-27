#include <Interpreters/SpillingHashJoin.h>

#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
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
    hash_join->keepRightBlocksForAnotherAlgorithm();
    hash_join->setSpillThreshold(max_bytes_before_external_join);
    if (table_join->maxBytesBeforeExternalJoin() > 0 && tmp_data)
    {
        spill_budget = std::make_shared<JoinSpillBudget>(max_bytes_before_external_join);
        hash_join->setSpillBudget(spill_budget, /*limit_stops_each_stream=*/true);
    }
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
    size_t num_streams,
    size_t total_streams) const
{
    /// Divided first: the threshold of a join which is not going to spill is close to the largest number.
    const size_t share = max_bytes_before_external_join / std::max<size_t>(1, total_streams) * num_streams;
    const size_t least_share
        = std::min(max_bytes_before_external_join, min_shard_threshold_for_stream * std::max<size_t>(1, num_streams));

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
        std::max<size_t>({1, share, least_share}));

    if (keep_left_block_order)
        shard_join->keepLeftPipelineInOrder();
    else if (!hash_join->preservesLeftBlockOrder())
        shard_join->allowLeftRowsReordering();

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

size_t SpillingHashJoin::getProbeStreamsCutoff() const
{
    return hash_join->getProbeStreamsCutoff();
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
    /// After a `break` limit that a round of the in-memory join reached, a stream that has not stopped gives its next block to
    /// the external join and stops. The in-memory join decides where each stream stops, so the external join takes the block
    /// without checking the limits.
    const auto add_after_switch = [&]
    {
        if (!hash_join->limitReached())
            return addBlockToExternalJoin(block, num_rows, context);
        if (!hash_join->stopStream(context.getStream()))
            addBlockToExternalJoin(block, num_rows, context.callerChecksLimits());
        return false;
    };

    /// Fast path: already switched to the external join (no switch lock needed).
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        throwIfSwitchFailed();
        /// Help convert the HashJoin build streams into the external join.
        tryConvertBuildStreams(context);
        return add_after_switch();
    }

    /// Shared so build threads do not serialize, but still excludes them while it is drained.
    std::shared_lock lock(switch_mutex);

    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        lock.unlock();
        throwIfSwitchFailed();
        return add_after_switch();
    }

    const auto result = hash_join->tryAddBlockToJoin(block, context, HashJoin::SpillCheck::RefuseIfNoRoom);
    if (result == HashJoin::AddBlockResult::StopReading)
        return false;
    /// A round may find no room after the join stored the block. Then the conversion takes the block with the others.
    const bool stored = result == HashJoin::AddBlockResult::Accepted;
    if (stored && !hash_join->roundRefused())
        return true;

    lock.unlock();
    {
        std::unique_lock switch_lock(switch_mutex);
        if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        {
            /// `cancelBuildSteps` sealed the build: nothing reads the join, so the stream stops instead of switching.
            if (build_stage.load(std::memory_order_relaxed) == BuildStage::Sealed)
                return false;
            switchToExternalJoinLocked(context, /*spill_immediately=*/false);
        }
    }
    throwIfSwitchFailed();
    tryConvertBuildStreams(context);
    if (stored)
        return !hash_join->isStreamStopped(context.getStream());
    return add_after_switch();
}

ProcessorMemoryStats SpillingHashJoin::getMemoryStats() const
{
    const State cur_state = state.load(std::memory_order_acquire);
    if (cur_state != State::COLLECTING || build_stage.load(std::memory_order_acquire) == BuildStage::Sealed)
    {
        /// Nothing to report for the MergeJoin fallback either: it writes the right side through
        /// its disk writer as it arrives, so a pinned join holds no spillable memory.
        if (cur_state != State::GRACE_HASH_JOIN)
            return {};

        auto res = grace_join->getMemoryStats();
        if (!all_blocks_claimed.load(std::memory_order_acquire))
        {
            /// Unconverted build streams still own memory; `takeStoredBlock` lowers their counters block by block.
            const auto unconverted_bytes = hash_join->getRawByteCount();
            res.spillable_memory_bytes += unconverted_bytes;
            res.need_reserved_memory_bytes += unconverted_bytes;
        }
        return res;
    }

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = hash_join->getRawByteCount();
    /// The released blocks stay alive while the grace join re-inserts them.
    res.need_reserved_memory_bytes = res.spillable_memory_bytes;
    return res;
}

size_t SpillingHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes)
        return 0;

    /// A repeated round runs while `addBlockToJoin` holds `switch_mutex` shared, so the switch waits for it.
    std::unique_lock lock(switch_mutex);
    throwIfSwitchFailed();
    if (state.load(std::memory_order_relaxed) != State::COLLECTING)
    {
        lock.unlock();
        /// The MergeJoin fallback spills by construction, so a pinned join has nothing more to
        /// release here (`grace_join` stays null).
        return grace_join ? grace_join->spill(at_least_bytes) : 0;
    }

    const auto stage = build_stage.load(std::memory_order_relaxed);
    if (stage == BuildStage::Sealed)
        return 0;
    /// Only `spill` switches while the build steps insert into the maps. The steps never take `switch_mutex`, so `spill` can
    /// stop them and wait for them while it holds it.
    if (stage == BuildStage::BuildingTables)
    {
        hash_join->cancelBuildSteps();
        /// Before the close, which can throw: the next `beginNextBuildStep` must then switch, not promote maps that miss rows.
        build_stage.store(BuildStage::LastRoundStopped, std::memory_order_release);
        hash_join->beginNextBuildStep();
    }
    /// While the right input comes, an early round may free enough, and the join does not switch.
    else if (stage == BuildStage::ReadingRightInput)
    {
        if (const size_t freed = hash_join->tryFreeByEarlyRound(at_least_bytes))
            return freed;
    }

    const size_t before = hash_join->getRawByteCount();
    switchToExternalJoinLocked(JoinBuildContext::serial(), /*spill_immediately=*/true);
    const size_t after = getTotalByteCount();
    /// The scheduler checks the spillable estimate of the new grace bucket before it requests a repartition.
    return before > after ? before - after : 0;
}

void SpillingHashJoin::switchToExternalJoinLocked(JoinBuildContext context, bool spill_immediately)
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
        grace_join->prepareJoinBloomFilter(hash_join->takeJoinBloomFilterCandidates());
        return grace_join;
    };

    const size_t held_bytes = hash_join->getTotalByteCount();
    LOG_DEBUG(
        log,
        "{}, switching to {}: {} holds {} bytes in {} rows",
        spill_immediately ? "Spill requested under memory pressure" : "Memory spill threshold reached",
        keep_left_block_order ? "MergeJoin (the plan requires the left block order)" : "GraceHashJoin",
        hash_join->getName(),
        held_bytes,
        hash_join->getTotalRowCount());
    ProfileEvents::increment(switch_event);
    ProfileEvents::increment(ProfileEvents::JoinSpillingHashJoinBytesAtSwitch, held_bytes);

    try
    {
        /// Freed before the new join is made, so that the maps and its tables are never held at once.
        hash_join->releaseJoinMaps();
        chosen_join = make_external_join();
        /// While the build streams replay the stored blocks into `GraceHashJoin`, a new block of another stream can reach a
        /// `break` limit, and the blocks that are still to replay would then be dropped, though they came first. So when one of
        /// several build streams switches while they read the right input, the replay runs before any new block. `spill` has
        /// no build stream of its own, so it replays too.
        const auto & limits = table_join->sizeLimits();
        const bool new_block_can_stop_replay = grace_join && context.getNumStreams() > 1
            && build_stage.load(std::memory_order_relaxed) == BuildStage::ReadingRightInput && limits.hasLimits()
            && limits.overflow_mode == OverflowMode::BREAK && !table_join->legacyJoinSizeLimitsTriggerSpilling()
            && !hash_join->limitReached();
        /// Under the exclusive lock, before the new join is published, so that the `serial` context of the replay does not
        /// overlap another insert into that join.
        if (spill_immediately || new_block_can_stop_replay)
            tryConvertBuildStreams(JoinBuildContext::serial());
    }
    catch (...)
    {
        /// The maps are freed and some blocks may be gone too, so neither join can take another block.
        /// A retry would build the external join from what is left. Threads waiting on the lock must see
        /// the failure, not `COLLECTING`. Saved before anything that allocates, so that an allocation that fails here does not
        /// leave the state `COLLECTING` without the maps.
        switch_failure = std::current_exception();
        state.store(State::FAILED, std::memory_order_release);
        throw;
    }

    state.store(target_state, std::memory_order_release);
    QueryExecutionCounters::addUsedJoinAlgorithm(target_algorithm);
}

void SpillingHashJoin::throwIfSwitchFailed() const
{
    /// Each thread gets its own exception, because the pipeline appends to the message of the one it catches.
    if (state.load(std::memory_order_acquire) == State::FAILED)
        throw Exception(
            getExceptionErrorCode(switch_failure),
            "Switching the join to {} failed: {}",
            keep_left_block_order ? "MergeJoin" : "GraceHashJoin",
            getExceptionMessage(switch_failure, /*with_stacktrace=*/false));
}

void SpillingHashJoin::onBuildPhaseFinish()
{
    /// Without `JoinBuildCoordinatorTransform` the build steps run here, one after another. One step inserts all the blocks of
    /// a round, or converts all the build streams. The last one leaves the join out of `COLLECTING`.
    while (beginNextBuildStep())
        runBuildStep(/*stream=*/0);

    throwIfSwitchFailed();

    chosen_join->onBuildPhaseFinish();

    /// The switch to `GraceHashJoin` can only happen while collecting, and that is over: whatever
    /// right blocks were kept in case it did are now dead weight for the whole probe phase, so a
    /// join that stores only the keys can drop them.
    if (state.load(std::memory_order_acquire) == State::IN_MEMORY_JOIN)
        hash_join->dropRightBlocksKeptForAnotherAlgorithm();
}

void SpillingHashJoin::onBuildStreamInputFinished(size_t stream)
{
    std::shared_lock lock(switch_mutex);
    if (state.load(std::memory_order_relaxed) == State::COLLECTING)
        hash_join->onBuildStreamInputFinished(stream);
}

bool SpillingHashJoin::hasBuildSteps() const
{
    return hash_join->hasBuildSteps();
}

size_t SpillingHashJoin::beginNextBuildStep()
{
    std::unique_lock lock(switch_mutex);
    throwIfSwitchFailed();

    const auto collecting = [this] { return state.load(std::memory_order_relaxed) == State::COLLECTING; };

    const BuildStage stage = build_stage.load(std::memory_order_relaxed);
    if (stage == BuildStage::Sealed)
        return 0;

    /// `BuildingTables` comes only while collecting.
    if (collecting())
    {
        /// Opens the last round, or closes it in `BuildingTables`. After `spill` closed it, the call does nothing.
        if (const size_t streams = hash_join->beginNextBuildStep(HashJoin::SpillCheck::RefuseIfNoRoom))
        {
            build_stage.store(BuildStage::BuildingTables, std::memory_order_release);
            return streams;
        }
        /// The spill budget had no room for the tables or a block of the last round, or `spill` stopped the last round and threw
        /// before its switch changed the state, so that the maps can miss rows. The build steps convert the build streams afterwards.
        if (hash_join->roundRefused() || stage == BuildStage::LastRoundStopped)
            switchToExternalJoinLocked(JoinBuildContext::serial(), /*spill_immediately=*/false);
    }

    if (spill_budget && collecting())
    {
        /// Must run outside `switch_mutex` so a scheduler-triggered `spill` can switch to the external join before seal.
        lock.unlock();
        syncJoinSpillBeforeSeal(&spillable);
        lock.lock();
        throwIfSwitchFailed();
    }

    if (collecting())
    {
        LOG_DEBUG(
            log,
            "All blocks fit in memory ({} bytes, {} rows), promoting HashJoin",
            hash_join->getTotalByteCount(),
            hash_join->getTotalRowCount());
        chosen_join = hash_join;
        state.store(State::IN_MEMORY_JOIN, std::memory_order_release);
    }
    else if (!all_blocks_claimed.load(std::memory_order_acquire))
    {
        build_stage.store(BuildStage::ConvertingBuildStreams, std::memory_order_release);
        /// `MergeJoin` takes one block at a time.
        return keep_left_block_order ? 1 : getMaxBuildThreads();
    }

    build_stage.store(BuildStage::Sealed, std::memory_order_release);
    return 0;
}

void SpillingHashJoin::runBuildStep(size_t stream)
{
    std::shared_lock step_lock(step_mutex);
    const BuildStage stage = build_stage.load(std::memory_order_acquire);
    if (stage == BuildStage::BuildingTables)
        hash_join->runBuildStep(stream);
    else if (stage == BuildStage::ConvertingBuildStreams)
        tryConvertBuildStreams(JoinBuildContext::forStream(stream, getMaxBuildThreads()));
}

void SpillingHashJoin::cancelBuildSteps()
{
    hash_join->cancelBuildSteps();
    std::unique_lock step_lock(step_mutex);
    std::unique_lock lock(switch_mutex);
    if (build_stage.load(std::memory_order_relaxed) == BuildStage::BuildingTables)
        hash_join->beginNextBuildStep();
    build_stage.store(BuildStage::Sealed, std::memory_order_release);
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

void SpillingHashJoin::allowLeftRowsReordering()
{
    hash_join->allowLeftRowsReordering();
}

void SpillingHashJoin::onProbePhaseFinish(std::optional<size_t> matched_right_rows)
{
    chosen_join->onProbePhaseFinish(matched_right_rows);
    /// The join that took over counts no matches of the original `hash_join`.
    if (chosen_join != hash_join)
        hash_join->onProbePhaseFinish(std::nullopt);
}

void SpillingHashJoin::takeOverJoinBloomFilters()
{
    if (keep_left_block_order)
    {
        if (!table_join->getSharedRuntimeFilterDescriptors().empty())
            LOG_TRACE(log, "The join does not take over runtime filters: it may spill to a MergeJoin, which builds no join Bloom filter");
        return;
    }
    hash_join->takeOverJoinBloomFilters();
}

bool SpillingHashJoin::hasPostBuildPhase() const
{
    /// `finishBuildPhase` in `JoiningTransform.cpp` asks this right after `onBuildPhaseFinish`, so `chosen_join`
    /// is already set. Stay defensive anyway: with no chosen join there is nothing to post-process.
    return chosen_join && chosen_join->hasPostBuildPhase();
}

void SpillingHashJoin::runPostBuildPhase()
{
    if (chosen_join)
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

    if (chosen_join != hash_join)
        hash_join->countProbeBlock(block.rows());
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
