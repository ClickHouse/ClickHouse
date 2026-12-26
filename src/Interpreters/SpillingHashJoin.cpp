#include <Interpreters/SpillingHashJoin.h>

#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinBloomFilterBuild.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/QueryJoinSpillBudget.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <base/scope_guard.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <base/unit.h>

#include <algorithm>
#include <atomic>

namespace ProfileEvents
{
extern const Event JoinSpillingHashJoinSwitchedToGraceJoin;
extern const Event JoinSpillingHashJoinSwitchedToMergeJoin;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
extern const char spilling_hash_join_halving_does_not_fit[];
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
    if (const size_t query_budget = table_join->maxBytesInQueryBeforeExternalJoin())
        spill_budget = std::make_shared<QueryJoinSpillBudget>(query_budget, max_bytes_before_external_join);

    hash_join = HashJoin::create(table_join, right_sample_block_, build_layout_, any_take_last_row, stats_collecting_params_);
    /// Until the build phase ends this join may have to hand its right blocks to `GraceHashJoin`.
    hash_join->keepRightBlocksForAnotherAlgorithm();
    hash_join->setSpillThreshold(max_bytes_before_external_join);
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

    const size_t num_build_streams = hash_join->getMaxBuildThreads();

    if (next_build_stream_to_convert.load(std::memory_order_acquire) >= num_build_streams)
        return;

    while (true)
    {
        size_t stream = next_build_stream_to_convert.fetch_add(1);
        if (stream >= num_build_streams)
            break;

        auto blocks = hash_join->releaseBuildStreamBlocks(stream);
        while (!blocks.empty())
        {
            addBlockToExternalJoin(blocks.front(), blocks.front().rows(), context.callerChecksLimits());
            blocks.pop_front();
        }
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
        any_take_last_row);

    /// Divided first: the threshold of a join which is not going to spill is close to the largest number.
    const size_t share = max_bytes_before_external_join / std::max<size_t>(1, total_streams) * num_streams;
    const size_t least_share
        = std::min(max_bytes_before_external_join, min_shard_threshold_for_stream * std::max<size_t>(1, num_streams));
    shard_join->max_bytes_before_external_join = std::max<size_t>({1, share, least_share});
    if (spill_budget)
        shard_join->spill_budget = std::make_shared<QueryJoinSpillBudget>(
            spill_budget, num_streams, total_streams, min_shard_threshold_for_stream * std::max<size_t>(1, num_streams));
    else
        shard_join->spill_budget = nullptr;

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
    /// Fast path: already switched to the external join (no switch lock needed).
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        throwIfSwitchFailed();
        /// Help convert the HashJoin build streams into the external join.
        tryConvertBuildStreams(context);
        return addBlockToExternalJoin(block, num_rows, context);
    }

    takePartInHalving();

    /// The hash table buffer grows in power-of-two steps. Doubling from X to 2X allocates the new
    /// buffer while the old one is still alive, transiently using 3X memory. We must trigger the
    /// switch BEFORE the inner `addBlockToJoin` runs (and possibly doubles the buffer); a check
    /// that runs after the call would race with the doubling and observe the OOM only as an
    /// allocator exception. Threshold is half of `max_bytes_before_external_join` so that after
    /// the switch the live buffer (already at half) plus the conversion peak still fit under the
    /// configured cap.
    size_t threshold = max_bytes_before_external_join;
    if (spill_budget)
        if (const size_t share = spill_budget->getShareWhenOverBudget())
            threshold = std::min(threshold, share);

    const auto reaches_threshold
        = [threshold](size_t bytes) { return JoinGrowthBudget::reachesSpillThreshold(bytes, threshold); };
    if (reaches_threshold(hash_join->getTotalByteCount()) && !stayInMemoryByHalving(reaches_threshold, getMaxBuildThreads()))
    {
        if (threshold < max_bytes_before_external_join)
            LOG_DEBUG(
                log,
                "The query reached its join spill budget ({}), {} holds {} bytes of its share of {}",
                spill_budget->describe(),
                hash_join->getName(),
                hash_join->getTotalByteCount(),
                threshold);
        switchToExternalJoin(context);
    }

    /// Re-check: we may have just switched.
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        throwIfSwitchFailed();
        tryConvertBuildStreams(context);
        return addBlockToExternalJoin(block, num_rows, context);
    }

    /// Shared so build threads do not serialize, but still excludes them while it is drained.
    std::shared_lock lock(switch_mutex);

    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        throwIfSwitchFailed();
        return addBlockToExternalJoin(block, num_rows, context);
    }

    return hash_join->addBlockToJoin(block, num_rows, context);
}

ProcessorMemoryStats SpillingHashJoin::getMemoryStats() const
{
    if (state.load(std::memory_order_acquire) != State::COLLECTING)
    {
        /// Nothing to report for the MergeJoin fallback either: it writes the right side through
        /// its disk writer as it arrives, so a pinned join holds no spillable memory.
        if (!grace_join)
            return {};

        auto res = grace_join->getMemoryStats();
        if (getMaxBuildThreads() > 1)
        {
            /// Unconverted build streams still own memory; their counters are cleared by `releaseBuildStreamBlocks`.
            const auto unconverted_bytes = hash_join->getTotalByteCount();
            res.spillable_memory_bytes += unconverted_bytes;
            res.need_reserved_memory_bytes += unconverted_bytes;
        }
        return res;
    }

    ProcessorMemoryStats res;
    res.spillable_memory_bytes = hash_join->getTotalByteCount();
    /// The released blocks stay alive while the grace join re-inserts them.
    res.need_reserved_memory_bytes = res.spillable_memory_bytes;
    return res;
}

size_t SpillingHashJoin::spill(size_t at_least_bytes)
{
    if (!at_least_bytes)
        return 0;

    throwIfSwitchFailed();

    if (state.load(std::memory_order_acquire) == State::COLLECTING)
    {
        size_t before = getTotalByteCount();
        switchToExternalJoin(JoinBuildContext::serial(), /*spill_immediately=*/true);
        size_t after = getTotalByteCount();
        /// Check the new grace bucket's spillable estimate before requesting a repartition.
        return before > after ? before - after : 0;
    }

    /// The MergeJoin fallback spills by construction, so a pinned join has nothing more to
    /// release here (`grace_join` stays null).
    return grace_join ? grace_join->spill(at_least_bytes) : 0;
}

namespace
{

/// Halving allocates the new bucket buffers before it frees the old ones, so near the memory limit it fails where a spill would not.
bool fitsInMemory(size_t bytes)
{
    fiu_do_on(FailPoints::spilling_hash_join_halving_does_not_fit, { return false; });
    const auto available_memory = getAvailableMemoryForSpilling();
    return !available_memory || *available_memory > bytes;
}

}

bool SpillingHashJoin::stayInMemoryByHalving(absl::FunctionRef<bool(size_t)> reaches_threshold, size_t num_threads)
{
    {
        std::unique_lock halving_lock(halving_mutex);
        if (halving_open)
        {
            halving_lock.unlock();
            takePartInHalving();
            return state.load(std::memory_order_acquire) == State::COLLECTING && !reaches_threshold(hash_join->getTotalByteCount());
        }
        halving_open = true;
        halving_next_bucket = 0;
    }
    SCOPE_EXIT({
        std::lock_guard halving_lock(halving_mutex);
        halving_open = false;
        halving_cv.notify_all();
    });

    std::unique_lock lock(switch_mutex);
    if (state.load(std::memory_order_relaxed) != State::COLLECTING)
        return false;

    const size_t total_bytes = hash_join->getTotalByteCount();
    /// Another thread may have halved the hash tables meanwhile.
    if (!reaches_threshold(total_bytes))
        return true;

    const auto halving = hash_join->estimateHalvingHashTables();
    if (!halving.freed_bytes || reaches_threshold(total_bytes - halving.freed_bytes) || !fitsInMemory(num_threads * halving.peak_bytes))
        return false;

    Stopwatch watch;
    {
        std::lock_guard halving_lock(halving_mutex);
        halving_started = true;
    }
    halving_cv.notify_all();
    {
        /// Inserts resume once `lock` is released, so the other threads must be done with their buckets before that.
        SCOPE_EXIT({ waitForHalvingHelpers(); });
        hash_join->halveHashTables(halving_next_bucket);
    }
    LOG_DEBUG(
        log,
        "Halved the hash tables in the Robin Hood mode, which freed {}, in {} ms",
        ReadableSize(total_bytes - hash_join->getTotalByteCount()),
        watch.elapsedMilliseconds());
    return true;
}

void SpillingHashJoin::takePartInHalving()
{
    if (!halving_open.load(std::memory_order_acquire))
        return;

    std::unique_lock halving_lock(halving_mutex);
    halving_cv.wait(halving_lock, [this] { return !halving_open || halving_started; });
    if (halving_open && halving_started)
    {
        ++halving_helpers;
        halving_lock.unlock();
        {
            SCOPE_EXIT({
                std::lock_guard helpers_lock(halving_mutex);
                --halving_helpers;
                halving_cv.notify_all();
            });
            hash_join->halveHashTables(halving_next_bucket);
        }
        halving_lock.lock();
    }
    halving_cv.wait(halving_lock, [this] { return !halving_open; });
}

void SpillingHashJoin::waitForHalvingHelpers()
{
    std::unique_lock halving_lock(halving_mutex);
    halving_started = false;
    halving_cv.wait(halving_lock, [this] { return halving_helpers == 0; });
}

void SpillingHashJoin::switchToExternalJoin(JoinBuildContext context, bool spill_immediately)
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

    {
        std::unique_lock lock(switch_mutex);

        if (state.load(std::memory_order_relaxed) != State::COLLECTING)
            return;

        LOG_DEBUG(
            log,
            "{}, switching to {}: {} holds {} bytes in {} rows",
            spill_immediately ? "Spill requested under memory pressure" : "Memory spill threshold reached",
            keep_left_block_order ? "MergeJoin (the plan requires the left block order)" : "GraceHashJoin",
            hash_join->getName(),
            hash_join->getTotalByteCount(),
            hash_join->getTotalRowCount());
        ProfileEvents::increment(switch_event);

        chosen_join = make_external_join();

        /// `spill` has no build-stream identity. Replay under the exclusive lock before publishing
        /// the new join, so its `serial` context cannot overlap another insert into that join.
        if (spill_immediately)
        {
            try
            {
                hash_join->releaseJoinMaps();
                tryConvertBuildStreams(context);
            }
            catch (...)
            {
                /// The maps are freed and some blocks may be gone too, so neither join can take another block.
                /// A retry would build the external join from what is left. Threads waiting on the lock must see
                /// the failure, not `COLLECTING`.
                switch_error_code = getCurrentExceptionCode();
                switch_error_message = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
                state.store(State::FAILED, std::memory_order_release);
                if (spill_budget)
                    spill_budget->leave();
                throw;
            }
        }

        state.store(target_state, std::memory_order_release);
        QueryExecutionCounters::addUsedJoinAlgorithm(target_algorithm);

        if (target_state == State::MERGE_JOIN && spill_budget)
            spill_budget->leave();
    }

    if (spill_immediately)
        return;

    /// Every insert into the in-memory join holds `switch_mutex` shared, so none runs any more, and threads
    /// queued on the lock need not wait for the free. Freeing before the conversion lowers its peak.
    hash_join->releaseJoinMaps();
    tryConvertBuildStreams(context);
}

void SpillingHashJoin::throwIfSwitchFailed() const
{
    /// Each thread gets its own exception, because the pipeline appends to the message of the one it catches.
    if (state.load(std::memory_order_acquire) == State::FAILED)
        throw Exception(
            switch_error_code,
            "Switching the join to {} failed: {}",
            keep_left_block_order ? "MergeJoin" : "GraceHashJoin",
            switch_error_message);
}

void SpillingHashJoin::onBuildPhaseFinish()
{
    throwIfSwitchFailed();

    if (state.load(std::memory_order_acquire) == State::COLLECTING)
    {
        /// Safety net for the terminal block: the proactive pre-insert check in `addBlockToJoin`
        /// fires only on subsequent calls. If the very last block pushed total bytes past
        /// `max_bytes_before_external_join` without a follow-up insert to trigger the switch,
        /// halve the hash tables here if that is enough, or switch to the external join, so the configured cap is honored.
        /// The last build thread runs this, so it halves alone.
        size_t threshold = max_bytes_before_external_join;
        if (spill_budget && hash_join->getTotalRowCount())
            if (const size_t share = spill_budget->getShareWhenOverBudget())
                threshold = std::min(threshold, share);

        const auto reaches_threshold = [threshold](size_t bytes) { return bytes >= threshold; };
        if (reaches_threshold(hash_join->getTotalByteCount()) && !stayInMemoryByHalving(reaches_threshold, /*num_threads=*/1))
        {
            switchToExternalJoin(JoinBuildContext::serial());
        }
        else
        {
            LOG_DEBUG(
                log,
                "All blocks fit in memory ({} bytes, {} rows), promoting HashJoin",
                hash_join->getTotalByteCount(),
                hash_join->getTotalRowCount());
            chosen_join = hash_join;
            state.store(State::IN_MEMORY_JOIN, std::memory_order_release);
        }
    }

    chosen_join->onBuildPhaseFinish();

    /// The switch to `GraceHashJoin` can only happen while collecting, and that is over: whatever
    /// right blocks were kept in case it did are now dead weight for the whole probe phase, so a
    /// join that stores only the keys can drop them.
    if (state.load(std::memory_order_acquire) == State::IN_MEMORY_JOIN)
        hash_join->dropRightBlocksKeptForAnotherAlgorithm();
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
    /// `FillingRightJoinSideTransform` asks this right after `onBuildPhaseFinish`, so `chosen_join`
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
