#include <Storages/MergeTree/Streaming/MergeTreeCommitOrderSource.h>
#include <Storages/MergeTree/Streaming/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadingPlan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadingPlan/StampPartitionCursors.h>
#include <Storages/MergeTree/Streaming/ReadingPlan/AlignStreams.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>

#include <Storages/MergeTree/MergeTreeData.h>

#include <Parsers/IAST.h>

#include <Interpreters/Context.h>

#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/printPipeline.h>

#include <IO/WriteBufferFromString.h>

#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/Streaming/Markers.h>

#include <Core/UUID.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/Streaming/Settings.h>
#include <Core/Streaming/CursorTree.h>

#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/DelayWithJitter.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/Epoll.h>

#include <base/defines.h>

#include <memory>
#include <utility>

namespace DB
{

namespace Setting
{
    extern const SettingsBool report_streaming_cursor;
    extern const SettingsBool streaming_cursor_requires_replica_independent_table;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

#if defined(OS_LINUX) || defined(OS_DARWIN)

namespace
{

Int64 getReadLimitsCheckIntervalMs()
{
    static constexpr Int64 read_limits_check_interval_ms = 1000;
    static constexpr Int64 read_limits_check_jitter_ms = 500;
    static const DelayWithJitter interval(read_limits_check_interval_ms);
    return interval.getDelayWithJitter(-read_limits_check_jitter_ms, read_limits_check_jitter_ms);
}

std::string explainPipeline(const Pipe & pipe)
{
    WriteBufferFromOwnString buffer;
    printPipeline(pipe.getProcessors(), buffer);
    return buffer.str();
}

}

MergeTreeCommitOrderSource::MergeTreeCommitOrderSource(
    SharedHeader header_,
    const MergeTreeData & storage_,
    const SelectQueryInfo & query_info_,
    ContextPtr context_,
    Names user_requested_columns_,
    size_t requested_num_streams_,
    UInt64 max_block_size_,
    MergeTreeBoundsSubscriptionPtr subscription_)
    : IProcessor({}, {Block(*header_)})
    , header(std::move(header_))
    , subscription(std::move(subscription_))
    , stream_settings(*query_info_.table_expression_modifiers->getStreamSettings())
    , reading_context(makeReadRoundContext(storage_, query_info_, std::move(context_), std::move(user_requested_columns_), requested_num_streams_, max_block_size_, header))
    , log(getLogger(fmt::format("MergeTreeCommitOrderSource::{}", UUIDHelpers::generateV4())))
    , read_state(stream_settings)
    , read_budget(reading_context.context, query_info_.storage_limits)
    , read_manager(reading_context, read_budget)
{
    /// A cursor reported by a read for an incremental refresh records the table it belongs to.
    const bool reports_cursor = !stream_settings.subscribe_for_updates && reading_context.context->getStreamingCursor();
    if (reports_cursor || (stream_settings.cursor && stream_settings.cursor->hasValue(STREAMING_CURSOR_TABLE_ID_KEY)))
    {
        table_id = getStreamingCursorTableID(storage_);
        checkStreamingCursorTableID(stream_settings.cursor, table_id, storage_.getStorageID());

        /// The read of a shard of a `Distributed` source: the refresh cannot protect this table from being dropped and
        /// created again, so the cursor must record which table its positions belong to. Without the identity (e.g.
        /// in an `Ordinary` database), the positions would be applied to another table, silently skipping its rows.
        if (reports_cursor && table_id == 0 && reading_context.context->getSettingsRef()[Setting::report_streaming_cursor])
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "An incremental refresh from a `Distributed` table is not supported when the underlying table {} on a shard "
                "has no UUID (e.g. it is in an `Ordinary` database)",
                storage_.getStorageID().getNameForLogs());

        /// The shard has several replicas, and the next refresh can read it from another one. The positions in a table
        /// that is not replicated do not apply to the table on another replica (it has its own block numbers).
        /// Checked with `supportsReplication` rather than `getTableSharedID`: not every replicated engine has a shared ID.
        if (reports_cursor && reading_context.context->getSettingsRef()[Setting::report_streaming_cursor]
            && reading_context.context->getSettingsRef()[Setting::streaming_cursor_requires_replica_independent_table])
        {
            if (!storage_.supportsReplication())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "An incremental refresh from a `Distributed` table with several replicas of a shard requires the underlying "
                    "table on the shards to be replicated (e.g. `ReplicatedMergeTree`), so that the cursor does not depend on "
                    "the replica, but the table {} is not",
                    storage_.getStorageID().getNameForLogs());

            /// A partition that this replica has not fetched yet cannot be told apart from a dropped one, so its position
            /// in the cursor is kept. This is safe for a replicated table: the block numbers of a partition are allocated
            /// in the shared metadata and keep increasing even if the partition is dropped and created again.
            read_state.keepCursorsOfAbsentPartitions(subscription->query_subscriptions_count, subscription->current_subscription_index);
        }
    }

    if (reports_cursor)
        pending_report = StreamingCursor::PendingReport(reading_context.context->getStreamingCursor());
}

IProcessor::Status MergeTreeCommitOrderSource::handleRunningPipeline()
{
    auto & output = outputs.front();
    auto & input = inputs.front();

    if (input.isFinished())
        return Status::Finished;

    if (!output.canPush())
        return Status::PortFull;

    if (!input.hasData())
    {
        input.setNeeded();
        return Status::NeedData;
    }

    auto chunk = input.pull(/*set_not_needed=*/true);

    if (!input.isFinished())
        input.setNeeded();

    if (auto global_watermark = chunk.getChunkInfos().get<WatermarkMarker>())
        read_state.updateGlobalWatermark(global_watermark->watermark);

    if (auto partition_cursor = chunk.getChunkInfos().extract<PartitionCursorInfo>())
        read_state.updatePartitionCursor(partition_cursor->partition_id, partition_cursor->last);

    if (auto partition_marker = chunk.getChunkInfos().extract<PartitionWatermarkInfo>())
        read_state.updatePartitionWatermark(partition_marker->partition_id, std::move(partition_marker->watermark));

    if (chunk.getNumRows() == 0 && chunk.getChunkInfos().empty())
    {
        /// The dropped chunk was the last one - the sub-pipeline is exhausted.
        if (input.isFinished())
            return Status::Finished;

        return Status::NeedData;
    }

    output.push(std::move(chunk));
    return Status::PortFull;
}

IProcessor::Status MergeTreeCommitOrderSource::handleShutdown()
{
    auto & output = outputs.front();
    chassert(output.isFinished());

    /// The query does not need the rest of the rows of the bounded stream (e.g. a `DISTINCT` by constants or a `LIMIT BY`
    /// without keys already has its result), so it stopped the read. A bounded read for an incremental refresh still has
    /// to report the cursor after all the rows of its snapshot: these rows are consumed by the query, although they are not
    /// read, and the next refresh must not get them again. It holds for every parallel stream of the read, including the
    /// ones whose round did not start yet (or is being built), as the query may be stopped by another stream: otherwise their
    /// partitions would be missing from the cursor, and the next refresh would read them again. If the query was stopped by
    /// an exception or was cancelled instead, it fails, and the reported cursor is discarded along with it.
    if (needsFinalCursor())
    {
        if (current_round.has_value())
        {
            read_state.finishReadRound(current_round->partitions, current_round->end_block_numbers);
        }
        else if (pending_round.has_value())
        {
            read_state.finishReadRound(pending_round->partitions, pending_round->end_block_numbers);
        }
        else
        {
            /// The subscription is cancelled: the query fails, and the cursor does not matter.
            if (subscription->isDisabled())
                return Status::Finished;

            /// The snapshot of this stream is not assigned yet: wait for it (see `onUpdatePorts`).
            const auto [safe_block_numbers, subscription_updated] = subscription->snapshot();
            if (!subscription_updated)
                return Status::Async;

            const auto classification = classifyPartitions(read_state, safe_block_numbers, stream_settings);
            read_state.updatePartitionSet(classification);
            read_state.finishReadRound(classification, safe_block_numbers);
        }

        surfaceFinalCursor();
        subscription->disable();
    }

    if (inputs.empty() || !inputs.front().isConnected())
        return Status::Finished;

    auto & input = inputs.front();
    input.close();

    return Status::Finished;
}

IProcessor::Status MergeTreeCommitOrderSource::handleReconfiguration(const ClassifiedPartitions & partitions)
{
    auto & output = outputs.front();

    /// The output can be closed by another thread after the check in `prepare`. It has to be handled in the same way:
    /// a bounded read for an incremental refresh reports its cursor there, and the processor is not prepared again
    /// after it returns `Finished`.
    if (output.isFinished())
        return handleShutdown();

    if (pending_round.has_value())
        return Status::UpdatePipeline;

    if (subscription->isDisabled())
    {
        output.finish();
        return Status::Finished;
    }

    if (read_state.hasWork(partitions))
        return Status::Ready;

    if (finished_round.has_value())
        return Status::UpdatePipeline;

    return Status::Async;
}

IProcessor::Status MergeTreeCommitOrderSource::handleBoundedReconfiguration(const ClassifiedPartitions & partitions, bool subscription_updated)
{
    const auto result = handleReconfiguration(partitions);

    const bool is_read_finished = subscription_updated && (finished_rounds > 0 || result == Status::Async);
    if (is_read_finished)
    {
        surfaceFinalCursor();
        outputs.front().finish();
        return Status::Finished;
    }

    return result;
}

IProcessor::Status MergeTreeCommitOrderSource::handleUnboundedReconfiguration(const ClassifiedPartitions & partitions)
{
    const bool is_read_exhausted = !pending_round.has_value() && read_budget.isExhausted();
    if (is_read_exhausted)
    {
        outputs.front().finish();
        return Status::Finished;
    }

    return handleReconfiguration(partitions);
}

void MergeTreeCommitOrderSource::startRound()
{
    current_round = std::exchange(pending_round, std::nullopt);
    read_state.startReadRound(current_round->partitions);
}

void MergeTreeCommitOrderSource::finishRound()
{
    read_state.finishReadRound(current_round->partitions, current_round->end_block_numbers);
    finished_rounds += 1;

    LOG_TEST(log, "Finished read round #{}", finished_rounds);

    if (current_round->pipeline.has_value())
        finished_round = std::exchange(current_round, std::nullopt);
    else
        current_round.reset();
}

void MergeTreeCommitOrderSource::surfaceFinalCursor()
{
    auto cursor = reading_context.context->getStreamingCursor();
    if (!cursor)
        return;

    final_cursor_surfaced = true;
    cursor->merge(mergeTreeCursorToCursorTree(read_state.getPartitionCursors(), table_id));
    pending_report.finish();
}

bool MergeTreeCommitOrderSource::needToEmitGlobalIdle(const ClassifiedPartitions & partitions, bool subscription_updated)
{
    if (!stream_settings.watermark)
        return false;

    /// Idle decisions are meaningful only against an applied partition assignment.
    if (!subscription_updated)
        return false;

    /// The idle marker must not overtake the watermark extension emitted by the last idle-triggered rebuild.
    if (read_state.hasWork(partitions) || pending_round.has_value())
        return false;

    const bool all_non_idle_empty = partitions.pending_partitions.empty() && partitions.caught_up_partitions.empty();
    return !read_state.isSourceMarkedIdle() && all_non_idle_empty;
}

IProcessor::Status MergeTreeCommitOrderSource::handleEmitGlobalIdle()
{
    auto & output = outputs.front();

    if (!output.canPush())
        return Status::PortFull;

    LOG_DEBUG(log, "Source is idle - emitting an idle marker");
    output.push(IdleMarker::create(*header));
    read_state.markSourceIdle();
    return Status::PortFull;
}

IProcessor::Status MergeTreeCommitOrderSource::prepare()
{
    const auto status = prepareImpl();
    if (status == Status::Finished)
        pending_report.finish();
    return status;
}

IProcessor::Status MergeTreeCommitOrderSource::prepareImpl()
{
    subscription->drain();

    const bool is_upstream_finished = outputs.front().isFinished();
    if (is_upstream_finished)
        return handleShutdown();

    const bool is_round_running = current_round.has_value();
    if (is_round_running)
    {
        if (auto sub_pipeline_status = handleRunningPipeline(); sub_pipeline_status != Status::Finished)
            return sub_pipeline_status;

        finishRound();
    }

    const auto [safe_block_numbers, subscription_updated] = subscription->snapshot();
    const auto classification = classifyPartitions(read_state, safe_block_numbers, stream_settings);
    if (subscription_updated)
        read_state.updatePartitionSet(classification);

    const bool need_mark_source_idle = needToEmitGlobalIdle(classification, subscription_updated);
    if (need_mark_source_idle)
        return handleEmitGlobalIdle();

    const bool is_bounded_subscription = !stream_settings.subscribe_for_updates;
    if (is_bounded_subscription)
        return handleBoundedReconfiguration(classification, subscription_updated);

    return handleUnboundedReconfiguration(classification);
}

void MergeTreeCommitOrderSource::work()
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeCommitOrderSource::work");

    chassert(!pending_round.has_value());
    chassert(!current_round.has_value());

    if (subscription->isDisabled())
        return;

    auto [safe_block_numbers, subscription_updated] = subscription->snapshot();
    auto classification = classifyPartitions(read_state, safe_block_numbers, stream_settings);
    if (subscription_updated)
        read_state.updatePartitionSet(classification);

    const bool has_work = read_state.hasWork(classification);
    if (!has_work)
        return;

    pending_round = read_manager.buildReadRound(read_state, classification, safe_block_numbers);
    if (!pending_round->pipeline.has_value())
    {
        startRound();
        finishRound();
    }
}

std::tuple<int, uint32_t, Int64> MergeTreeCommitOrderSource::scheduleForEvent()
{
    Int64 timeout_ms = read_state.calculateTimeToNextIdle(stream_settings);

    if (read_budget.hasLimits())
    {
        const Int64 read_limits_check_ms = getReadLimitsCheckIntervalMs();
        const bool is_idle_later = timeout_ms < 0 || timeout_ms > read_limits_check_ms;
        if (is_idle_later)
            timeout_ms = read_limits_check_ms;
    }

    return {subscription->fd(), EPOLLIN | EPOLLERR, timeout_ms};
}

void MergeTreeCommitOrderSource::updatePipeline(PipelineUpdate & update)
{
    chassert(finished_round.has_value() || pending_round.has_value());
    chassert(!current_round.has_value());

    /// Tear down the finished read round sub-pipeline.
    if (finished_round.has_value())
    {
        chassert(!inputs.empty());
        chassert(inputs.front().isConnected());
        chassert(inputs.front().isFinished());
        LOG_TEST(log, "Tear down finished read round sub-pipeline");

        auto & input = inputs.front();
        disconnect(input.getOutputPort(), input);

        update.to_remove = finished_round->pipeline->pipe.getProcessors();
        finished_round.reset();
    }

    /// Attach the pending read round sub-pipeline.
    if (pending_round.has_value())
    {
        startRound();

        auto & pipe = current_round->pipeline->pipe;
        chassert(pipe.numOutputPorts() == 1);
        LOG_TEST(log, "Connecting next read round sub-pipeline:\n{}", explainPipeline(pipe));

        if (inputs.empty())
            inputs.emplace_back(*header, this);

        for (const auto & processor : pipe.getProcessors())
            processor->inheritQueryPlanStepFromParent(*this, getQueryPlanStepGroup());

        auto & input = inputs.front();
        connect(*pipe.getOutputPort(0), input);
        input.reopen();
        input.setNeeded();

        update.to_add = pipe.getProcessors();
    }
}

bool MergeTreeCommitOrderSource::needsFinalCursor() const
{
    return !stream_settings.subscribe_for_updates && !final_cursor_surfaced && reading_context.context->getStreamingCursor();
}

void MergeTreeCommitOrderSource::onUpdatePorts()
{
    /// A bounded read for an incremental refresh keeps the subscription until it gets its snapshot, see `handleShutdown`.
    if (outputs.front().isFinished() && !needsFinalCursor())
        subscription->disable();
}

void MergeTreeCommitOrderSource::onCancel() noexcept
{
    /// The query fails, so the cursor does not matter.
    pending_report.finish();

    /// disable() notifies through the wakeup pipe and may throw (e.g. on fd corruption);
    /// propagating from noexcept would terminate the server.
    try
    {
        subscription->disable();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

ProcessorPtr makeMergeTreeCommitOrderSource(
    SharedHeader header,
    const MergeTreeData & storage,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    Names user_requested_columns,
    size_t requested_num_streams,
    UInt64 max_block_size,
    MergeTreeBoundsSubscriptionPtr subscription)
{
    return std::make_shared<MergeTreeCommitOrderSource>(
        std::move(header),
        storage,
        query_info,
        std::move(context),
        std::move(user_requested_columns),
        requested_num_streams,
        max_block_size,
        std::move(subscription));
}

#else

ProcessorPtr makeMergeTreeCommitOrderSource(SharedHeader, const MergeTreeData &, const SelectQueryInfo &, ContextPtr, Names, size_t, UInt64, MergeTreeBoundsSubscriptionPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Streaming queries are supported only on Linux and macOS");
}

#endif

}
