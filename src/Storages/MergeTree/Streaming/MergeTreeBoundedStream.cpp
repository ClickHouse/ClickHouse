#include <Storages/MergeTree/Streaming/MergeTreeBoundedStream.h>
#include <Storages/MergeTree/Streaming/MergeTreeCommitOrderSourceSnapshot.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorUtils.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/AlignStreams.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/StampPartitionCursors.h>

#include <Storages/MergeTree/MergeTreeData.h>

#include <Interpreters/Context.h>

#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Streaming/Markers.h>

#include <Core/Block.h>
#include <Core/Streaming/CursorTree.h>
#include <Core/Streaming/Settings.h>

#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/Epoll.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <memory>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

#if defined(OS_LINUX) || defined(OS_DARWIN)

namespace
{

bool isIdleSource(const StreamSettings & stream_settings, const ClassifiedPartitions & partitions)
{
    return stream_settings.watermark != nullptr && partitions.pending_partitions.empty() && partitions.caught_up_partitions.empty();
}

ReadRoundPipeline makeEmptyReadRoundPipeline(const SharedHeader & header, const StreamSettings & stream_settings, const ClassifiedPartitions & partitions)
{
    if (isIdleSource(stream_settings, partitions))
        return ReadRoundPipeline{.pipe = Pipe(std::make_shared<SourceFromSingleChunk>(header, IdleMarker::create(*header))), .resources = {}};
    else
        return ReadRoundPipeline{.pipe = Pipe(std::make_shared<NullSource>(header)), .resources = {}};
}

}

MergeTreeBoundedStream::MergeTreeBoundedStream(
    SharedHeader header_,
    const MergeTreeData & storage_,
    const SelectQueryInfo & query_info_,
    ContextPtr context_,
    Names user_requested_columns_,
    size_t requested_num_streams_,
    UInt64 max_block_size_,
    MergeTreeBoundsSubscriptionPtr subscription_,
    QuerySnapshotParticipantPtr query_snapshot_participant_,
    String step_id_)
    : IProcessor({}, {Block(*header_)})
    , header(std::move(header_))
    , subscription(std::move(subscription_))
    , stream_settings(*query_info_.table_expression_modifiers->getStreamSettings())
    , reading_context(makeReadRoundContext(storage_, query_info_, std::move(context_), std::move(user_requested_columns_), requested_num_streams_, max_block_size_, header))
    , query_snapshot_participant(std::move(query_snapshot_participant_))
    , step_id(std::move(step_id_))
    , log(getLogger("MergeTreeBoundedStream"))
    , read_state(stream_settings)
    , read_budget(reading_context.context, query_info_.storage_limits)
    , read_manager(reading_context, read_budget)
    , pending_report(reading_context.context->getStreamingCursor())
{
}

IProcessor::Status MergeTreeBoundedStream::handleRunningPipeline()
{
    auto & output = outputs.front();
    auto & input = inputs.front();

    if (input.isFinished())
    {
        if (!output.canPush())
            return Status::PortFull;

        read_state.finishReadRound(round->partitions, round->end_block_numbers);

        const auto snapshot_id = query_snapshot_participant ? query_snapshot_participant->getRequestedSnapshotId() : std::nullopt;
        if (snapshot_id.has_value())
        {
            auto snapshot = std::make_shared<MergeTreeCommitOrderSourceSnapshot>();
            snapshot->cursor = mergeTreeCursorToCursorTree(read_state.getPartitionCursors());
            query_snapshot_participant->addProcessorSnapshot(*snapshot_id, step_id, std::move(snapshot));

            /// TODO: push the query snapshot marker here, before the output is finished.
        }

        surfaceFinalCursor();

        output.finish();
        return Status::Finished;
    }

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

    output.push(std::move(chunk));
    return Status::PortFull;
}

void MergeTreeBoundedStream::surfaceFinalCursor()
{
    auto cursor = reading_context.context->getStreamingCursor();
    if (!cursor)
        return;

    final_cursor_surfaced = true;
    cursor->merge(mergeTreeCursorToCursorTree(read_state.getPartitionCursors()));
    pending_report.finish();
}

bool MergeTreeBoundedStream::needsFinalCursor() const
{
    return !final_cursor_surfaced && reading_context.context->getStreamingCursor();
}

IProcessor::Status MergeTreeBoundedStream::handleShutdown()
{
    auto & output = outputs.front();

    /// The query does not need the rest of the rows of the bounded stream (e.g. a `DISTINCT` by constants or a `LIMIT BY`
    /// without keys already has its result), so it stopped the read. A bounded read for an incremental refresh still has
    /// to report the cursor after all the rows of its snapshot: these rows are consumed by the query, although they are not
    /// read, and the next refresh must not get them again. It holds for every parallel stream of the read, including the
    /// ones whose round did not start yet (or is being built), as the query may be stopped by another stream: otherwise their
    /// partitions would be missing from the cursor, and the next refresh would read them again. If the query was stopped by
    /// an exception or was cancelled instead, it fails, and the reported cursor is discarded along with it.
    if (!isCancelled() && needsFinalCursor())
    {
        if (round.has_value())
        {
            read_state.finishReadRound(round->partitions, round->end_block_numbers);
            surfaceFinalCursor();
        }
        else if (!subscription->isDisabled())
        {
            /// The snapshot of this stream is not assigned yet: wait for it (see `onUpdatePorts`).
            const auto [safe_block_numbers, subscription_updated] = subscription->snapshot();
            if (!subscription_updated)
                return Status::Async;

            const auto partitions = classifyPartitions(read_state, safe_block_numbers, stream_settings);
            read_state.updatePartitionSet(partitions);
            read_state.finishReadRound(partitions, safe_block_numbers);
            surfaceFinalCursor();
        }
        /// Otherwise the subscription is cancelled: the query fails, and the cursor does not matter.

        subscription->disable();
    }

    if (!inputs.empty())
        inputs.front().close();

    output.finish();
    return Status::Finished;
}

IProcessor::Status MergeTreeBoundedStream::prepare()
{
    const auto status = prepareImpl();
    if (status == Status::Finished)
        pending_report.finish();
    return status;
}

IProcessor::Status MergeTreeBoundedStream::prepareImpl()
{
    subscription->drain();

    auto & output = outputs.front();
    const bool is_round_attached = !inputs.empty();

    const bool is_read_stopped = output.isFinished() || isCancelled();
    if (is_read_stopped)
        return handleShutdown();

    if (is_round_attached)
        return handleRunningPipeline();

    if (round.has_value())
        return Status::UpdatePipeline;

    const bool is_subscription_updated = subscription->snapshot().was_updated;
    if (is_subscription_updated)
        return Status::Ready;
    else
        return Status::Async;
}

void MergeTreeBoundedStream::work()
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeBoundedStream::work");
    if (subscription->isDisabled())
        return;

    const auto [safe_block_numbers, is_subscription_updated] = subscription->snapshot();
    if (!is_subscription_updated)
        return;

    const auto partitions = classifyPartitions(read_state, safe_block_numbers, stream_settings);
    read_state.updatePartitionSet(partitions);

    round = read_manager.buildReadRound(read_state, partitions, safe_block_numbers);
    if (!round->pipeline.has_value())
        round->pipeline = makeEmptyReadRoundPipeline(header, stream_settings, partitions);
}

std::tuple<int, uint32_t, Int64> MergeTreeBoundedStream::scheduleForEvent()
{
    return {subscription->fd(), EPOLLIN | EPOLLERR, /*check_interval_ms=*/1000};
}

void MergeTreeBoundedStream::updatePipeline(PipelineUpdate & update)
{
    auto & pipe = round->pipeline->pipe;
    for (const auto & processor : pipe.getProcessors())
        processor->inheritQueryPlanStepFromParent(*this, getQueryPlanStepGroup());

    auto & input = inputs.emplace_back(*header, this);
    connect(*pipe.getOutputPort(0), input);
    input.setNeeded();

    update.to_add = pipe.getProcessors();
}

void MergeTreeBoundedStream::onUpdatePorts()
{
    /// A read for an incremental refresh keeps the subscription until it gets its snapshot, see `handleShutdown`.
    if (outputs.front().isFinished() && !needsFinalCursor())
        subscription->disable();
}

void MergeTreeBoundedStream::onCancel() noexcept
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

ProcessorPtr makeMergeTreeBoundedStream(
    SharedHeader header,
    const MergeTreeData & storage,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    Names user_requested_columns,
    size_t requested_num_streams,
    UInt64 max_block_size,
    MergeTreeBoundsSubscriptionPtr subscription,
    QuerySnapshotParticipantPtr query_snapshot_participant,
    String step_id)
{
    return std::make_shared<MergeTreeBoundedStream>(
        std::move(header),
        storage,
        query_info,
        std::move(context),
        std::move(user_requested_columns),
        requested_num_streams,
        max_block_size,
        std::move(subscription),
        std::move(query_snapshot_participant),
        std::move(step_id));
}

#else

ProcessorPtr makeMergeTreeBoundedStream(SharedHeader, const MergeTreeData &, const SelectQueryInfo &, ContextPtr, Names, size_t, UInt64, MergeTreeBoundsSubscriptionPtr, QuerySnapshotParticipantPtr, String)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Streaming queries are supported only on Linux and macOS");
}

#endif

}
