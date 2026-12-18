#include <Storages/MergeTree/Streaming/MergeTreeUnboundedStream.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/StampPartitionCursors.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/AlignStreams.h>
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
#include <Core/Streaming/Settings.h>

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

MergeTreeUnboundedStream::MergeTreeUnboundedStream(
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
    , log(getLogger(fmt::format("MergeTreeUnboundedStream::{}", UUIDHelpers::generateV4())))
    , read_state(stream_settings)
    , read_budget(reading_context.context, query_info_.storage_limits)
    , read_manager(reading_context, read_budget)
{
    /// The cursor reported by a bounded read for an incremental refresh records the table it belongs to.
    if (stream_settings.cursor && stream_settings.cursor->hasValue(STREAMING_CURSOR_TABLE_ID_KEY))
        checkStreamingCursorTableID(stream_settings.cursor, getStreamingCursorTableID(storage_), storage_.getStorageID());
}

IProcessor::Status MergeTreeUnboundedStream::handleRunningPipeline()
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

    output.push(std::move(chunk));
    return Status::PortFull;
}

IProcessor::Status MergeTreeUnboundedStream::handleShutdown()
{
    auto & output = outputs.front();
    chassert(output.isFinished());

    if (inputs.empty() || !inputs.front().isConnected())
        return Status::Finished;

    auto & input = inputs.front();
    input.close();

    return Status::Finished;
}

IProcessor::Status MergeTreeUnboundedStream::handleReconfiguration(const ClassifiedPartitions & partitions)
{
    auto & output = outputs.front();

    if (output.isFinished())
        return Status::Finished;

    if (pending_round.has_value())
        return Status::UpdatePipeline;

    const bool is_read_over = read_budget.isExhausted() || subscription->isDisabled();
    if (is_read_over)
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

void MergeTreeUnboundedStream::startRound()
{
    current_round = std::exchange(pending_round, std::nullopt);
    read_state.startReadRound(current_round->partitions);
}

void MergeTreeUnboundedStream::finishRound()
{
    read_state.finishReadRound(current_round->partitions, current_round->end_block_numbers);
    finished_rounds += 1;

    LOG_TEST(log, "Finished read round #{}", finished_rounds);

    if (current_round->pipeline.has_value())
        finished_round = std::exchange(current_round, std::nullopt);
    else
        current_round.reset();
}

bool MergeTreeUnboundedStream::needToEmitGlobalIdle(const ClassifiedPartitions & partitions, bool subscription_updated)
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

IProcessor::Status MergeTreeUnboundedStream::handleEmitGlobalIdle()
{
    auto & output = outputs.front();

    if (!output.canPush())
        return Status::PortFull;

    LOG_DEBUG(log, "Source is idle - emitting an idle marker");
    output.push(IdleMarker::create(*header));
    read_state.markSourceIdle();
    return Status::PortFull;
}

IProcessor::Status MergeTreeUnboundedStream::prepare()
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

    return handleReconfiguration(classification);
}

void MergeTreeUnboundedStream::work()
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeUnboundedStream::work");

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

std::tuple<int, uint32_t, Int64> MergeTreeUnboundedStream::scheduleForEvent()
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

void MergeTreeUnboundedStream::updatePipeline(PipelineUpdate & update)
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

void MergeTreeUnboundedStream::onUpdatePorts()
{
    if (outputs.front().isFinished())
        subscription->disable();
}

void MergeTreeUnboundedStream::onCancel() noexcept
{
    try
    {
        subscription->disable();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

ProcessorPtr makeMergeTreeUnboundedStream(
    SharedHeader header,
    const MergeTreeData & storage,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    Names user_requested_columns,
    size_t requested_num_streams,
    UInt64 max_block_size,
    MergeTreeBoundsSubscriptionPtr subscription)
{
    return std::make_shared<MergeTreeUnboundedStream>(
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

ProcessorPtr makeMergeTreeUnboundedStream(SharedHeader, const MergeTreeData &, const SelectQueryInfo &, ContextPtr, Names, size_t, UInt64, MergeTreeBoundsSubscriptionPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Streaming queries are supported only on Linux and macOS");
}

#endif

}
