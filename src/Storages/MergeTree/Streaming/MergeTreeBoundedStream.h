#pragma once

#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/ReadRound/ReadManager.h>
#include <Storages/MergeTree/Streaming/ReadRound/ReadState.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Core/Streaming/QuerySnapshots/IQuerySnapshotParticipant.h>
#include <Core/Streaming/Settings.h>

#include <Processors/IProcessor.h>

#include <Interpreters/StreamingCursor.h>

#include <atomic>
#include <optional>

namespace DB
{

#if defined(OS_LINUX) || defined(OS_DARWIN)

/// Source of a bounded stream read: reads one round and reports where the read ended.
class MergeTreeBoundedStream final : public IProcessor
{
    Status prepareImpl();
    Status handleRunningPipeline();
    Status handleStoppedRead();
    void surfaceFinalCursor();
    bool needsFinalCursor() const;

public:
    MergeTreeBoundedStream(
        SharedHeader header_,
        const MergeTreeData & storage_,
        const SelectQueryInfo & query_info_,
        ContextPtr context_,
        Names user_requested_columns_,
        size_t requested_num_streams_,
        UInt64 max_block_size_,
        MergeTreeBoundsSubscriptionPtr subscription_,
        QuerySnapshotParticipantPtr query_snapshot_participant_,
        String step_id_);

    [[nodiscard]] String getName() const override { return "MergeTreeBoundedStream"; }
    bool isUnboundedSource() const override { return false; }

    Status prepare() override;
    void work() override;
    std::tuple<int, uint32_t, Int64> scheduleForEvent() override;
    void updatePipeline(PipelineUpdate & update) override;

    void onUpdatePorts() override;
    void onCancel() noexcept override;

private:
    const SharedHeader header;
    const MergeTreeBoundsSubscriptionPtr subscription;
    const StreamSettings stream_settings;
    const ReadRoundContext reading_context;
    const QuerySnapshotParticipantPtr query_snapshot_participant;
    const String step_id;
    const LoggerPtr log;

    /// Runtime information
    ReadState read_state;
    ReadBudget read_budget;
    ReadManager read_manager;
    /// Whether the cursor of the read was reported to the query, see `surfaceFinalCursor`.
    /// It is read by `onUpdatePorts`, which is called from another thread.
    std::atomic<bool> final_cursor_surfaced = false;
    /// The identity of the table recorded in the cursor that the read reports, see `getStreamingCursorTableID`.
    Int64 table_id = 0;
    /// A read for an incremental refresh is pending until it reports its cursor or finishes.
    StreamingCursor::PendingReport pending_report;

    /// Reconfiguration
    std::optional<ReadRound> round;
};

#endif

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
    String step_id);

}
